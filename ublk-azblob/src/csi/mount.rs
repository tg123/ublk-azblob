//! Node-side OS helpers: ublk device discovery, `mkfs`, `fsck`, `mount` / `umount`.
//!
//! These are blocking operations (they shell out to `mkfs`, `fsck`, `mount`,
//! `blkid`, `umount` and poll `/dev`); the node service runs them on a blocking thread.

use std::collections::HashSet;
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, ToSocketAddrs};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use anyhow::{bail, Context as _};
use tracing::{info, warn};

/// Find a free TCP port on `host` at or after `start`, scanning up to `span`
/// candidates. Used to give every NBD-mode volume its own listen port so a
/// second volume (or a remount that races a still-flushing previous server) on
/// the same node does not fail with "Address already in use". The caller is
/// expected to hold a lock and spawn the NBD server (which binds the port)
/// before releasing it, so the brief window between probe and bind is safe.
pub fn find_free_port(host: &str, start: u16, span: u16) -> anyhow::Result<u16> {
    for offset in 0..span {
        let port = match start.checked_add(offset) {
            Some(p) => p,
            None => break,
        };
        if TcpListener::bind((host, port)).is_ok() {
            return Ok(port);
        }
    }
    bail!(
        "no free NBD port in {host}:{start}..{}",
        start.saturating_add(span)
    );
}

/// Return the set of currently-present `/dev/ublkbN` device nodes.
pub fn list_ublk_devices() -> HashSet<String> {
    let mut set = HashSet::new();
    if let Ok(entries) = std::fs::read_dir("/dev") {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            // ublk block devices are named `ublkbN` (the control node is
            // `ublk-control`, which we must not match).
            if let Some(rest) = name.strip_prefix("ublkb") {
                if !rest.is_empty() && rest.chars().all(|c| c.is_ascii_digit()) {
                    set.insert(format!("/dev/{name}"));
                }
            }
        }
    }
    set
}

/// Forward a long-lived child's stdout/stderr to the node plugin's own
/// stdout/stderr in background threads.
///
/// `spawn_device` pipes the child's output so the connect phase can capture an
/// early-exit error message. Once the device is up and the child becomes
/// long-lived, those pipes must keep being drained — otherwise a chatty child
/// fills the ~64 KiB pipe buffer and blocks indefinitely on its next write.
/// Draining here both prevents that deadlock and surfaces the child's logs in
/// `kubectl logs` of the node pod.
pub fn drain_child_output(child: &mut Child) {
    if let Some(mut out) = child.stdout.take() {
        std::thread::spawn(move || {
            let _ = std::io::copy(&mut out, &mut std::io::stdout());
        });
    }
    if let Some(mut err) = child.stderr.take() {
        std::thread::spawn(move || {
            let _ = std::io::copy(&mut err, &mut std::io::stderr());
        });
    }
}

/// Return the set of available (unused) `/dev/nbd*` device nodes for NBD mode.
pub fn list_available_nbd_devices() -> HashSet<String> {
    let mut set = HashSet::new();
    if let Ok(entries) = std::fs::read_dir("/dev") {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if let Some(rest) = name.strip_prefix("nbd") {
                if !rest.is_empty() && rest.chars().all(|c| c.is_ascii_digit()) {
                    let dev_path = format!("/dev/{name}");
                    // A device is in use once nbd-client connects it: the kernel
                    // then exposes /sys/block/nbdN/pid. (Checking for a `p1`
                    // partition is unreliable — the plugin formats/mounts the
                    // whole device, so a busy device never has a partition node.)
                    let in_use = Path::new(&format!("/sys/block/{name}/pid")).exists();
                    if !in_use {
                        set.insert(dev_path);
                    }
                }
            }
        }
    }
    set
}

/// Spawn `ublk-azblob run --size <size>` (or with `--nbd` for NBD mode) as a child process.
///
/// `env` carries the storage selectors and credentials (`AZURE_STORAGE_*`).
/// `nbd_listen` optionally enables NBD mode with the given listen address (e.g. `127.0.0.1:10809`).
/// The child keeps the device alive until it is signalled.
pub fn spawn_device(
    size: u64,
    env: &[(String, String)],
    nbd_listen: Option<String>,
    bitlocker_node: Option<&str>,
) -> anyhow::Result<Child> {
    let exe = std::env::current_exe().context("resolve current executable")?;
    let mut cmd = Command::new(exe);
    cmd.arg("run")
        .arg("--csi-wait-for-journal")
        .arg("--size")
        .arg(size.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    if let Some(node) = bitlocker_node {
        cmd.arg("--bitlocker-node").arg(node);
    }

    if let Some(ref listen) = nbd_listen {
        info!(listen = %listen, "spawning NBD server");
        cmd.arg("--nbd").arg(listen);
    } else {
        info!("spawning ublk device");
    }

    for (k, v) in env {
        cmd.env(k, v);
    }
    let child = cmd.spawn().context("spawn ublk-azblob run")?;
    info!(
        pid = child.id(),
        nbd_mode = nbd_listen.is_some(),
        "spawned device process"
    );
    Ok(child)
}

/// A restarted plugin can poll a pidfd but cannot reap the original child
/// to get its exit status. Absence of a result is not evidence of failure.
pub struct ShutdownReceipt(pub(super) PathBuf);

#[derive(Debug, PartialEq, Eq)]
pub(super) enum ShutdownOutcome {
    Flushed,
    Failed,
    Interrupted,
}

impl ShutdownReceipt {
    pub fn complete(self) -> anyhow::Result<()> {
        self.record(b"flushed\n")
    }

    pub fn failed(&self) -> anyhow::Result<()> {
        self.record(b"failed\n")
    }

    fn record(&self, outcome: &[u8]) -> anyhow::Result<()> {
        let dir = self.0.parent().context("missing receipt directory")?;
        let mut file = tempfile::NamedTempFile::new_in(dir)?;
        file.write_all(outcome)?;
        file.as_file().sync_all()?;
        file.persist_noclobber(&self.0)?;
        fs::File::open(dir)?.sync_all()?;
        Ok(())
    }

    pub(super) fn outcome(&self) -> anyhow::Result<ShutdownOutcome> {
        match fs::read(&self.0) {
            Ok(bytes) if bytes == b"flushed\n" => Ok(ShutdownOutcome::Flushed),
            Ok(bytes) if bytes == b"failed\n" => Ok(ShutdownOutcome::Failed),
            Ok(_) => bail!("invalid CSI device shutdown receipt"),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(ShutdownOutcome::Interrupted),
            Err(e) => Err(e.into()),
        }
    }
}

/// EOF before the full gate message means the node plugin died before
/// releasing this process. Do not acquire a lease or create a device.
pub fn wait_for_journal(mut input: impl Read) -> anyhow::Result<ShutdownReceipt> {
    let mut token = [0];
    input
        .read_exact(&mut token)
        .context("CSI startup gate closed")?;
    anyhow::ensure!(token == [1], "invalid CSI startup token");
    let mut len = [0; 2];
    input.read_exact(&mut len)?;
    let mut path = vec![0; u16::from_be_bytes(len) as usize];
    anyhow::ensure!(!path.is_empty(), "missing CSI shutdown receipt path");
    input.read_exact(&mut path)?;
    Ok(ShutdownReceipt(std::ffi::OsString::from_vec(path).into()))
}

pub(super) fn release_device(child: &mut Child, receipt: &ShutdownReceipt) -> anyhow::Result<()> {
    let path = receipt.0.as_os_str().as_bytes();
    let len = u16::try_from(path.len())?;
    let mut gate = child.stdin.take().context("missing CSI startup gate")?;
    gate.write_all(&[1])?;
    gate.write_all(&len.to_be_bytes())?;
    gate.write_all(path).context("release CSI startup gate")
}

/// Wait until a `/dev/ublkbN` node appears that was not in `before`, returning
/// its path.  Fails if the child exits first or the timeout elapses.
pub fn wait_for_new_device(
    before: &HashSet<String>,
    child: &mut Child,
    timeout: Duration,
) -> anyhow::Result<String> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Some(dev) = list_ublk_devices().difference(before).next().cloned() {
            info!(device = %dev, "ublk device appeared");
            return Ok(dev);
        }
        if let Ok(Some(status)) = child.try_wait() {
            bail!("ublk-azblob exited before a device appeared: {status}");
        }
        std::thread::sleep(Duration::from_millis(250));
    }
    bail!("timed out waiting for a new ublk device");
}

/// For NBD mode: wait for the server to start, then connect with nbd-client.
/// Returns the `/dev/nbdN` device path.
pub fn wait_and_connect_nbd(
    nbd_listen: &str,
    child: &mut Child,
    timeout: Duration,
) -> anyhow::Result<String> {
    // Parse host:port from listen address
    let parts: Vec<&str> = nbd_listen.split(':').collect();
    if parts.len() != 2 {
        bail!("invalid NBD listen address: {}", nbd_listen);
    }
    let host = parts[0];
    let port = parts[1];
    let port_num: u16 = port
        .parse()
        .with_context(|| format!("invalid NBD port in listen address: {nbd_listen}"))?;

    // Resolve the listen address once so the readiness probe can use
    // `connect_timeout` without panicking on a non-IP host (the host comes from
    // user-configurable CSI env vars and may be a hostname like `localhost`).
    let addr = (host, port_num)
        .to_socket_addrs()
        .with_context(|| format!("resolve NBD listen address: {nbd_listen}"))?
        .next()
        .with_context(|| format!("no address resolved for NBD listen address: {nbd_listen}"))?;

    let deadline = Instant::now() + timeout;

    // Poll for the child to start listening or exit, honouring `timeout`.
    while Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(200));

        // Check if child exited
        if let Ok(Some(status)) = child.try_wait() {
            // Try to read any stderr output from the failed child
            let mut stderr = String::new();
            if let Some(ref mut err) = child.stderr {
                let _ = err.read_to_string(&mut stderr);
            }
            let mut stdout = String::new();
            if let Some(ref mut out) = child.stdout {
                let _ = out.read_to_string(&mut stdout);
            }
            bail!(
                "ublk-azblob NBD server exited before connecting: {} stderr: {} stdout: {}",
                status,
                stderr.trim(),
                stdout.trim()
            );
        }

        // Try to connect to see if the server is ready.
        if let Ok(stream) = std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(100))
        {
            drop(stream);
            break; // Server is listening
        }
    }

    // Final check if child is still alive
    if let Ok(Some(status)) = child.try_wait() {
        let mut stderr = String::new();
        if let Some(ref mut err) = child.stderr {
            let _ = err.read_to_string(&mut stderr);
        }
        bail!(
            "ublk-azblob NBD server exited before connecting: {} stderr: {}",
            status,
            stderr
        );
    }

    // Find an available NBD device
    let available = list_available_nbd_devices();
    let nbd_dev = available
        .iter()
        .next()
        .context("no available /dev/nbd* devices")?
        .clone();

    info!(device = %nbd_dev, host = %host, port = %port, "connecting NBD client");

    // Connect with nbd-client
    // Use -L (--nonetlink) for compatibility with older kernels
    let output = Command::new("nbd-client")
        .arg(host)
        .arg(port)
        .arg(&nbd_dev)
        .arg("-L") // Disable netlink, use legacy ioctl interface
        .output()
        .context("failed to run nbd-client")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!("nbd-client failed: {stderr}");
    }

    // Verify the device is now connected *and* the kernel has propagated a
    // non-zero size. nbd-client returns as soon as it has handed the socket to
    // the kernel, but `/dev/nbdN`'s size is published a moment later; running
    // mkfs too early fails with "Device size reported to be zero". Poll
    // `blockdev --getsize64` until it reports a non-zero size.
    let mut last_size: u64 = 0;
    while Instant::now() < deadline {
        if Path::new(&nbd_dev).exists() {
            if let Ok(output) = Command::new("blockdev")
                .arg("--getsize64")
                .arg(&nbd_dev)
                .output()
            {
                if output.status.success() {
                    last_size = String::from_utf8_lossy(&output.stdout)
                        .trim()
                        .parse()
                        .unwrap_or(0);
                    if last_size > 0 {
                        info!(device = %nbd_dev, size = last_size, "NBD device connected");
                        return Ok(nbd_dev);
                    }
                }
            }
        }
        std::thread::sleep(Duration::from_millis(250));
    }

    bail!(
        "NBD device {} did not report a non-zero size (last={last_size}) before timeout",
        nbd_dev
    );
}

/// True if `dev` already carries a recognised filesystem (via `blkid`).
pub fn has_filesystem(dev: &str) -> bool {
    // `blkid` exits 0 and prints a TYPE= when a filesystem signature is found,
    // and exits 2 when the device is blank.
    Command::new("blkid")
        .arg(dev)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

/// Built-in `mkfs` and mount options for a supported filesystem type.
///
/// A profile bundles the sensible defaults for a filesystem so a StorageClass
/// only has to pick a type (`newBlobFsType` / `templateBlobFsType`) instead of
/// hand-rolling `mkfs`/mount flags.
pub struct FsProfile {
    /// Options passed to `mkfs.<fs>` before the device argument, or `None` when
    /// the filesystem cannot be created on a live device (mount-only image /
    /// pool filesystems and unknown types).
    pub mkfs_options: Option<&'static [&'static str]>,
    /// Default mount `-o` options applied when mounting the filesystem.
    pub mount_options: &'static [&'static str],
}

/// Return the built-in formatting/mount profile for `fs_type`.
///
/// Supported profiles cover ext2/3/4, xfs, btrfs, squashfs, zfs and ntfs.
/// squashfs, zfs and ntfs are image / pool filesystems that we only ever mount
/// from a template (never freshly format on a live device), so they have no
/// `mkfs` options (`None`). Unknown types also map to `None`, so [`mkfs`]
/// rejects them instead of shelling out to a non-existent `mkfs.<fs>`.
pub fn fs_profile(fs_type: &str) -> FsProfile {
    match fs_type {
        "ext2" | "ext3" | "ext4" => FsProfile {
            // `-F` forces creation without interactive confirmation; `-E
            // nodiscard` avoids a full TRIM pass (faster, and discard maps onto
            // Clear Pages); lazy_itable_init / lazy_journal_init speed up mkfs on
            // large devices (no zeroing of inode tables and journal).
            mkfs_options: Some(&[
                "-F",
                "-E",
                "nodiscard,lazy_itable_init=1,lazy_journal_init=1",
            ]),
            mount_options: &[],
        },
        // `-f` forces formatting even when an old signature is present.
        "xfs" => FsProfile {
            mkfs_options: Some(&["-f"]),
            mount_options: &[],
        },
        "btrfs" => FsProfile {
            mkfs_options: Some(&["-f"]),
            mount_options: &[],
        },
        // Image / pool filesystems: only ever mounted from a template, never
        // formatted on a freshly-provisioned device. squashfs/zfs are read-only
        // images; ntfs is a template-only image too — we do not create NTFS
        // (no reliable read-write NTFS formatting, and `mkfs.ntfs` isn't shipped
        // in the runtime image), so it can only be mounted from a template.
        "squashfs" | "zfs" | "ntfs" => FsProfile {
            mkfs_options: None,
            mount_options: &[],
        },
        _ => FsProfile {
            mkfs_options: None,
            mount_options: &[],
        },
    }
}

/// Create a filesystem of type `fs_type` on `dev` (only call on a blank device).
///
/// The built-in `mkfs` options come from the filesystem [`fs_profile`]. Returns
/// an error for filesystem types that cannot be created on a live device
/// (mount-only image / pool filesystems such as squashfs/zfs, and unknown
/// types).
pub fn mkfs(dev: &str, fs_type: &str) -> anyhow::Result<()> {
    let mkfs_options = fs_profile(fs_type).mkfs_options.ok_or_else(|| {
        anyhow::anyhow!("filesystem type {fs_type:?} does not support mkfs (cannot format {dev})")
    })?;
    let mkfs_bin = format!("mkfs.{fs_type}");
    info!(dev, fs_type, "creating filesystem");
    let mut args: Vec<&str> = mkfs_options.to_vec();
    args.push(dev);
    run(&mkfs_bin, &args)
}

/// How to run `fsck` on a device before mounting it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FsckMode {
    /// Don't run `fsck` (default).
    Off,
    /// `fsck -a`: automatically repair (preen) the filesystem; only minor,
    /// safe-to-fix problems are corrected without prompting.
    Preen,
    /// `fsck -f -y`: force a full check even on a clean filesystem and answer
    /// "yes" to every repair prompt.
    Force,
}

impl FsckMode {
    /// Parse a volume-context `fsck` value. Recognised values (case-insensitive):
    /// `""`/`false`/`off`/`no`/`none`/`0` ⇒ [`FsckMode::Off`];
    /// `true`/`auto`/`preen`/`yes`/`on`/`1` ⇒ [`FsckMode::Preen`];
    /// `force`/`full` ⇒ [`FsckMode::Force`].
    pub fn parse(value: &str) -> anyhow::Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "" | "false" | "off" | "no" | "none" | "0" => Ok(FsckMode::Off),
            "true" | "auto" | "preen" | "yes" | "on" | "1" => Ok(FsckMode::Preen),
            "force" | "full" => Ok(FsckMode::Force),
            other => bail!(
                "invalid fsck value {other:?}; expected one of \
                 false/off, true/preen/auto, or force"
            ),
        }
    }
}

/// Run `fsck` on `dev` according to `mode` before mounting.
///
/// Only call this on a writable device that already carries a filesystem.
/// `fsck` repairs in place, so the backing device must be read-write. Exit
/// codes are interpreted per the `fsck(8)` bitmask: `0` (clean) and `1`
/// (errors corrected) are treated as success; anything else — including `2`
/// (corrected, reboot recommended), `4` (errors left uncorrected) and operational
/// failures — is an error.
pub fn fsck(dev: &str, fs_type: &str, mode: FsckMode) -> anyhow::Result<()> {
    let args: Vec<&str> = match mode {
        FsckMode::Off => return Ok(()),
        // `-a` preens (auto-repair without prompting); non-interactive.
        FsckMode::Preen => vec!["-t", fs_type, "-a", dev],
        // `-f` forces a full check, `-y` answers yes to every prompt.
        FsckMode::Force => vec!["-t", fs_type, "-f", "-y", dev],
    };
    info!(dev, fs_type, ?mode, "running fsck");
    let output = Command::new("fsck")
        .args(&args)
        .output()
        .with_context(|| format!("spawn `fsck {}`", args.join(" ")))?;
    // `fsck` returns a bitmask: bit 0 (1) = errors corrected, bit 1 (2) = reboot
    // recommended, bit 2 (4) = errors left uncorrected, bit 3 (8) = operational
    // error, etc. Treat 0 (clean) and 1 (corrected) as success.
    if let Some(code) = output.status.code() {
        if code == 0 || code == 1 {
            if code == 1 {
                warn!(dev, "fsck corrected filesystem errors");
            }
            return Ok(());
        }
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    bail!(
        "`fsck {}` failed ({}): {} {}",
        args.join(" "),
        output.status,
        stdout.trim(),
        stderr.trim()
    );
}

/// Mount `dev` at `target`, creating the mount point if needed.
pub fn mount(
    dev: &str,
    target: &str,
    fs_type: &str,
    mount_flags: &[String],
    readonly: bool,
) -> anyhow::Result<()> {
    std::fs::create_dir_all(target).with_context(|| format!("create mount target {target}"))?;

    let mut args: Vec<String> = vec!["-t".into(), fs_type.into()];
    let mut options: Vec<String> = mount_flags.to_vec();
    if readonly {
        options.push("ro".into());
        // The backing block device is hardware read-only, so the kernel cannot
        // replay an ext journal. For an unclean ext2/3/4 image (e.g. a
        // crash-consistent snapshot) a plain `-o ro` mount fails with "write
        // access unavailable, cannot proceed (try mounting with noload)". Add
        // `noload` so journal recovery is skipped and the image mounts read-only.
        if matches!(fs_type, "ext2" | "ext3" | "ext4") && !options.iter().any(|o| o == "noload") {
            options.push("noload".into());
        }
    }
    if !options.is_empty() {
        args.push("-o".into());
        args.push(options.join(","));
    }
    args.push(dev.into());
    args.push(target.into());

    let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
    info!(dev, target, fs_type, "mounting");
    run("mount", &arg_refs)
}

/// Node-local scratch directories backing an *ephemeral overlay* mount.
///
/// For a read-only (snapshot) volume the immutable filesystem is mounted at
/// `lower` and an `overlayfs` is stacked on top with a writable `upper` (the
/// pod-local change layer) and an empty `work` dir. The merged, writable view
/// is presented at the CSI target path. The scratch lives on node disk and is
/// discarded on unpublish, so writes never reach the immutable backing blob.
///
/// `lower` is always placed as a hidden sibling of the CSI target (it is only a
/// mount point for the immutable filesystem). The writable `upper`/`work` pair
/// must share one filesystem outside the merged mount (an overlayfs
/// requirement); where they live depends on the layout:
///
///   * Default (`scratch_root = None`): `upper`/`work` are hidden siblings of
///     the target too, on the per-volume kubelet directory's filesystem, and
///     are naturally removed with that directory on unpublish.
///   * Configured scratch base (`scratch_root = Some(_)`): `upper`/`work` live
///     under an operator-chosen base (`overlayScratchDir`), on that base's
///     filesystem — not on the target's — and are pruned explicitly via
///     `scratch_root` on teardown so nothing leaks.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct OverlayDirs {
    /// Read-only mount point of the immutable lower filesystem.
    pub lower: String,
    /// Writable upper layer (pod-local changes land here).
    pub upper: String,
    /// overlayfs work directory (must be empty and on the same fs as `upper`).
    pub work: String,
    /// Per-volume scratch root holding `upper`/`work` when an operator-chosen
    /// scratch base is used (`None` for the default hidden-sibling layout).
    /// Removed on teardown so nothing leaks on the configured filesystem.
    pub scratch_root: Option<String>,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct ScratchIdentity {
    dev: u64,
    uuid: Option<[u8; 16]>,
    ino: u64,
    created: Option<std::time::SystemTime>,
}

impl ScratchIdentity {
    fn from_dir(dir: &fs::File) -> std::io::Result<Self> {
        let meta = dir.metadata()?;
        // Linux FS_IOC_GETFSUUID returns struct fsuuid2 (length + 16 bytes).
        // On older kernels or unsupported filesystems, fail closed on reboot.
        let mut id = [0u8; 17];
        let request = libc::_IOR::<[u8; 17]>(0x15, 0);
        // SAFETY: dir is open and id is a writable fsuuid2-sized buffer.
        let rc = unsafe { libc::ioctl(dir.as_raw_fd(), request, id.as_mut_ptr()) };
        let uuid =
            (rc == 0 && id[0] == 16 && id[1..] != [0; 16]).then(|| id[1..].try_into().unwrap());
        Ok(Self {
            dev: meta.dev(),
            uuid,
            ino: meta.ino(),
            created: meta.created().ok(),
        })
    }

    fn matches_after_reboot(&self, current: &Self) -> bool {
        // st_dev can change across boots, particularly on dm and btrfs.
        self.uuid.is_some()
            && self.uuid == current.uuid
            && self.ino == current.ino
            && self.created.is_some()
            && self.created == current.created
    }
}

impl OverlayDirs {
    fn scratch_paths(&self) -> impl Iterator<Item = &Path> {
        [&self.upper, &self.work]
            .into_iter()
            .chain(&self.scratch_root)
            .map(Path::new)
    }

    pub(super) fn scratch_identity(&self) -> anyhow::Result<Vec<ScratchIdentity>> {
        self.scratch_paths()
            .map(|path| {
                let dir = fs::File::options()
                    .read(true)
                    .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
                    .open(path)?;
                Ok(ScratchIdentity::from_dir(&dir)?)
            })
            .collect()
    }

    /// Never recycle an unverified upper/work tree. Use a fresh sibling on
    /// the configured filesystem, leaving the old data for operator cleanup.
    pub(super) fn fresh_scratch(self) -> anyhow::Result<Self> {
        // Check the per-volume root first, without walking into a stale
        // directory or following a replacement symlink under the base.
        for path in self.scratch_root.iter().chain([&self.upper, &self.work]) {
            match fs::symlink_metadata(path) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
                Ok(_) => {
                    let base = Path::new(self.scratch_root.as_ref().unwrap_or(&self.upper))
                        .parent()
                        .context("overlay scratch parent missing")?;
                    let root = base.join(format!(".ublk-overlay-{:032x}", rand::random::<u128>()));
                    return Ok(Self {
                        lower: self.lower.clone(),
                        upper: root.join("upper").to_string_lossy().into_owned(),
                        work: root.join("work").to_string_lossy().into_owned(),
                        scratch_root: Some(root.to_string_lossy().into_owned()),
                    });
                }
            }
        }
        Ok(self)
    }

    /// Never unmount after a reboot. A path alone (including legacy records)
    /// is not proof of ownership. Leave the journal for operator cleanup if
    /// directories were reused or the filesystem cannot prove their identity.
    pub(super) fn cleanup_after_reboot(
        &self,
        saved: Option<&[ScratchIdentity]>,
    ) -> anyhow::Result<()> {
        let mounts = mounts()?;
        let mut owned = Vec::new();
        for (i, path) in self.scratch_paths().enumerate() {
            let dir = match fs::File::options()
                .read(true)
                .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
                .open(path)
            {
                Ok(dir) => dir,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            let identity = ScratchIdentity::from_dir(&dir)?;
            anyhow::ensure!(
                saved
                    .and_then(|ids| ids.get(i))
                    .is_some_and(|old| old.matches_after_reboot(&identity))
                    && fs::canonicalize(path)? == path,
                "cannot verify previous-boot overlay scratch {}",
                path.display()
            );
            let name = path.to_string_lossy();
            anyhow::ensure!(
                !name.contains([',', '\\'])
                    && !name.contains(char::is_whitespace)
                    && !mounts
                        .iter()
                        .any(|m| Path::new(&m.mountpoint).starts_with(path)
                            || (m.fstype == "overlay" && m.super_opts.contains(name.as_ref()))),
                "previous-boot overlay scratch may be mounted: {}",
                path.display()
            );
            owned.push((path, dir, identity));
        }
        for (path, dir, identity) in owned {
            // Traverse only pinned upper/work directories, never a possibly
            // replaced pathname or an operator's entire scratch root.
            if Some(path) != self.scratch_root.as_deref().map(Path::new) {
                for entry in fs::read_dir(format!("/proc/self/fd/{}", dir.as_raw_fd()))? {
                    let entry = entry?;
                    if entry.file_type()?.is_dir() {
                        fs::remove_dir_all(entry.path())?;
                    } else {
                        fs::remove_file(entry.path())?;
                    }
                }
            }
            // The pinned descriptor is still open in this boot, so dev/ino
            // suffice to verify that the directory has not been replaced.
            let current = fs::symlink_metadata(path)?;
            anyhow::ensure!(
                current.dev() == identity.dev && current.ino() == identity.ino,
                "overlay scratch changed during cleanup"
            );
            fs::remove_dir(path)?;
        }
        Ok(())
    }
}

/// Sanitize a string to a filesystem-safe component (alphanumerics plus `-` and
/// `_`), so an operator-supplied scratch base plus the volume id can't traverse
/// paths (e.g. `..`) outside the configured scratch directory.
fn sanitize_component(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    out
}

/// Derive the per-volume overlay scratch directories from the CSI `target` path.
///
/// `lower` is always a hidden sibling of `target` (it is only a mount point for
/// the immutable filesystem). The writable `upper`/`work` pair must live on a
/// single filesystem:
///
///   * With `scratch_base = None` (default) they are hidden siblings of `target`
///     too — i.e. on the per-volume kubelet directory's filesystem — and are
///     cleaned up together with the volume. Behaviour is unchanged.
///   * With `scratch_base = Some(dir)` they are placed under
///     `<dir>/<sanitized volume id>/{upper,work}`, letting operators steer the
///     ephemeral write scratch onto a chosen filesystem (e.g. an SSD or tmpfs
///     mount). The per-volume subdirectory keeps concurrent volumes isolated and
///     is removed on teardown.
pub fn overlay_dirs(target: &str, scratch_base: Option<&str>, volume_id: &str) -> OverlayDirs {
    let parent = Path::new(target).parent().unwrap_or_else(|| Path::new("/"));
    let sibling = |name: &str| parent.join(name).to_string_lossy().into_owned();
    let lower = sibling(".ublk-overlay-lower");
    match scratch_base {
        Some(base) => {
            let root = Path::new(base).join(sanitize_component(volume_id));
            let upper = root.join("upper").to_string_lossy().into_owned();
            let work = root.join("work").to_string_lossy().into_owned();
            OverlayDirs {
                lower,
                upper,
                work,
                scratch_root: Some(root.to_string_lossy().into_owned()),
            }
        }
        None => OverlayDirs {
            lower,
            upper: sibling(".ublk-overlay-upper"),
            work: sibling(".ublk-overlay-work"),
            scratch_root: None,
        },
    }
}

/// Mount `dev` read-only as the overlay lower, then stack a writable overlayfs
/// with a node-local upper/work at `target`.
///
/// `dev` carries the immutable (snapshot) filesystem; it is mounted read-only at
/// `dirs.lower` (reusing the read-only mount path, including the ext `noload`
/// fixup), then an `overlay` filesystem is mounted at `target` presenting a
/// writable merged view whose writes land in `dirs.upper`.
pub fn mount_overlay(
    dev: &str,
    target: &str,
    fs_type: &str,
    mount_flags: &[String],
    dirs: &OverlayDirs,
) -> anyhow::Result<()> {
    // Start from clean scratch dirs: a stale, non-empty work dir makes the
    // overlay mount fail, and a leftover upper would resurrect prior writes.
    let _ = std::fs::remove_dir_all(&dirs.upper);
    let _ = std::fs::remove_dir_all(&dirs.work);
    for d in [&dirs.lower, &dirs.upper, &dirs.work] {
        std::fs::create_dir_all(d).with_context(|| format!("create overlay dir {d}"))?;
    }

    // Mount the immutable lower read-only (ro + ext `noload` are added by
    // `mount` when `readonly` is set).
    mount(dev, &dirs.lower, fs_type, mount_flags, true)?;

    std::fs::create_dir_all(target).with_context(|| format!("create overlay target {target}"))?;
    let opts = format!(
        "lowerdir={},upperdir={},workdir={}",
        dirs.lower, dirs.upper, dirs.work
    );
    info!(target, lower = %dirs.lower, "mounting ephemeral overlay");
    if let Err(e) = run("mount", &["-t", "overlay", "overlay", "-o", &opts, target]) {
        // Roll back the lower mount so a failed overlay doesn't leak it.
        let _ = umount(&dirs.lower);
        return Err(e);
    }
    Ok(())
}

/// Tear down an ephemeral overlay: unmount the merged view and the lower, then
/// remove the node-local scratch (discarding all pod-local writes). Idempotent.
pub fn umount_overlay(target: &str, dirs: &OverlayDirs) -> anyhow::Result<()> {
    umount(target)?;
    umount(&dirs.lower)?;
    // Best-effort scratch removal; the writes are already gone once unmounted.
    for d in [&dirs.upper, &dirs.work, &dirs.lower] {
        if let Err(e) = std::fs::remove_dir_all(d) {
            if e.kind() != std::io::ErrorKind::NotFound {
                warn!(dir = %d, error = %e, "overlay scratch removal failed");
            }
        }
    }
    // For an operator-configured scratch base, also prune the per-volume root
    // (which holds `upper`/`work`) so nothing leaks on the chosen filesystem.
    if let Some(root) = &dirs.scratch_root {
        if let Err(e) = std::fs::remove_dir_all(root) {
            if e.kind() != std::io::ErrorKind::NotFound {
                warn!(dir = %root, error = %e, "overlay scratch root removal failed");
            }
        }
    }
    Ok(())
}

/// Unmount `target` (idempotent: a "not mounted" result is treated as success).
pub fn umount(target: &str) -> anyhow::Result<()> {
    if !Path::new(target).try_exists()? {
        return Ok(());
    }
    let output = Command::new("umount")
        .arg(target)
        .output()
        .with_context(|| format!("spawn umount {target}"))?;
    if output.status.success() {
        return Ok(());
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    if stderr.contains("not mounted") || stderr.contains("not currently mounted") {
        warn!(target, "umount: target was not mounted");
        return Ok(());
    }
    bail!("umount {target} failed: {}", stderr.trim());
}

/// Run a command to completion, returning an error (with captured stderr) on
/// non-zero exit.
fn run(cmd: &str, args: &[&str]) -> anyhow::Result<()> {
    let output = Command::new(cmd)
        .args(args)
        .output()
        .with_context(|| format!("spawn `{cmd}`"))?;
    if !output.status.success() {
        bail!(
            "`{cmd} {}` failed ({}): {}",
            args.join(" "),
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(())
}

/// Legacy metadata sidecar for mounts published before the node journal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeMeta {
    pub volume_id: String,
    /// Device mounted by CSI (the mapper path for an encrypted volume).
    pub device: String,
    /// PID of the `ublk-azblob run` child serving the device.
    pub pid: u32,
    /// Whether the device is served over NBD (`/dev/nbdN`) vs ublk.
    pub nbd: bool,
    /// Overlay scratch dirs when the volume is published through an ephemeral
    /// overlay; `None` for a plain (directly mounted) volume.
    pub overlay: Option<OverlayDirs>,
}

/// File name of the per-volume metadata sidecar, written as a hidden sibling of
/// the CSI target (same directory as `.ublk-overlay-lower`), so it lives on the
/// per-volume kubelet directory and is naturally discarded with the volume.
const VOLUME_META_NAME: &str = ".ublk-volume-meta";

/// Path of the metadata sidecar for `target`.
pub fn meta_path(target: &str) -> std::path::PathBuf {
    Path::new(target)
        .parent()
        .unwrap_or_else(|| Path::new("/"))
        .join(VOLUME_META_NAME)
}

impl VolumeMeta {
    /// Serialize to a simple tab-separated `key\tvalue` line format (no external
    /// serialization dependency; paths never contain tabs or newlines).
    #[cfg(test)]
    pub fn serialize(&self) -> String {
        let mut s = String::new();
        s.push_str(&format!("volume_id\t{}\n", self.volume_id));
        s.push_str(&format!("device\t{}\n", self.device));
        s.push_str(&format!("pid\t{}\n", self.pid));
        s.push_str(&format!("nbd\t{}\n", self.nbd));
        if let Some(o) = &self.overlay {
            s.push_str("overlay\ttrue\n");
            s.push_str(&format!("lower\t{}\n", o.lower));
            s.push_str(&format!("upper\t{}\n", o.upper));
            s.push_str(&format!("work\t{}\n", o.work));
            if let Some(root) = &o.scratch_root {
                s.push_str(&format!("scratch_root\t{root}\n"));
            }
        } else {
            s.push_str("overlay\tfalse\n");
        }
        s
    }

    /// Parse the tab-separated format produced by [`serialize`](Self::serialize).
    /// Returns `None` if a required field is missing or malformed.
    pub fn parse(text: &str) -> Option<Self> {
        let mut map = std::collections::HashMap::new();
        for line in text.lines() {
            if let Some((k, v)) = line.split_once('\t') {
                map.insert(k.trim(), v.to_string());
            }
        }
        let volume_id = map.get("volume_id")?.clone();
        let device = map.get("device")?.clone();
        let pid = map.get("pid")?.parse().ok()?;
        let nbd = map.get("nbd").map(|v| v == "true").unwrap_or(false);
        let overlay = if map.get("overlay").map(|v| v == "true").unwrap_or(false) {
            Some(OverlayDirs {
                lower: map.get("lower")?.clone(),
                upper: map.get("upper")?.clone(),
                work: map.get("work")?.clone(),
                scratch_root: map.get("scratch_root").cloned(),
            })
        } else {
            None
        };
        Some(VolumeMeta {
            volume_id,
            device,
            pid,
            nbd,
            overlay,
        })
    }
}

/// Write the metadata sidecar for `target` atomically (temp file + rename) so a
/// crash mid-write never leaves a torn record.
#[cfg(test)]
pub fn write_volume_meta(target: &str, meta: &VolumeMeta) -> anyhow::Result<()> {
    let path = meta_path(target);
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, meta.serialize())
        .with_context(|| format!("write volume meta {}", tmp.display()))?;
    std::fs::rename(&tmp, &path)
        .with_context(|| format!("rename volume meta into place {}", path.display()))?;
    Ok(())
}

/// Read and parse the metadata sidecar for `target`, if present and valid.
pub fn read_volume_meta(target: &str) -> Option<VolumeMeta> {
    let text = std::fs::read_to_string(meta_path(target)).ok()?;
    VolumeMeta::parse(&text)
}

/// Remove the metadata sidecar for `target` (idempotent).
pub fn remove_volume_meta(target: &str) {
    let path = meta_path(target);
    if let Err(e) = std::fs::remove_file(&path) {
        if e.kind() != std::io::ErrorKind::NotFound {
            warn!(path = %path.display(), error = %e, "failed to remove volume meta");
        }
    }
}

/// One parsed line of `/proc/self/mountinfo`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountEntry {
    pub mountpoint: String,
    pub fstype: String,
    pub source: String,
    pub super_opts: String,
}

/// Parse `/proc/self/mountinfo` content into entries. The mountinfo format has a
/// variable number of optional tag fields terminated by a single `-`, followed
/// by `<fstype> <source> <super_opts>`.
pub fn parse_mountinfo(content: &str) -> Vec<MountEntry> {
    let mut out = Vec::new();
    for line in content.lines() {
        let toks: Vec<&str> = line.split_whitespace().collect();
        // Need at least: id parent maj:min root mountpoint opts ... - fstype src opts
        let Some(sep) = toks.iter().position(|&t| t == "-") else {
            continue;
        };
        if toks.len() < 5 || sep + 3 >= toks.len() {
            continue;
        }
        out.push(MountEntry {
            // mountinfo octal-escapes spaces etc.; our paths don't contain them.
            mountpoint: toks[4].to_string(),
            fstype: toks[sep + 1].to_string(),
            source: toks[sep + 2].to_string(),
            super_opts: toks[sep + 3].to_string(),
        });
    }
    out
}

/// From parsed mount entries, return the CSI *target* mountpoints this driver
/// owns: overlay merged mounts whose `lowerdir` is one of our `.ublk-overlay-lower`
/// mounts, plus plain volumes where a `/dev/nbdN`/`/dev/ublkbN` device is mounted
/// directly at the target. The `.ublk-overlay-lower` mounts themselves are
/// excluded (they are the lower, not a target).
pub fn our_target_mounts(entries: &[MountEntry]) -> Vec<String> {
    let mut targets = Vec::new();
    for e in entries {
        if e.mountpoint.ends_with("/.ublk-overlay-lower") {
            continue; // the lower, reached via its overlay target instead
        }
        let is_overlay_ours =
            e.fstype == "overlay" && e.super_opts.contains("/.ublk-overlay-lower");
        let is_device_ours = e.source.starts_with("/dev/nbd")
            || e.source.starts_with("/dev/ublkb")
            || e.source.starts_with(super::encryption::MAPPER_PREFIX)
            || (e.source.starts_with("/dev/dm-") && meta_path(&e.mountpoint).is_file());
        if is_overlay_ours || is_device_ours {
            targets.push(e.mountpoint.clone());
        }
    }
    targets
}

/// A read error is not evidence that a volume is unmounted.
pub fn mounts() -> anyhow::Result<Vec<MountEntry>> {
    Ok(parse_mountinfo(&std::fs::read_to_string(
        "/proc/self/mountinfo",
    )?))
}

/// Linux /proc/PID/stat field 22. The command in parentheses can contain ')'.
pub fn start_time(pid: u32) -> std::io::Result<u64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
    stat.rsplit_once(')')
        .and_then(|(_, rest)| rest.split_whitespace().nth(19))
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| std::io::Error::other("missing process start time"))
}

fn pidfd_open(pid: u32) -> std::io::Result<OwnedFd> {
    // SAFETY: pidfd_open returns a fresh descriptor on success.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: this is the sole owner of the valid descriptor returned above.
    Ok(unsafe { OwnedFd::from_raw_fd(fd as i32) })
}

fn pidfd_signal(fd: &OwnedFd, signal: i32) -> std::io::Result<()> {
    // SAFETY: fd is pinned above and no siginfo is supplied.
    if unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            fd.as_raw_fd(),
            signal,
            std::ptr::null::<libc::siginfo_t>(),
            0,
        )
    } < 0
    {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// Probe both syscalls before recovery or serving the first publish. Signal
/// zero checks permissions without delivering a signal.
pub fn check_pidfd_support() -> anyhow::Result<()> {
    let fd = pidfd_open(std::process::id())
        .context("CSI node requires pidfd_open (Linux 5.3+ or backport)")?;
    pidfd_signal(&fd, 0).context("CSI node requires pidfd_send_signal")
}

/// Pin the process before checking its identity. An unverified legacy PID
/// may only be observed for exit, never signalled.
fn process_fd(pid: u32, started: Option<u64>) -> anyhow::Result<Option<OwnedFd>> {
    let fd = match pidfd_open(pid) {
        Ok(fd) => fd,
        Err(e) if e.raw_os_error() == Some(libc::ESRCH) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    if let Some(started) = started {
        match start_time(pid) {
            Ok(current) if current != started => return Ok(None),
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && exited(&fd, Duration::ZERO)? => {
                return Ok(None)
            }
            Err(e) => return Err(e.into()),
        }
    }
    Ok(Some(fd))
}

pub fn process_alive(pid: u32, started: Option<u64>) -> anyhow::Result<bool> {
    let Some(fd) = process_fd(pid, started)? else {
        return Ok(false);
    };
    Ok(!exited(&fd, Duration::ZERO)?)
}

/// The caller has already checked that this is the same boot.
pub fn stop_recovered(pid: u32, started: u64, timeout: Duration) -> anyhow::Result<()> {
    if let Some(fd) = process_fd(pid, Some(started))? {
        signal_and_wait(fd, pid, timeout)?;
    }
    Ok(())
}

/// A live child cannot have its PID reused until we reap it. Reap only
/// after the pidfd reports exit, and retain the handle on timeout.
pub fn stop_child(child: &mut Child, timeout: Duration) -> anyhow::Result<ExitStatus> {
    drop(child.stdin.take());
    if let Some(status) = child.try_wait()? {
        return Ok(status);
    }
    signal_and_wait(pidfd_open(child.id())?, child.id(), timeout)?;
    child.try_wait()?.context("child has not exited")
}

fn signal_and_wait(fd: OwnedFd, pid: u32, timeout: Duration) -> anyhow::Result<()> {
    if let Err(err) = pidfd_signal(&fd, libc::SIGINT) {
        if err.raw_os_error() != Some(libc::ESRCH) {
            return Err(err.into());
        }
    }
    anyhow::ensure!(
        exited(&fd, timeout)?,
        "timed out stopping device child {pid}"
    );
    Ok(())
}

fn exited(fd: &OwnedFd, timeout: Duration) -> anyhow::Result<bool> {
    let mut poll = libc::pollfd {
        fd: fd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    let timeout_ms = timeout.as_millis().try_into()?;
    // SAFETY: one valid pollfd, kept alive for the duration of the call.
    let rc = unsafe { libc::poll(&mut poll, 1, timeout_ms) };
    if rc < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    anyhow::ensure!(
        rc == 0 || poll.revents & libc::POLLIN != 0,
        "unexpected pidfd event"
    );
    Ok(rc != 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Filesystems whose built-in profile must be able to format a fresh blob.
    const FORMATTABLE: &[&str] = &["ext2", "ext3", "ext4", "xfs", "btrfs"];
    /// Mount-only image / pool filesystems: never freshly formatted on a live
    /// device (squashfs/zfs are read-only images; ntfs has no reliable
    /// read-write mkfs we ship), so their profile must reject `mkfs`.
    const MOUNT_ONLY: &[&str] = &["squashfs", "zfs", "ntfs"];

    #[test]
    fn fsck_mode_parses_off_values() {
        for v in ["", "  ", "false", "OFF", "No", "none", "0"] {
            assert_eq!(FsckMode::parse(v).unwrap(), FsckMode::Off, "value: {v:?}");
        }
    }

    #[test]
    fn fsck_mode_parses_preen_values() {
        for v in ["true", "TRUE", "auto", "preen", "yes", "on", "1"] {
            assert_eq!(FsckMode::parse(v).unwrap(), FsckMode::Preen, "value: {v:?}");
        }
    }

    #[test]
    fn fsck_mode_parses_force_values() {
        for v in ["force", "Full"] {
            assert_eq!(FsckMode::parse(v).unwrap(), FsckMode::Force, "value: {v:?}");
        }
    }

    #[test]
    fn fsck_mode_rejects_unknown_values() {
        assert!(FsckMode::parse("maybe").is_err());
    }

    #[test]
    fn overlay_dirs_are_hidden_siblings_of_target() {
        let dirs = overlay_dirs(
            "/var/lib/kubelet/pods/abc/volumes/x/pvc-1/mount",
            None,
            "pvc-1",
        );
        let parent = "/var/lib/kubelet/pods/abc/volumes/x/pvc-1";
        assert_eq!(dirs.lower, format!("{parent}/.ublk-overlay-lower"));
        assert_eq!(dirs.upper, format!("{parent}/.ublk-overlay-upper"));
        assert_eq!(dirs.work, format!("{parent}/.ublk-overlay-work"));
        assert!(dirs.scratch_root.is_none());
        // upper and work must share the target's parent filesystem and must not
        // sit inside the merged target (an overlayfs requirement).
        for d in [&dirs.upper, &dirs.work, &dirs.lower] {
            assert!(!d.starts_with("/var/lib/kubelet/pods/abc/volumes/x/pvc-1/mount/"));
            assert!(d.starts_with(parent));
        }
    }

    #[test]
    fn scratch_reboot_verification_requires_uuid_inode_and_birth_not_device_number() {
        let old = ScratchIdentity {
            dev: 42,
            uuid: Some([1; 16]),
            ino: 12,
            created: Some(std::time::UNIX_EPOCH),
        };
        let mut new = ScratchIdentity { dev: 99, ..old };
        assert!(old.matches_after_reboot(&new));
        new.ino += 1;
        assert!(!old.matches_after_reboot(&new));
        new.ino = old.ino;
        new.uuid = Some([2; 16]);
        assert!(!old.matches_after_reboot(&new));
        new.uuid = old.uuid;
        new.created = None;
        assert!(!old.matches_after_reboot(&new));
        let legacy: ScratchIdentity = serde_json::from_str(
            r#"{"dev":42,"ino":12,"created":{"secs_since_epoch":0,"nanos_since_epoch":0}}"#,
        )
        .unwrap();
        assert!(!legacy.matches_after_reboot(&old));
    }

    #[test]
    fn fresh_default_overlay_preserves_existing_work() -> anyhow::Result<()> {
        let base = tempfile::tempdir()?;
        let target = base.path().join("mount");
        let dirs = overlay_dirs(target.to_str().unwrap(), None, "vol");
        assert_eq!(dirs.clone().fresh_scratch()?, dirs);
        fs::create_dir(&dirs.work)?;
        let fresh = dirs.clone().fresh_scratch()?;
        assert_ne!(fresh.work, dirs.work);
        assert_ne!(fresh.upper, dirs.upper);
        assert_eq!(fresh.lower, dirs.lower);
        assert!(Path::new(&dirs.work).is_dir());

        let configured = overlay_dirs(target.to_str().unwrap(), base.path().to_str(), "vol");
        let stale = configured.scratch_root.as_ref().unwrap();
        fs::write(stale, b"other owner")?;
        let fresh = configured.clone().fresh_scratch()?;
        assert_ne!(fresh.scratch_root, configured.scratch_root);
        assert_eq!(fs::read(stale)?, b"other owner");
        Ok(())
    }

    #[test]
    fn reboot_cleanup_verifies_scratch_and_never_recurses_into_root() -> anyhow::Result<()> {
        let base = tempfile::tempdir()?;
        let dirs = overlay_dirs("/pod/mount", base.path().to_str(), "vol");
        fs::create_dir_all(&dirs.upper)?;
        fs::create_dir_all(&dirs.work)?;
        let saved = dirs.scratch_identity()?;
        let other = Path::new(dirs.scratch_root.as_ref().unwrap()).join("other");
        fs::write(&other, "not scratch")?;
        let old = base.path().join("old");
        fs::rename(&dirs.upper, &old)?;
        fs::create_dir(&dirs.upper)?;
        let replacement = Path::new(&dirs.upper).join("keep");
        fs::write(&replacement, "other volume")?;
        assert!(dirs.cleanup_after_reboot(Some(&saved)).is_err());
        assert!(replacement.is_file());
        fs::remove_dir_all(&dirs.upper)?;
        fs::rename(&old, &dirs.upper)?;
        fs::write(Path::new(&dirs.upper).join("data"), "stale")?;
        assert!(dirs.cleanup_after_reboot(Some(&saved)).is_err());
        assert!(other.is_file());
        fs::remove_file(other)?;
        if saved
            .iter()
            .all(|id| id.created.is_some() && id.uuid.is_some())
        {
            dirs.cleanup_after_reboot(Some(&saved))?;
            assert!(!Path::new(dirs.scratch_root.as_ref().unwrap()).exists());
        } else {
            assert!(dirs.cleanup_after_reboot(Some(&saved)).is_err());
        }
        Ok(())
    }

    #[test]
    fn overlay_dirs_use_configured_scratch_base() {
        let dirs = overlay_dirs(
            "/var/lib/kubelet/pods/abc/volumes/x/pvc-1/mount",
            Some("/mnt/ssd/overlay"),
            "pvc-1",
        );
        let root = "/mnt/ssd/overlay/pvc-1";
        // lower stays a hidden sibling of the target (it is only a mount point).
        assert_eq!(
            dirs.lower,
            "/var/lib/kubelet/pods/abc/volumes/x/pvc-1/.ublk-overlay-lower"
        );
        // upper and work move onto the configured base, under a per-volume root
        // so they share one filesystem and can't collide across volumes.
        assert_eq!(dirs.upper, format!("{root}/upper"));
        assert_eq!(dirs.work, format!("{root}/work"));
        assert_eq!(dirs.scratch_root.as_deref(), Some(root));
    }

    #[test]
    fn overlay_dirs_sanitize_volume_id_for_scratch_base() {
        // A volume id with path separators must not escape the scratch base.
        let dirs = overlay_dirs("/tgt/mount", Some("/mnt/ssd"), "../../etc/evil");
        assert_eq!(
            dirs.scratch_root.as_deref(),
            Some("/mnt/ssd/______etc_evil")
        );
        assert!(dirs.upper.starts_with("/mnt/ssd/______etc_evil/"));
    }

    #[test]
    fn fs_profile_formattable_types_have_mkfs_options() {
        for fs in FORMATTABLE {
            assert!(
                fs_profile(fs).mkfs_options.is_some(),
                "formattable filesystem {fs:?} must have built-in mkfs options"
            );
        }
    }

    #[test]
    fn fs_profile_mount_only_and_unknown_types_have_no_mkfs_options() {
        for fs in MOUNT_ONLY.iter().chain(["not-a-fs", ""].iter()) {
            assert!(
                fs_profile(fs).mkfs_options.is_none(),
                "mount-only / unknown filesystem {fs:?} must not advertise mkfs options"
            );
        }
    }

    /// `mkfs` returns a "format not supported" error (instead of shelling out to
    /// a missing `mkfs.<fs>`) for every filesystem that cannot be created on a
    /// live device.
    #[test]
    fn mkfs_rejects_unformattable_filesystems() {
        for fs in MOUNT_ONLY.iter().chain(["not-a-fs"].iter()) {
            let err = mkfs("/dev/null", fs).expect_err(&format!(
                "mkfs({fs:?}) must fail for an unformattable filesystem"
            ));
            let msg = err.to_string();
            assert!(
                msg.contains("does not support mkfs"),
                "unexpected error for {fs:?}: {msg}"
            );
        }
    }

    fn is_root() -> bool {
        // SAFETY: `geteuid` has no preconditions and never fails.
        unsafe { libc::geteuid() == 0 }
    }

    fn have_tool(bin: &str) -> bool {
        Command::new(bin)
            .arg("-V")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    }

    /// End-to-end check that every formattable profile actually formats and
    /// mounts: back a loop device with a sparse image, run the real
    /// [`mkfs`]/[`mount`]/[`umount`] (which source their flags from the built-in
    /// profile), and round-trip a file through the mounted filesystem.
    ///
    /// Needs root + loop devices + the per-filesystem `mkfs.<fs>` tool; it skips
    /// (rather than fails) when the environment cannot provide them. CI's
    /// `cargo test` job runs as a non-root user, so this skips there; it
    /// exercises the full format+mount path only when invoked as root locally.
    /// In CI the equivalent coverage comes from the `mount_e2e`
    /// `mount_formattable_fs_profiles` integration test, which formats+mounts the
    /// xfs/btrfs profiles on real ublk devices on the privileged e2e runner.
    #[test]
    fn formattable_profiles_format_and_mount() {
        if !is_root() || !have_tool("losetup") {
            eprintln!("skipping formattable_profiles_format_and_mount: needs root + losetup");
            return;
        }

        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let tmp =
            std::env::temp_dir().join(format!("ublk-mkfs-e2e-{}-{unique}", std::process::id()));
        std::fs::create_dir_all(&tmp).expect("create temp dir");

        for fs in FORMATTABLE {
            // ext2/ext3/ext4 all share `mkfs.ext*`; xfs needs ~300 MiB minimum,
            // so size every image generously at 512 MiB (sparse, so cheap).
            if !have_tool(&format!("mkfs.{fs}")) {
                eprintln!("skipping {fs}: mkfs.{fs} not installed");
                continue;
            }

            let img = tmp.join(format!("{fs}.img"));
            {
                let f = std::fs::File::create(&img).expect("create image file");
                f.set_len(512 * 1024 * 1024).expect("size image file");
            }
            let img_str = img.to_str().unwrap();

            // Attach a loop device for the image.
            let out = Command::new("losetup")
                .args(["--find", "--show", img_str])
                .output()
                .expect("spawn losetup");
            if !out.status.success() {
                // No usable loop device (e.g. a root container without loop
                // support): skip rather than fail, matching the documented intent.
                eprintln!(
                    "skipping {fs}: losetup --find failed (no usable loop device): {}",
                    String::from_utf8_lossy(&out.stderr)
                );
                let _ = std::fs::remove_file(&img);
                continue;
            }
            let dev = String::from_utf8(out.stdout).unwrap().trim().to_string();

            let mount_point = tmp.join(format!("{fs}.mnt"));
            let mount_point_str = mount_point.to_str().unwrap();

            // Format and mount via the real profile-driven helpers.
            mkfs(&dev, fs).unwrap_or_else(|e| panic!("mkfs.{fs} failed: {e}"));
            let mount_opts: Vec<String> = fs_profile(fs)
                .mount_options
                .iter()
                .map(|s| s.to_string())
                .collect();
            mount(&dev, mount_point_str, fs, &mount_opts, false)
                .unwrap_or_else(|e| panic!("mount {fs} failed: {e}"));

            // Round-trip a file through the mounted filesystem.
            let payload = b"precooked-fs-roundtrip";
            let file = mount_point.join("probe");
            std::fs::write(&file, payload).expect("write probe file");
            let read = std::fs::read(&file).expect("read probe file");
            assert_eq!(read, payload, "{fs} round-trip mismatch");

            umount(mount_point_str).unwrap_or_else(|e| panic!("umount {fs} failed: {e}"));
            let _ = Command::new("losetup").args(["-d", &dev]).status();
            let _ = std::fs::remove_file(&img);
        }

        let _ = std::fs::remove_dir_all(&tmp);
    }

    // ── recovery / metadata helpers ────────────────────────────────────────

    fn sample_meta(overlay: bool) -> VolumeMeta {
        VolumeMeta {
            volume_id: "vol-123#container#blob".to_string(),
            device: "/dev/nbd9".to_string(),
            pid: 4242,
            nbd: true,
            overlay: overlay.then(|| OverlayDirs {
                lower: "/kubelet/pods/u/volumes/x/.ublk-overlay-lower".to_string(),
                upper: "/kubelet/pods/u/volumes/x/.ublk-overlay-upper".to_string(),
                work: "/kubelet/pods/u/volumes/x/.ublk-overlay-work".to_string(),
                scratch_root: None,
            }),
        }
    }

    #[test]
    fn volume_meta_roundtrips_overlay_and_plain() {
        for overlay in [false, true] {
            let m = sample_meta(overlay);
            let parsed = VolumeMeta::parse(&m.serialize()).expect("parse serialized meta");
            assert_eq!(parsed, m, "roundtrip mismatch (overlay={overlay})");
        }
    }

    #[test]
    fn volume_meta_roundtrips_with_scratch_root() {
        let mut m = sample_meta(true);
        if let Some(o) = &mut m.overlay {
            o.scratch_root = Some("/mnt/ssd/scratch/vol-123".to_string());
        }
        assert_eq!(VolumeMeta::parse(&m.serialize()).unwrap(), m);
    }

    #[test]
    fn volume_meta_parse_rejects_incomplete_or_garbage() {
        assert!(VolumeMeta::parse("volume_id\tv\ndevice\t/dev/nbd0\n").is_none()); // no pid
        assert!(VolumeMeta::parse("device\t/dev/nbd0\npid\t1\n").is_none()); // no volume_id
        assert!(VolumeMeta::parse("volume_id\tv\ndevice\t/dev/nbd0\npid\tNaN\n").is_none());
        // overlay=true but missing lower/upper/work
        assert!(VolumeMeta::parse("volume_id\tv\ndevice\td\npid\t1\noverlay\ttrue\n").is_none());
    }

    #[test]
    fn meta_path_is_hidden_sibling_of_target() {
        let p = meta_path("/kubelet/pods/u/volumes/kubernetes.io~csi/pvc-x/mount");
        assert_eq!(
            p.to_string_lossy(),
            "/kubelet/pods/u/volumes/kubernetes.io~csi/pvc-x/.ublk-volume-meta"
        );
    }

    #[test]
    fn write_read_remove_volume_meta_on_disk() {
        let tmp = std::env::temp_dir().join(format!("ublk-meta-{}", std::process::id()));
        std::fs::create_dir_all(&tmp).unwrap();
        let target = tmp.join("mount");
        let target = target.to_string_lossy().into_owned();

        assert!(read_volume_meta(&target).is_none(), "absent → None");
        let m = sample_meta(true);
        write_volume_meta(&target, &m).expect("write meta");
        assert_eq!(read_volume_meta(&target).unwrap(), m);
        remove_volume_meta(&target);
        assert!(read_volume_meta(&target).is_none(), "removed → None");
        remove_volume_meta(&target); // idempotent
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn parse_mountinfo_extracts_mountpoint_fstype_source_opts() {
        let content = "\
790 42 43:9 / /kubelet/pods/u/volumes/x/.ublk-overlay-lower ro,relatime - ext4 /dev/nbd9 ro
791 42 0:55 / /kubelet/pods/u/volumes/x/mount rw,relatime shared:1 - overlay overlay rw,lowerdir=/kubelet/pods/u/volumes/x/.ublk-overlay-lower,upperdir=/a,workdir=/b
1 0 8:1 / / rw - ext4 /dev/sda1 rw";
        let e = parse_mountinfo(content);
        assert_eq!(e.len(), 3);
        assert_eq!(
            e[0].mountpoint,
            "/kubelet/pods/u/volumes/x/.ublk-overlay-lower"
        );
        assert_eq!(e[0].fstype, "ext4");
        assert_eq!(e[0].source, "/dev/nbd9");
        // Optional field (shared:1) before the '-' must not shift parsing.
        assert_eq!(e[1].fstype, "overlay");
        assert!(e[1]
            .super_opts
            .contains("lowerdir=/kubelet/pods/u/volumes/x/.ublk-overlay-lower"));
    }

    #[test]
    fn our_target_mounts_selects_overlay_and_device_but_not_lower() {
        let content = "\
790 42 43:9 / /kubelet/pods/u/volumes/x/.ublk-overlay-lower ro - ext4 /dev/nbd9 ro
791 42 0:55 / /kubelet/pods/u/volumes/x/mount rw - overlay overlay rw,lowerdir=/kubelet/pods/u/volumes/x/.ublk-overlay-lower,upperdir=/a,workdir=/b
792 42 43:5 / /kubelet/pods/v/volumes/y/mount rw - ext4 /dev/ublkb3 rw
793 42 43:1 / /kubelet/pods/w/volumes/z/mount rw - ext4 /dev/nbd4 rw
1 0 8:1 / / rw - ext4 /dev/sda1 rw
2 0 0:99 / /var/log rw - overlay overlay rw,lowerdir=/some/other/dir";
        let mut targets = our_target_mounts(&parse_mountinfo(content));
        targets.sort();
        assert_eq!(
            targets,
            vec![
                "/kubelet/pods/u/volumes/x/mount".to_string(), // overlay w/ our lower
                "/kubelet/pods/v/volumes/y/mount".to_string(), // /dev/ublkb3
                "/kubelet/pods/w/volumes/z/mount".to_string(), // /dev/nbd4
            ],
            "must pick our overlay + device targets, exclude the lower, /, and unrelated overlays"
        );
    }

    #[test]
    fn child_startup_rejects_parent_eof_and_invalid_token() {
        assert!(wait_for_journal(std::io::empty()).is_err());
        assert!(wait_for_journal(&[0][..]).is_err());
        assert!(wait_for_journal(&[1, 0, 4, b'a'][..]).is_err());
    }

    #[test]
    fn recovered_child_signal_requires_matching_start_time() {
        check_pidfd_support().unwrap();
        let mut child = Command::new("sleep").arg("60").spawn().unwrap();
        let pid = child.id();
        let started = start_time(pid).unwrap();
        let timeout = Duration::from_secs(5);
        stop_recovered(pid, started + 1, timeout).unwrap();
        assert!(child.try_wait().unwrap().is_none());
        stop_recovered(pid, started, timeout).unwrap();
        child.wait().unwrap();
        stop_recovered(pid, started, timeout).unwrap();
    }
}
