//! LUKS sits above the raw device. BitLocker stays on the trusted gateway.
use crate::keys;
use anyhow::{bail, ensure, Context, Result};
use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    Engine,
};
use ring::digest::{digest, SHA256};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs::File,
    io::{Read, Write},
    os::unix::fs::FileExt,
    path::Path,
    process::{Command, Stdio},
};

const HEADER: u64 = 16 * 1024 * 1024;
const TOKEN: &str = "ublk-azblob";
pub const MAPPER_PREFIX: &str = "/dev/mapper/ublk-azblob-";

// Before the first mkfs there is no filesystem at the data offset. Keep the
// wrapped key there until the LUKS token is durable. Unlike a node-local
// sidecar this follows the blob on failover, and luksFormat only wipes the
// header. Never look for a recovery record on a completed volume.
const PREPARE: &[u8] = b"ublk-azblob:luks-prepare:v1\n";
const RECORD_SIZE: usize = 4096;

#[derive(Serialize, Deserialize)]
struct Preparation {
    uuid: String,
    wrapped: String,
}

impl Preparation {
    fn persist(&self, device: &str) -> Result<()> {
        let mut record = PREPARE.to_vec();
        record.extend(serde_json::to_vec(self)?);
        ensure!(
            record.len() < RECORD_SIZE,
            "LUKS preparation record too large"
        );
        record.resize(RECORD_SIZE, 0);
        let f = File::options().write(true).open(device)?;
        f.write_all_at(&record, HEADER)?;
        f.sync_all()?;
        Ok(())
    }

    fn load(device: &str) -> Result<Option<Self>> {
        let mut record = [0; RECORD_SIZE];
        File::open(device)?.read_exact_at(&mut record, HEADER)?;
        let Some(body) = record.strip_prefix(PREPARE) else {
            return Ok(None);
        };
        let end = body
            .iter()
            .position(|&b| b == 0)
            .context("truncated LUKS preparation")?;
        ensure!(
            body[end..].iter().all(|&b| b == 0),
            "invalid LUKS preparation padding"
        );
        let prep: Self = serde_json::from_slice(&body[..end])?;
        ensure!(
            !prep.wrapped.is_empty() && azure_core::Uuid::parse_str(&prep.uuid).is_ok(),
            "invalid LUKS preparation record"
        );
        Ok(Some(prep))
    }
}

pub fn instance(volume: &str, snapshot: &str) -> String {
    let id = format!("{volume}\0{snapshot}");
    format!(
        "ublk-azblob-{}",
        URL_SAFE_NO_PAD.encode(digest(&SHA256, id.as_bytes()))
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    None,
    Luks2,
    BitLocker,
}

pub fn mode(ctx: &HashMap<String, String>) -> Result<Mode> {
    match ctx.get("encryption").map(String::as_str) {
        None | Some("none") => Ok(Mode::None),
        Some("luks2") => Ok(Mode::Luks2),
        Some("bitlocker") => Ok(Mode::BitLocker),
        _ => bail!("encryption must be none, luks2 or bitlocker"),
    }
}

pub const BITLOCKER_PREFIX: &str = "ro:bitlk:";

pub fn bitlocker_capabilities(caps: &[super::proto::VolumeCapability]) -> Result<()> {
    use super::proto::volume_capability::{access_mode::Mode, AccessType};
    ensure!(!caps.is_empty(), "BitLocker requires a reader-only mount");
    for cap in caps {
        let Some(AccessType::Mount(mount)) = &cap.access_type else {
            bail!("BitLocker requires a filesystem mount");
        };
        ensure!(
            matches!(
                cap.access_mode.as_ref().map(|m| m.mode()),
                Some(Mode::SingleNodeReaderOnly | Mode::MultiNodeReaderOnly)
            ) && matches!(mount.fs_type.as_str(), "" | "ntfs")
                && mount.mount_flags.iter().flat_map(|s| s.split(',')).all(|s|
                    matches!(s, "ro" | "nosuid" | "nodev" | "noexec" | "noatime")
                ),
            "BitLocker supports only reader-only NTFS mounts with ro,nosuid,nodev,noexec,noatime options"
        );
    }
    Ok(())
}

pub fn bitlocker_snapshot(
    ctx: &HashMap<String, String>,
    pv: &str,
) -> Result<(String, crate::bloburl::TemplateBlobRef)> {
    let image = ctx
        .get("templateBlobUrl")
        .context("BitLocker requires templateBlobUrl")?;
    let tmpl = keys::bitlocker::validate_snapshot(image)?;
    ensure!(!pv.is_empty(), "missing snapshot PV");
    ensure!(
        ctx.get("templateBlobFsType").is_none_or(|fs| fs == "ntfs")
            && ctx.get("overlay").is_none_or(|s| s == "false" || s == "0")
            && !ctx.contains_key("templateBlobMountArgsOverwrite")
            && !ctx.contains_key("initializeLuks")
            && !ctx.contains_key("fromTemplate"),
        "BitLocker requires read-only NTFS without overlays, initialization or mount overrides"
    );
    Ok((format!("{BITLOCKER_PREFIX}{}", instance(image, pv)), tmpl))
}

pub fn backing_size(size: u64) -> Result<u64> {
    ensure!(
        size >= RECORD_SIZE as u64,
        "encrypted volume requires at least 4096 usable bytes"
    );
    ensure!(
        size <= (8 << 40) - HEADER,
        "volume plus LUKS header exceeds 8 TiB"
    );
    Ok(size + HEADER)
}

pub fn usable_size(size: u64, encrypted: bool) -> Result<u64> {
    if !encrypted {
        return Ok(size);
    }
    ensure!(size > HEADER, "snapshot too small for a LUKS2 header");
    Ok(size - HEADER)
}

fn sme_active(log: &str) -> bool {
    log.lines().any(|line| {
        matches!(
            line.trim(),
            "Memory Encryption Features active: AMD SME"
                | "AMD Memory Encryption Features active: SME"
                | "AMD Secure Memory Encryption (SME) active"
        )
    })
}

fn tme_active(msr: u64) -> bool {
    // IA32_TME_ACTIVATE: locked and enabled, without default-key bypass.
    msr & 3 == 3 && msr & (1 << 31) == 0
}

fn check_sme(state: &Path, boot: &str, probe: impl FnOnce() -> Result<bool>) -> Result<()> {
    // The Linux SME mask is fixed at boot. Keep positive evidence alongside
    // the private node journal, including across node-plugin replacements.
    let marker = state.join("amd-sme.boot");
    let boot = azure_core::Uuid::parse_str(boot.trim()).context("invalid Linux boot ID")?;
    match std::fs::read(&marker) {
        Ok(id) if id == boot.as_bytes() => return Ok(()),
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    ensure!(probe()?, "no active AMD SME kernel boot record");
    let mut temp = tempfile::NamedTempFile::new_in(state)?;
    temp.write_all(boot.as_bytes())?;
    temp.as_file().sync_all()?;
    temp.persist(marker)?;
    Ok(())
}

pub fn check_memory(state: &Path) -> Result<()> {
    match std::env::var("UBLK_REQUIRE_MEMORY_ENCRYPTION") {
        Ok(v) if v == "false" => return Ok(()),
        Ok(v) if v == "true" => (),
        Err(std::env::VarError::NotPresent) => (),
        _ => bail!("UBLK_REQUIRE_MEMORY_ENCRYPTION must be true or false"),
    }
    let cpu = std::fs::read_to_string("/proc/cpuinfo")?;
    let vendor = cpu.lines().find_map(|line| {
        let (field, value) = line.split_once(':')?;
        (field.trim() == "vendor_id").then_some(value.trim())
    });
    match vendor {
        Some("AuthenticAMD") => {
            let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
            check_sme(state, &boot, || {
                let log = Command::new("dmesg")
                    .args(["--kernel", "--notime", "--nopager"])
                    .output()?;
                Ok(log.status.success() && sme_active(&String::from_utf8_lossy(&log.stdout)))
            })?;
        }
        Some("GenuineIntel") => {
            let mut msr = [0; 8];
            File::open("/dev/cpu/0/msr")
                .context("cannot verify Intel TME; load the host msr module")?
                .read_exact_at(&mut msr, 0x982)
                .context("read IA32_TME_ACTIVATE")?;
            ensure!(
                tme_active(u64::from_le_bytes(msr)),
                "Intel TME is not active"
            );
        }
        _ => bail!("cannot verify AMD SME or Intel TME on this host"),
    }
    Ok(())
}

#[derive(Serialize, Deserialize, PartialEq)]
struct Token {
    #[serde(rename = "type")]
    kind: String,
    keyslots: Vec<String>,
    wrapped: String,
    // Older tokens predate resumable initialization. Never reformat them.
    #[serde(default)]
    mkfs_pending: bool,
}

impl Token {
    fn unlock_request(self, may_format: bool) -> Result<(Vec<u8>, bool)> {
        ensure!(
            !self.mkfs_pending || may_format,
            "unfinished LUKS filesystem requires a writable initialization request"
        );
        Ok((STANDARD.decode(self.wrapped)?, self.mkfs_pending))
    }
}

fn cryptsetup(args: &[&str], input: &[u8]) -> Result<Vec<u8>> {
    let mut child = Command::new("cryptsetup")
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("start cryptsetup")?;
    let write = child
        .stdin
        .take()
        .context("missing cryptsetup stdin")?
        .write_all(input);
    let output = child.wait_with_output()?;
    ensure!(
        output.status.success(),
        "cryptsetup {} failed ({}): {}",
        args[0],
        output.status,
        String::from_utf8_lossy(&output.stderr).trim()
    );
    write?;
    Ok(output.stdout)
}

fn read_token(device: &str) -> Result<Token> {
    let raw = cryptsetup(&["token", "export", "--token-id", "0", device], &[])?;
    let token: Token = serde_json::from_slice(&raw)?;
    ensure!(
        token.kind == TOKEN && !token.wrapped.is_empty(),
        "missing ublk-azblob LUKS token"
    );
    Ok(token)
}

fn write_token(device: &str, token: &Token) -> Result<()> {
    let mut args = vec!["token", "import", "--token-id", "0", "--json-file", "-"];
    if !token.mkfs_pending {
        args.push("--token-replace");
    }
    args.push(device);
    cryptsetup(&args, &serde_json::to_vec(token)?)?;
    File::open(device)?.sync_all()?;
    ensure!(read_token(device)? == *token, "could not verify LUKS token");
    Ok(())
}

enum Initialization {
    Format(Preparation),
    Import(Preparation),
    New,
    Existing,
}

fn envelope(
    device: &str,
    may_format: bool,
    verify_blank: impl FnOnce(Option<(u64, u64)>) -> Result<()>,
) -> Result<(Vec<u8>, bool, Initialization)> {
    let probe = Command::new("blkid")
        .args(["-p", "-s", "TYPE", "-o", "value", device])
        .output()?;
    match probe.status.code() {
        Some(0) if probe.stdout == b"crypto_LUKS\n" => {
            if may_format {
                let raw = cryptsetup(&["luksDump", "--dump-json-metadata", device], &[])?;
                let metadata: serde_json::Value = serde_json::from_slice(&raw)?;
                if metadata["tokens"]
                    .as_object()
                    .is_some_and(|tokens| tokens.is_empty())
                {
                    let prep =
                        Preparation::load(device)?.context("missing LUKS token and preparation")?;
                    let uuid = cryptsetup(&["luksUUID", device], &[])?;
                    ensure!(
                        std::str::from_utf8(&uuid)?.trim() == prep.uuid,
                        "LUKS preparation does not match the header"
                    );
                    return Ok((
                        STANDARD.decode(&prep.wrapped)?,
                        true,
                        Initialization::Import(prep),
                    ));
                }
            }
            let (wrapped, pending) = read_token(device)?.unlock_request(may_format)?;
            Ok((wrapped, pending, Initialization::Existing))
        }
        Some(2) if may_format => {
            // A failed probe is not proof that the device is empty. Never
            // overwrite a partial header, a failed previous format or a template.
            let mut header = vec![0; HEADER as usize];
            File::open(device)?.read_exact(&mut header)?;
            ensure!(
                header.iter().all(|&b| b == 0),
                "refusing to format nonblank device"
            );
            if let Some(prep) = Preparation::load(device)? {
                verify_blank(Some((HEADER, HEADER + RECORD_SIZE as u64)))?;
                return Ok((
                    STANDARD.decode(&prep.wrapped)?,
                    true,
                    Initialization::Format(prep),
                ));
            }
            verify_blank(None)?;
            Ok((Vec::new(), true, Initialization::New))
        }
        _ => bail!("expected a LUKS2 device; refusing to overwrite unknown data"),
    }
}

fn format_header(device: &str, key: &keys::Unlock, uuid: &str) -> Result<()> {
    // The input is 256 random bits, not a human password. Avoid cryptsetup's
    // RAM-sized Argon2 benchmark inside the node plugin.
    cryptsetup(
        &[
            "luksFormat",
            "--batch-mode",
            "--type",
            "luks2",
            "--uuid",
            uuid,
            "--cipher",
            "aes-xts-plain64",
            "--key-size",
            "512",
            "--pbkdf",
            "pbkdf2",
            "--hash",
            "sha256",
            "--sector-size",
            "512",
            "--offset",
            &(HEADER / 512).to_string(),
            "--key-file",
            "-",
            device,
        ],
        &key.secret,
    )?;
    Ok(())
}

fn initialize(device: &str, key: &keys::Unlock, init: Initialization) -> Result<()> {
    let prep = match init {
        Initialization::New => {
            let prep = Preparation {
                uuid: azure_core::Uuid::new_v4().to_string(),
                wrapped: STANDARD.encode(&key.wrapped),
            };
            prep.persist(device)?;
            format_header(device, key, &prep.uuid)?;
            prep
        }
        Initialization::Format(prep) => {
            format_header(device, key, &prep.uuid)?;
            prep
        }
        Initialization::Import(prep) => {
            // Verify the recovered key before mutating a header that survived.
            cryptsetup(
                &["open", "--test-passphrase", "--key-file", "-", device],
                &key.secret,
            )?;
            prep
        }
        Initialization::Existing => return Ok(()),
    };
    write_token(
        device,
        &Token {
            kind: TOKEN.into(),
            keyslots: vec!["0".into()],
            wrapped: prep.wrapped,
            mkfs_pending: true,
        },
    )
}

fn clear_preparation(device: &str) -> Result<()> {
    if Preparation::load(device)?.is_some() {
        let file = File::options().write(true).open(device)?;
        file.write_all_at(&[0; RECORD_SIZE], HEADER)?;
        file.sync_all()?;
    }
    Ok(())
}

pub fn finish_initialization(device: &str, mapper: &str) -> Result<()> {
    // Persist the filesystem before clearing the retry marker, and the
    // cleared marker before allowing the first mount.
    File::open(mapper)?.sync_all()?;
    let mut token = read_token(device)?;
    ensure!(token.mkfs_pending, "unexpected completed LUKS token");
    token.mkfs_pending = false;
    write_token(device, &token)
}

pub fn open(
    device: &str,
    node: &str,
    volume: &str,
    broker_volume: &str,
    readonly: bool,
    may_format: bool,
    verify_blank: impl FnOnce(Option<(u64, u64)>) -> Result<()>,
) -> Result<(String, bool)> {
    let (wrapped, mkfs_pending, init) = envelope(device, may_format && !readonly, verify_blank)?;
    let key = tokio::runtime::Handle::current().block_on(keys::unlock(
        node.to_owned(),
        broker_volume.to_owned(),
        wrapped,
    ))?;
    initialize(device, &key, init)?;
    if mkfs_pending {
        clear_preparation(device)?;
    }
    let mapper = activate(device, volume, readonly, &key.secret)?;
    Ok((mapper, mkfs_pending))
}

fn activate(device: &str, volume: &str, readonly: bool, secret: &[u8]) -> Result<String> {
    let name = instance(volume, "");
    let mut args = vec!["open", "--type", "luks2", "--key-file", "-"];
    if readonly {
        args.push("--readonly");
    }
    args.extend([device, &name]);
    cryptsetup(&args, secret)?;
    Ok(format!("/dev/mapper/{name}"))
}

pub fn close(device: &str) -> Result<()> {
    if device.starts_with(MAPPER_PREFIX) {
        cryptsetup(&["close", device], &[])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sme_verification_survives_log_rotation_but_not_reboot() -> Result<()> {
        let state = tempfile::tempdir()?;
        let boot = azure_core::Uuid::new_v4().to_string();
        assert!(check_sme(state.path(), &boot, || Ok(false)).is_err());
        check_sme(state.path(), &boot, || Ok(true))?;
        check_sme(state.path(), &boot, || panic!("rotated boot log"))?;
        let next = azure_core::Uuid::new_v4().to_string();
        assert!(check_sme(state.path(), &next, || Ok(false)).is_err());
        check_sme(state.path(), &next, || Ok(true))?;
        Ok(())
    }

    #[test]
    fn memory_support_is_not_activation() {
        assert!(!sme_active("flags: sme\nAMD SME enabled in BIOS"));
        assert!(sme_active("Memory Encryption Features active: AMD SME\n"));
        assert!(!sme_active("Memory Encryption Features active: AMD SEV"));
        assert!(tme_active(3));
        for msr in [0, 1, 2, 3 | (1 << 31)] {
            assert!(!tme_active(msr));
        }
    }

    #[test]
    fn encrypted_capacity_and_modes() {
        let mut ctx = HashMap::new();
        assert!(mode(&ctx).unwrap() == Mode::None);
        ctx.insert("encryption".into(), "luks".into());
        assert!(mode(&ctx).is_err());
        assert_eq!(
            usable_size(backing_size(4096).unwrap(), true).unwrap(),
            4096
        );
        assert!(backing_size(0).is_err());
        assert!(backing_size(8 << 40).is_err());
        assert!(usable_size(HEADER, true).is_err());
        assert_ne!(instance("ro:a/c/b", "1"), instance("ro:a/c/b", "2"));
        assert_ne!(instance("a/c/b", ""), instance("ro:a/c/b", "1"));
    }

    #[test]
    fn bitlocker_binds_snapshot_and_pv_and_rejects_writable_options() {
        let mut ctx = HashMap::from([(
            "templateBlobUrl".into(),
            "https://acct.blob.core.windows.net/images/disk?snapshot=2026-01-02T03:04:05Z".into(),
        )]);
        let (id, _) = bitlocker_snapshot(&ctx, "pv").unwrap();
        assert_ne!(id, bitlocker_snapshot(&ctx, "other").unwrap().0);
        let other_snapshot = ctx["templateBlobUrl"].replace("2026", "2025");
        ctx.insert("templateBlobUrl".into(), other_snapshot);
        assert_ne!(id, bitlocker_snapshot(&ctx, "pv").unwrap().0);
        for (key, value) in [
            ("overlay", "true"),
            ("templateBlobFsType", "ext4"),
            ("templateBlobMountArgsOverwrite", "rw"),
            ("initializeLuks", "true"),
            ("fromTemplate", "true"),
        ] {
            ctx.insert(key.into(), value.into());
            assert!(bitlocker_snapshot(&ctx, "pv").is_err(), "{key}");
            ctx.remove(key);
        }
    }

    #[test]
    fn bitlocker_accepts_only_reader_ntfs_capabilities() {
        use crate::csi::proto::{
            volume_capability::{access_mode::Mode, AccessMode, AccessType, MountVolume},
            VolumeCapability,
        };
        let cap = |mode: Mode, fs: &str, opts: &str| VolumeCapability {
            access_type: Some(AccessType::Mount(MountVolume {
                fs_type: fs.into(),
                mount_flags: vec![opts.into()],
                ..Default::default()
            })),
            access_mode: Some(AccessMode { mode: mode as i32 }),
        };
        let reader = cap(Mode::MultiNodeReaderOnly, "ntfs", "ro,noexec");
        bitlocker_capabilities(std::slice::from_ref(&reader)).unwrap();
        for invalid in [
            cap(Mode::MultiNodeMultiWriter, "ntfs", "ro"),
            cap(Mode::SingleNodeReaderOnly, "ext4", "ro"),
            cap(Mode::MultiNodeReaderOnly, "ntfs", "ro,rw"),
            VolumeCapability::default(),
        ] {
            assert!(bitlocker_capabilities(&[reader.clone(), invalid]).is_err());
        }
    }

    #[test]
    fn encrypted_overlay_scratch_preserves_distinct_blob_paths() {
        let dirs = |id| {
            crate::csi::mount::overlay_dirs("/pod/target", Some("/scratch"), &instance(id, "1"))
        };
        let a = dirs("ro:acct/c/a_b");
        let b = dirs("ro:acct/c/a/b");
        assert_ne!(a.upper, b.upper);
        assert_ne!(a.work, b.work);
    }

    #[test]
    fn only_explicitly_pending_tokens_allow_mkfs_retries() {
        let legacy = r#"{"type":"ublk-azblob","keyslots":["0"],"wrapped":"Kg=="}"#;
        let token = || serde_json::from_str::<Token>(legacy).unwrap();
        assert_eq!(token().unlock_request(true).unwrap(), (vec![42], false));
        let pending = || Token {
            mkfs_pending: true,
            ..token()
        };
        assert!(pending().unlock_request(false).is_err());
        assert_eq!(pending().unlock_request(true).unwrap(), (vec![42], true));
    }

    #[test]
    #[ignore = "requires root, Linux dm-crypt, loop devices and cryptsetup"]
    fn encrypted_mapping_reopens_readonly() -> Result<()> {
        let f = tempfile::NamedTempFile::new()?;
        f.as_file().set_len(64 << 20)?;
        let path = f.path().to_str().unwrap();
        let key = keys::Unlock {
            secret: zeroize::Zeroizing::new(rand::random::<[u8; 32]>().to_vec()),
            wrapped: vec![42; 256],
        };
        initialize(path, &key, Initialization::New)?;
        clear_preparation(path)?;
        let device = activate(path, path, false, &key.secret)?;
        let block = [0x5a; 4096];
        let write = (|| -> Result<()> {
            let file = File::options().write(true).open(&device)?;
            file.write_all_at(&block, 0)?;
            finish_initialization(path, &device)
        })();
        close(&device)?;
        write?;
        let mut data = [0; 4096];
        f.as_file().read_exact_at(&mut data, HEADER)?;
        assert_ne!(data, block);
        let device = activate(path, path, true, &key.secret)?;
        let read = (|| -> Result<()> {
            File::open(&device)?.read_exact_at(&mut data, 0)?;
            ensure!(
                Command::new("blockdev")
                    .args(["--getro", &device])
                    .output()?
                    .stdout
                    == b"1\n"
            );
            Ok(())
        })();
        close(&device)?;
        read?;
        assert_eq!(data, block);
        Ok(())
    }

    #[test]
    #[ignore = "requires Linux cryptsetup and blkid; only touches a temporary file"]
    fn luks_token_round_trip() {
        let f = tempfile::NamedTempFile::new().unwrap();
        f.as_file().set_len(64 << 20).unwrap();
        let path = f.path().to_str().unwrap();
        let unexpected = |_| panic!("must not check blank storage on an existing volume");
        assert!(envelope(path, false, unexpected).is_err());
        assert!(envelope(path, true, |_| bail!("wrong endpoint")).is_err());
        assert!(matches!(
            envelope(path, true, |_| Ok(())).unwrap(),
            (_, true, Initialization::New)
        ));
        f.as_file().write_all_at(&[1], 4096).unwrap();
        assert!(envelope(path, true, unexpected).is_err());
        f.as_file().write_all_at(&[0], 4096).unwrap();
        let key = keys::Unlock {
            secret: zeroize::Zeroizing::new(rand::random::<[u8; 32]>().to_vec()),
            wrapped: vec![42; 256],
        };
        let prep = Preparation {
            uuid: azure_core::Uuid::new_v4().to_string(),
            wrapped: STANDARD.encode(&key.wrapped),
        };
        prep.persist(path).unwrap();
        let (wrapped, pending, stage) = envelope(path, true, |record| {
            assert_eq!(record, Some((HEADER, HEADER + RECORD_SIZE as u64)));
            Ok(())
        })
        .unwrap();
        assert_eq!(wrapped, key.wrapped);
        assert!(pending && matches!(stage, Initialization::Format(_)));
        format_header(path, &key, &prep.uuid).unwrap();
        // Simulate a restart between luksFormat and token import.
        let header = cryptsetup(&["luksUUID", path], &[]).unwrap();
        assert!(envelope(path, false, unexpected).is_err());
        let (wrapped, pending, stage) = envelope(path, true, unexpected).unwrap();
        assert_eq!(wrapped, key.wrapped);
        assert!(pending && matches!(stage, Initialization::Import(_)));
        initialize(path, &key, stage).unwrap();
        assert_eq!(cryptsetup(&["luksUUID", path], &[]).unwrap(), header);
        clear_preparation(path).unwrap();
        assert!(Preparation::load(path).unwrap().is_none());
        assert!(envelope(path, false, unexpected).is_err());
        let (wrapped, pending, _) = envelope(path, true, unexpected).unwrap();
        assert_eq!(wrapped, key.wrapped);
        assert!(pending);
        finish_initialization(path, path).unwrap();
        for may_format in [true, false] {
            let (wrapped, pending, _) = envelope(path, may_format, unexpected).unwrap();
            assert_eq!(wrapped, key.wrapped);
            assert!(!pending);
        }
        cryptsetup(
            &["open", "--test-passphrase", "--key-file", "-", path],
            &key.secret,
        )
        .unwrap();
        assert!(cryptsetup(
            &["open", "--test-passphrase", "--key-file", "-", path],
            &[0; 32]
        )
        .is_err());
    }
}
