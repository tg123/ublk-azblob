//! Node-private journal. A live mount is evidence of a successful publish,
//! not the inventory of devices that need cleanup.

use super::{encryption, mount};
use anyhow::{bail, ensure, Context, Result};
use futures::StreamExt;
use std::collections::HashMap;
use std::fs::{self, File};
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::process::{Child, ExitStatus};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use tracing::{info, warn};

#[derive(serde::Serialize, serde::Deserialize)]
struct Published {
    #[serde(skip)]
    child: Option<Child>,
    pid: u32,
    started: Option<u64>,
    boot_id: String,
    volume_id: String,
    target: String,
    // Empty during discovery. For LUKS, record both sides before activation.
    device: String,
    raw_device: Option<String>,
    overlay: Option<mount::OverlayDirs>,
    scratch: Option<Vec<mount::ScratchIdentity>>,
    tearing_down: bool,
    // Unique per attach, so an earlier clean exit cannot authorize a retry.
    receipt: Option<[u8; 16]>,
    #[serde(default)]
    reconciliation_required: bool,
}

fn mapper(volume: &str) -> String {
    format!("/dev/mapper/{}", encryption::instance(volume, ""))
}

/// Look up the kernel mapping, not just its /dev symlink (which can lag
/// activation or removal). Never close a name that belongs to another disk.
fn mapper_backing(sys: &Path, volume: &str) -> Result<Option<PathBuf>> {
    let name = encryption::instance(volume, "");
    for entry in fs::read_dir(sys)? {
        let entry = entry?;
        if !entry.file_name().as_encoded_bytes().starts_with(b"dm-") {
            continue;
        }
        let dm = entry.path();
        let current = match fs::read_to_string(dm.join("dm/name")) {
            Ok(name) => name,
            // An unrelated mapper can be closed between readdir and open.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        if current.trim() != name {
            continue;
        }
        let mut slaves = fs::read_dir(dm.join("slaves"))?;
        let slave = slaves.next().context("missing mapper backing device")??;
        ensure!(
            fs::read_to_string(dm.join("dm/uuid"))?.starts_with("CRYPT-LUKS2-")
                && slaves.next().is_none(),
            "unexpected mapping for {name}"
        );
        return Ok(Some(Path::new("/dev").join(slave.file_name())));
    }
    Ok(None)
}

fn mapper_exists(sys: &Path, volume: &str, raw: &str) -> Result<bool> {
    let Some(backing) = mapper_backing(sys, volume)? else {
        return Ok(false);
    };
    ensure!(
        backing == Path::new(raw),
        "refusing to close mapper: backing device mismatch"
    );
    Ok(true)
}

// Only adopt a legacy PID while its mount is still present, and pin its
// current start time before checking that it is our device server.
fn legacy_start(pid: u32, target: &str) -> Option<u64> {
    let started = mount::start_time(pid).ok()?;
    // Even a different device server can reuse this PID. Its start must
    // predate the old sidecar, which was written after device discovery.
    let age = fs::metadata(mount::meta_path(target))
        .ok()?
        .modified()
        .ok()?
        .elapsed()
        .ok()?;
    let uptime: f64 = fs::read_to_string("/proc/uptime")
        .ok()?
        .split_whitespace()
        .next()?
        .parse()
        .ok()?;
    // SAFETY: sysconf reads the kernel's process accounting frequency.
    let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    if ticks <= 0 || started as f64 / ticks as f64 > uptime - age.as_secs_f64() {
        return None;
    }
    let exe = fs::read_link(format!("/proc/{pid}/exe")).ok()?;
    let cmd = fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    legacy_server(&exe, &cmd).then_some(started)
}

fn legacy_server(exe: &Path, cmd: &[u8]) -> bool {
    matches!(
        exe.file_name().and_then(|name| name.to_str()),
        Some("ublk-azblob" | "ublk-azblob (deleted)")
    ) && cmd.split(|&c| c == 0).nth(1) == Some(b"run".as_slice())
}

impl Published {
    fn live(&self, mounts: &[mount::MountEntry]) -> Result<bool> {
        if self.reconciliation_required
            || self.tearing_down
            || self.device.is_empty()
            || !self.mounted(mounts)?
        {
            return Ok(false);
        }
        if !mount::process_alive(self.pid, self.started)? {
            return Ok(false);
        }
        ensure!(self.started.is_some(), "cannot verify legacy device server");
        Ok(true)
    }

    /// Check both paths before unmounting anything: kubelet can reuse a target.
    fn mounted(&self, mounts: &[mount::MountEntry]) -> Result<bool> {
        let find = |path: &str| mounts.iter().find(|m| m.mountpoint == path);
        let target = find(&self.target);
        let backing = if let Some(dirs) = &self.overlay {
            if let Some(entry) = target {
                let lower = format!("lowerdir={}", dirs.lower);
                ensure!(
                    entry.fstype == "overlay" && entry.super_opts.split(',').any(|s| s == lower),
                    "unexpected overlay at {}",
                    self.target
                );
            }
            find(&dirs.lower)
        } else {
            target
        };
        if let Some(entry) = backing {
            ensure!(
                entry.source == self.device
                    || fs::canonicalize(&self.device).is_ok_and(|p| p == Path::new(&entry.source)),
                "unexpected device at {}",
                entry.mountpoint
            );
        }
        Ok(target.is_some() && backing.is_some())
    }

    // Replacement is not an unpublish request. Leave even a partial overlay,
    // bind mount or reused target alone until the kubelet requests teardown.
    fn in_use(&self, mounts: &[mount::MountEntry]) -> bool {
        let canonical = fs::canonicalize(&self.device).ok();
        mounts.iter().any(|m| {
            m.mountpoint == self.target
                || self
                    .overlay
                    .as_ref()
                    .is_some_and(|dirs| m.mountpoint == dirs.lower)
                || m.source == self.device
                || self.raw_device.as_ref() == Some(&m.source)
                || canonical.as_deref() == Some(Path::new(&m.source))
        })
    }

    fn stop(&mut self, timeout: Duration) -> Result<Option<ExitStatus>> {
        if let Some(child) = &mut self.child {
            return Ok(Some(mount::stop_child(child, timeout)?));
        } else if let Some(started) = self.started {
            mount::stop_recovered(self.pid, started, timeout)?;
        } else {
            ensure!(
                !mount::process_alive(self.pid, None)?,
                "cleanup pending: refusing to signal unverified legacy PID {}",
                self.pid
            );
        }
        Ok(None)
    }

    fn confirm_shutdown(&mut self, registry: &Registry, status: Option<ExitStatus>) -> Result<()> {
        // Undiscovered devices were never activated. Snapshot devices,
        // including overlay lowers, cannot have writable backend pages.
        if self.device.is_empty()
            || self.volume_id.starts_with(super::RO_VOLUME_ID_PREFIX)
            || self.overlay.is_some()
        {
            return Ok(());
        }
        let failure = match status {
            Some(status) if status.success() => return Ok(()),
            Some(status) => format!("device child exited unsuccessfully ({status})"),
            None => {
                let Some(nonce) = self.receipt else {
                    // Pre-protocol servers cannot write a receipt.
                    return Ok(());
                };
                match registry.receipt(nonce).outcome()? {
                    mount::ShutdownOutcome::Flushed => return Ok(()),
                    mount::ShutdownOutcome::Failed => {
                        "recovered device reported a failed shutdown".into()
                    }
                    mount::ShutdownOutcome::Interrupted => {
                        // A crash or reboot can interrupt receipt creation.
                        // Only the cache backend, under the blob lease, can
                        // determine whether dirty pages need replay.
                        warn!(volume_id = %self.volume_id, "shutdown interrupted; local cache recovery deferred to next publish");
                        return Ok(());
                    }
                }
            }
        };
        self.reconciliation_required = true;
        self.tearing_down = true;
        registry
            .save(self)
            .with_context(|| format!("{failure}; persist reconciliation state"))?;
        bail!("{failure}; final flush unconfirmed, manual reconciliation required")
    }
}

#[derive(Default)]
struct Slot {
    // Visible without taking another volume's operation lock, even during
    // discovery, rollback or a slow teardown.
    target: Option<String>,
    upper: Option<String>,
    record: Arc<AsyncMutex<Option<Published>>>,
}

pub(super) struct Registry {
    volumes: Mutex<HashMap<String, Slot>>,
    // Children that could still create an unidentified device after a
    // discovery timeout or plugin restart. Only checked under the scan lock.
    discovery: Mutex<Vec<(u32, Option<u64>)>>,
    stop_timeout: Duration,
    root: PathBuf,
    dir: File,
    boot_id: String,
}

impl Drop for Registry {
    fn drop(&mut self) {
        // flock belongs to the open file description. A concurrent fork can
        // keep it alive until exec, even though the descriptor is CLOEXEC.
        if let Err(error) = self.dir.unlock() {
            warn!(%error, "failed to unlock node recovery directory");
        }
    }
}

pub(super) struct Operation {
    registry: Arc<Registry>,
    id: String,
    target: String,
    record: OwnedMutexGuard<Option<Published>>,
}

impl Drop for Operation {
    fn drop(&mut self) {
        if self.record.is_none() {
            let mut volumes = self.registry.volumes.lock().unwrap();
            let slot = volumes.get_mut(&self.id).unwrap();
            slot.target = None;
            slot.upper = None;
            // Only remove unused slots when no waiter has cloned the lock.
            if Arc::strong_count(&slot.record) == 2 {
                volumes.remove(&self.id);
            }
        }
    }
}

impl Registry {
    fn slot(&self, id: &str) -> Arc<AsyncMutex<Option<Published>>> {
        self.volumes
            .lock()
            .unwrap()
            .entry(id.to_owned())
            .or_default()
            .record
            .clone()
    }

    pub async fn lock(self: &Arc<Self>, id: &str, target: &str) -> Operation {
        let record = self.slot(id).lock_owned().await;
        Operation {
            registry: self.clone(),
            id: id.to_owned(),
            target: target.to_owned(),
            record,
        }
    }

    /// Called after the gRPC listener drains. Acquire the per-volume guard
    /// before checking mounts, including for cancelled but still running RPCs.
    pub async fn shutdown(self: &Arc<Self>) {
        let ids: Vec<_> = self.volumes.lock().unwrap().keys().cloned().collect();
        futures::stream::iter(ids).for_each_concurrent(8, |id| async move {
            let mut op = self.lock(&id, "").await;
            let result = tokio::task::spawn_blocking(move || {
                let Some(p) = op.record.as_ref() else { return Ok(()) };
                if p.boot_id != op.registry.boot_id || p.reconciliation_required {
                    return Ok(());
                }
                if p.started.is_none() || p.in_use(&mount::mounts()?) {
                    info!(volume_id = %op.id, "leaving mounted or unverified device for replacement plugin");
                    return Ok(());
                }
                op.teardown()
            }).await;
            match result {
                Ok(Ok(())) => {}
                Ok(Err(e)) => warn!(volume_id = %id, error = %e, "device shutdown pending"),
                Err(e) => warn!(volume_id = %id, error = %e, "device shutdown task failed"),
            }
        }).await;
    }

    // Startup runs before the node starts accepting requests.
    fn restore(self: &Arc<Self>, p: Published) -> Operation {
        let id = p.volume_id.clone();
        let target = p.target.clone();
        let mut record = self.slot(&id).try_lock_owned().unwrap();
        {
            let mut volumes = self.volumes.lock().unwrap();
            let slot = volumes.get_mut(&id).unwrap();
            slot.target = Some(target.clone());
            slot.upper = p.overlay.as_ref().map(|dirs| dirs.upper.clone());
        }
        *record = Some(p);
        Operation {
            registry: self.clone(),
            id,
            target,
            record,
        }
    }

    pub fn recover(root: &Path) -> Result<Arc<Self>> {
        Self::recover_with_mounts(root, &mount::mounts()?)
    }

    fn recover_with_mounts(root: &Path, mounts: &[mount::MountEntry]) -> Result<Arc<Self>> {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(root)?;
        let dir = File::open(root)?;
        dir.try_lock().context("lock node recovery directory")?;
        let registry = Arc::new(Self {
            volumes: Mutex::default(),
            discovery: Mutex::default(),
            stop_timeout: Duration::from_secs(30),
            root: root.to_owned(),
            dir,
            boot_id: fs::read_to_string("/proc/sys/kernel/random/boot_id")?,
        });
        let mut pending = Vec::new();
        for entry in fs::read_dir(root)? {
            let path = entry?.path();
            if path.extension().is_none_or(|ext| ext != "json") {
                continue;
            }
            let p: Published = serde_json::from_reader(File::open(&path)?)?;
            ensure!(
                path == registry.path(&p.volume_id),
                "invalid journal filename"
            );
            if p.boot_id == registry.boot_id && p.device.is_empty() {
                registry.discovery.lock().unwrap().push((p.pid, p.started));
            }
            // A failed child makes a mount unhealthy, not unused. Kubelet
            // still owns the target until it explicitly requests unpublish.
            let in_use = p.boot_id == registry.boot_id && p.in_use(mounts);
            let volume = registry.restore(p);
            if !in_use {
                pending.push(volume);
            }
        }
        registry.readopt_targets(mount::our_target_mounts(mounts))?;
        // Keep the original per-volume guards: a delayed cleanup must never
        // reacquire by ID and tear down a later publish. Bound the number of
        // blocking workers so unrelated requests can run during recovery.
        if !pending.is_empty() {
            // Prioritize children that gate further discovery.
            pending.sort_by_key(|op| !op.record.as_ref().unwrap().device.is_empty());
            tokio::spawn(futures::stream::iter(pending).for_each_concurrent(8, Operation::cleanup));
        }
        Ok(registry)
    }

    // Older releases only wrote a sidecar next to the live target.
    fn readopt_targets(self: &Arc<Self>, targets: Vec<String>) -> Result<()> {
        for target in targets {
            let Some(meta) = mount::read_volume_meta(&target) else {
                continue;
            };
            if self.volumes.lock().unwrap().contains_key(&meta.volume_id) {
                continue;
            }
            let raw_device = if meta.device == mapper(&meta.volume_id) {
                mapper_backing(Path::new("/sys/block"), &meta.volume_id)?
                    .map(|path| path.to_string_lossy().into_owned())
            } else {
                None
            };
            let p = Published {
                child: None,
                pid: meta.pid,
                started: legacy_start(meta.pid, &target),
                boot_id: self.boot_id.clone(),
                volume_id: meta.volume_id,
                device: meta.device,
                raw_device,
                target,
                overlay: meta.overlay,
                scratch: None,
                tearing_down: false,
                receipt: None,
                reconciliation_required: false,
            };
            self.save(&p)?;
            mount::remove_volume_meta(&p.target);
            self.restore(p);
        }
        Ok(())
    }

    fn path(&self, volume: &str) -> PathBuf {
        self.root
            .join(format!("{}.json", encryption::instance(volume, "")))
    }

    fn receipt(&self, nonce: [u8; 16]) -> mount::ShutdownReceipt {
        mount::ShutdownReceipt(
            self.root
                .join(format!("{:032x}.flushed", u128::from_be_bytes(nonce))),
        )
    }

    fn save(&self, p: &Published) -> Result<()> {
        let file = tempfile::NamedTempFile::new_in(&self.root)?;
        serde_json::to_writer(file.as_file(), p)?;
        file.as_file().sync_all()?;
        file.persist(self.path(&p.volume_id))?;
        self.dir.sync_all()?;
        Ok(())
    }

    fn forget(&self, id: &str) -> Result<()> {
        match fs::remove_file(self.path(id)) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            result => result?,
        }
        // A previous attempt may have unlinked the journal but failed to
        // sync this directory. Retry the sync before retiring its receipt.
        self.dir.sync_all()?;
        Ok(())
    }
}

impl Operation {
    async fn cleanup(mut self) {
        let id = self.id.clone();
        match tokio::task::spawn_blocking(move || self.teardown_if_idle()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                warn!(volume_id = %id, error = %e, "cleanup pending; will retry on next request")
            }
            Err(e) => warn!(volume_id = %id, error = %e, "recovery task failed"),
        }
    }

    fn forget(&mut self) -> Result<()> {
        self.registry.forget(&self.id)?;
        self.release_record();
        Ok(())
    }

    fn release_record(&mut self) {
        // Remove the proof only after the journal removal is durable.
        if let Some(nonce) = self.record.as_ref().and_then(|p| p.receipt) {
            if let Err(e) = fs::remove_file(self.registry.receipt(nonce).0) {
                if e.kind() != std::io::ErrorKind::NotFound {
                    warn!(volume_id = %self.id, error = %e, "could not remove shutdown receipt");
                }
            }
        }
        *self.record = None;
        let mut slots = self.registry.volumes.lock().unwrap();
        slots.get_mut(&self.id).unwrap().upper = None;
    }

    pub fn published(&self, encrypted: bool) -> Result<bool> {
        let Some(p) = self.record.as_ref() else {
            return Ok(false);
        };
        if p.boot_id != self.registry.boot_id || !p.live(&mount::mounts()?)? {
            return Ok(false);
        }
        ensure!(
            p.target == self.target && encrypted == p.device.starts_with(encryption::MAPPER_PREFIX),
            "volume already published with a different target or encryption mode"
        );
        Ok(true)
    }

    pub fn prepare(&mut self, encrypted: bool) -> Result<()> {
        if self.record.is_some() {
            self.teardown_if_idle()?;
        }
        {
            let mut volumes = self.registry.volumes.lock().unwrap();
            ensure!(
                !volumes
                    .iter()
                    .any(|(id, slot)| id != &self.id && slot.target.as_ref() == Some(&self.target)),
                "target already in use"
            );
            volumes.get_mut(&self.id).unwrap().target = Some(self.target.clone());
        }
        ensure!(
            !mount::mounts()?.iter().any(|m| m.mountpoint == self.target),
            "target already in use"
        );
        if encrypted {
            ensure!(
                mapper_backing(Path::new("/sys/block"), &self.id)?.is_none(),
                "mapper already in use"
            );
        }
        Ok(())
    }

    pub fn attach<F: FnOnce(&mut Child) -> Result<String>>(
        &mut self,
        overlay: Option<mount::OverlayDirs>,
        encrypted: bool,
        spawn: impl FnOnce() -> Result<(Child, F)>,
    ) -> Result<String> {
        if let Some(dirs) = &overlay {
            let mut volumes = self.registry.volumes.lock().unwrap();
            ensure!(
                !volumes
                    .values()
                    .any(|s| s.upper.as_ref() == Some(&dirs.upper)),
                "overlay scratch already in use"
            );
            volumes.get_mut(&self.id).unwrap().upper = Some(dirs.upper.clone());
        }
        let mut discovery = self.registry.discovery.lock().unwrap();
        for &(pid, started) in discovery.iter() {
            ensure!(
                !mount::process_alive(pid, started)?,
                "discovery blocked by unidentified device child {pid}"
            );
        }
        discovery.clear();
        let (child, discover) = spawn()?;
        let pid = child.id();
        let receipt = rand::random();
        let mut p = Published {
            child: Some(child),
            pid,
            started: None,
            boot_id: self.registry.boot_id.clone(),
            volume_id: self.id.clone(),
            target: self.target.clone(),
            device: String::new(),
            raw_device: None,
            overlay,
            scratch: None,
            tearing_down: false,
            receipt: Some(receipt),
            reconciliation_required: false,
        };
        let result = (|| {
            p.started = Some(mount::start_time(pid)?);
            self.registry.save(&p)?;
            let child = p.child.as_mut().unwrap();
            mount::release_device(child, &self.registry.receipt(receipt))?;
            let raw = discover(child)?;
            mount::drain_child_output(child);
            if encrypted {
                p.device = mapper(&self.id);
                p.raw_device = Some(raw.clone());
            } else {
                p.device = raw.clone();
            }
            self.registry.save(&p)?;
            Ok(raw)
        })();
        *self.record = Some(p);
        if let Err(cause) = &result {
            warn!(volume_id = %self.id, pid, error = %format!("{cause:#}"), "device attach failed; starting cleanup");
            // No activation has been attempted yet.
            let p = self.record.as_mut().unwrap();
            p.tearing_down = true;
            // A failed stop must not let another scan claim this child's
            // late-arriving device. Check for exit on the next discovery.
            if p.device.is_empty() {
                discovery.push((p.pid, p.started));
            } else {
                // The rename may have succeeded before a failed directory
                // sync. Record that activation was never attempted.
                p.device.clear();
                p.raw_device = None;
                if let Err(e) = self.registry.save(p) {
                    warn!(volume_id = %self.id, error = %e, "could not restore pre-activation journal");
                }
            }
            drop(discovery);
            mount::drain_child_output(p.child.as_mut().unwrap());
            p.stop(self.registry.stop_timeout)
                .and_then(|_| self.forget())
                .with_context(|| format!("attach failed: {cause:#}; cleanup pending"))?;
        }
        result
    }

    pub fn record_scratch(&mut self, dirs: &mount::OverlayDirs) -> Result<()> {
        let p = self.record.as_mut().unwrap();
        p.scratch = Some(dirs.scratch_identity()?);
        self.registry.save(p)
    }

    pub fn unpublish(&mut self) -> Result<()> {
        if self
            .record
            .as_ref()
            .is_some_and(|p| p.target == self.target)
        {
            return self.teardown();
        }
        ensure!(
            !mount::mounts()?.iter().any(|m| m.mountpoint == self.target),
            "target mounted without matching volume ownership"
        );
        Ok(())
    }

    // A mount can appear while background cleanup waits for a worker.
    fn teardown_if_idle(&mut self) -> Result<()> {
        let p = self.record.as_ref().context("missing device journal")?;
        ensure!(
            p.boot_id != self.registry.boot_id || !p.in_use(&mount::mounts()?),
            "volume is still in use; unpublish before replacing the device"
        );
        self.teardown()
    }

    /// Leave the entry in place on *any* error. In particular the child must
    /// continue serving a busy overlay lower or an unlocked mapper.
    pub fn teardown(&mut self) -> Result<()> {
        self.teardown_with(|id, device, raw| {
            if mapper_exists(Path::new("/sys/block"), id, raw)? {
                encryption::close(device)?;
            }
            Ok(())
        })
    }

    fn teardown_with(&mut self, close: impl FnOnce(&str, &str, &str) -> Result<()>) -> Result<()> {
        let id = &self.id;
        let p = self.record.as_mut().unwrap();
        ensure!(
            !p.reconciliation_required,
            "final flush unconfirmed, manual reconciliation required"
        );
        if p.boot_id != self.registry.boot_id {
            p.confirm_shutdown(&self.registry, None)?;
            // Only persistent scratch can survive reboot. PID, mount and
            // mapper names may already belong to entirely different users.
            if let Some(dirs) = &p.overlay {
                if let Err(error) = dirs.cleanup_after_reboot(p.scratch.as_deref()) {
                    // Keep evidence for operator cleanup outside the active
                    // journal namespace. A later publish selects fresh paths.
                    let path = self.registry.path(id);
                    let retained = path
                        .with_extension(format!("{:032x}.scratch-pending", rand::random::<u128>()));
                    fs::rename(&path, &retained)?;
                    self.registry.dir.sync_all()?;
                    warn!(volume_id = %id, journal = %retained.display(), %error, "retained previous-boot scratch for operator cleanup");
                    self.release_record();
                    return Ok(());
                }
            }
            return self.forget();
        }
        p.tearing_down = true;
        self.registry.save(p)?;
        if !p.device.is_empty() {
            let mounted = p.mounted(&mount::mounts()?)?;
            if let Some(dirs) = &p.overlay {
                mount::umount_overlay(&p.target, dirs)?;
            } else if mounted {
                mount::umount(&p.target)?;
            }
            if p.device.starts_with(encryption::MAPPER_PREFIX) {
                let raw = p
                    .raw_device
                    .as_deref()
                    .context("missing mapper ownership")?;
                ensure!(p.device == mapper(id), "unexpected mapper name");
                close(id, &p.device, raw)?;
            }
        }
        info!(volume_id = id, pid = p.pid, "stopping device");
        let status = p.stop(self.registry.stop_timeout)?;
        p.confirm_shutdown(&self.registry, status)?;
        self.forget()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::{Command, Stdio};

    // Restart tests detach the child from its original registry. Reap it
    // even if a later recovery step fails before the exit assertions.
    struct DetachedChild(Child);

    impl Drop for DetachedChild {
        fn drop(&mut self) {
            if matches!(self.0.try_wait(), Ok(None)) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
    }

    #[tokio::test]
    async fn recovery_lock_follows_registry_not_inherited_descriptor() -> Result<()> {
        let root = tempfile::tempdir()?;
        let registry = Registry::recover(root.path())?;
        let inherited = registry.dir.try_clone()?;
        let operation = registry.lock("vol", "/target").await;
        drop(registry);
        let assert_locked = || {
            let err = Registry::recover(root.path())
                .err()
                .expect("second registry opened");
            assert!(matches!(
                err.downcast_ref::<fs::TryLockError>(),
                Some(fs::TryLockError::WouldBlock)
            ));
        };
        assert_locked();
        drop(operation);
        let replacement = Registry::recover(root.path())?;
        drop(inherited);
        assert_locked();
        drop(replacement);
        Ok(())
    }

    #[test]
    fn legacy_server_accepts_only_expected_binary_and_run_command() {
        let exe = Path::new("/bin/ublk-azblob (deleted)");
        assert!(legacy_server(exe, b"ublk-azblob\0run\0"));
        assert!(legacy_server(Path::new("/bin/ublk-azblob"), b"app\0run\0"));
        assert!(!legacy_server(exe, b"ublk-azblob\0csi\0"));
        assert!(!legacy_server(
            Path::new("/bin/ublk-azblob-old"),
            b"app\0run\0"
        ));
    }

    #[tokio::test]
    async fn cancelled_rpc_retains_volume_and_target_until_blocking_work_finishes() -> Result<()> {
        let root = tempfile::tempdir()?;
        let registry = Registry::recover(root.path())?;
        let mut first = registry.lock("one", "/first").await;
        first.prepare(false)?;
        let (finish, wait) = std::sync::mpsc::channel();
        drop(tokio::task::spawn_blocking(move || {
            let _ = wait.recv();
            drop(first);
        }));
        let mut retry = Box::pin(registry.lock("one", "/other"));
        assert!(futures::poll!(&mut retry).is_pending());
        let mut unrelated = registry.lock("two", "/second").await;
        unrelated.prepare(false)?;
        let mut conflicting = registry.lock("three", "/first").await;
        assert!(conflicting.prepare(false).is_err());
        finish.send(())?;
        retry.await.prepare(false)?;
        conflicting.prepare(false)?;
        Ok(())
    }

    #[tokio::test]
    async fn discovery_receives_start_token_and_durable_process_identity() -> Result<()> {
        let root = tempfile::tempdir()?;
        let registry = Registry::recover(root.path())?;
        let mut volume = registry.lock("vol", "/new").await;
        volume.prepare(false)?;
        volume.attach(None, false, || {
            let child = Command::new("cat")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()?;
            Ok((child, |child: &mut Child| {
                let receipt = mount::wait_for_journal(child.stdout.take().unwrap())?;
                let p: Published = serde_json::from_reader(File::open(registry.path("vol"))?)?;
                assert_eq!(p.pid, child.id());
                assert!(p.started.is_some());
                assert!(p.device.is_empty());
                assert_eq!(receipt.0, registry.receipt(p.receipt.unwrap()).0);
                assert!(child.wait()?.success());
                receipt.complete()?;
                Ok("/dev/nbd9".into())
            }))
        })?;
        let receipt = registry.receipt(volume.record.as_ref().unwrap().receipt.unwrap());
        assert_eq!(receipt.outcome()?, mount::ShutdownOutcome::Flushed);
        volume.teardown()?;
        assert_eq!(receipt.outcome()?, mount::ShutdownOutcome::Interrupted);
        Ok(())
    }

    #[tokio::test]
    async fn failed_discovery_and_unpublish_keep_stuck_child_for_retry() -> Result<()> {
        use std::io::Read;

        let root = tempfile::tempdir()?;
        let mut registry = Registry::recover(root.path())?;
        Arc::get_mut(&mut registry).unwrap().stop_timeout = Duration::from_millis(20);
        let mut volume = registry.lock("vol", "/new").await;
        volume.prepare(false)?;
        let error = volume
            .attach(None, false, || {
                let child = Command::new("sh")
                    .args(["-c", "trap '' INT; printf x; exec sleep 60"])
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .spawn()?;
                Ok((child, |child: &mut Child| {
                    // Do not start cleanup until SIGINT is ignored.
                    child.stdout.take().unwrap().read_exact(&mut [0])?;
                    anyhow::bail!("discovery failed")
                }))
            })
            .unwrap_err();
        let detail = format!("{error:#}");
        assert!(detail.contains("discovery failed"));
        assert!(detail.contains("timed out stopping"));
        assert!(registry.path("vol").is_file());
        drop(volume);
        assert_discovery_blocked(&registry).await?;
        let mut retry = registry.lock("vol", "/new").await;
        assert!(retry.unpublish().is_err());
        let child = retry.record.as_mut().unwrap().child.as_mut().unwrap();
        assert!(child.try_wait()?.is_none());
        assert!(registry.path("vol").is_file());
        child.kill()?;
        drop(retry);
        Arc::get_mut(&mut registry).unwrap().stop_timeout = Duration::from_secs(5);
        registry.lock("vol", "/new").await.unpublish()?;
        assert!(!registry.path("vol").exists());
        let mut next = registry.lock("next", "/next").await;
        attach_sleep(&mut next)?;
        next.teardown()?;
        Ok(())
    }

    async fn assert_discovery_blocked(registry: &Arc<Registry>) -> Result<()> {
        let mut next = registry.lock("next", "/next").await;
        next.prepare(false)?;
        let err = next
            .attach::<fn(&mut Child) -> Result<String>>(None, false, || {
                panic!("spawned despite an unidentified device")
            })
            .unwrap_err();
        assert!(err.to_string().contains("discovery blocked"));
        Ok(())
    }

    fn attach_sleep(volume: &mut Operation) -> Result<()> {
        attach_with_exit(volume, 0)
    }

    fn attach_with_exit(volume: &mut Operation, code: u8) -> Result<()> {
        volume.prepare(true)?;
        volume.attach(None, true, || {
            let child = Command::new("sh")
                .arg("-c")
                .arg(format!(
                    "trap 'exit {code}' INT; cat; for i in $(seq 1 600); do sleep 0.1; done"
                ))
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()?;
            Ok((child, |child: &mut Child| {
                // Reading the echoed gate also confirms the trap is installed.
                mount::wait_for_journal(child.stdout.take().unwrap())?;
                Ok("/dev/nbd9".into())
            }))
        })?;
        Ok(())
    }

    #[tokio::test]
    async fn unsuccessful_exit_before_discovery_allows_setup_retry() -> Result<()> {
        let root = tempfile::tempdir()?;
        let registry = Registry::recover(root.path())?;
        let mut volume = registry.lock("vol", "/new").await;
        volume.prepare(false)?;
        let error = volume
            .attach(None, false, || {
                let child = Command::new("sh")
                    .args(["-c", "cat; exit 23"])
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .spawn()?;
                Ok((child, |child: &mut Child| {
                    mount::wait_for_journal(child.stdout.take().unwrap())?;
                    assert_eq!(child.wait()?.code(), Some(23));
                    bail!("startup failed")
                }))
            })
            .unwrap_err();
        assert_eq!(error.to_string(), "startup failed");
        assert!(!registry.path("vol").exists());
        attach_sleep(&mut volume)?;
        volume.teardown_with(|_, _, _| Ok(()))?;
        Ok(())
    }

    #[tokio::test]
    async fn failed_shutdown_remains_blocked_on_retry_and_restart() -> Result<()> {
        let root = tempfile::tempdir()?;
        let registry = Registry::recover(root.path())?;
        let mut volume = registry.lock("vol", "/new").await;
        attach_with_exit(&mut volume, 23)?;
        let err = volume.teardown_with(|_, _, _| Ok(())).unwrap_err();
        assert!(err.to_string().contains("23"));
        let failed: Published = serde_json::from_reader(File::open(registry.path("vol"))?)?;
        assert!(failed.reconciliation_required);
        assert!(volume.unpublish().is_err());
        assert!(volume.prepare(false).is_err());
        drop(volume);
        registry.lock("vol", "/old").await.unpublish()?;
        assert!(registry.path("vol").is_file());
        drop(registry);

        let recovered = Registry::recover(root.path())?;
        let mut retry = recovered.lock("vol", "/new").await;
        assert!(retry.unpublish().is_err());
        assert!(retry.prepare(false).is_err());
        assert!(recovered.path("vol").exists());
        Ok(())
    }

    #[tokio::test]
    async fn recovered_server_distinguishes_interruption_from_reported_failure() -> Result<()> {
        for (id, legacy, failed, blocked) in [
            ("vol", false, true, true),
            ("vol", false, false, false),
            ("vol", true, false, false),
            ("ro:acct/container/image", false, true, false),
        ] {
            let root = tempfile::tempdir()?;
            let registry = Registry::recover(root.path())?;
            let mut volume = registry.lock(id, "/new").await;
            attach_sleep(&mut volume)?;
            let p = volume.record.as_mut().unwrap();
            let mut child = DetachedChild(p.child.take().unwrap());
            if legacy {
                p.receipt = None;
                registry.save(p)?;
            } else if failed {
                registry.receipt(p.receipt.unwrap()).failed()?;
            }
            drop(volume);
            drop(registry);
            let recovered = Registry::recover(root.path())?;
            let mut retry = recovered.lock(id, "/new").await;
            assert_eq!(retry.unpublish().is_err(), blocked);
            assert_eq!(recovered.path(id).is_file(), blocked);
            assert!(child.0.try_wait()?.unwrap().success());
        }
        Ok(())
    }

    #[tokio::test]
    async fn reboot_allows_local_republish_unless_child_reported_failure() -> Result<()> {
        for failed in [false, true] {
            let root = tempfile::tempdir()?;
            let registry = Registry::recover(root.path())?;
            let mut volume = registry.lock("vol", "/old").await;
            attach_sleep(&mut volume)?;
            let p = volume.record.as_mut().unwrap();
            let mut child = DetachedChild(p.child.take().unwrap());
            child.0.kill()?;
            child.0.wait()?;
            p.boot_id = "previous".into();
            if failed {
                registry.receipt(p.receipt.unwrap()).failed()?;
            }
            registry.save(p)?;
            drop(volume);
            drop(registry);

            let recovered = Registry::recover(root.path())?;
            let mut retry = recovered.lock("vol", "/new").await;
            if failed {
                assert!(retry.prepare(true).is_err());
                assert!(retry.record.as_ref().unwrap().reconciliation_required);
            } else {
                attach_sleep(&mut retry)?;
                retry.teardown_with(|_, _, _| Ok(()))?;
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn replacement_stops_idle_servers_and_recognizes_active_mounts() -> Result<()> {
        let root = tempfile::tempdir()?;
        let registry = Registry::recover(root.path())?;
        let mut volume = registry.lock("vol", "/target").await;
        attach_sleep(&mut volume)?;
        let p = volume.record.as_ref().unwrap();
        let mut entry = mount::MountEntry {
            mountpoint: "/other".into(),
            source: p.device.clone(),
            fstype: "ext4".into(),
            super_opts: String::new(),
        };
        assert!(p.in_use(std::slice::from_ref(&entry)));
        entry.source = "/dev/other".into();
        entry.mountpoint = p.target.clone();
        assert!(p.in_use(&[entry]));
        assert!(!p.in_use(&[]));
        drop(volume);
        registry.shutdown().await;
        assert!(!registry.path("vol").exists());
        assert!(registry.lock("vol", "/target").await.record.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn legacy_overlay_is_readopted_once() -> Result<()> {
        let root = tempfile::tempdir()?;
        let registry = Registry::recover(root.path())?;
        let target = root.path().join("mount").to_string_lossy().into_owned();
        let meta = mount::VolumeMeta {
            volume_id: "vol".into(),
            device: "/dev/nbd9".into(),
            pid: 4242,
            nbd: true,
            overlay: Some(mount::overlay_dirs(&target, None, "vol")),
        };
        mount::write_volume_meta(&target, &meta)?;
        registry.readopt_targets(vec![
            target.clone(),
            target.clone(),
            "/nonexistent/mount".into(),
        ])?;
        assert!(registry.path("vol").is_file());
        assert!(!mount::meta_path(&target).exists());
        assert_eq!(registry.volumes.lock().unwrap().len(), 1);
        let volume = registry.lock("vol", &target).await;
        let p = volume.record.as_ref().unwrap();
        assert!(p.child.is_none());
        assert_eq!(
            (&p.target, &p.device, p.pid, &p.overlay),
            (&target, &meta.device, meta.pid, &meta.overlay)
        );
        Ok(())
    }

    #[test]
    fn mapper_ownership_requires_expected_luks_backing() -> Result<()> {
        let root = tempfile::tempdir()?;
        let dm = root.path().join("dm-3");
        fs::create_dir_all(dm.join("dm"))?;
        fs::create_dir_all(dm.join("slaves/nbd9"))?;
        fs::write(dm.join("dm/name"), encryption::instance("vol", ""))?;
        fs::write(dm.join("dm/uuid"), "CRYPT-LUKS2-abc")?;
        assert!(mapper_backing(root.path(), "other")?.is_none());
        assert!(mapper_exists(root.path(), "vol", "/dev/nbd9")?);
        assert!(mapper_exists(root.path(), "vol", "/dev/nbd8").is_err());
        fs::write(dm.join("dm/uuid"), "unrelated")?;
        assert!(mapper_exists(root.path(), "vol", "/dev/nbd9").is_err());
        fs::remove_file(dm.join("dm/name"))?;
        assert!(mapper_backing(root.path(), "vol")?.is_none());
        fs::create_dir(dm.join("dm/name"))?;
        assert!(mapper_backing(root.path(), "vol").is_err());
        Ok(())
    }

    #[tokio::test]
    async fn restart_retains_mounted_target_after_server_exit() -> Result<()> {
        let root = tempfile::tempdir()?;
        let registry = Registry::recover(root.path())?;
        let mut volume = registry.lock("vol", "/workload").await;
        attach_sleep(&mut volume)?;
        let p = volume.record.as_mut().unwrap();
        let mounts = [mount::MountEntry {
            mountpoint: p.target.clone(),
            source: p.device.clone(),
            fstype: "ext4".into(),
            super_opts: String::new(),
        }];
        p.stop(Duration::from_secs(5))?;
        assert!(!p.live(&mounts)?);
        drop(volume);
        drop(registry);

        let recovered = Registry::recover_with_mounts(root.path(), &mounts)?;
        let retry = recovered.lock("vol", "/workload").await;
        let retained = retry
            .record
            .as_ref()
            .context("mounted volume was cleaned up")?;
        assert!(!retained.tearing_down);
        assert!(recovered.path("vol").is_file());
        Ok(())
    }

    #[tokio::test]
    async fn mounted_device_must_have_a_live_verified_server() -> Result<()> {
        let root = tempfile::tempdir()?;
        let registry = Registry::recover(root.path())?;
        let mut volume = registry.lock("vol", "/new").await;
        attach_sleep(&mut volume)?;
        let p = volume.record.as_mut().unwrap();
        let mounts = [mount::MountEntry {
            mountpoint: p.target.clone(),
            source: p.device.clone(),
            fstype: "ext4".into(),
            super_opts: String::new(),
        }];
        assert!(p.live(&mounts)?);
        let mut child = DetachedChild(p.child.take().unwrap());
        assert!(p.live(&mounts)?);
        p.started = Some(p.started.unwrap() + 1);
        assert!(!p.live(&mounts)?);
        p.started = None;
        p.receipt = None;
        assert!(p.live(&mounts).is_err());
        assert!(volume.teardown_with(|_, _, _| Ok(())).is_err());
        assert!(registry.path("vol").exists());
        assert!(child.0.try_wait()?.is_none());
        child.0.kill()?;
        child.0.wait()?;
        volume.teardown_with(|_, _, _| Ok(()))?;
        assert!(!registry.path("vol").exists());
        Ok(())
    }

    #[tokio::test]
    async fn reboot_retains_unverified_scratch_without_touching_current_resources() -> Result<()> {
        let root = tempfile::tempdir()?;
        let target = root.path().join("mount").to_string_lossy().into_owned();
        let dirs = mount::overlay_dirs(&target, root.path().to_str(), "vol");
        for dir in [&dirs.upper, &dirs.work, &dirs.lower] {
            fs::create_dir_all(dir)?;
        }
        let data = Path::new(&dirs.upper).join("keep");
        fs::write(&data, b"new owner")?;
        let registry = Registry::recover(root.path())?;
        let mut volume = registry.lock("vol", &target).await;
        attach_sleep(&mut volume)?;
        let p = volume.record.as_mut().unwrap();
        let mut child = DetachedChild(p.child.take().unwrap());
        p.boot_id = "previous".into();
        p.overlay = Some(dirs.clone());
        registry.save(p)?;
        drop(volume);
        drop(registry);

        let recovered = Registry::recover(root.path())?;
        let retry = recovered.lock("vol", &target).await;
        assert!(retry.record.is_none());
        assert!(!recovered.path("vol").exists());
        let retained = fs::read_dir(root.path())?
            .filter_map(|e| e.ok().map(|entry| entry.path()))
            .find(|path| path.extension().is_some_and(|ext| ext == "scratch-pending"))
            .context("missing retained scratch record")?;
        let old: Published = serde_json::from_reader(File::open(&retained)?)?;
        assert_eq!(old.overlay.as_ref(), Some(&dirs));
        drop(retry);
        drop(recovered);

        let restarted = Registry::recover(root.path())?;
        let mut retry = restarted.lock("vol", &target).await;
        retry.prepare(false)?;
        let fresh = dirs.clone().fresh_scratch()?;
        assert_ne!(fresh.scratch_root, dirs.scratch_root);
        assert_eq!(
            Path::new(fresh.scratch_root.as_ref().unwrap()).parent(),
            Some(root.path())
        );
        retry.attach(Some(fresh.clone()), false, || {
            let child = Command::new("sleep")
                .arg("60")
                .stdin(Stdio::piped())
                .spawn()?;
            Ok((child, |_: &mut Child| Ok("/dev/nbd9".into())))
        })?;
        let new: Published = serde_json::from_reader(File::open(restarted.path("vol"))?)?;
        assert_eq!(new.overlay, Some(fresh));
        retry
            .record
            .as_mut()
            .unwrap()
            .stop(Duration::from_secs(5))?;
        assert!(retained.is_file());
        assert_eq!(fs::read(&data)?, b"new owner");
        assert!(Path::new(&dirs.lower).is_dir());
        assert!(child.0.try_wait()?.is_none());
        child.0.kill()?;
        child.0.wait()?;
        Ok(())
    }

    #[tokio::test]
    async fn failed_close_retains_child_and_retry_state() -> Result<()> {
        let root = tempfile::tempdir()?;
        let registry = Registry::recover(root.path())?;
        attach_sleep(&mut registry.lock("vol", "/new").await)?;
        registry.lock("vol", "/old").await.unpublish()?;
        let mut volume = registry.lock("vol", "/new").await;
        assert!(volume
            .teardown_with(|_, _, _| anyhow::bail!("busy"))
            .is_err());
        let p: Published = serde_json::from_reader(File::open(registry.path("vol"))?)?;
        assert!(p.tearing_down);
        assert!(!volume.published(true)?);
        let child = volume.record.as_mut().unwrap().child.as_mut().unwrap();
        assert!(child.try_wait()?.is_none());
        volume.teardown_with(|_, _, _| Ok(()))?;
        drop(volume);
        assert!(!registry.path("vol").exists());
        assert!(registry.volumes.lock().unwrap().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn restart_reconciles_unmounted_records_without_a_target_directory() -> Result<()> {
        let root = tempfile::tempdir()?;
        for (tearing_down, unidentified) in [(false, false), (true, false), (false, true)] {
            let registry = Registry::recover(root.path())?;
            let mut volume = registry.lock("vol", "/not-mounted").await;
            attach_sleep(&mut volume)?;
            let mut child = DetachedChild(volume.record.as_mut().unwrap().child.take().unwrap());
            if tearing_down {
                let _ = volume.teardown_with(|_, _, _| anyhow::bail!("busy"));
            }
            if unidentified {
                let p = volume.record.as_mut().unwrap();
                p.device.clear();
                registry.save(p)?;
            } else {
                registry
                    .receipt(volume.record.as_ref().unwrap().receipt.unwrap())
                    .complete()?;
            }
            drop(volume);
            drop(registry);
            let recovered = Registry::recover(root.path())?;
            // Recovery returns with the stale guard already held. No
            // background task has had a chance to run on this runtime yet.
            let mut retry = Box::pin(recovered.lock("vol", "/new"));
            assert!(futures::poll!(&mut retry).is_pending());
            if unidentified {
                assert_discovery_blocked(&recovered).await?;
            }
            let unrelated = recovered.lock("other", "/other").await;
            drop(unrelated);
            assert!(retry.await.record.is_none());
            assert!(!recovered.path("vol").exists());
            assert!(child.0.try_wait()?.unwrap().success());
        }
        Ok(())
    }
}
