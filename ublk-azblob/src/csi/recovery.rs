//! Node-private journal. A live mount is evidence of a successful publish,
//! not the inventory of devices that need cleanup.

use super::{encryption, mount};
use anyhow::{ensure, Context, Result};
use std::collections::HashMap;
use std::fs::{self, File};
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::process::Child;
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
    tearing_down: bool,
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
        if fs::read_to_string(dm.join("dm/name"))?.trim() != name {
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
    if exe.file_name()? == "ublk-azblob" && cmd.split(|&c| c == 0).nth(1)? == b"run" {
        Some(started)
    } else {
        None
    }
}

impl Published {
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

    fn stop(&mut self) -> Result<()> {
        if let Some(child) = &mut self.child {
            // Once reaped by try_wait(), the numeric PID is unsafe to signal.
            if child.try_wait()?.is_none() {
                mount::signal_pid(child.id(), libc::SIGINT);
                child.wait()?;
            }
        } else if let Some(started) = self.started {
            mount::stop_recovered(self.pid, started)?;
        } else {
            warn!(
                pid = self.pid,
                "legacy sidecar has no process identity; not signalling bare PID"
            );
        }
        Ok(())
    }
}

pub(super) struct Registry {
    volumes: HashMap<String, Published>,
    root: PathBuf,
    dir: File,
    boot_id: String,
}

impl Registry {
    pub fn recover(root: &Path) -> Result<Self> {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(root)?;
        let dir = File::open(root)?;
        dir.try_lock().context("lock node recovery directory")?;
        let mut registry = Self {
            volumes: HashMap::new(),
            root: root.to_owned(),
            dir,
            boot_id: fs::read_to_string("/proc/sys/kernel/random/boot_id")?,
        };
        let mounts = mount::mounts()?;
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
            if p.boot_id != registry.boot_id {
                // Kernel mounts, processes and mappings do not survive reboot.
                fs::remove_file(path)?;
                continue;
            }
            let id = p.volume_id.clone();
            let live = !p.tearing_down
                && match p.mounted(&mounts) {
                    Ok(mounted) => mounted,
                    Err(e) => {
                        warn!(volume_id = %id, error = %e, "cannot verify mount ownership; retaining journal");
                        registry.volumes.insert(id, p);
                        continue;
                    }
                };
            registry.volumes.insert(id.clone(), p);
            if !live {
                if let Err(e) = registry.teardown(&id) {
                    warn!(volume_id = %id, error = %e, "cleanup pending; will retry on next request");
                }
            }
        }
        registry.readopt_targets(mount::our_target_mounts(&mounts))?;
        Ok(registry)
    }

    // Older releases only wrote a sidecar next to the live target.
    fn readopt_targets(&mut self, targets: Vec<String>) -> Result<()> {
        for target in targets {
            let Some(meta) = mount::read_volume_meta(&target) else {
                continue;
            };
            if self.volumes.contains_key(&meta.volume_id) {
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
                tearing_down: false,
            };
            self.save(&p)?;
            mount::remove_volume_meta(&p.target);
            self.volumes.insert(p.volume_id.clone(), p);
        }
        Ok(())
    }

    fn path(&self, volume: &str) -> PathBuf {
        self.root
            .join(format!("{}.json", encryption::instance(volume, "")))
    }

    fn save(&self, p: &Published) -> Result<()> {
        let file = tempfile::NamedTempFile::new_in(&self.root)?;
        serde_json::to_writer(file.as_file(), p)?;
        file.as_file().sync_all()?;
        file.persist(self.path(&p.volume_id))?;
        self.dir.sync_all()?;
        Ok(())
    }

    pub fn published(&self, id: &str, target: &str, encrypted: bool) -> Result<bool> {
        let Some(p) = self.volumes.get(id) else {
            return Ok(false);
        };
        if p.tearing_down || !p.mounted(&mount::mounts()?)? {
            return Ok(false);
        }
        ensure!(
            p.target == target && encrypted == p.device.starts_with(encryption::MAPPER_PREFIX),
            "volume already published with a different target or encryption mode"
        );
        Ok(true)
    }

    pub fn prepare(&mut self, id: &str, target: &str, encrypted: bool) -> Result<()> {
        if self.volumes.contains_key(id) {
            self.teardown(id)?;
        }
        ensure!(
            !self.volumes.values().any(|p| p.target == target)
                && !mount::mounts()?.iter().any(|m| m.mountpoint == target),
            "target already in use"
        );
        if encrypted {
            ensure!(
                mapper_backing(Path::new("/sys/block"), id)?.is_none(),
                "mapper already in use"
            );
        }
        Ok(())
    }

    pub fn attach(
        &mut self,
        id: &str,
        target: &str,
        overlay: Option<mount::OverlayDirs>,
        encrypted: bool,
        child: Child,
        discover: impl FnOnce(&mut Child) -> Result<String>,
    ) -> Result<String> {
        let pid = child.id();
        let mut p = Published {
            child: Some(child),
            pid,
            started: None,
            boot_id: self.boot_id.clone(),
            volume_id: id.to_owned(),
            target: target.to_owned(),
            device: String::new(),
            raw_device: None,
            overlay,
            tearing_down: false,
        };
        let result = (|| {
            p.started = Some(mount::start_time(pid)?);
            self.save(&p)?;
            let child = p.child.as_mut().unwrap();
            let raw = discover(child)?;
            mount::drain_child_output(child);
            if encrypted {
                p.device = mapper(id);
                p.raw_device = Some(raw.clone());
            } else {
                p.device = raw.clone();
            }
            self.save(&p)?;
            Ok(raw)
        })();
        if result.is_err() {
            // No activation has been attempted yet.
            p.stop()?;
            self.forget(id)?;
        } else {
            self.volumes.insert(id.to_owned(), p);
        }
        result
    }

    fn forget(&self, id: &str) -> Result<()> {
        match fs::remove_file(self.path(id)) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            result => {
                result?;
                self.dir.sync_all()?;
                Ok(())
            }
        }
    }

    pub fn unpublish(&mut self, id: &str, target: &str) -> Result<()> {
        if self.volumes.get(id).is_some_and(|p| p.target == target) {
            return self.teardown(id);
        }
        ensure!(
            !mount::mounts()?.iter().any(|m| m.mountpoint == target),
            "target mounted without matching volume ownership"
        );
        Ok(())
    }

    /// Leave the entry in place on *any* error. In particular the child must
    /// continue serving a busy overlay lower or an unlocked mapper.
    pub fn teardown(&mut self, id: &str) -> Result<()> {
        self.teardown_with(id, |device, raw| {
            if mapper_exists(Path::new("/sys/block"), id, raw)? {
                encryption::close(device)?;
            }
            Ok(())
        })
    }

    fn teardown_with(
        &mut self,
        id: &str,
        close: impl FnOnce(&str, &str) -> Result<()>,
    ) -> Result<()> {
        self.volumes.get_mut(id).unwrap().tearing_down = true;
        let p = &self.volumes[id];
        self.save(p)?;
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
                close(&p.device, raw)?;
            }
        }
        info!(volume_id = id, pid = p.pid, "stopping device");
        let p = self.volumes.get_mut(id).unwrap();
        p.stop()?;
        self.forget(id)?;
        self.volumes.remove(id);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    #[test]
    fn legacy_overlay_is_readopted_once() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut registry = Registry::recover(root.path())?;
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
        assert_eq!(registry.volumes.len(), 1);
        let p = &registry.volumes["vol"];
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
        Ok(())
    }

    #[test]
    fn failed_close_retains_child_and_retry_state() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut registry = Registry::recover(root.path())?;
        let child = Command::new("sleep").arg("60").spawn()?;
        registry.attach("vol", "/new", None, true, child, |_| Ok("/dev/nbd9".into()))?;
        registry.unpublish("vol", "/old")?;
        assert!(registry
            .teardown_with("vol", |_, _| anyhow::bail!("busy"))
            .is_err());
        let p: Published = serde_json::from_reader(File::open(registry.path("vol"))?)?;
        assert!(p.tearing_down);
        assert!(!registry.published("vol", "/new", true)?);
        let child = registry
            .volumes
            .get_mut("vol")
            .unwrap()
            .child
            .as_mut()
            .unwrap();
        assert!(child.try_wait()?.is_none());
        registry.teardown_with("vol", |_, _| Ok(()))?;
        assert!(!registry.path("vol").exists());
        assert!(registry.volumes.is_empty());
        Ok(())
    }

    #[test]
    fn restart_reconciles_unmounted_records_without_a_target_directory() -> Result<()> {
        let root = tempfile::tempdir()?;
        for tearing_down in [false, true] {
            let mut registry = Registry::recover(root.path())?;
            let child = Command::new("sleep").arg("60").spawn()?;
            registry.attach("vol", "/not-mounted", None, true, child, |_| {
                Ok("/dev/nbd9".into())
            })?;
            let mut child = registry
                .volumes
                .get_mut("vol")
                .unwrap()
                .child
                .take()
                .unwrap();
            if tearing_down {
                let _ = registry.teardown_with("vol", |_, _| anyhow::bail!("busy"));
            }
            drop(registry);
            let recovered = Registry::recover(root.path())?;
            assert!(recovered.volumes.is_empty());
            assert!(!recovered.path("vol").exists());
            assert!(child.try_wait()?.is_some());
        }
        Ok(())
    }
}
