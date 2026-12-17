//! LUKS sits above the raw ublk/NBD device, including its disk cache.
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
    process::{Command, Stdio},
};

const HEADER: u64 = 16 * 1024 * 1024;
const TOKEN: &str = "ublk-azblob";
pub const MAPPER_PREFIX: &str = "/dev/mapper/ublk-azblob-";

pub fn instance(volume: &str, snapshot: &str) -> String {
    let id = format!("{volume}\0{snapshot}");
    format!(
        "ublk-azblob-{}",
        URL_SAFE_NO_PAD.encode(digest(&SHA256, id.as_bytes()))
    )
}

pub fn enabled(ctx: &HashMap<String, String>) -> Result<bool> {
    match ctx.get("encryption").map(String::as_str) {
        None | Some("none") => Ok(false),
        Some("luks2") => Ok(true),
        _ => bail!("encryption must be none or luks2"),
    }
}

pub fn backing_size(size: u64) -> Result<u64> {
    ensure!(
        size > 0,
        "encrypted volume requires nonzero usable capacity"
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

pub fn check_memory() -> Result<()> {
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
            let log = Command::new("dmesg")
                .args(["--kernel", "--notime", "--nopager"])
                .output()?;
            ensure!(
                log.status.success() && sme_active(&String::from_utf8_lossy(&log.stdout)),
                "no active AMD SME kernel boot record"
            );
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

fn envelope(
    device: &str,
    may_format: bool,
    verify_blank: impl FnOnce() -> Result<()>,
) -> Result<(Vec<u8>, bool)> {
    let probe = Command::new("blkid")
        .args(["-p", "-s", "TYPE", "-o", "value", device])
        .output()?;
    match probe.status.code() {
        Some(0) if probe.stdout == b"crypto_LUKS\n" => {
            read_token(device)?.unlock_request(may_format)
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
            verify_blank()?;
            Ok((Vec::new(), true))
        }
        _ => bail!("expected a LUKS2 device; refusing to overwrite unknown data"),
    }
}

fn initialize(device: &str, key: &keys::Unlock) -> Result<()> {
    let token = Token {
        kind: TOKEN.into(),
        keyslots: vec!["0".into()],
        wrapped: STANDARD.encode(&key.wrapped),
        mkfs_pending: true,
    };
    // The input is 256 random bits, not a human password. Avoid cryptsetup's
    // RAM-sized Argon2 benchmark inside the node plugin.
    cryptsetup(
        &[
            "luksFormat",
            "--batch-mode",
            "--type",
            "luks2",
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
    write_token(device, &token)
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
    readonly: bool,
    may_format: bool,
    verify_blank: impl FnOnce() -> Result<()>,
) -> Result<(String, bool)> {
    let (wrapped, mkfs_pending) = envelope(device, may_format && !readonly, verify_blank)?;
    let fresh = wrapped.is_empty();
    let key = tokio::runtime::Handle::current().block_on(keys::unlock(
        node.to_owned(),
        volume.strip_prefix("ro:").unwrap_or(volume).to_owned(),
        wrapped,
    ))?;
    if fresh {
        initialize(device, &key)?;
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
        assert!(!enabled(&ctx).unwrap());
        ctx.insert("encryption".into(), "luks".into());
        assert!(enabled(&ctx).is_err());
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
        initialize(path, &key)?;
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
        let unexpected = || panic!("must not check blank storage on an existing volume");
        assert!(envelope(path, false, unexpected).is_err());
        assert!(envelope(path, true, || bail!("wrong endpoint")).is_err());
        assert_eq!(envelope(path, true, || Ok(())).unwrap(), (vec![], true));
        f.as_file().write_all_at(&[1], 4096).unwrap();
        assert!(envelope(path, true, unexpected).is_err());
        f.as_file().write_all_at(&[0], 4096).unwrap();
        let key = keys::Unlock {
            secret: zeroize::Zeroizing::new(rand::random::<[u8; 32]>().to_vec()),
            wrapped: vec![42; 256],
        };
        initialize(path, &key).unwrap();
        assert!(envelope(path, false, unexpected).is_err());
        assert_eq!(
            envelope(path, true, unexpected).unwrap(),
            (key.wrapped.clone(), true)
        );
        finish_initialization(path, path).unwrap();
        for may_format in [true, false] {
            assert_eq!(
                envelope(path, may_format, unexpected).unwrap(),
                (key.wrapped.clone(), false)
            );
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
