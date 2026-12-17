use super::proto::{Binding, Enrollment, Proof};
use anyhow::{ensure, Context, Result};
use prost::Message;
use ring::{digest, signature};
use std::process::Stdio;
use tokio::{
    fs,
    process::{Child, Command},
    time::{timeout_at, Instant},
};

pub(super) fn challenge(nonce: &[u8], binding: &Binding) -> [u8; 32] {
    let mut hash = digest::Context::new(&digest::SHA256);
    hash.update(b"ublk-azblob/quote/v1");
    hash.update(nonce);
    hash.update(&binding.encode_to_vec());
    hash.finish().as_ref().try_into().unwrap()
}

async fn wait_for_quote(child: &mut Child, deadline: Instant) -> Result<()> {
    let status = match timeout_at(deadline, child.wait()).await {
        Ok(status) => status.context("wait for tpm2_quote")?,
        Err(_) => {
            child.kill().await.context("kill and reap tpm2_quote")?;
            anyhow::bail!("tpm2_quote timed out");
        }
    };
    ensure!(status.success(), "TPM quote failed ({status})");
    Ok(())
}

pub(super) async fn quote(
    handle: &str,
    nonce: &[u8],
    binding: Binding,
    deadline: Instant,
) -> Result<Proof> {
    let handle = u32::from_str_radix(handle.strip_prefix("0x").unwrap_or(handle), 16)?;
    ensure!(handle >> 24 == 0x81, "expected a persistent TPM AK handle");
    let dir = tempfile::tempdir()?;
    let msg = dir.path().join("quote");
    let sig = dir.path().join("signature");
    let qualification = challenge(nonce, &binding)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    let mut child = Command::new("tpm2_quote")
        .args([
            "-c",
            &format!("0x{handle:08x}"),
            "-g",
            "sha256",
            "-l",
            "sha256:0,2,4,7",
            "-f",
            "plain",
            "-q",
            &qualification,
            "-m",
        ])
        .arg(&msg)
        .arg("-s")
        .arg(&sig)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .context("run tpm2_quote")?;
    wait_for_quote(&mut child, deadline).await?;
    Ok(Proof {
        binding: Some(binding),
        quote: timeout_at(deadline, fs::read(msg)).await??,
        signature: timeout_at(deadline, fs::read(sig)).await??,
    })
}

pub(super) fn verify(proof: &Proof, expected: &[u8; 32], trusted: &Enrollment) -> Result<()> {
    signature::UnparsedPublicKey::new(&signature::RSA_PKCS1_2048_8192_SHA256, &trusted.ak_der)
        .verify(&proof.quote, &proof.signature)
        .map_err(|_| anyhow::anyhow!("invalid TPM signature"))?;
    check_fields(&proof.quote, expected, &trusted.pcr_digest)
}

fn check_fields(quote: &[u8], expected: &[u8; 32], pcr_digest: &[u8]) -> Result<()> {
    // Accept only the TPM 2.0 TPMS_ATTEST layout for a SHA256-named AK,
    // 32-byte qualifying data and one SHA256 PCR selection (0,2,4,7).
    // The signed clockInfo and firmwareVersion occupy 17 + 8 bytes.
    ensure!(
        quote.len() == 145 && &quote[..10] == b"\xffTCG\x80\x18\x00\x22\x00\x0b",
        "unexpected TPM quote layout"
    );
    ensure!(
        &quote[42..44] == b"\x00\x20" && &quote[44..76] == expected,
        "wrong TPM challenge"
    );
    ensure!(
        &quote[101..113] == b"\x00\x00\x00\x01\x00\x0b\x03\x95\x00\x00\x00\x20"
            && &quote[113..] == pcr_digest,
        "unapproved PCR selection or boot state"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn stalled_quote_is_killed_and_reaped() {
        use std::os::unix::process::ExitStatusExt;

        let mut child = Command::new("sleep")
            .arg("60")
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let deadline = Instant::now() + std::time::Duration::from_secs(1);
        let err = wait_for_quote(&mut child, deadline).await.unwrap_err();
        assert!(err.to_string().contains("timed out"));
        assert!(child.id().is_none());
        assert_eq!(
            child.try_wait().unwrap().unwrap().signal(),
            Some(libc::SIGKILL)
        );
    }

    #[test]
    fn rejects_other_banks_selections_and_replayed_quotes() {
        let mut quote = vec![0; 145];
        quote[..10].copy_from_slice(b"\xffTCG\x80\x18\x00\x22\x00\x0b");
        quote[43] = 32;
        quote[101..113].copy_from_slice(b"\x00\x00\x00\x01\x00\x0b\x03\x95\x00\x00\x00\x20");
        assert!(check_fields(&quote, &[0; 32], &[0; 32]).is_ok());
        assert!(check_fields(&quote, &[1; 32], &[0; 32]).is_err());
        assert!(check_fields(&quote, &[0; 32], &[1; 32]).is_err());
        for i in [0, 5, 9, 43, 105, 108, 112] {
            quote[i] ^= 1;
            assert!(check_fields(&quote, &[0; 32], &[0; 32]).is_err());
            quote[i] ^= 1;
        }
        assert!(check_fields(&quote[..144], &[0; 32], &[0; 32]).is_err());
    }
}
