use anyhow::{bail, ensure, Context, Result};
use azure_core::credentials::TokenCredential;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use reqwest::{redirect::Policy, Client, Url};
use ring::{digest, signature};
use serde::Deserialize;
use std::{sync::Arc, time::Duration};
use zeroize::Zeroizing;

pub(super) struct Vault {
    client: Client,
    credential: Arc<dyn TokenCredential>,
    key: String,
    scope: &'static str,
    public: signature::RsaPublicKeyComponents<Vec<u8>>,
}

const ENVELOPE: &[u8] = b"ublk-azblob/envelope/v1\0";

// OAEP alone cannot prove who issued the ciphertext. Both the ciphertext
// and PSS signature are exactly one modulus wide for the pinned RSA key.
fn verify_envelope<'a>(
    public: &signature::RsaPublicKeyComponents<Vec<u8>>,
    envelope: &'a [u8],
) -> Result<&'a [u8]> {
    let width = public.n.len();
    ensure!(
        envelope.len() == ENVELOPE.len() + 2 * width && envelope.starts_with(ENVELOPE),
        super::Denied("invalid envelope format")
    );
    let (message, sig) = envelope.split_at(ENVELOPE.len() + width);
    public
        .verify(&signature::RSA_PSS_2048_8192_SHA256, message, sig)
        .map_err(|_| super::Denied("invalid envelope signature"))?;
    Ok(&message[ENVELOPE.len()..])
}

fn scope(key: &str) -> Result<&'static str> {
    let url = Url::parse(key)?;
    let host = url.host_str().context("missing vault host")?;
    let parts: Vec<_> = url.path().split('/').collect();
    ensure!(
        url.scheme() == "https"
            && key == format!("https://{host}{}", url.path())
            && parts.len() == 4
            && parts[1] == "keys"
            && !parts[2].is_empty()
            && parts[2]
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            && parts[3].len() == 32
            && parts[3].bytes().all(|b| b.is_ascii_hexdigit()),
        "expected versioned Azure key URL https://<vault>/keys/<name>/<version>"
    );
    match host.split_once('.') {
        Some(("", _)) => bail!("empty vault name"),
        Some((_, "vault.azure.net")) => Ok("https://vault.azure.net/.default"),
        Some((_, "managedhsm.azure.net")) => Ok("https://managedhsm.azure.net/.default"),
        _ => bail!("expected Azure Key Vault or Managed HSM host"),
    }
}

#[derive(Deserialize)]
struct KeyBundle {
    key: PublicKey,
}

#[derive(Deserialize)]
struct PublicKey {
    kty: String,
    kid: String,
    key_ops: Vec<String>,
    n: String,
    e: String,
}

#[derive(Deserialize)]
struct OperationResult {
    value: String,
}

fn check_response(action: &str, response: reqwest::Response) -> Result<reqwest::Response> {
    // A malformed client envelope is a rejection, not a retryable vault outage.
    if action == "unwrapkey" && response.status() == reqwest::StatusCode::BAD_REQUEST {
        return response
            .error_for_status()
            .context(super::Denied("invalid wrapped key"));
    }
    Ok(response.error_for_status()?)
}

impl Vault {
    pub(super) async fn new(key: &str, credential: Arc<dyn TokenCredential>) -> Result<Self> {
        let scope = scope(key)?;
        let client = Client::builder()
            .https_only(true)
            .redirect(Policy::none())
            .timeout(Duration::from_secs(15))
            .build()?;
        let token = credential.get_token(&[scope], None).await?;
        let bundle: KeyBundle = client
            .get(format!("{key}?api-version=7.4"))
            .bearer_auth(token.token.secret())
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(
            bundle.key.kid == key
                && bundle.key.kty == "RSA-HSM"
                && ["wrapKey", "unwrapKey", "sign"].iter().all(|op| bundle
                    .key
                    .key_ops
                    .iter()
                    .any(|k| k == op)),
            "broker requires a version-pinned RSA-HSM key with wrapKey, unwrapKey and sign"
        );
        let public = signature::RsaPublicKeyComponents {
            n: URL_SAFE_NO_PAD.decode(bundle.key.n)?,
            e: URL_SAFE_NO_PAD.decode(bundle.key.e)?,
        };
        ensure!(
            matches!(public.n.len(), 256 | 384 | 512),
            "unsupported RSA-HSM modulus"
        );
        Ok(Self {
            client,
            credential,
            key: key.to_string(),
            scope,
            public,
        })
    }

    async fn operation(&self, action: &str, alg: &str, input: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        let value = Zeroizing::new(URL_SAFE_NO_PAD.encode(input));
        let token = self.credential.get_token(&[self.scope], None).await?;
        let request = self
            .client
            .post(format!("{}/{action}?api-version=7.4", self.key))
            .bearer_auth(token.token.secret())
            .json(&serde_json::json!({"alg":alg, "value":value.as_str()}));
        let response = request.send().await?;
        let result: OperationResult = check_response(action, response)?.json().await?;
        let encoded = Zeroizing::new(result.value);
        Ok(Zeroizing::new(URL_SAFE_NO_PAD.decode(encoded.as_bytes())?))
    }
}

#[tonic::async_trait]
impl super::Wrapper for Vault {
    async fn wrap(&self, input: &[u8]) -> Result<Vec<u8>> {
        let wrapped = self.operation("wrapkey", "RSA-OAEP-256", input).await?;
        let mut envelope = ENVELOPE.to_vec();
        envelope.extend_from_slice(&wrapped);
        let hash = digest::digest(&digest::SHA256, &envelope);
        let sig = self.operation("sign", "PS256", hash.as_ref()).await?;
        envelope.extend_from_slice(&sig);
        // Never provision a disk that the configured key cannot reopen.
        verify_envelope(&self.public, &envelope)
            .map_err(|_| anyhow::anyhow!("HSM returned an invalid signed envelope"))?;
        Ok(envelope)
    }

    async fn unwrap(&self, input: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        let ciphertext = verify_envelope(&self.public, input)?;
        self.operation("unwrapkey", "RSA-OAEP-256", ciphertext)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_signed_envelopes_reach_unwrap() {
        // Disposable RSA-2048 public modulus and PS256 signature over the
        // versioned prefix and a 256-byte sample ciphertext.
        let public = signature::RsaPublicKeyComponents {
            n: URL_SAFE_NO_PAD.decode("mS1NcfDbWpM13ZEm-CzW5ppwTrKcG5f5ICt2RpSA7OJMrGsnNOrkD4kkNXJT780tjw5hCrll1O1W916Bc7WSDtc0vwsq9EKJSmZZsXqw7bndA6JW-WG_u5EEDnLIOLJdFmgf3ydYfDdajYd9MNx0Ou9lZBKeM40RLP0FYty81yWTo8D2HkSepJW0smG91tTfFj0UAHtwzMiFYhjCdh8GE4NCmDVBPZlBBmdao4JkraSZhGWt__hi6n_VUqVUSSLz8hfqmDckiOBL-TCNR3C_bt29AtUCNBPrgEE9z3Q-6RVxpUU0ZQrMs7EJXd0zlh7_230i4WlpGCrjBhV1cIkh2Q").unwrap(),
            e: vec![1,0,1],
        };
        let ciphertext: Vec<u8> = (0..=255).collect();
        let mut envelope = ENVELOPE.to_vec();
        envelope.extend_from_slice(&ciphertext);
        assert!(verify_envelope(&public, &ciphertext).is_err());
        assert!(verify_envelope(&public, &envelope).is_err());
        envelope.extend(URL_SAFE_NO_PAD.decode("XxMMwN2RmFomAcRMBriZ-oarMpPZnjOkuDdlTgGi2ZCEqxLbTvWFWPwdXg9dDGoLRaK0pQx4H9owWrf8m6Y4Zbh6ky8iBfRc9oMOZlAuboZGsSS5bY4Hlkg2hWgQkr8zcdkMDytQ9zu_mro1qvgEGO6hBvXvInNgG5qrn0V1712cWQyvjLCyVFtZIWjSrjjVUDUdHqempBrrY9TT5kn-GrbMjQsyxWu57ju7p1WYY9OlDnZSZ2RSgZZQKmp_9zXIWaimvbDul9o_TFUsSJk2yaPlRdSDazjDkFTcU96PJd8yMs_K9BGJEzi1cDh358XnsyL1wFVv3USy8Cnp-RBl_Q").unwrap());
        assert_eq!(verify_envelope(&public, &envelope).unwrap(), ciphertext);
        for index in [0, ENVELOPE.len(), envelope.len() - 1] {
            envelope[index] ^= 1;
            let error = verify_envelope(&public, &envelope).unwrap_err();
            assert_eq!(
                super::super::release_status(error).code(),
                tonic::Code::PermissionDenied
            );
            envelope[index] ^= 1;
        }
    }

    #[test]
    fn vault_outages_are_not_enrollment_failures() {
        use tonic::{codegen::http::Response, Code};

        for (status, expected) in [
            (400, Code::PermissionDenied),
            (429, Code::Unavailable),
            (503, Code::Unavailable),
        ] {
            let response = Response::builder().status(status).body("").unwrap();
            let error = check_response("unwrapkey", response.into()).unwrap_err();
            assert_eq!(super::super::release_status(error).code(), expected);
        }
    }

    #[test]
    fn only_versioned_azure_keys_receive_tokens() {
        let path = "/keys/disk/0123456789abcdef0123456789abcdef";
        for domain in ["vault", "managedhsm"] {
            let key = format!("https://example.{domain}.azure.net{path}");
            assert_eq!(
                scope(&key).unwrap(),
                format!("https://{domain}.azure.net/.default")
            );
            assert!(scope(&format!("{key}?other=true")).is_err());
        }
        for host in [
            "http://example.vault.azure.net",
            "https://example.vault.azure.net.invalid",
            "https://user@example.vault.azure.net",
            "https://example.com",
        ] {
            assert!(scope(&format!("{host}{path}")).is_err());
        }
        assert!(scope("https://example.vault.azure.net/keys/disk").is_err());
    }
}
