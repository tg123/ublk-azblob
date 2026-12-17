use anyhow::{bail, ensure, Context, Result};
use azure_core::credentials::TokenCredential;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use reqwest::{redirect::Policy, Client, Url};
use serde::Deserialize;
use std::{sync::Arc, time::Duration};
use zeroize::Zeroizing;

pub(super) struct Vault {
    client: Client,
    credential: Arc<dyn TokenCredential>,
    key: String,
    scope: &'static str,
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
        let vault = Self {
            client: Client::builder()
                .https_only(true)
                .redirect(Policy::none())
                .timeout(Duration::from_secs(15))
                .build()?,
            credential,
            key: key.to_string(),
            scope: scope(key)?,
        };
        let bundle: KeyBundle = vault
            .authorize(vault.client.get(format!("{key}?api-version=7.4")))
            .await?
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(
            bundle.key.kid == key
                && bundle.key.kty == "RSA-HSM"
                && ["wrapKey", "unwrapKey"].iter().all(|op| bundle
                    .key
                    .key_ops
                    .iter()
                    .any(|k| k == op)),
            "broker requires a version-pinned RSA-HSM key with wrapKey and unwrapKey"
        );
        Ok(vault)
    }

    async fn authorize(&self, request: reqwest::RequestBuilder) -> Result<reqwest::RequestBuilder> {
        let token = self.credential.get_token(&[self.scope], None).await?;
        Ok(request.bearer_auth(token.token.secret()))
    }

    async fn operation(&self, action: &str, input: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        let value = Zeroizing::new(URL_SAFE_NO_PAD.encode(input));
        let request = self
            .client
            .post(format!("{}/{action}?api-version=7.4", self.key))
            .json(&serde_json::json!({"alg":"RSA-OAEP-256", "value":value.as_str()}));
        let response = self.authorize(request).await?.send().await?;
        let result: OperationResult = check_response(action, response)?.json().await?;
        let encoded = Zeroizing::new(result.value);
        Ok(Zeroizing::new(URL_SAFE_NO_PAD.decode(encoded.as_bytes())?))
    }
}

#[tonic::async_trait]
impl super::Wrapper for Vault {
    async fn wrap(&self, input: &[u8]) -> Result<Vec<u8>> {
        Ok(self.operation("wrapkey", input).await?.to_vec())
    }

    async fn unwrap(&self, input: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        self.operation("unwrapkey", input).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
