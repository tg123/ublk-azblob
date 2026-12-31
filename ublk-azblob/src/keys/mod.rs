//! TPM-gated key release. Only the broker talks to Azure Key Vault.
mod attestation;
pub mod bitlocker;
#[cfg(test)]
mod tests;
mod vault;

mod proto {
    tonic::include_proto!("azblob.keys.v1");
}

use anyhow::{ensure, Context, Result};
use azure_core::credentials::TokenCredential;
use base64::{engine::general_purpose::STANDARD, Engine};
use hpke::{
    aead::AesGcm256, kdf::HkdfSha256, kem::X25519HkdfSha256 as Kem, Deserializable,
    Kem as KemTrait, OpModeR, OpModeS, Serializable,
};
use proto::{
    approval_client::ApprovalClient,
    key_broker_client::KeyBrokerClient,
    key_broker_server::{KeyBroker, KeyBrokerServer},
    Access, Binding, Enrollment, Proof, Reply,
};
use rand::TryRngCore;
use ring::digest::{digest, SHA256};
use serde::Deserialize;
use std::{
    collections::HashMap,
    fmt,
    net::{IpAddr, Ipv6Addr, SocketAddr},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{mpsc, OwnedSemaphorePermit, Semaphore},
    time::{timeout, timeout_at, Instant},
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{
    transport::{
        Certificate, Channel, ClientTlsConfig, Endpoint, Identity, Server, ServerTlsConfig,
    },
    Request, Response, Status, Streaming,
};
use zeroize::Zeroizing;

const TIMEOUT: Duration = Duration::from_secs(60);
const MAX_RELEASES: usize = 64;
const MAX_RELEASES_PER_PEER: usize = 8;
const MAX_STREAMS_PER_CONNECTION: u32 = 8;
const INFO: &[u8] = b"ublk-azblob/unlock/v1";

#[derive(Debug, clap::Args)]
pub struct BrokerArgs {
    #[arg(long, default_value = "0.0.0.0:8443")]
    listen: SocketAddr,
    /// Versioned RSA-HSM key URL in Key Vault Premium or Managed HSM.
    #[arg(long, env = "UBLK_HSM_KEY_ID")]
    key_id: String,
    #[arg(long)]
    tls_cert: PathBuf,
    #[arg(long)]
    tls_key: PathBuf,
    /// Local JSON enrollment and volume policy. Reloaded on each request.
    #[arg(
        long,
        required_unless_present = "approval_grpc",
        conflicts_with = "approval_grpc"
    )]
    approval_file: Option<PathBuf>,
    /// HTTPS endpoint implementing azblob.keys.v1.Approval.
    #[arg(long)]
    approval_grpc: Option<String>,
    #[arg(long, requires = "approval_grpc")]
    approval_ca: Option<PathBuf>,
}

fn channel(url: &str, ca: Option<&Path>) -> Result<Channel> {
    ensure!(url.starts_with("https://"), "gRPC endpoint must use HTTPS");
    let tls = match ca {
        Some(path) => {
            ClientTlsConfig::new().ca_certificate(Certificate::from_pem(std::fs::read(path)?))
        }
        None => ClientTlsConfig::new().with_webpki_roots(),
    };
    Ok(Endpoint::from_shared(url.to_owned())?
        .tls_config(tls)?
        .connect_timeout(Duration::from_secs(10))
        .timeout(TIMEOUT)
        .connect_lazy())
}

enum Approval {
    File(PathBuf),
    Grpc(Channel),
}

// Only explicit policy and proof rejections should look like enrollment failures.
#[derive(Debug)]
struct Denied(&'static str);

impl fmt::Display for Denied {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for Denied {}

fn release_status(error: anyhow::Error) -> Status {
    if error.is::<Denied>() {
        tracing::warn!(error = %format_args!("{error:#}"), "key release denied");
        Status::permission_denied("key release denied")
    } else {
        tracing::warn!(error = %format_args!("{error:#}"), "key release unavailable");
        Status::unavailable("key release unavailable")
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rule {
    node: String,
    volumes: Vec<String>,
    #[serde(default)]
    initialize: bool,
    ak_der: String,
    pcr_digest: String,
}

impl Approval {
    async fn lookup(&self, access: &Access) -> Result<Enrollment> {
        match self {
            Self::Grpc(channel) => {
                match ApprovalClient::new(channel.clone())
                    .lookup(access.clone())
                    .await
                {
                    Err(status) if status.code() == tonic::Code::PermissionDenied => {
                        Err(status).context(Denied("approval denied"))
                    }
                    result => Ok(result.context("approval lookup")?.into_inner()),
                }
            }
            Self::File(path) => {
                let rules: Vec<Rule> = serde_json::from_slice(&tokio::fs::read(path).await?)?;
                let mut matches = rules
                    .iter()
                    .filter(|r| r.node == access.node && r.volumes.contains(&access.volume));
                let rule = matches.next().context(Denied("no matching enrollment"))?;
                ensure!(matches.next().is_none(), Denied("ambiguous enrollment"));
                ensure!(
                    !access.initialize || rule.initialize,
                    Denied("initialization not approved")
                );
                Ok(Enrollment {
                    ak_der: STANDARD.decode(&rule.ak_der)?,
                    pcr_digest: STANDARD.decode(&rule.pcr_digest)?,
                })
            }
        }
    }
}

#[tonic::async_trait]
trait Wrapper: Send + Sync {
    async fn wrap(&self, input: &[u8]) -> Result<Vec<u8>>;
    async fn unwrap(&self, input: &[u8]) -> Result<Zeroizing<Vec<u8>>>;
}

struct Broker {
    approval: Approval,
    vault: Box<dyn Wrapper>,
    releases: Arc<Semaphore>,
    peers: Mutex<HashMap<IpAddr, usize>>,
}

struct ReleasePermit {
    broker: Arc<Broker>,
    peer: IpAddr,
    _global: OwnedSemaphorePermit,
}

impl Drop for ReleasePermit {
    fn drop(&mut self) {
        let mut peers = self.broker.peers.lock().unwrap();
        let count = peers.get_mut(&self.peer).unwrap();
        *count -= 1;
        if *count == 0 {
            peers.remove(&self.peer);
        }
    }
}

impl Broker {
    fn new(approval: Approval, vault: Box<dyn Wrapper>) -> Self {
        Self {
            approval,
            vault,
            releases: Arc::new(Semaphore::new(MAX_RELEASES)),
            peers: Mutex::default(),
        }
    }

    fn admit(self: &Arc<Self>, remote: Option<SocketAddr>) -> Result<ReleasePermit, Status> {
        // Use only the transport peer. Clients behind a proxy or NAT share its quota.
        let ip = remote
            .map(|addr| addr.ip().to_canonical())
            .filter(|ip| !ip.is_unspecified())
            .ok_or_else(|| Status::unauthenticated("missing peer address"))?;
        let peer = match ip {
            IpAddr::V4(_) => ip,
            IpAddr::V6(addr) => {
                // Group temporary IPv6 addresses within the same /64.
                let [a, b, c, d, ..] = addr.segments();
                IpAddr::V6(Ipv6Addr::new(a, b, c, d, 0, 0, 0, 0))
            }
        };

        let mut peers = self.peers.lock().unwrap();
        if peers.get(&peer).copied().unwrap_or_default() >= MAX_RELEASES_PER_PEER {
            return Err(Status::resource_exhausted(
                "too many key releases from peer",
            ));
        }
        // Only insert peers after admission, so the global limit also bounds the map.
        let global = self
            .releases
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("too many active key releases"))?;
        *peers.entry(peer).or_default() += 1;
        Ok(ReleasePermit {
            broker: self.clone(),
            peer,
            _global: global,
        })
    }

    async fn respond(&self, nonce: &[u8], proof: Proof) -> Result<Reply> {
        let binding = proof.binding.as_ref().context(Denied("missing binding"))?;
        let access = binding.access.as_ref().context(Denied("missing access"))?;
        ensure!(
            !access.node.is_empty()
                && !access.volume.is_empty()
                && access.initialize == binding.wrapped.is_empty(),
            Denied("invalid request")
        );
        let enrollment = self.approval.lookup(access).await?;
        let challenge = attestation::challenge(nonce, binding);
        attestation::verify(&proof, &challenge, &enrollment)
            .context(Denied("attestation failed"))?;
        let recipient = <Kem as KemTrait>::PublicKey::from_bytes(&binding.recipient)
            .map_err(|_| Denied("invalid recipient"))?;

        // Bind the HSM envelope to the blob, not a caller-supplied label in
        // the LUKS token. Copying a token cannot change its authorization.
        let id = digest(&SHA256, access.volume.as_bytes());
        let (payload, wrapped) = if access.initialize {
            let mut payload = Zeroizing::new(vec![0; 64]);
            payload[..32].copy_from_slice(id.as_ref());
            rand::rngs::OsRng.try_fill_bytes(&mut payload[32..])?;
            let wrapped = self.vault.wrap(&payload).await?;
            (payload, wrapped)
        } else {
            let payload = self.vault.unwrap(&binding.wrapped).await?;
            ensure!(
                payload.len() == 64 && &payload[..32] == id.as_ref(),
                Denied("wrong volume envelope")
            );
            (payload, binding.wrapped.clone())
        };
        let (enc, ciphertext) = hpke::single_shot_seal::<AesGcm256, HkdfSha256, Kem, _>(
            &OpModeS::Base,
            &recipient,
            INFO,
            &payload[32..],
            &challenge,
            &mut rand::rng(),
        )
        .map_err(|_| anyhow::anyhow!("encrypt release"))?;
        Ok(Reply {
            encapsulated: enc.to_bytes().to_vec(),
            ciphertext,
            wrapped,
            ..Default::default()
        })
    }
}

#[tonic::async_trait]
impl KeyBroker for Arc<Broker> {
    type ReleaseStream = ReceiverStream<Result<Reply, Status>>;

    async fn release(
        &self,
        request: Request<Streaming<Proof>>,
    ) -> Result<Response<Self::ReleaseStream>, Status> {
        // The RPC returns before the proof arrives, so limit the task, not just the handler.
        let permit = self.admit(request.remote_addr())?;
        let mut stream = request.into_inner();
        let nonce: [u8; 32] = rand::random();
        let (tx, rx) = mpsc::channel(2);
        tx.send(Ok(Reply {
            nonce: nonce.to_vec(),
            ..Default::default()
        }))
        .await
        .map_err(|_| Status::cancelled("stream closed"))?;
        tokio::spawn(async move {
            let result = timeout(TIMEOUT, async {
                let proof = stream
                    .message()
                    .await
                    .context(Denied("invalid proof"))?
                    .context(Denied("missing quote"))?;
                permit.broker.respond(&nonce, proof).await
            })
            .await;
            let response = match result {
                Ok(result) => result.map_err(release_status),
                Err(_) => Err(Status::deadline_exceeded("key release expired")),
            };
            let _ = tx.send(response).await;
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

pub async fn serve(args: &BrokerArgs, credential: Arc<dyn TokenCredential>) -> Result<()> {
    let identity = Identity::from_pem(
        std::fs::read(&args.tls_cert)?,
        std::fs::read(&args.tls_key)?,
    );
    let approval = match (&args.approval_file, &args.approval_grpc) {
        (Some(file), None) => {
            serde_json::from_slice::<Vec<Rule>>(&std::fs::read(file)?)?;
            Approval::File(file.clone())
        }
        (None, Some(url)) => Approval::Grpc(channel(url, args.approval_ca.as_deref())?),
        _ => anyhow::bail!("configure exactly one approval provider"),
    };
    let vault = Box::new(vault::Vault::new(&args.key_id, credential).await?);
    let service = KeyBrokerServer::new(Arc::new(Broker::new(approval, vault)))
        .max_decoding_message_size(16 * 1024);
    Server::builder()
        .max_concurrent_streams(MAX_STREAMS_PER_CONNECTION)
        .tls_config(ServerTlsConfig::new().identity(identity))?
        .add_service(service)
        .serve(args.listen)
        .await?;
    Ok(())
}

pub struct Unlock {
    pub secret: Zeroizing<Vec<u8>>,
    pub wrapped: Vec<u8>,
}

pub async fn unlock(node: String, volume: String, wrapped: Vec<u8>) -> Result<Unlock> {
    let url =
        std::env::var("UBLK_KEY_BROKER").context("encrypted volumes require UBLK_KEY_BROKER")?;
    let ca = std::env::var_os("UBLK_KEY_BROKER_CA").map(PathBuf::from);
    let handle =
        std::env::var("UBLK_TPM_AK").context("set UBLK_TPM_AK to the enrolled TPM handle")?;
    let access = Access {
        node,
        volume,
        initialize: wrapped.is_empty(),
    };
    let channel = channel(&url, ca.as_deref())?;
    exchange(channel, handle, access, wrapped).await
}

async fn exchange(
    channel: Channel,
    handle: String,
    access: Access,
    wrapped: Vec<u8>,
) -> Result<Unlock> {
    // Share the deadline without cancelling the quote's kill-and-reap cleanup.
    let deadline = Instant::now() + TIMEOUT;
    let (tx, rx) = mpsc::channel(1);
    let mut stream = timeout_at(
        deadline,
        KeyBrokerClient::new(channel).release(ReceiverStream::new(rx)),
    )
    .await??
    .into_inner();
    let nonce = timeout_at(deadline, stream.message())
        .await??
        .context("missing challenge")?
        .nonce;
    ensure!(nonce.len() == 32, "invalid challenge");
    let (private, public) = Kem::gen_keypair(&mut rand::rng());
    let binding = Binding {
        access: Some(access),
        recipient: public.to_bytes().to_vec(),
        wrapped,
    };
    let challenge = attestation::challenge(&nonce, &binding);
    let proof = attestation::quote(&handle, &nonce, binding, deadline).await?;
    timeout_at(deadline, tx.send(proof))
        .await?
        .context("send TPM quote")?;
    drop(tx);
    let reply = timeout_at(deadline, stream.message())
        .await??
        .context("missing release")?;
    let enc = <Kem as KemTrait>::EncappedKey::from_bytes(&reply.encapsulated)
        .map_err(|_| anyhow::anyhow!("invalid release key"))?;
    let secret = Zeroizing::new(
        hpke::single_shot_open::<AesGcm256, HkdfSha256, Kem>(
            &OpModeR::Base,
            &private,
            &enc,
            INFO,
            &reply.ciphertext,
            &challenge,
        )
        .map_err(|_| anyhow::anyhow!("invalid release ciphertext"))?,
    );
    ensure!(
        secret.len() == 32 && !reply.wrapped.is_empty(),
        "invalid release"
    );
    Ok(Unlock {
        secret,
        wrapped: reply.wrapped,
    })
}
