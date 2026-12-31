//! A trusted host holds the unlocked BitLocker mapping. Workers get a
//! TPM-authorized read stream, never an unlock secret or a bearer token.
use super::proto::{
    bit_locker_client::BitLockerClient,
    bit_locker_server::{BitLocker, BitLockerServer},
    Access, Binding, ImageReply, ImageRequest,
};
use super::{
    attestation, channel, Approval, Rule, MAX_RELEASES, MAX_STREAMS_PER_CONNECTION, TIMEOUT,
};
use crate::backend::BlobBackend;
use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use std::{
    fs::File,
    io::{Seek, SeekFrom},
    net::SocketAddr,
    os::unix::fs::{FileExt, FileTypeExt, MetadataExt},
    path::PathBuf,
    sync::Arc,
};
use tokio::{
    sync::{mpsc, Mutex, Semaphore},
    time::{timeout, timeout_at, Instant},
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{
    transport::{Channel, Identity, Server, ServerTlsConfig},
    Request, Response, Status, Streaming,
};

const MAX_READ: u32 = 1024 * 1024;

#[derive(Debug, clap::Args)]
pub struct GatewayArgs {
    /// Existing read-only cryptsetup BITLK mapping of the selected snapshot.
    #[arg(long)]
    device: PathBuf,
    #[arg(long, default_value = "0.0.0.0:8443")]
    listen: SocketAddr,
    #[arg(long)]
    tls_cert: PathBuf,
    #[arg(long)]
    tls_key: PathBuf,
    /// TPM enrollments with exact HTTPS snapshot URLs in `volumes`.
    #[arg(long)]
    approval_file: PathBuf,
}

pub fn validate_snapshot(url: &str) -> Result<crate::bloburl::TemplateBlobRef> {
    let image = crate::bloburl::parse_blob_url(url)
        .map_err(|_| anyhow::anyhow!("invalid BitLocker image URL"))?;
    let snapshot = image
        .snapshot
        .as_deref()
        .filter(|s| !s.is_empty())
        .context("BitLocker requires a snapshot")?;
    ensure!(
        image.service_url.starts_with("https://")
            && snapshot
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b":.-".contains(&b))
            && url
                == format!(
                    "{}/{}/{}?snapshot={snapshot}",
                    image.service_url, image.container, image.blob
                ),
        "expected an exact HTTPS BitLocker snapshot URL without credentials or extra parameters"
    );
    Ok(image)
}

struct Gateway {
    image: String,
    device: Arc<File>,
    size: u64,
    approval: Approval,
    handshakes: Arc<Semaphore>,
}

fn open_mapping(path: &std::path::Path) -> Result<(File, u64)> {
    // Pin the open device, not the potentially replaceable /dev/mapper symlink.
    let mut device = File::open(path)?;
    let meta = device.metadata()?;
    ensure!(
        meta.file_type().is_block_device(),
        "expected a block device"
    );
    let sys = PathBuf::from(format!(
        "/sys/dev/block/{}:{}",
        libc::major(meta.rdev()),
        libc::minor(meta.rdev())
    ));
    ensure!(
        std::fs::read_to_string(sys.join("dm/uuid"))?.starts_with("CRYPT-BITLK-")
            && std::fs::read_to_string(sys.join("ro"))?.trim() == "1",
        "expected a read-only BitLocker mapping"
    );
    let mut oem = [0; 8];
    device.read_exact_at(&mut oem, 3)?;
    ensure!(&oem == b"NTFS    ", "expected NTFS on BitLocker mapping");
    let size = device.seek(SeekFrom::End(0))?;
    Ok((device, size))
}

pub async fn serve(args: &GatewayArgs, image: &str) -> Result<()> {
    validate_snapshot(image)?;
    let (device, size) = open_mapping(&args.device)?;
    serde_json::from_slice::<Vec<Rule>>(&std::fs::read(&args.approval_file)?)?;
    let gateway = Gateway {
        image: image.to_owned(),
        device: Arc::new(device),
        size,
        approval: Approval::File(args.approval_file.clone()),
        handshakes: Arc::new(Semaphore::new(MAX_RELEASES)),
    };
    let identity = Identity::from_pem(
        std::fs::read(&args.tls_cert)?,
        std::fs::read(&args.tls_key)?,
    );
    Server::builder()
        .max_concurrent_streams(MAX_STREAMS_PER_CONNECTION)
        .tls_config(ServerTlsConfig::new().identity(identity))?
        .add_service(BitLockerServer::new(Arc::new(gateway)).max_decoding_message_size(16 * 1024))
        .serve(args.listen)
        .await?;
    Ok(())
}

// A distinct binding from LUKS release: no HPKE recipient and no wrapped key.
fn binding(node: String, image: String) -> Binding {
    Binding {
        access: Some(Access {
            node,
            volume: image,
            initialize: false,
        }),
        ..Default::default()
    }
}

fn valid_range(offset: u64, length: u32, size: u64) -> bool {
    (1..=MAX_READ).contains(&length)
        && length.is_multiple_of(512)
        && offset.is_multiple_of(512)
        && offset
            .checked_add(length.into())
            .is_some_and(|end| end <= size)
}

impl Gateway {
    async fn authorize(&self, nonce: &[u8], request: ImageRequest) -> Result<()> {
        ensure!(
            request.offset == 0 && request.length == 0,
            "expected proof only"
        );
        let proof = request.proof.context("missing proof")?;
        let claim = proof.binding.as_ref().context("missing binding")?;
        let access = claim.access.as_ref().context("missing access")?;
        ensure!(
            !access.node.is_empty() && claim == &binding(access.node.clone(), self.image.clone()),
            "unexpected image or operation"
        );
        let enrolled = self.approval.lookup(access).await?;
        attestation::verify(&proof, &attestation::challenge(nonce, claim), &enrolled)
    }

    async fn stream(
        &self,
        mut requests: Streaming<ImageRequest>,
        tx: &mpsc::Sender<Result<ImageReply, Status>>,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> Result<(), Status> {
        let nonce: [u8; 32] = rand::random();
        let send = |reply| async move {
            tx.send(Ok(reply))
                .await
                .map_err(|_| Status::cancelled("stream closed"))
        };
        send(ImageReply {
            nonce: nonce.to_vec(),
            ..Default::default()
        })
        .await?;
        timeout(TIMEOUT, async {
            let request = requests.message().await?.context("missing proof")?;
            self.authorize(&nonce, request).await
        })
        .await
        .map_err(|_| Status::deadline_exceeded("image challenge expired"))?
        .map_err(|e| {
            tracing::warn!(error = %e, "BitLocker authorization failed");
            Status::permission_denied("image access denied")
        })?;
        drop(permit);
        send(ImageReply {
            size: self.size,
            ..Default::default()
        })
        .await?;
        while let Some(req) = requests.message().await? {
            if req.proof.is_some() || !valid_range(req.offset, req.length, self.size) {
                return Err(Status::invalid_argument("invalid image read"));
            }
            let device = self.device.clone();
            let data = tokio::task::spawn_blocking(move || {
                let mut data = vec![0; req.length as usize];
                device.read_exact_at(&mut data, req.offset)?;
                Ok::<_, std::io::Error>(data)
            })
            .await
            .map_err(|_| Status::internal("image worker failed"))?
            .map_err(|_| Status::unavailable("image read failed"))?;
            send(ImageReply {
                data,
                ..Default::default()
            })
            .await?;
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl BitLocker for Arc<Gateway> {
    type ReadStream = ReceiverStream<Result<ImageReply, Status>>;

    async fn read(
        &self,
        request: Request<Streaming<ImageRequest>>,
    ) -> Result<Response<Self::ReadStream>, Status> {
        let permit = self
            .handshakes
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("too many pending image proofs"))?;
        let (tx, rx) = mpsc::channel(1);
        let gateway = self.clone();
        tokio::spawn(async move {
            if let Err(status) = gateway.stream(request.into_inner(), &tx, permit).await {
                let _ = tx.send(Err(status)).await;
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

struct Session {
    tx: mpsc::Sender<ImageRequest>,
    replies: Streaming<ImageReply>,
}

impl Session {
    async fn request(&mut self, req: ImageRequest) -> Result<ImageReply> {
        self.tx.send(req).await.context("send image request")?;
        self.replies.message().await?.context("image stream closed")
    }
}

pub struct Image {
    channel: Channel,
    handle: String,
    binding: Binding,
    size: u64,
    session: Mutex<Option<Session>>,
}

impl Image {
    pub async fn connect(image: &str, node: &str, size: u64) -> Result<Self> {
        validate_snapshot(image)?;
        ensure!(
            !node.is_empty() && size > 0 && size.is_multiple_of(512),
            "invalid BitLocker node or size"
        );
        let url = std::env::var("UBLK_BITLOCKER_GATEWAY").context("set UBLK_BITLOCKER_GATEWAY")?;
        let ca = std::env::var_os("UBLK_BITLOCKER_CA").map(PathBuf::from);
        let mut backend = Self {
            channel: channel(&url, ca.as_deref())?,
            handle: std::env::var("UBLK_TPM_AK").context("set UBLK_TPM_AK")?,
            binding: binding(node.to_owned(), image.to_owned()),
            size,
            session: Mutex::new(None),
        };
        let session = backend.open().await?;
        *backend.session.get_mut() = Some(session);
        Ok(backend)
    }

    async fn open(&self) -> Result<Session> {
        let deadline = Instant::now() + TIMEOUT;
        let (tx, rx) = mpsc::channel(1);
        let mut replies = timeout_at(
            deadline,
            BitLockerClient::new(self.channel.clone()).read(ReceiverStream::new(rx)),
        )
        .await??
        .into_inner();
        let nonce = timeout_at(deadline, replies.message())
            .await??
            .context("missing image challenge")?
            .nonce;
        ensure!(nonce.len() == 32, "invalid image challenge");
        let proof =
            attestation::quote(&self.handle, &nonce, self.binding.clone(), deadline).await?;
        let mut session = Session { tx, replies };
        let reply = timeout_at(
            deadline,
            session.request(ImageRequest {
                proof: Some(proof),
                ..Default::default()
            }),
        )
        .await??;
        ensure!(
            reply.size == self.size,
            "BitLocker mapping size differs from snapshot"
        );
        Ok(session)
    }
}

#[tonic::async_trait]
impl BlobBackend for Image {
    async fn read(&self, offset: u64, len: u64) -> Result<Bytes> {
        let length = u32::try_from(len)?;
        ensure!(valid_range(offset, length, self.size), "invalid image read");
        // Never reuse a stream with an outstanding reply after cancellation.
        let mut slot = self.session.lock().await;
        let mut session = match slot.take() {
            Some(session) => session,
            None => self.open().await?,
        };
        let reply = timeout(
            TIMEOUT,
            session.request(ImageRequest {
                offset,
                length,
                proof: None,
            }),
        )
        .await??;
        ensure!(reply.data.len() == length as usize, "short image read");
        *slot = Some(session);
        Ok(Bytes::from(reply.data))
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.size)
    }
    async fn flush(&self) -> Result<()> {
        Ok(())
    }
    async fn create(&self, _: u64) -> Result<()> {
        bail!("read-only BitLocker image")
    }
    async fn write(&self, _: u64, _: Bytes) -> Result<()> {
        bail!("read-only BitLocker image")
    }
    async fn clear(&self, _: u64, _: u64) -> Result<()> {
        bail!("read-only BitLocker image")
    }
    async fn delete(&self) -> Result<()> {
        bail!("read-only BitLocker image")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const URL: &str =
        "https://acct.blob.core.windows.net/images/disk?snapshot=2026-01-02T03:04:05.0Z";

    #[test]
    fn requires_exact_snapshot_without_credentials() {
        validate_snapshot(URL).unwrap();
        for url in [
            URL.replace("https:", "http:"),
            URL.split_once('?').unwrap().0.to_owned(),
            format!("{URL}&sig=example"),
            format!("{URL}&snapshot=other"),
            format!("{URL}#fragment"),
            URL.replace("acct.", "user@acct."),
        ] {
            assert!(validate_snapshot(&url).is_err());
        }
    }

    #[test]
    fn reads_are_bounded_and_aligned() {
        assert!(valid_range(512, 512, 1024));
        for (off, len) in [
            (1, 512),
            (0, 0),
            (0, 513),
            (512, 1024),
            (u64::MAX - 511, 512),
        ] {
            assert!(!valid_range(off, len, 1024));
        }
        assert!(!valid_range(0, MAX_READ + 512, u64::MAX));
    }

    #[tokio::test]
    #[ignore = "requires TPM/TLS fixtures with AKs 0x81010002 (sim.der) and 0x81010003 (sim2.der), plus UBLK_TEST_BITLOCKER_DEVICE"]
    async fn tpm_bitlocker_stream() -> Result<()> {
        use base64::{engine::general_purpose::STANDARD, Engine};
        use ring::digest::{digest, SHA256};
        use tokio_stream::wrappers::TcpListenerStream;

        let _ = rustls::crypto::ring::default_provider().install_default();
        let fixtures = PathBuf::from(std::env::var("UBLK_TEST_FIXTURES")?);
        let cert = fixtures.join("test.pem");
        let identity = Identity::from_pem(
            std::fs::read(&cert)?,
            std::fs::read(fixtures.join("test.key"))?,
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let channel = channel(&format!("https://{}", listener.local_addr()?), Some(&cert))?;
        let policy = tempfile::NamedTempFile::new()?;
        let pcr = STANDARD.encode(digest(&SHA256, &std::fs::read(fixtures.join("pcr.bin"))?));
        let rule = |node: &str, key: &str| -> Result<_> {
            Ok(serde_json::json!({
                "node": node, "volumes": [URL], "pcr_digest": pcr,
                "ak_der": STANDARD.encode(std::fs::read(fixtures.join(key))?),
            }))
        };
        let rules = [rule("worker", "sim.der")?, rule("second", "sim2.der")?];
        serde_json::to_writer(policy.as_file(), &rules)?;
        let (device, size) =
            open_mapping(&PathBuf::from(std::env::var("UBLK_TEST_BITLOCKER_DEVICE")?))?;
        let gateway = Arc::new(Gateway {
            image: URL.into(),
            device: Arc::new(device),
            size,
            approval: Approval::File(policy.path().into()),
            handshakes: Arc::new(Semaphore::new(MAX_RELEASES)),
        });
        let server = tokio::spawn(
            Server::builder()
                .tls_config(ServerTlsConfig::new().identity(identity))?
                .add_service(BitLockerServer::new(gateway.clone()))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        let worker = |node: &str, handle: &str| Image {
            channel: channel.clone(),
            handle: handle.into(),
            binding: binding(node.into(), URL.into()),
            size,
            session: Mutex::new(None),
        };
        let mut image = worker("worker", "0x81010002");
        let second = worker("second", "0x81010003");
        let first = image.read(0, 512).await?;
        assert_eq!(&first[3..11], b"NTFS    ");
        assert_eq!(second.read(0, 512).await?, first);
        assert!(worker("second", "0x81010002").open().await.is_err());
        let mut expected = vec![0; 4096];
        gateway.device.read_exact_at(&mut expected, 4096)?;
        let (a, b) = tokio::try_join!(image.read(4096, 4096), second.read(4096, 4096))?;
        assert_eq!(a, expected);
        assert_eq!(b, expected);
        assert!(image.write(0, first).await.is_err());
        assert!(image.clear(0, 512).await.is_err());
        let proof = attestation::quote(
            &image.handle,
            &[1; 32],
            image.binding.clone(),
            Instant::now() + TIMEOUT,
        )
        .await?;
        let req = ImageRequest {
            proof: Some(proof),
            ..Default::default()
        };
        gateway.authorize(&[1; 32], req.clone()).await?;
        assert!(gateway.authorize(&[2; 32], req).await.is_err());
        image.binding = binding("other".into(), URL.into());
        assert!(image.open().await.is_err());
        image.binding = binding("worker".into(), URL.replace("2026", "2025"));
        assert!(image.open().await.is_err());
        image.binding = binding("worker".into(), URL.into());
        std::fs::write(policy.path(), "[]")?;
        image.session.get_mut().take();
        assert!(image.read(0, 512).await.is_err());
        server.abort();
        Ok(())
    }
}
