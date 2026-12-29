use super::*;
use proto::approval_server::{Approval as ApprovalService, ApprovalServer};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::Code;

#[tokio::test]
async fn static_approval_is_exact_and_reloads() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rules.json");
    std::fs::write(
        &path,
        r#"[{"node":"n","volumes":["a/c/b"],"ak_der":"AQ==","pcr_digest":"Ag=="}]"#,
    )
    .unwrap();
    let policy = Approval::File(path.clone());
    let mut access = Access {
        node: "n".into(),
        volume: "a/c/b".into(),
        initialize: false,
    };
    assert_eq!(policy.lookup(&access).await.unwrap().ak_der, [1]);
    access.initialize = true;
    let error = policy.lookup(&access).await.unwrap_err();
    assert_eq!(release_status(error).code(), Code::PermissionDenied);
    access.initialize = false;
    access.volume.push('2');
    assert!(policy.lookup(&access).await.is_err());
    access.volume.pop();
    std::fs::write(&path, "[]").unwrap();
    assert!(policy.lookup(&access).await.is_err());
    std::fs::remove_file(path).unwrap();
    let error = policy.lookup(&access).await.unwrap_err();
    assert_eq!(release_status(error).code(), Code::Unavailable);
    assert!(channel("http://broker.example.com", None).is_err());
}

struct TestPolicy(Enrollment);

#[tonic::async_trait]
impl ApprovalService for TestPolicy {
    async fn lookup(&self, request: Request<Access>) -> Result<Response<Enrollment>, Status> {
        if request.get_ref().node == "outage" {
            return Err(Status::unavailable("private service details"));
        }
        if request.get_ref().node != "enrolled" {
            return Err(Status::permission_denied("unknown node"));
        }
        Ok(Response::new(self.0.clone()))
    }
}

// Only the Azure boundary is substituted in the software TPM test.
struct TestVault;

#[tonic::async_trait]
impl Wrapper for TestVault {
    async fn wrap(&self, input: &[u8]) -> Result<Vec<u8>> {
        Ok(input.to_vec())
    }
    async fn unwrap(&self, input: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        Ok(Zeroizing::new(input.to_vec()))
    }
}

#[test]
fn peer_quota_groups_mapped_ipv4_and_ipv6_prefixes() -> Result<()> {
    let broker = Arc::new(Broker::new(
        Approval::File(PathBuf::new()),
        Box::new(TestVault),
    ));
    for remote in [None, Some("0.0.0.0:80".parse()?), Some("[::]:80".parse()?)] {
        assert_eq!(
            broker.admit(remote).err().unwrap().code(),
            Code::Unauthenticated
        );
    }
    for (peer, same, other) in [
        ("192.0.2.1:1", "[::ffff:192.0.2.1]:2", "192.0.2.2:1"),
        (
            "[2001:db8::1]:1",
            "[2001:db8::abcd]:2",
            "[2001:db8:0:1::1]:1",
        ),
    ] {
        let mut pending = Vec::new();
        for _ in 0..MAX_RELEASES_PER_PEER {
            pending.push(broker.admit(Some(peer.parse()?))?);
        }
        let busy = broker.admit(Some(same.parse()?)).err().unwrap();
        assert_eq!(busy.code(), Code::ResourceExhausted);
        let _other = broker.admit(Some(other.parse()?))?;
        pending.pop();
        let _resumed = broker.admit(Some(same.parse()?))?;
    }
    assert!(broker.peers.lock().unwrap().is_empty());
    Ok(())
}

#[test]
fn global_limit_bounds_peer_tracking() -> Result<()> {
    let broker = Arc::new(Broker::new(
        Approval::File(PathBuf::new()),
        Box::new(TestVault),
    ));
    let mut pending = Vec::new();
    for i in 1..=MAX_RELEASES {
        pending.push(broker.admit(Some(format!("192.0.2.{i}:1").parse()?))?);
    }
    let remote = Some("198.51.100.1:1".parse()?);
    assert_eq!(
        broker.admit(remote).err().unwrap().code(),
        Code::ResourceExhausted
    );
    assert_eq!(broker.peers.lock().unwrap().len(), MAX_RELEASES);
    drop(pending);
    assert!(broker.peers.lock().unwrap().is_empty());
    broker.admit(remote)?;
    Ok(())
}

#[tokio::test]
async fn release_limits_pending_proofs_across_connections_and_recovers() -> Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = Endpoint::from_shared(format!("http://{}", listener.local_addr()?))?;
    let broker = Arc::new(Broker::new(
        Approval::Grpc(endpoint.connect_lazy()),
        Box::new(TestVault),
    ));
    let server = tokio::spawn(
        Server::builder()
            .add_service(ApprovalServer::new(TestPolicy(Enrollment::default())))
            .add_service(KeyBrokerServer::new(broker))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let mut first = KeyBrokerClient::new(endpoint.connect_lazy());
    let mut second = KeyBrokerClient::new(endpoint.connect_lazy());
    let mut holds = Vec::new();
    for _ in 0..MAX_RELEASES_PER_PEER {
        let (tx, rx) = mpsc::channel(1);
        let mut pending = first.release(ReceiverStream::new(rx)).await?.into_inner();
        assert_eq!(pending.message().await?.unwrap().nonce.len(), 32);
        holds.push((tx, pending));
    }
    let mut request = Request::new(tokio_stream::empty::<Proof>());
    request
        .metadata_mut()
        .insert("x-forwarded-for", "192.0.2.1".parse()?);
    let busy = second.release(request).await.unwrap_err();
    assert_eq!(busy.code(), Code::ResourceExhausted);
    let (tx, mut pending) = holds.pop().unwrap();
    drop(tx);
    assert_eq!(
        pending.message().await.unwrap_err().code(),
        Code::PermissionDenied
    );

    for (node, code, message) in [
        ("unknown", Code::PermissionDenied, "key release denied"),
        ("outage", Code::Unavailable, "key release unavailable"),
        ("enrolled", Code::PermissionDenied, "key release denied"),
    ] {
        let proof = Proof {
            binding: Some(Binding {
                access: Some(Access {
                    node: node.into(),
                    volume: "a/c/b".into(),
                    initialize: true,
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut stream = second
            .release(tokio_stream::iter([proof]))
            .await?
            .into_inner();
        assert_eq!(stream.message().await?.unwrap().nonce.len(), 32);
        let status = stream.message().await.unwrap_err();
        assert_eq!(status.code(), code);
        assert_eq!(status.message(), message);
    }
    server.abort();
    Ok(())
}

#[tokio::test]
#[ignore = "requires a provisioned software TPM, test certificate and UBLK_TEST_FIXTURES"]
async fn tpm_grpc_release() -> Result<()> {
    let dir = PathBuf::from(std::env::var("UBLK_TEST_FIXTURES")?);
    let _ = rustls::crypto::ring::default_provider().install_default();
    let cert = dir.join("test.pem");
    let identity = Identity::from_pem(std::fs::read(&cert)?, std::fs::read(dir.join("test.key"))?);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("https://{}", listener.local_addr()?);
    let client = channel(&url, Some(&cert))?;
    let enrollment = Enrollment {
        ak_der: std::fs::read(dir.join("sim.der"))?,
        pcr_digest: digest(&SHA256, &std::fs::read(dir.join("pcr.bin"))?)
            .as_ref()
            .to_vec(),
    };
    let broker = Arc::new(Broker::new(
        Approval::Grpc(client.clone()),
        Box::new(TestVault),
    ));
    let server = tokio::spawn(
        Server::builder()
            .tls_config(ServerTlsConfig::new().identity(identity))?
            .add_service(ApprovalServer::new(TestPolicy(enrollment.clone())))
            .add_service(KeyBrokerServer::new(broker))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let handle = "0x81010002".to_string();
    let mut access = Access {
        node: "enrolled".into(),
        volume: "a/c/blob".into(),
        initialize: true,
    };
    let initial = exchange(client.clone(), handle.clone(), access.clone(), vec![]).await?;
    access.initialize = false;
    let reopen = exchange(
        client.clone(),
        handle.clone(),
        access.clone(),
        initial.wrapped.clone(),
    )
    .await?;
    assert!(initial.secret == reopen.secret);
    access.volume.push('2');
    assert!(exchange(
        client.clone(),
        handle.clone(),
        access.clone(),
        initial.wrapped.clone()
    )
    .await
    .is_err());
    access.volume.pop();
    access.node = "unknown".into();
    assert!(exchange(client, handle.clone(), access, initial.wrapped)
        .await
        .is_err());

    let mut binding = Binding::default();
    let nonce = [3; 32];
    let proof =
        attestation::quote(&handle, &nonce, binding.clone(), Instant::now() + TIMEOUT).await?;
    attestation::verify(
        &proof,
        &attestation::challenge(&nonce, &binding),
        &enrollment,
    )?;
    assert!(attestation::verify(
        &proof,
        &attestation::challenge(&[4; 32], &binding),
        &enrollment
    )
    .is_err());
    binding.recipient = vec![5; 32];
    assert!(attestation::verify(
        &proof,
        &attestation::challenge(&nonce, &binding),
        &enrollment
    )
    .is_err());
    server.abort();
    Ok(())
}
