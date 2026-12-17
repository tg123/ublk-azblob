use super::*;
use proto::approval_server::{Approval as ApprovalService, ApprovalServer};
use tokio_stream::wrappers::TcpListenerStream;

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
    assert!(policy.lookup(&access).await.is_err());
    access.initialize = false;
    access.volume.push('2');
    assert!(policy.lookup(&access).await.is_err());
    access.volume.pop();
    std::fs::write(&path, "[]").unwrap();
    assert!(policy.lookup(&access).await.is_err());
    assert!(channel("http://broker.example.com", None).is_err());
}

struct TestPolicy(Enrollment);

#[tonic::async_trait]
impl ApprovalService for TestPolicy {
    async fn lookup(&self, request: Request<Access>) -> Result<Response<Enrollment>, Status> {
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
    let broker = Arc::new(Broker {
        approval: Approval::Grpc(client.clone()),
        vault: Box::new(TestVault),
    });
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
    let initial = timeout(
        TIMEOUT,
        exchange(client.clone(), handle.clone(), access.clone(), vec![]),
    )
    .await??;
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
    let proof = attestation::quote(&handle, &nonce, binding.clone())?;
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
