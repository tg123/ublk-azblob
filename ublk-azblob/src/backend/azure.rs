//! Azure Page Blob implementation of `BlobBackend`.
//!
//! `AzurePageBlobBackend` wraps `azure_storage_blob::BlobContainerClient` and
//! exposes the read/write/clear/flush/size operations through the `BlobBackend`
//! trait.  The Azure SDK is **completely isolated** inside this module — no SDK
//! type crosses the `BlobBackend` boundary into the rest of the crate.

use super::io_gateway::{current_class, AzureIoGateway, IoClass};
use super::BlobBackend;
use crate::coordination::{BlobLock, LockError};
use anyhow::{bail, Context as _};
use async_trait::async_trait;
use azure_core::http::{Context, Method, Pipeline, Request, Url};
use azure_storage_blob::{
    models::{
        BlobClientAcquireLeaseResultHeaders, BlobClientDownloadOptions,
        BlobClientGetPropertiesOptions, BlobClientGetPropertiesResultHeaders, HttpRange,
        LeaseState, PageBlobClientClearPagesOptions, PageBlobClientCreateOptions,
        PageBlobClientUploadPagesFromUrlOptions, PageBlobClientUploadPagesOptions,
    },
    BlobClient, BlobContainerClient,
};
use bytes::Bytes;
use futures::stream::{StreamExt as _, TryStreamExt as _};
use quick_xml::{
    events::{BytesStart, Event},
    Reader,
};
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::RwLock;
use std::time::Duration;
use tracing::{error, info, instrument, trace, warn};

/// Tunables for the transient-failure retry wrapper, resolved once from the
/// environment. All are optional overrides of the defaults below.
///
/// * `UBLK_AZURE_RETRY_ATTEMPTS` — max attempts (initial try + retries); default 20.
/// * `UBLK_AZURE_RETRY_BASE_MS`  — first backoff in ms (doubles each retry); default 200.
/// * `UBLK_AZURE_RETRY_MAX_MS`   — cap on a single backoff in ms; default 5000.
/// * `UBLK_AZURE_RETRY_CODES`    — comma-separated HTTP status patterns treated as
///   retryable, each an exact code (`503`) or a wildcard prefix (`5*`, `40*`, `*`);
///   default `408,429,5*`. Non-HTTP (transport/timeout/reset) errors are always
///   retried regardless of this list.
#[derive(Debug, Clone)]
struct RetryConfig {
    attempts: u32,
    base: Duration,
    max: Duration,
    codes: Vec<String>,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            attempts: 20,
            base: Duration::from_millis(200),
            max: Duration::from_secs(5),
            codes: vec!["408".into(), "429".into(), "5*".into()],
        }
    }
}

impl RetryConfig {
    fn from_env(get: impl Fn(&str) -> Option<String>) -> Self {
        let d = Self::default();
        let attempts = get("UBLK_AZURE_RETRY_ATTEMPTS")
            .and_then(|v| v.parse::<u32>().ok())
            .filter(|&n| n >= 1)
            .unwrap_or(d.attempts);
        let base = get("UBLK_AZURE_RETRY_BASE_MS")
            .and_then(|v| v.parse::<u64>().ok())
            .map(Duration::from_millis)
            .unwrap_or(d.base);
        let max = get("UBLK_AZURE_RETRY_MAX_MS")
            .and_then(|v| v.parse::<u64>().ok())
            .map(Duration::from_millis)
            .unwrap_or(d.max);
        let codes = get("UBLK_AZURE_RETRY_CODES")
            .map(|v| {
                v.split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect::<Vec<_>>()
            })
            .filter(|v| !v.is_empty())
            .unwrap_or(d.codes);
        Self {
            attempts,
            base,
            max,
            codes,
        }
    }
}

/// Process-wide retry config, resolved from the environment on first use.
fn retry_config() -> &'static RetryConfig {
    static CFG: OnceLock<RetryConfig> = OnceLock::new();
    CFG.get_or_init(|| RetryConfig::from_env(|name| std::env::var(name).ok()))
}

/// Whether an HTTP status `code` matches a configured pattern: an exact code
/// (`"503"`), a wildcard prefix (`"5*"`, `"40*"`), or `"*"` (any).
fn code_matches(code: u16, pattern: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    let code = code.to_string();
    match pattern.strip_suffix('*') {
        Some(prefix) => code.starts_with(prefix),
        None => code == pattern,
    }
}

/// Whether an Azure SDK error is worth retrying under `cfg`. Non-HTTP errors
/// (transport timeouts, connection resets, DNS) are always retried — the request
/// either never reached the service or was interrupted mid-stream, and the ops we
/// wrap are idempotent. HTTP responses are retried only when their status matches
/// `cfg.codes` (default throttling/5xx: `408,429,5*`); deterministic client
/// errors (auth, 404, 416 invalid range, precondition) are not.
fn is_retryable(cfg: &RetryConfig, err: &azure_core::Error) -> bool {
    match err.kind() {
        azure_core::error::ErrorKind::HttpResponse { status, .. } => {
            let code = u16::from(*status);
            cfg.codes.iter().any(|p| code_matches(code, p))
        }
        _ => true,
    }
}

/// Run an idempotent Azure page-blob operation with bounded exponential backoff
/// (plus jitter) on transient failures.
///
/// Reads (`Get Blob`) and page writes (`Put Page` / `Clear Pages`) are
/// idempotent, so retrying is safe. Without this, a single throttling (503),
/// timeout, or mid-stream connection reset propagates straight to the ublk/NBD
/// block device as an `Input/output error`, which corrupts an in-flight read
/// (e.g. git's streaming pack read → "invalid index-pack / unresolved deltas").
///
/// `f` must submit **one attempt** (typically through the I/O gateway); the
/// backoff sleep happens *between* calls to `f`, i.e. **outside** any gateway
/// submission, so a sleeping retry does not pin a shared concurrency permit and
/// block foreground work.
async fn with_retry<T, F, Fut>(
    cfg: &RetryConfig,
    op: &str,
    blob: &str,
    mut f: F,
) -> azure_core::Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = azure_core::Result<T>>,
{
    let mut delay = cfg.base;
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        match f().await {
            Ok(v) => return Ok(v),
            Err(e) => {
                if attempt >= cfg.attempts || !is_retryable(cfg, &e) {
                    return Err(e);
                }
                // Cheap jitter (no `rand` dependency): 0–127 ms off the clock, to
                // desynchronise retries when many pages are throttled at once
                // (e.g. during cache warm-up).
                let jitter = Duration::from_millis(
                    (std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.subsec_nanos())
                        .unwrap_or(0)
                        % 128) as u64,
                );
                let backoff = delay + jitter;
                warn!(
                    op,
                    blob,
                    attempt,
                    backoff_ms = backoff.as_millis() as u64,
                    error = %e,
                    "retryable Azure error; backing off"
                );
                tokio::time::sleep(backoff).await;
                delay = (delay * 2).min(cfg.max);
            }
        }
    }
}

/// Azure Page Blob backend.
///
/// Internally holds a `BlobContainerClient` (which carries the pipeline with
/// auth policies already wired in) and the target blob name.
///
/// All Azure SDK types stay inside this struct; none escape via the
/// `BlobBackend` trait.
pub struct AzurePageBlobBackend {
    container: BlobContainerClient,
    blob_name: String,
    /// Optional snapshot ID (`x-ms-snapshot` timestamp).  When set, every
    /// operation targets the immutable snapshot rather than the live blob, so
    /// the backend is effectively read-only.
    snapshot: Option<String>,
    /// Blob-lease id (`x-ms-lease-id`) to attach to every mutating request.
    ///
    /// When cluster coordination is enabled the holder takes an exclusive lease
    /// on the page blob; Azure then rejects any Put Page / Clear Pages that does
    /// not carry the matching lease id with HTTP 412. This is set (via
    /// [`AzurePageBlobBackend::set_lease_id`]) once the lease has been acquired,
    /// before any I/O is served. `None` means no lease is held (coordination
    /// disabled), and requests are sent without a lease condition.
    lease_id: RwLock<Option<String>>,
    /// Shared, process-wide I/O gateway that all reads (downloads) and
    /// writes/clears/copies (uploads) funnel through, enforcing the per-direction
    /// bandwidth ceiling, concurrency cap and priority scheduling.
    gateway: Arc<AzureIoGateway>,
    /// Optional auth-wired pipeline for `Get Page Ranges` (`?comp=pagelist`),
    /// which the typed SDK 1.0 client no longer exposes.  `None` disables the
    /// [`BlobBackend::data_ranges`] sparseness query (callers then assume every
    /// byte may contain data).  Built by [`crate::auth::build_pipeline`].
    page_list_pipeline: Option<Pipeline>,
}

impl AzurePageBlobBackend {
    /// Read under the writer lease before opening the cache. A blob name can
    /// be reused, and an ETag change alone never invalidates dirty pages.
    pub(crate) async fn cache_generation(&self) -> anyhow::Result<Option<azure_core::Uuid>> {
        let metadata = self.blob_client()?.get_properties(None).await?.metadata()?;
        metadata
            .get("ublk_generation")
            .map(|id| id.parse().context("invalid provisioning generation"))
            .transpose()
    }

    /// Construct a backend from an already-configured `BlobContainerClient`
    /// and a target blob name.
    ///
    /// The container does **not** need to exist yet; call [`BlobBackend::create`]
    /// to provision the blob.
    pub fn new(container: BlobContainerClient, blob_name: impl Into<String>) -> Self {
        Self {
            container,
            blob_name: blob_name.into(),
            snapshot: None,
            lease_id: RwLock::new(None),
            gateway: AzureIoGateway::global(),
            page_list_pipeline: None,
        }
    }

    /// Attach an auth-wired pipeline used to issue `Get Page Ranges`
    /// (`?comp=pagelist`) requests, enabling [`BlobBackend::data_ranges`].
    ///
    /// Build the pipeline with [`crate::auth::build_pipeline`] so it carries the
    /// same credential as the backend's container client.
    pub fn with_page_list(mut self, pipeline: Pipeline) -> Self {
        self.page_list_pipeline = Some(pipeline);
        self
    }

    /// Target a specific blob snapshot.
    ///
    /// A blob snapshot is an immutable, read-only view of the blob taken at a
    /// point in time; mutating operations against it are rejected by Azure.
    /// Callers should pair this with a read-only mount.
    pub fn with_snapshot(mut self, snapshot: impl Into<String>) -> Self {
        self.snapshot = Some(snapshot.into());
        self
    }

    /// Build a `BlobClient` for the target blob, scoped to the configured
    /// snapshot when one is set.
    fn blob_client(&self) -> anyhow::Result<BlobClient> {
        let client = self.container.blob_client(&self.blob_name);
        match &self.snapshot {
            Some(snapshot) => client
                .with_snapshot(snapshot)
                .with_context(|| format!("target snapshot '{snapshot}'")),
            None => Ok(client),
        }
    }

    /// Attach (or clear) the blob-lease id carried on every mutating request.
    ///
    /// Call this with `Some(id)` after acquiring the coordination blob lease and
    /// before serving any I/O, so writes to the now-leased blob carry the
    /// matching `x-ms-lease-id` instead of being rejected with HTTP 412.
    pub fn set_lease_id(&self, lease_id: Option<String>) {
        *self.lease_id.write().unwrap() = lease_id;
    }

    /// Snapshot the current lease id, if any.
    fn lease_id(&self) -> Option<String> {
        self.lease_id.read().unwrap().clone()
    }

    /// Server-side copy `total_size` bytes from `source_url` into this page blob
    /// using concurrent `Put Page From URL` requests.
    ///
    /// This is a true server-to-server copy: the storage service fetches each
    /// 4 MiB range directly from `source_url` — no bytes flow through this
    /// process. The destination blob must already exist (call [`BlobBackend::create`]
    /// first) and be at least `total_size`.
    ///
    /// `copy_source_auth` is the driver credential used to authorize the service
    /// to read a source in a *different* storage account (`Some` for Entra auth);
    /// pass `None` when the source carries its own SAS or lives in the same
    /// account. The Entra token is re-minted per ~8 GiB batch so a copy whose
    /// wall-clock time exceeds the (~1 h) token lifetime does not start failing
    /// late chunks with HTTP 403. Ranges are 512-aligned; sparse source ranges
    /// copy as zeros.
    ///
    /// `source_data_ranges` is the source blob's sparseness map (from
    /// [`BlobBackend::data_ranges`]); when `Some`, any chunk lying entirely in a
    /// zero gap is **cleared** on the destination (`Clear Pages`) instead of
    /// being copied — no `Put Page From URL` is issued for it, so the storage
    /// service never copies the source's unwritten free space, yet the
    /// destination is still guaranteed to read back as zero there. This is safe
    /// even when copying into a blob that already holds data (e.g. a retry
    /// against an idempotently-created same-size target). `None` copies every
    /// chunk.
    pub async fn copy_pages_from_url(
        &self,
        source_url: &str,
        total_size: u64,
        copy_source_auth: Option<crate::auth::AuthConfig>,
        source_data_ranges: Option<&[(u64, u64)]>,
    ) -> anyhow::Result<()> {
        if !total_size.is_multiple_of(512) {
            bail!("copy size {total_size} is not 512-byte aligned");
        }
        /// Re-mint the copy-source token roughly every this many bytes.
        const BATCH_BYTES: u64 = 8 * 1024 * 1024 * 1024;
        // Per-request size (override with `UBLK_COPY_CHUNK_BYTES`); `Put Page From
        // URL` caps it at 4 MiB.
        let chunk = crate::backend::copy_chunk_bytes();
        // How many copy chunks to pipeline into the I/O gateway at once. This
        // only bounds in-flight *enqueued* work (and thus memory); the actual
        // server-side upload concurrency and bandwidth are enforced centrally by
        // the gateway's upload pipeline. Overridable with `UBLK_COPY_CONCURRENCY`.
        let pipeline_depth = std::env::var("UBLK_COPY_CONCURRENCY")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or_else(crate::backend::cpu_count);

        let blob_client = self.container.blob_client(&self.blob_name);
        let page_client = Arc::new(blob_client.page_blob_client());
        let lease_id = self.lease_id();
        let gateway = self.gateway.clone();

        let n_chunks = total_size.div_ceil(chunk);
        let chunks_per_batch = (BATCH_BYTES / chunk).max(pipeline_depth as u64);
        trace!(
            total_size,
            n_chunks,
            chunk,
            pipeline_depth,
            clear_zero_ranges = source_data_ranges.is_some(),
            "server-side copy via Put Page From URL (zero gaps cleared, not copied)"
        );

        let mut copied_bytes = 0u64;
        let mut cleared_bytes = 0u64;
        let mut batch_start = 0u64;
        while batch_start < n_chunks {
            let batch_end = (batch_start + chunks_per_batch).min(n_chunks);
            // Fresh copy-source authorization for this batch (Entra tokens expire).
            let csa = match &copy_source_auth {
                Some(auth) => crate::auth::storage_bearer_token(auth)
                    .await
                    .context("mint copy-source authorization token")?,
                None => None,
            };
            // Each chunk either carries source data — copied via Put Page From
            // URL — or lies entirely in a source zero gap. For a zero gap we
            // *clear* the destination range rather than skipping it: this still
            // avoids the source round-trip, but also guarantees the destination
            // reads back as zero there even when it is not a freshly-created
            // blob. `create()` is idempotent and does not zero an existing
            // same-size target, so on a retry/re-run a skipped range could
            // otherwise retain stale data and corrupt the clone.
            let ops = (batch_start..batch_end).map(|i| {
                let offset = i * chunk;
                let len = chunk.min(total_size - offset);
                let is_data = source_data_ranges
                    .map(|ranges| super::range_intersects(ranges, offset, len))
                    .unwrap_or(true);
                if is_data {
                    copied_bytes += len;
                } else {
                    cleared_bytes += len;
                }
                let page_client = page_client.clone();
                let lease_id = lease_id.clone();
                let csa = csa.clone();
                let source_url = source_url.to_string();
                let gateway = gateway.clone();
                async move {
                    gateway
                        .upload(IoClass::Copy, len, async move {
                            if is_data {
                                let opts = PageBlobClientUploadPagesFromUrlOptions {
                                    lease_id,
                                    copy_source_authorization: csa,
                                    ..Default::default()
                                };
                                page_client
                                    .upload_pages_from_url(
                                        source_url,
                                        HttpRange::new(offset, len),
                                        len,
                                        HttpRange::new(offset, len),
                                        Some(opts),
                                    )
                                    .await
                                    .with_context(|| {
                                        format!("put page from url offset={offset} len={len}")
                                    })?;
                            } else {
                                let opts = PageBlobClientClearPagesOptions {
                                    lease_id,
                                    ..Default::default()
                                };
                                page_client
                                    .clear_pages(HttpRange::new(offset, len), Some(opts))
                                    .await
                                    .with_context(|| {
                                        format!("clear pages offset={offset} len={len}")
                                    })?;
                            }
                            Ok::<(), anyhow::Error>(())
                        })
                        .await
                }
            });
            futures::stream::iter(ops)
                .buffer_unordered(pipeline_depth)
                .try_collect::<()>()
                .await?;
            batch_start = batch_end;
        }
        if source_data_ranges.is_some() {
            info!(
                copied_bytes,
                cleared_bytes, total_size, "server-side copy cleared source zero ranges"
            );
        }
        Ok(())
    }

    /// Query Azure `Get Page Ranges` (`?comp=pagelist`) for the byte ranges of
    /// the blob that actually contain data.
    ///
    /// The typed `azure_storage_blob` 1.0 client no longer exposes this
    /// operation, so it is issued as a raw GET through the auth-wired
    /// [`page_list_pipeline`](Self::page_list_pipeline).  Returns `Ok(None)` when
    /// no pipeline was attached (capability disabled).  Returned ranges are
    /// `(offset, len)` pairs, 512-byte aligned, sorted by offset; every byte not
    /// covered reads back as zero.
    async fn list_page_ranges(&self) -> anyhow::Result<Option<Vec<(u64, u64)>>> {
        let Some(pipeline) = &self.page_list_pipeline else {
            return Ok(None);
        };
        let ctx = Context::new();
        let mut ranges: Vec<(u64, u64)> = Vec::new();
        let mut marker: Option<String> = None;
        // `Get Page Ranges` is paginated: a heavily-fragmented blob returns a
        // subset plus a `<NextMarker>`; re-issue with `&marker=` until it is
        // empty so no data ranges are dropped (and warmed regions mistaken for
        // zero gaps).
        loop {
            // Blob URL, encoded identically to every other request this backend makes.
            let mut url: Url = self.container.blob_client(&self.blob_name).url().clone();
            {
                let mut q = url.query_pairs_mut();
                q.append_pair("comp", "pagelist");
                if let Some(snapshot) = &self.snapshot {
                    q.append_pair("snapshot", snapshot);
                }
                if let Some(m) = &marker {
                    q.append_pair("marker", m);
                }
            }
            let mut request = Request::new(url, Method::Get);
            request.insert_header("x-ms-version", PAGE_LIST_API_VERSION);
            trace!(marker = ?marker, "querying page ranges");
            let response = pipeline
                .send(&ctx, &mut request, None)
                .await
                .with_context(|| format!("Get Page Ranges for blob '{}'", self.blob_name))?;
            let status = response.status();
            if !status.is_success() {
                let body = response.into_body().into_string().unwrap_or_default();
                anyhow::bail!(
                    "Get Page Ranges for blob '{}' returned HTTP {status}: {body}",
                    self.blob_name
                );
            }
            let body = response.into_body().into_string().with_context(|| {
                format!("read Get Page Ranges body for blob '{}'", self.blob_name)
            })?;
            let batch = parse_page_ranges(&body).with_context(|| {
                format!("parse Get Page Ranges body for blob '{}'", self.blob_name)
            })?;
            ranges.extend(batch.ranges);
            marker = batch.next_marker;
            if marker.is_none() {
                break;
            }
        }
        // Batches arrive ordered, but re-sort defensively across pages.
        ranges.sort_by_key(|&(start, _)| start);
        Ok(Some(ranges))
    }
}

/// Azure Storage REST API version used for the raw `Get Page Ranges` request.
/// Kept in sync with the `azure_storage_blob` SDK's default service version.
const PAGE_LIST_API_VERSION: &str = "2026-04-06";

struct PageList {
    ranges: Vec<(u64, u64)>,
    next_marker: Option<String>,
}

/// An empty result can authorize LUKS initialization. Accept only a complete
/// full-list response, never a snapshot diff (`ClearRange`) or a partial parse.
fn parse_page_ranges(body: &str) -> anyhow::Result<PageList> {
    let mut xml = Reader::from_str(body);
    xml.config_mut().trim_text(true);
    xml.config_mut().expand_empty_elements = true;
    let mut root = xml.read_event()?;
    if let Event::Decl(decl) = root {
        decl.version()?;
        root = xml.read_event()?;
    }
    expect_page_tag(root, "PageList")?;

    let mut ranges = Vec::new();
    let mut next_marker = None;
    loop {
        let tag = match xml.read_event()? {
            Event::End(_) => break,
            Event::Start(tag) if tag.attributes().next().is_none() => tag,
            _ => bail!("unexpected content in <PageList>"),
        };
        match tag.name().as_ref() {
            b"PageRange" => {
                let start = read_page_bound(&mut xml, "Start")?;
                let end = read_page_bound(&mut xml, "End")?;
                let limit = end.checked_add(1).context("page range end overflow")?;
                if limit <= start || !start.is_multiple_of(512) || !limit.is_multiple_of(512) {
                    bail!("invalid page range: {start}..={end}");
                }
                if !matches!(xml.read_event()?, Event::End(_)) {
                    bail!("unexpected content in <PageRange>");
                }
                ranges.push((start, limit - start));
            }
            b"NextMarker" if next_marker.is_none() => {
                let raw = xml.read_text(tag.name())?;
                if raw.contains('<') {
                    bail!("unexpected markup in <NextMarker>");
                }
                next_marker = Some(quick_xml::escape::unescape(raw.trim())?.into_owned());
            }
            _ => bail!("unexpected element in <PageList>"),
        }
    }
    if !matches!(xml.read_event()?, Event::Eof) {
        bail!("trailing content after </PageList>");
    }
    ranges.sort_by_key(|&(start, _)| start);
    Ok(PageList {
        ranges,
        next_marker: next_marker.filter(|m| !m.is_empty()),
    })
}

fn expect_page_tag<'a>(event: Event<'a>, name: &str) -> anyhow::Result<BytesStart<'a>> {
    if let Event::Start(tag) = event {
        if tag.name().as_ref() == name.as_bytes() && tag.attributes().next().is_none() {
            return Ok(tag);
        }
    }
    bail!("expected <{name}> in Get Page Ranges response")
}

fn read_page_bound(xml: &mut Reader<&[u8]>, name: &str) -> anyhow::Result<u64> {
    let tag = expect_page_tag(xml.read_event()?, name)?;
    xml.read_text(tag.name())?
        .trim()
        .parse::<u64>()
        .with_context(|| format!("parse <{name}> value"))
}

impl AzurePageBlobBackend {
    #[cfg(feature = "csi")]
    pub(crate) async fn verify_luks_initialization(
        &self,
        preparation: Option<(u64, u64)>,
    ) -> anyhow::Result<()> {
        let props = self.blob_client()?.get_properties(None).await?;
        if props.metadata()?.get("ublk_encryption").map(String::as_str) != Some("luks2") {
            bail!("missing encrypted PVC marker");
        }
        let ranges = self
            .list_page_ranges()
            .await?
            .context("cannot verify allocated pages")?;
        for (offset, len) in ranges {
            let Some((start, end)) = preparation else {
                bail!("LUKS initialization requires a new encrypted PVC with no allocated pages");
            };
            // Write-back can allocate a larger page than the recovery record.
            // Only zero padding around that record may be ignored on retry.
            let limit = offset + len;
            if limit <= start || offset >= end {
                bail!("data outside the LUKS preparation record");
            }
            for (mut pos, stop) in [(offset, start), (end, limit)] {
                while pos < stop {
                    let bytes = (stop - pos).min(4 << 20);
                    let padding = self.read(pos, bytes).await?;
                    if padding.len() != bytes as usize || padding.iter().any(|b| *b != 0) {
                        bail!("nonzero data outside the LUKS preparation record");
                    }
                    pos += bytes;
                }
            }
        }
        Ok(())
    }

    #[instrument(skip(self), fields(blob = %self.blob_name))]
    pub(crate) async fn provision(&self, size: u64, encrypted: bool) -> anyhow::Result<()> {
        if self.snapshot.is_some() {
            bail!("cannot create: backend targets a read-only blob snapshot");
        }
        if size == 0 || !size.is_multiple_of(512) {
            bail!("size must be a non-zero multiple of 512 bytes, got {size}");
        }
        // Ensure the target container exists before provisioning the blob.
        // A 409 Conflict means it already exists, which is fine.
        if let Err(err) = self.container.create(None).await {
            if err.http_status() != Some(azure_core::http::StatusCode::Conflict) {
                error!(
                    "create container failed: status={:?}, error={:?}",
                    err.http_status(),
                    err
                );
                return Err(err).context("create container");
            }
        }
        let blob_client = self.container.blob_client(&self.blob_name);
        // Idempotency (CSI requires CreateVolume not to mutate an existing
        // volume): a plain Put Page Blob would overwrite and zero an existing
        // blob, so if the blob already exists, return success when the size
        // matches and fail when it differs, instead of recreating it.
        match blob_client.get_properties(None).await {
            Ok(props) => {
                let metadata = props.metadata()?;
                let mode = metadata.get("ublk_encryption").map(String::as_str);
                if mode != encrypted.then_some("luks2") {
                    bail!("existing blob has a different encryption mode; refusing to provision");
                }
                let existing = props.content_length()?.unwrap_or(0);
                if existing == size {
                    trace!(size, "page blob already exists with the requested size");
                    return Ok(());
                }
                bail!(
                    "blob '{}' already exists with size {existing}, requested {size}",
                    self.blob_name
                );
            }
            Err(err) if err.http_status() == Some(azure_core::http::StatusCode::NotFound) => {
                // Does not exist yet — provision it below.
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("check existing blob '{}' before create", self.blob_name)
                });
            }
        }
        let page_client = blob_client.page_blob_client();
        trace!(size, "creating page blob");
        let opts = PageBlobClientCreateOptions {
            lease_id: self.lease_id(),
            if_none_match: Some("*".into()),
            metadata: encrypted.then(|| {
                [
                    ("ublk_encryption".to_string(), "luks2".to_string()),
                    (
                        "ublk_generation".to_string(),
                        azure_core::Uuid::new_v4().to_string(),
                    ),
                ]
                .into()
            }),
            ..Default::default()
        };
        page_client
            .create(size, Some(opts))
            .await
            .with_context(|| format!("create page blob '{}' size={size}", self.blob_name))?;
        Ok(())
    }
}

#[async_trait]
impl BlobBackend for AzurePageBlobBackend {
    async fn create(&self, size: u64) -> anyhow::Result<()> {
        self.provision(size, false).await
    }

    #[instrument(skip(self), fields(blob = %self.blob_name, offset, len))]
    async fn read(&self, offset: u64, len: u64) -> anyhow::Result<Bytes> {
        if !offset.is_multiple_of(512) {
            bail!("offset {offset} is not 512-byte aligned");
        }
        if !len.is_multiple_of(512) {
            bail!("len {len} is not 512-byte aligned");
        }
        let blob_client = Arc::new(self.blob_client()?);
        let blob_name = self.blob_name.clone();
        let class = current_class().unwrap_or(IoClass::ForegroundRead);
        let gateway = self.gateway.clone();
        trace!(offset, len, "downloading range");
        // Retry wraps the *gateway submission*, so the backoff sleep happens
        // between submissions — the shared concurrency permit is released while a
        // failed attempt backs off, never pinned by a sleeping retry.
        with_retry(retry_config(), "download", &blob_name, || {
            let blob_client = blob_client.clone();
            let gateway = gateway.clone();
            async move {
                gateway
                    .download(class, len, async move {
                        let opts = BlobClientDownloadOptions {
                            range: Some(HttpRange::new(offset, len)),
                            ..Default::default()
                        };
                        let result = blob_client.download(Some(opts)).await?;
                        let data = result.body.collect().await?;
                        Ok::<_, azure_core::Error>(data)
                    })
                    .await
            }
        })
        .await
        .with_context(|| format!("download blob '{blob_name}' offset={offset} len={len}"))
    }

    #[instrument(skip(self, data), fields(blob = %self.blob_name, offset, len = data.len()))]
    async fn write(&self, offset: u64, data: Bytes) -> anyhow::Result<()> {
        if self.snapshot.is_some() {
            bail!("cannot write: backend targets a read-only blob snapshot");
        }
        if !offset.is_multiple_of(512) {
            bail!("offset {offset} is not 512-byte aligned");
        }
        let len = data.len() as u64;
        if !len.is_multiple_of(512) {
            bail!("data length {len} is not 512-byte aligned");
        }
        let blob_client = self.container.blob_client(&self.blob_name);
        let page_client = Arc::new(blob_client.page_blob_client());
        let blob_name = self.blob_name.clone();
        let class = current_class().unwrap_or(IoClass::Flush);
        let lease_id = self.lease_id();
        let gateway = self.gateway.clone();
        trace!(offset, len, "uploading pages");
        with_retry(retry_config(), "upload_pages", &blob_name, || {
            let page_client = page_client.clone();
            let gateway = gateway.clone();
            let content = azure_core::http::RequestContent::from(data.to_vec());
            let opts = PageBlobClientUploadPagesOptions {
                lease_id: lease_id.clone(),
                ..Default::default()
            };
            async move {
                gateway
                    .upload(class, len, async move {
                        let range = HttpRange::new(offset, len);
                        page_client
                            .upload_pages(content, len, range, Some(opts))
                            .await?;
                        Ok::<_, azure_core::Error>(())
                    })
                    .await
            }
        })
        .await
        .with_context(|| format!("upload_pages blob '{blob_name}' offset={offset} len={len}"))?;
        Ok(())
    }

    #[instrument(skip(self), fields(blob = %self.blob_name, offset, len))]
    async fn clear(&self, offset: u64, len: u64) -> anyhow::Result<()> {
        if self.snapshot.is_some() {
            bail!("cannot clear: backend targets a read-only blob snapshot");
        }
        if !offset.is_multiple_of(512) {
            bail!("offset {offset} is not 512-byte aligned");
        }
        if !len.is_multiple_of(512) {
            bail!("len {len} is not 512-byte aligned");
        }
        let blob_client = self.container.blob_client(&self.blob_name);
        let page_client = Arc::new(blob_client.page_blob_client());
        let blob_name = self.blob_name.clone();
        let class = current_class().unwrap_or(IoClass::Flush);
        let lease_id = self.lease_id();
        let gateway = self.gateway.clone();
        trace!(offset, len, "clearing pages");
        with_retry(retry_config(), "clear_pages", &blob_name, || {
            let page_client = page_client.clone();
            let gateway = gateway.clone();
            let opts = PageBlobClientClearPagesOptions {
                lease_id: lease_id.clone(),
                ..Default::default()
            };
            async move {
                gateway
                    .upload(class, 0, async move {
                        let range = HttpRange::new(offset, len);
                        page_client.clear_pages(range, Some(opts)).await?;
                        Ok::<_, azure_core::Error>(())
                    })
                    .await
            }
        })
        .await
        .with_context(|| format!("clear_pages blob '{blob_name}' offset={offset} len={len}"))?;
        Ok(())
    }

    async fn data_ranges(&self) -> anyhow::Result<Option<Vec<(u64, u64)>>> {
        self.list_page_ranges().await
    }

    async fn flush(&self) -> anyhow::Result<()> {
        // Page blobs are write-through by design — every upload_pages call is
        // durable once it returns 201.  Nothing to do here for Phase 1.
        Ok(())
    }

    #[instrument(skip(self), fields(blob = %self.blob_name))]
    async fn delete(&self) -> anyhow::Result<()> {
        let blob_client = self.container.blob_client(&self.blob_name);
        trace!("deleting blob");
        if let Err(err) = blob_client.delete(None).await {
            // A 404 means the blob is already gone — treat delete as idempotent.
            if err.http_status() != Some(azure_core::http::StatusCode::NotFound) {
                return Err(err).with_context(|| format!("delete blob '{}'", self.blob_name));
            }
        }
        Ok(())
    }

    #[instrument(skip(self), fields(blob = %self.blob_name))]
    async fn size(&self) -> anyhow::Result<u64> {
        let blob_client = self.blob_client()?;
        let props = blob_client
            .get_properties(None)
            .await
            .with_context(|| format!("get_properties for blob '{}'", self.blob_name))?;
        let len = props.content_length()?.ok_or_else(|| {
            anyhow::anyhow!(
                "blob '{}': missing Content-Length in get_properties response",
                self.blob_name
            )
        })?;
        Ok(len)
    }

    #[instrument(skip(self), fields(blob = %self.blob_name))]
    async fn etag(&self) -> anyhow::Result<Option<String>> {
        // Upload responses can arrive out of commit order. Only checkpoint
        // the authoritative version, and never a successor's writes.
        let blob_client = self.blob_client()?;
        let props = blob_client
            .get_properties(Some(BlobClientGetPropertiesOptions {
                lease_id: self.lease_id(),
                ..Default::default()
            }))
            .await
            .with_context(|| format!("get_properties for blob '{}'", self.blob_name))?;
        Ok(Some(
            props.etag()?.context("missing blob ETag")?.to_string(),
        ))
    }
}

// ── Blob lease (cluster coordination "blob lock") ─────────────────────────────

/// An ETag probe is metadata-only except when its lease condition failed.
pub(super) fn lease_conflict(err: &anyhow::Error) -> bool {
    matches!(
        err.downcast_ref::<azure_core::Error>()
            .and_then(|e| e.http_status()),
        Some(
            azure_core::http::StatusCode::Conflict
                | azure_core::http::StatusCode::PreconditionFailed
        )
    )
}

/// Azure blob-lease implementation of [`BlobLock`].
///
/// Holds its own `BlobContainerClient` (with the auth pipeline wired in) and the
/// target blob name.  Kept next to [`AzurePageBlobBackend`] so all Azure SDK
/// types stay inside this module.
///
/// The lease is intentionally **finite**: Azure caps an explicit lease duration
/// at 60s, and the coordination layer ([`crate::coordination`]) keeps it alive
/// with a renewal loop (renewing roughly every `lease_duration / 3`). This is
/// deliberate — an infinite lease would never expire if the holder node died,
/// permanently blocking takeover. With a finite lease, a dead holder's lease
/// lapses within ≤60s, after which another node can break/acquire it (gated by
/// the cluster-lease recovery timeout). A clean shutdown releases it immediately.
#[cfg_attr(not(feature = "coordination"), allow(dead_code))]
pub struct AzureBlobLock {
    container: BlobContainerClient,
    blob_name: String,
    previous: Option<String>,
}

#[cfg_attr(not(feature = "coordination"), allow(dead_code))]
impl AzureBlobLock {
    /// Construct a blob lock for `blob_name` from an already-configured
    /// `BlobContainerClient`.
    pub fn new(container: BlobContainerClient, blob_name: impl Into<String>) -> Self {
        Self {
            container,
            blob_name: blob_name.into(),
            previous: None,
        }
    }

    pub fn with_previous(mut self, previous: Option<String>) -> Self {
        self.previous = previous;
        self
    }

    /// Map an Azure SDK error to a [`LockError`], classifying lease conflicts
    /// (HTTP 409 Conflict / 412 Precondition Failed) as [`LockError::Held`].
    fn classify(err: azure_core::Error, what: &str) -> LockError {
        match err.http_status() {
            Some(azure_core::http::StatusCode::Conflict)
            | Some(azure_core::http::StatusCode::PreconditionFailed) => LockError::Held,
            _ => LockError::Other(anyhow::Error::new(err).context(what.to_string())),
        }
    }
}

#[async_trait]
impl BlobLock for AzureBlobLock {
    #[instrument(skip(self), fields(blob = %self.blob_name, duration_secs))]
    async fn acquire(&self, duration_secs: i32) -> Result<String, LockError> {
        let blob_client = self.container.blob_client(&self.blob_name);
        // Azure permits renewal of an expired lease only if no other lease
        // or modification intervened. Never join a live writer's lease.
        if let Some(previous) = &self.previous {
            let state = blob_client
                .get_properties(None)
                .await
                .and_then(|p| p.lease_state())
                .map_err(|e| LockError::Other(e.into()))?;
            if state == Some(LeaseState::Leased) {
                let check = BlobClientGetPropertiesOptions {
                    lease_id: Some(previous.clone()),
                    ..Default::default()
                };
                match blob_client.get_properties(Some(check)).await {
                    // Do not let the coordinator break our recoverable lease
                    // when the same node restarts before its expiry.
                    Ok(_) => {
                        return Err(LockError::Other(anyhow::anyhow!(
                            "previous cache writer lease is still active; retry after expiry"
                        )))
                    }
                    Err(e)
                        if e.http_status()
                            == Some(azure_core::http::StatusCode::PreconditionFailed) => {}
                    Err(e) => return Err(LockError::Other(e.into())),
                }
            }
            if state == Some(LeaseState::Expired) {
                match blob_client.renew_lease(previous.clone(), None).await {
                    Ok(_) => return Ok(previous.clone()),
                    Err(e)
                        if matches!(
                            e.http_status(),
                            Some(
                                azure_core::http::StatusCode::Conflict
                                    | azure_core::http::StatusCode::PreconditionFailed
                            )
                        ) => {}
                    Err(e) => return Err(LockError::Other(e.into())),
                }
            }
        }
        trace!(duration_secs, "acquiring blob lease");
        let result = blob_client
            .acquire_lease(duration_secs, None)
            .await
            .map_err(|e| Self::classify(e, "acquire blob lease"))?;
        let lease_id = result
            .lease_id()
            .map_err(|e| LockError::Other(anyhow::Error::new(e).context("read lease id")))?
            .ok_or_else(|| {
                LockError::Other(anyhow::anyhow!(
                    "acquire lease response missing x-ms-lease-id header"
                ))
            })?;
        Ok(lease_id)
    }

    #[instrument(skip(self), fields(blob = %self.blob_name))]
    async fn renew(&self, lease_id: &str) -> anyhow::Result<()> {
        let blob_client = self.container.blob_client(&self.blob_name);
        trace!("renewing blob lease");
        blob_client
            .renew_lease(lease_id.to_string(), None)
            .await
            .with_context(|| format!("renew blob lease '{}'", self.blob_name))?;
        Ok(())
    }

    #[instrument(skip(self), fields(blob = %self.blob_name))]
    async fn release(&self, lease_id: &str) -> anyhow::Result<()> {
        let blob_client = self.container.blob_client(&self.blob_name);
        trace!("releasing blob lease");
        blob_client
            .release_lease(lease_id.to_string(), None)
            .await
            .with_context(|| format!("release blob lease '{}'", self.blob_name))?;
        Ok(())
    }

    #[instrument(skip(self), fields(blob = %self.blob_name))]
    async fn break_lock(&self) -> anyhow::Result<()> {
        let blob_client = self.container.blob_client(&self.blob_name);
        trace!("breaking blob lease");
        // No options ⇒ default break period (the lease breaks at the end of its
        // remaining period).  We pass a 0 break period so the lease becomes
        // available immediately for take-over.
        let opts = azure_storage_blob::models::BlobClientBreakLeaseOptions {
            break_period: Some(0),
            ..Default::default()
        };
        blob_client
            .break_lease(Some(opts))
            .await
            .with_context(|| format!("break blob lease '{}'", self.blob_name))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::parse_page_ranges;

    #[cfg(feature = "csi")]
    fn azurite_blob() -> anyhow::Result<super::AzurePageBlobBackend> {
        use crate::auth::{self, AuthConfig};
        let _ = rustls::crypto::ring::default_provider().install_default();
        let port: u16 = std::env::var("UBLK_TEST_AZURITE_PORT")?.parse()?;
        let auth = AuthConfig::SharedKey {
            account_name: "ublktest".into(),
            account_key: std::env::var("UBLK_TEST_AZURITE_KEY")?,
        };
        let client = auth::build_container_client(
            &format!("http://127.0.0.1:{port}/ublktest/"),
            "encrypted",
            &auth,
        )?;
        Ok(
            super::AzurePageBlobBackend::new(client, format!("disk-{}", rand::random::<u64>()))
                .with_page_list(auth::build_pipeline(&auth)?),
        )
    }

    #[cfg(feature = "csi")]
    #[tokio::test]
    #[ignore = "requires loopback Azurite with UBLK_TEST_AZURITE_PORT and UBLK_TEST_AZURITE_KEY"]
    async fn expired_cache_lease_only_resumes_without_an_intervening_writer() -> anyhow::Result<()>
    {
        use super::{AzureBlobLock, BlobBackend, BlobLock};
        let blob = azurite_blob()?;
        blob.provision(4096, true).await?;
        let lock = AzureBlobLock::new(azurite_blob()?.container, blob.blob_name.clone());
        let first = lock.acquire(15).await?;
        blob.set_lease_id(Some(first.clone()));
        let original = blob.etag().await?;
        blob.write(0, bytes::Bytes::from(vec![42; 512])).await?;
        let resume = AzureBlobLock::new(azurite_blob()?.container, blob.blob_name.clone())
            .with_previous(Some(first.clone()));
        assert!(
            resume.acquire(15).await.is_err(),
            "cannot join a live lease"
        );
        tokio::time::sleep(std::time::Duration::from_secs(16)).await;
        let renewed = resume.acquire(15).await?;
        assert!(renewed == first, "expected previous lease renewal");
        assert_ne!(blob.etag().await?, original);
        lock.release(&renewed).await?;
        let other = lock.acquire(15).await?;
        assert!(
            blob.etag().await.is_err(),
            "lost writer must not checkpoint a successor's ETag"
        );
        lock.release(&other).await?;
        let next = resume.acquire(15).await?;
        assert!(next != first);
        lock.release(&next).await?;
        blob.delete().await?;
        Ok(())
    }

    #[cfg(feature = "csi")]
    #[tokio::test]
    #[ignore = "requires loopback Azurite with UBLK_TEST_AZURITE_PORT and UBLK_TEST_AZURITE_KEY"]
    async fn encrypted_provisioning_requires_unallocated_blob() -> anyhow::Result<()> {
        use super::BlobBackend;
        let blob = azurite_blob()?;
        let size = 64 << 20;
        blob.provision(size, true).await?;
        let generation = blob.cache_generation().await?.unwrap();
        blob.provision(size, true).await?;
        assert_eq!(blob.cache_generation().await?, Some(generation));
        assert!(blob.provision(size, false).await.is_err());
        blob.verify_luks_initialization(None).await?;
        blob.write(0, bytes::Bytes::from(vec![0; 4096])).await?;
        blob.verify_luks_initialization(Some((512, 1024))).await?;
        blob.write(1024, bytes::Bytes::from(vec![42; 512])).await?;
        assert!(blob
            .verify_luks_initialization(Some((512, 1024)))
            .await
            .is_err());
        blob.write(size - 512, bytes::Bytes::from(vec![42; 512]))
            .await?;
        assert!(blob.verify_luks_initialization(None).await.is_err());
        blob.delete().await?;
        blob.provision(size, true).await?;
        assert_ne!(blob.cache_generation().await?.unwrap(), generation);
        blob.verify_luks_initialization(None).await?;
        blob.delete().await?;
        Ok(())
    }

    #[test]
    fn parse_next_marker_present_and_absent() {
        let with = "<PageList><NextMarker>2!a&amp;bc=</NextMarker></PageList>";
        assert_eq!(
            parse_page_ranges(with).unwrap().next_marker.as_deref(),
            Some("2!a&bc=")
        );
        for body in [
            "<PageList><NextMarker></NextMarker></PageList>",
            "<PageList><NextMarker /></PageList>",
            "<PageList />",
        ] {
            assert_eq!(parse_page_ranges(body).unwrap().next_marker, None);
        }
    }

    #[test]
    fn parse_empty_page_list() {
        let body = r#"<?xml version="1.0" encoding="utf-8"?><PageList />"#;
        assert!(parse_page_ranges(body).unwrap().ranges.is_empty());
    }

    #[test]
    fn parse_single_range_inclusive_to_len() {
        let body =
            "<PageList>\n  <PageRange><Start> 0 </Start><End>511</End></PageRange>\n</PageList>";
        // Inclusive [0, 511] => offset 0, len 512.
        assert_eq!(parse_page_ranges(body).unwrap().ranges, vec![(0, 512)]);
    }

    #[test]
    fn parse_multiple_ranges_sorted() {
        let body = "<PageList>\
            <PageRange><Start>1024</Start><End>2047</End></PageRange>\
            <PageRange><Start>0</Start><End>511</End></PageRange>\
            </PageList>";
        assert_eq!(
            parse_page_ranges(body).unwrap().ranges,
            vec![(0, 512), (1024, 1024)]
        );
    }

    #[test]
    fn parse_rejects_incomplete_or_unrecognized_page_lists() {
        for body in [
            "",
            "<Error/>",
            "<PageList>",
            "<PageList></Other>",
            "<PageList/><PageList/>",
            "<PageList/>trailing",
            "<PageList><Unknown /></PageList>",
            "<PageList><PageRange attr='1'><Start>512</Start><End>1023</End></PageRange></PageList>",
            "<PageList><ClearRange><Start>0</Start><End>511</End></ClearRange></PageList>",
            "<PageList><PageRange><Start>512</Start></PageRange></PageList>",
            "<PageList><PageRange><Start>0</Start><End>511</End></PageRange>",
            "<PageList><NextMarker>abc</PageList>",
            "<PageList><NextMarker/><NextMarker>abc</NextMarker></PageList>",
            "<PageList><NextMarker><PageRange/></NextMarker></PageList>",
        ] {
            assert!(parse_page_ranges(body).is_err(), "{body}");
        }
    }

    #[test]
    fn parse_rejects_invalid_page_bounds() {
        for (start, end) in [(512, 0), (1, 511), (0, 510), (0, u64::MAX)] {
            let body = format!(
                "<PageList><PageRange><Start>{start}</Start><End>{end}</End></PageRange></PageList>"
            );
            assert!(parse_page_ranges(&body).is_err(), "{body}");
        }
    }

    // ── retry classification + backoff behaviour ───────────────────────────

    use super::{code_matches, is_retryable, with_retry, RetryConfig};
    use azure_core::error::{Error, ErrorKind};
    use azure_core::http::StatusCode;

    fn http_err(status: StatusCode) -> Error {
        Error::with_message(
            ErrorKind::HttpResponse {
                status,
                error_code: None,
                raw_response: None,
            },
            "synthetic",
        )
    }

    /// Fast, deterministic config for the timing tests (3 attempts, tiny backoff).
    fn test_cfg() -> RetryConfig {
        RetryConfig {
            attempts: 3,
            base: std::time::Duration::from_millis(200),
            max: std::time::Duration::from_secs(5),
            codes: vec!["408".into(), "429".into(), "5*".into()],
        }
    }

    #[test]
    fn code_matches_exact_prefix_and_any() {
        assert!(code_matches(503, "503"));
        assert!(!code_matches(500, "503"));
        assert!(code_matches(503, "5*"));
        assert!(code_matches(500, "5*"));
        assert!(!code_matches(429, "5*"));
        assert!(code_matches(404, "40*"));
        assert!(code_matches(408, "40*"));
        assert!(!code_matches(410, "40*"));
        assert!(code_matches(200, "*"));
        assert!(code_matches(503, "*"));
    }

    #[test]
    fn retry_config_from_env_defaults_and_overrides() {
        // Defaults when the getter returns nothing (no process-env mutation).
        let d = RetryConfig::from_env(|_| None);
        assert_eq!(d.attempts, 20, "default max attempts is 20");
        assert_eq!(d.base, std::time::Duration::from_millis(200));
        assert_eq!(d.codes, vec!["408", "429", "5*"]);

        // Overrides supplied through an in-memory map.
        let m: std::collections::HashMap<&str, &str> = [
            ("UBLK_AZURE_RETRY_ATTEMPTS", "7"),
            ("UBLK_AZURE_RETRY_BASE_MS", "50"),
            ("UBLK_AZURE_RETRY_MAX_MS", "1000"),
            ("UBLK_AZURE_RETRY_CODES", "500, 5* , 40*"),
        ]
        .into_iter()
        .collect();
        let o = RetryConfig::from_env(|n| m.get(n).map(|s| s.to_string()));
        assert_eq!(o.attempts, 7);
        assert_eq!(o.base, std::time::Duration::from_millis(50));
        assert_eq!(o.max, std::time::Duration::from_millis(1000));
        assert_eq!(o.codes, vec!["500", "5*", "40*"]);
    }

    #[test]
    fn retryable_covers_throttling_5xx_and_transport_only() {
        let cfg = test_cfg();
        for s in [
            StatusCode::RequestTimeout,      // 408
            StatusCode::TooManyRequests,     // 429
            StatusCode::InternalServerError, // 500
            StatusCode::BadGateway,          // 502
            StatusCode::ServiceUnavailable,  // 503
            StatusCode::GatewayTimeout,      // 504
        ] {
            assert!(is_retryable(&cfg, &http_err(s)), "{s:?} must be retryable");
        }
        for s in [
            StatusCode::Ok,                           // 200
            StatusCode::Unauthorized,                 // 401
            StatusCode::Forbidden,                    // 403
            StatusCode::NotFound,                     // 404
            StatusCode::PreconditionFailed,           // 412
            StatusCode::RequestedRangeNotSatisfiable, // 416
        ] {
            assert!(
                !is_retryable(&cfg, &http_err(s)),
                "{s:?} must NOT be retryable"
            );
        }
        // No HTTP status ⇒ transport/IO error ⇒ always retryable.
        assert!(is_retryable(
            &cfg,
            &Error::with_message(ErrorKind::Connection, "reset")
        ));
        assert!(is_retryable(
            &cfg,
            &Error::with_message(ErrorKind::Io, "timeout")
        ));
    }

    #[test]
    fn retryable_honours_custom_code_patterns() {
        // `40*` makes 404 retryable; `5*` not present, so 503 is not.
        let cfg = RetryConfig {
            codes: vec!["40*".into()],
            ..test_cfg()
        };
        assert!(is_retryable(&cfg, &http_err(StatusCode::NotFound)));
        assert!(!is_retryable(
            &cfg,
            &http_err(StatusCode::ServiceUnavailable)
        ));
        // `*` retries everything.
        let any = RetryConfig {
            codes: vec!["*".into()],
            ..test_cfg()
        };
        assert!(is_retryable(&any, &http_err(StatusCode::Ok)));
    }

    #[tokio::test(start_paused = true)]
    async fn with_retry_returns_first_success() {
        let cfg = test_cfg();
        let mut calls = 0u32;
        let out: azure_core::Result<u32> = with_retry(&cfg, "op", "blob", || {
            calls += 1;
            async { Ok(7u32) }
        })
        .await;
        assert_eq!(out.unwrap(), 7);
        assert_eq!(calls, 1, "success must not retry");
    }

    #[tokio::test(start_paused = true)]
    async fn with_retry_recovers_after_transient_failures() {
        let cfg = test_cfg();
        let mut calls = 0u32;
        let out: azure_core::Result<u32> = with_retry(&cfg, "op", "blob", || {
            calls += 1;
            let n = calls;
            async move {
                if n < 3 {
                    Err(http_err(StatusCode::ServiceUnavailable))
                } else {
                    Ok(42u32)
                }
            }
        })
        .await;
        assert_eq!(out.unwrap(), 42);
        assert_eq!(calls, 3, "should succeed on the 3rd attempt");
    }

    #[tokio::test(start_paused = true)]
    async fn with_retry_gives_up_after_max_attempts() {
        let cfg = test_cfg();
        let mut calls = 0u32;
        let out: azure_core::Result<u32> = with_retry(&cfg, "op", "blob", || {
            calls += 1;
            async { Err::<u32, _>(http_err(StatusCode::ServiceUnavailable)) }
        })
        .await;
        assert!(out.is_err());
        assert_eq!(
            calls, cfg.attempts,
            "must stop at the configured attempt cap"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn with_retry_does_not_retry_client_errors() {
        let cfg = test_cfg();
        let mut calls = 0u32;
        let out: azure_core::Result<u32> = with_retry(&cfg, "op", "blob", || {
            calls += 1;
            async { Err::<u32, _>(http_err(StatusCode::NotFound)) }
        })
        .await;
        assert!(out.is_err());
        assert_eq!(calls, 1, "a 404 must fail fast without retrying");
    }
}
