//! CSI **Node** service: attach a ublk Azure Page Blob device on the node and
//! mount it where the kubelet asks (`NodePublishVolume`), then unmount and tear
//! the device down on `NodeUnpublishVolume`.
//!
//! Each published volume owns a child `ublk-azblob run` process that keeps the
//! `/dev/ublkbN` device alive. The node journal tracks this child until teardown.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tonic::{Request, Response, Status};
use tracing::{error, info, instrument, warn};

use super::proto::node_server::Node;
use super::proto::{
    volume_capability::AccessType, NodeExpandVolumeRequest, NodeExpandVolumeResponse,
    NodeGetCapabilitiesRequest, NodeGetCapabilitiesResponse, NodeGetInfoRequest,
    NodeGetInfoResponse, NodeGetVolumeStatsRequest, NodeGetVolumeStatsResponse,
    NodePublishVolumeRequest, NodePublishVolumeResponse, NodeStageVolumeRequest,
    NodeStageVolumeResponse, NodeUnpublishVolumeRequest, NodeUnpublishVolumeResponse,
    NodeUnstageVolumeRequest, NodeUnstageVolumeResponse,
};
use super::recovery::Registry;
use super::DriverConfig;
use super::{encryption, mount};

/// Default filesystem created on a freshly-provisioned volume.
const DEFAULT_FS_TYPE: &str = "ext4";
/// How long to wait for the ublk device node to appear after spawning the child.
const DEVICE_TIMEOUT: Duration = Duration::from_secs(60);

/// Split a comma- or whitespace-separated option string into trimmed,
/// non-empty tokens (used to parse mount-option StorageClass parameters).
fn split_opts(opts: &str) -> Vec<String> {
    opts.split([',', ' ', '\t', '\n'])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

/// Map per-StorageClass tuning from the volume context (forwarded by the
/// controller) to the `UBLK_*` environment of the volume's `run` child.
///
/// Only non-empty keys are emitted, so each present key overrides the node
/// DaemonSet's inherited default for *this* volume, while absent keys leave the
/// inherited default untouched — letting different StorageClasses use different
/// I/O, buffering, flush and cache settings. The set of forwarded keys is the
/// shared [`super::TUNING_PARAMS`] table.
fn tuning_env(ctx: &HashMap<String, String>) -> Vec<(String, String)> {
    super::TUNING_PARAMS
        .iter()
        .filter_map(|(ctx_key, env_key)| {
            ctx.get(*ctx_key)
                .filter(|s| !s.is_empty())
                .map(|v| (env_key.to_string(), v.clone()))
        })
        .collect()
}

fn cache_share_pages(ctx: &HashMap<String, String>, inherited: Option<&str>) -> bool {
    ctx.get("cacheSharePages")
        .map(String::as_str)
        .filter(|value| !value.is_empty())
        .or_else(|| inherited.filter(|value| !value.is_empty()))
        .map(|value| matches!(value.to_ascii_lowercase().as_str(), "true" | "1" | "yes"))
        .unwrap_or(false)
}

/// Node service implementation.
pub struct NodeService {
    node_id: String,
    config: DriverConfig,
    state: std::path::PathBuf,
    pub(super) volumes: Arc<Registry>,
}

impl NodeService {
    pub fn new(node_id: String, config: DriverConfig, state: &Path) -> anyhow::Result<Self> {
        Ok(Self {
            node_id,
            config,
            state: state.to_path_buf(),
            volumes: Registry::recover(state)?,
        })
    }

    /// Build the `AZURE_STORAGE_*` environment for the child `run` process from
    /// the volume context, request secrets and driver config.
    fn child_env(
        &self,
        ctx: &HashMap<String, String>,
        secrets: &HashMap<String, String>,
        volume_id: &str,
    ) -> anyhow::Result<Vec<(String, String)>> {
        let get = |k: &str| ctx.get(k).cloned();
        let account = get("account").unwrap_or_else(|| self.config.account.clone());
        let endpoint = get("endpoint").unwrap_or_else(|| self.config.endpoint.clone());
        let container = get("container").unwrap_or_else(|| self.config.default_container.clone());
        let blob = get("blob").ok_or_else(|| anyhow::anyhow!("volume context missing 'blob'"))?;

        // Collapse the account / endpoint / container / blob (+ optional
        // read-only snapshot) into a single `UBLK_BLOB_URL` for the
        // child `run` process. A volume is read-only exactly when it targets a
        // blob snapshot (a `templateBlobUrl` with `?snapshot=<timestamp>`); the
        // child derives read-only from the URL's `?snapshot=` alone — there is
        // no separate readOnly flag. The endpoint template's `%s` account
        // placeholder is substituted here so the child sees a resolved URL.
        let snapshot = get("snapshot").filter(|s| !s.is_empty());
        let blob_url = child_blob_url(&endpoint, &account, &container, &blob, snapshot.as_deref());
        // The child reparses this URL, while first-format checks use the
        // original names. Never attach a different disk from the one checked.
        if encryption::mode(ctx)? == encryption::Mode::Luks2 {
            let resolved = crate::bloburl::parse_blob_url(&blob_url)?;
            anyhow::ensure!(
                resolved.account == account
                    && resolved.container == container
                    && resolved.blob == blob
                    && resolved.snapshot == snapshot
                    && resolved.sas.is_none(),
                "encrypted volume identity changed when constructing the device URL"
            );
        }
        let mut env = vec![("UBLK_BLOB_URL".to_string(), blob_url)];

        let account_key = secrets
            .get("accountKey")
            .cloned()
            .or_else(|| self.config.account_key.clone());
        if let Some(key) = account_key {
            env.push(("AZURE_STORAGE_KEY".to_string(), key));
        } else if self.config.use_workload_identity {
            env.push(("AZURE_USE_WORKLOAD_IDENTITY".to_string(), "1".to_string()));
            if let Some(id) = &self.config.workload_identity_client_id {
                env.push(("AZURE_CLIENT_ID".to_string(), id.clone()));
            }
            if let Some(t) = &self.config.workload_identity_tenant_id {
                env.push(("AZURE_TENANT_ID".to_string(), t.clone()));
            }
            if let Some(f) = &self.config.workload_identity_token_file {
                env.push(("AZURE_FEDERATED_TOKEN_FILE".to_string(), f.clone()));
            }
        } else if self.config.use_msi || self.config.msi_client_id.is_some() {
            env.push(("AZURE_USE_MSI".to_string(), "1".to_string()));
            if let Some(id) = &self.config.msi_client_id {
                env.push(("AZURE_MSI_CLIENT_ID".to_string(), id.clone()));
            }
        } else if let (Some(tenant), Some(client), Some(secret)) = (
            secrets
                .get("AZURE_TENANT_ID")
                .or(self.config.sp_tenant_id.as_ref()),
            secrets
                .get("AZURE_CLIENT_ID")
                .or(self.config.sp_client_id.as_ref()),
            secrets
                .get("AZURE_CLIENT_SECRET")
                .or(self.config.sp_client_secret.as_ref()),
        ) {
            env.push(("AZURE_TENANT_ID".to_string(), tenant.clone()));
            env.push(("AZURE_CLIENT_ID".to_string(), client.clone()));
            env.push(("AZURE_CLIENT_SECRET".to_string(), secret.clone()));
        } else {
            anyhow::bail!(
                "no auth configured for node publish: provide secret 'accountKey', \
                 enable Workload Identity, enable MSI, or a service principal \
                 (AZURE_CLIENT_ID / AZURE_TENANT_ID / AZURE_CLIENT_SECRET)"
            );
        }

        // Cluster coordination: when the StorageClass opts in (volume context
        // `coordination: "true"`), enable the cluster lease + blob lock in the
        // child `run` process so at most one node serves the volume.  The holder
        // identity is this node; the lease namespace defaults to the driver
        // pod's namespace (POD_NAMESPACE) unless the context overrides it.
        let coordination = get("coordination")
            .map(|v| matches!(v.to_ascii_lowercase().as_str(), "true" | "1" | "yes"))
            .unwrap_or(false);
        if coordination {
            env.push(("UBLK_COORDINATION".to_string(), "1".to_string()));
            env.push(("UBLK_LEASE_HOLDER".to_string(), self.node_id.clone()));
            let namespace = get("leaseNamespace")
                .or_else(|| std::env::var("POD_NAMESPACE").ok())
                .filter(|n| !n.is_empty());
            if let Some(ns) = namespace {
                env.push(("UBLK_LEASE_NAMESPACE".to_string(), ns));
            }
            if let Some(secs) = get("recoveryTimeoutSecs").filter(|s| !s.is_empty()) {
                env.push(("UBLK_RECOVERY_TIMEOUT_SECS".to_string(), secs));
            }
            if let Some(secs) = get("leaseDurationSecs").filter(|s| !s.is_empty()) {
                env.push(("UBLK_LEASE_DURATION_SECS".to_string(), secs));
            }
        }

        // Read-only / snapshot is carried by `UBLK_BLOB_URL`'s
        // `?snapshot=` query (assembled above), so nothing to add here.
        // SAS token from a `templateBlobUrl` that carries its own signature; the
        // child `run` process authenticates the (possibly cross-account) template
        // blob with it instead of the driver credentials.
        if let Some(sas) = get("sasToken").filter(|s| !s.is_empty()) {
            env.push(("AZURE_STORAGE_SAS".to_string(), sas));
        }

        // Per-StorageClass tuning: each key the controller forwarded into the
        // volume context overrides the node DaemonSet's inherited default
        // (`UBLK_*`) for *this* volume's child, so different StorageClasses can
        // use different I/O, buffering, flush and cache settings.
        env.extend(tuning_env(ctx));

        // Cross-process page sharing: when the node enables a shared cache with
        // `UBLK_CACHE_SHARE_PAGES` (per-StorageClass `cacheSharePages`, else
        // inherited from the DaemonSet), give each volume a stable, unique cache
        // instance name (its volume id) so peers caching the same blob get
        // distinct data files and can share each other's clean pages off local
        // disk.  The blob identity defaults to the container/blob, so concurrent
        // mounts of the *same* blob share pages.
        let inherited_share_pages = std::env::var("UBLK_CACHE_SHARE_PAGES").ok();
        let share_pages = cache_share_pages(ctx, inherited_share_pages.as_deref());
        if share_pages {
            env.push(("UBLK_CACHE_INSTANCE".to_string(), volume_id.to_string()));
        }
        Ok(env)
    }
}

/// Assemble a single `UBLK_BLOB_URL` for the child `run` process from
/// the per-volume endpoint template, account, container, blob and optional
/// read-only snapshot.
///
/// The endpoint's `%s` account placeholder is substituted here so the child
/// receives a fully-resolved, `parse_blob_url`-parseable URL: when the endpoint
/// host already encodes the account (subdomain / production style, e.g.
/// `<account>.blob.core.windows.net` or a custom `<account>.host...`) the path
/// is just `/<container>/<blob>`; for path-style hosts (IP / single-label) the
/// account is the leading path segment so it round-trips.
fn child_blob_url(
    endpoint: &str,
    account: &str,
    container: &str,
    blob: &str,
    snapshot: Option<&str>,
) -> String {
    let resolved = endpoint.replace("%s", account);
    let base = resolved.trim_end_matches('/');
    let account_in_host = azure_core::http::Url::parse(&format!("{base}/"))
        .ok()
        .and_then(|u| u.host_str().map(crate::bloburl::is_subdomain_host))
        .unwrap_or(false);
    let account_in_path = base.split('/').any(|seg| seg == account);
    let mut url = if account_in_host || account_in_path {
        format!("{base}/{container}/{blob}")
    } else {
        format!("{base}/{account}/{container}/{blob}")
    };
    if let Some(s) = snapshot {
        url.push_str("?snapshot=");
        url.push_str(s);
    }
    url
}

#[tonic::async_trait]
impl Node for NodeService {
    #[instrument(skip(self, request))]
    async fn node_publish_volume(
        &self,
        request: Request<NodePublishVolumeRequest>,
    ) -> Result<Response<NodePublishVolumeResponse>, Status> {
        let req = request.into_inner();
        if req.volume_id.is_empty() {
            return Err(Status::invalid_argument("volume id is required"));
        }
        if req.target_path.is_empty() {
            return Err(Status::invalid_argument("target path is required"));
        }

        let mode = encryption::mode(&req.volume_context)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let bitlocker = mode == encryption::Mode::BitLocker;
        let luks = mode == encryption::Mode::Luks2;
        if bitlocker != req.volume_id.starts_with(encryption::BITLOCKER_PREFIX) {
            return Err(Status::invalid_argument(
                "BitLocker volume handle and encryption mode disagree",
            ));
        }
        if bitlocker {
            encryption::bitlocker_capabilities(req.volume_capability.as_slice())
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            let pv = req
                .volume_context
                .get("snapshotPv")
                .map(String::as_str)
                .unwrap_or("");
            let (expected, _) = encryption::bitlocker_snapshot(&req.volume_context, pv)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            if expected != req.volume_id || self.node_id.is_empty() {
                return Err(Status::invalid_argument(
                    "invalid BitLocker snapshot or node identity",
                ));
            }
            if self.config.use_nbd {
                return Err(Status::failed_precondition(
                    "BitLocker requires ublk, not NBD",
                ));
            }
        }
        let broker_volume = if luks {
            super::publish_backing_id(&req.volume_id, &req.volume_context)
                .map_err(|e| Status::invalid_argument(e.to_string()))?
        } else if super::snapshot_handle(&req.volume_id) {
            return Err(Status::invalid_argument(
                "encrypted snapshot requires LUKS2",
            ));
        } else {
            String::new()
        };
        // Resolve filesystem type and mount flags. The controller forwards the
        // StorageClass `newBlobFsType` (fresh blob) and, when provisioning from a
        // golden-image template, `templateBlobFsType` (the template's existing
        // filesystem). The template type takes precedence — a templated volume is
        // mounted, never formatted. The CSI `volume_capability` mount fs_type
        // (when set) overrides either.
        let mut fs_type = req
            .volume_context
            .get("templateBlobFsType")
            .filter(|s| !s.is_empty())
            .or_else(|| {
                req.volume_context
                    .get("newBlobFsType")
                    .filter(|s| !s.is_empty())
            })
            .or_else(|| {
                // Backward compatibility: volumes provisioned by an earlier
                // driver version stored their filesystem under the legacy
                // `fsType` key. Fall back to it so previously-provisioned
                // non-ext4 volumes can still be remounted after an upgrade.
                req.volume_context.get("fsType").filter(|s| !s.is_empty())
            })
            .cloned()
            .unwrap_or_else(|| if bitlocker { "ntfs" } else { DEFAULT_FS_TYPE }.to_string());
        let mut mount_flags: Vec<String> = Vec::new();
        if let Some(cap) = &req.volume_capability {
            match &cap.access_type {
                Some(AccessType::Mount(m)) => {
                    if !m.fs_type.is_empty() {
                        fs_type = m.fs_type.clone();
                    }
                    mount_flags = m.mount_flags.clone();
                }
                Some(AccessType::Block(_)) => {
                    return Err(Status::invalid_argument(
                        "raw block volumes are not supported; request a filesystem (Mount) volume",
                    ));
                }
                None => {}
            }
        }
        // Built-in mount options from the filesystem profile. The advanced
        // `templateBlobMountArgsOverwrite` parameter (template volumes only) overwrites
        // these precooked defaults when set.
        match req
            .volume_context
            .get("templateBlobMountArgsOverwrite")
            .map(|opts| split_opts(opts))
            .filter(|over| !over.is_empty())
        {
            Some(over) => mount_flags.extend(over),
            None => mount_flags.extend(
                mount::fs_profile(&fs_type)
                    .mount_options
                    .iter()
                    .map(|s| s.to_string()),
            ),
        }

        let size: u64 = req
            .volume_context
            .get("size")
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);

        if bitlocker {
            if fs_type != "ntfs" || size == 0 || !size.is_multiple_of(512) {
                return Err(Status::invalid_argument(
                    "BitLocker requires a sized read-only NTFS mount",
                ));
            }
            mount_flags.extend(["nosuid".into(), "nodev".into(), "noexec".into()]);
        }
        // Only LUKS needs a local mapper. BitLocker is decrypted upstream.
        let mut volume = self.volumes.lock(&req.volume_id, &req.target_path).await;
        if volume
            .published(luks)
            .map_err(|e| Status::failed_precondition(e.to_string()))?
        {
            return Ok(Response::new(NodePublishVolumeResponse {}));
        }
        let mut env = if bitlocker {
            vec![(
                "UBLK_BLOB_URL".into(),
                req.volume_context["templateBlobUrl"].clone(),
            )]
        } else {
            self.child_env(&req.volume_context, &req.secrets, &req.volume_id)
                .map_err(|e| Status::invalid_argument(format!("{e:#}")))?
        };

        let volume_id = req.volume_id.clone();
        let target = req.target_path.clone();
        // The device is read-only when the CSI request asks for it, or when the
        // StorageClass selects a snapshot.  A snapshot is immutable, so mounting
        // read-write over it would fail on first write; force a read-only mount
        // (and skip mkfs) in that case.
        let snapshot_id = req
            .volume_context
            .get("snapshot")
            .map(String::as_str)
            .unwrap_or("");
        let device_read_only = bitlocker || !snapshot_id.is_empty();
        let encrypted_instance = luks.then(|| encryption::instance(&volume_id, snapshot_id));
        let readonly = req.readonly || device_read_only;
        // Ephemeral overlay: when the StorageClass opts in (`overlay: "true"`),
        // present a *writable* merged view over the immutable snapshot by
        // stacking an overlayfs whose writable upper layer lives on node-local
        // disk and is discarded on unpublish (pod-local changes never reach the
        // immutable blob). Only meaningful for a read-only snapshot device — the
        // lower must already carry a filesystem and stay immutable.
        let overlay_enabled = req
            .volume_context
            .get("overlay")
            .map(|v| matches!(v.to_ascii_lowercase().as_str(), "true" | "1" | "yes"))
            .unwrap_or(false);
        if overlay_enabled && !device_read_only {
            return Err(Status::invalid_argument(
                "overlay (ephemeral local writes) is only supported for read-only \
                 snapshot volumes (a templateBlobUrl with ?snapshot=)",
            ));
        }
        let overlay_dirs = if overlay_enabled {
            // Optional operator-chosen filesystem for the ephemeral write scratch
            // (overlayfs upper/work). When unset the scratch lives next to the
            // CSI target; when set the operator must have pre-created/mounted the
            // path on this node (e.g. an SSD or tmpfs).
            let scratch_base = req
                .volume_context
                .get("overlayScratchDir")
                .map(String::as_str)
                .filter(|s| !s.is_empty());
            if luks && scratch_base.is_none() {
                return Err(Status::invalid_argument(
                    "encrypted overlays require an explicit overlayScratchDir on protected local storage",
                ));
            }
            if let Some(base) = scratch_base {
                let meta = std::fs::metadata(base).map_err(|e| {
                    Status::invalid_argument(format!(
                        "overlayScratchDir {base:?} is not accessible on this node \
                         (must be a pre-created directory): {e}"
                    ))
                })?;
                if !meta.is_dir() {
                    return Err(Status::invalid_argument(format!(
                        "overlayScratchDir {base:?} is not a directory"
                    )));
                }
            }
            Some(
                mount::overlay_dirs(
                    &target,
                    scratch_base,
                    encrypted_instance.as_deref().unwrap_or(&volume_id),
                )
                .fresh_scratch()
                .map_err(|e| Status::internal(format!("select overlay scratch: {e:#}")))?,
            )
        } else {
            None
        };
        // A volume copied from a `templateBlobUrl` already carries a filesystem;
        // never reformat it (the copy is the user's golden image).
        let from_template = req
            .volume_context
            .get("fromTemplate")
            .map(|v| matches!(v.to_ascii_lowercase().as_str(), "true" | "1" | "yes"))
            .unwrap_or(false);
        let node_id = self.node_id.clone();
        let config = self.config.clone();
        let initialize = req
            .volume_context
            .get("initializeLuks")
            .is_some_and(|s| s == "true");
        if let Some(cache_id) = encrypted_instance {
            let (_, account, container, blob) = super::parse_volume_id(&broker_volume)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            if node_id.is_empty()
                || volume_id.starts_with(super::RO_VOLUME_ID_PREFIX) != device_read_only
                || from_template
                || [
                    ("account", &account),
                    ("container", &container),
                    ("blob", &blob),
                ]
                .iter()
                .any(|(k, v)| req.volume_context.get(*k) != Some(*v))
            {
                return Err(Status::invalid_argument(
                    "invalid encrypted volume identity or template",
                ));
            }
            env.push(("UBLK_CACHE_INSTANCE".into(), cache_id));
            env.push(("UBLK_DISABLE_BLOB_LOCK".into(), "false".into()));
        } else if initialize {
            return Err(Status::invalid_argument(
                "initializeLuks requires encryption: luks2",
            ));
        }
        // Optional `fsck` pass before mounting an already-formatted, writable
        // device. Defaults to off; `true`/`preen` preens, `force` runs a full
        // check. A read-only device can't be repaired in place, so fsck is
        // skipped there (see below).
        let fsck_mode = mount::FsckMode::parse(
            req.volume_context
                .get("fsck")
                .map(String::as_str)
                .unwrap_or(""),
        )
        .map_err(|e| Status::invalid_argument(format!("{e:#}")))?;
        let use_nbd = self.config.use_nbd;
        let nbd_host = self.config.nbd_host.clone();
        let nbd_port_start = self.config.nbd_port_start;

        info!(use_nbd = use_nbd, nbd_host = %nbd_host, nbd_port_start = nbd_port_start, "NodePublishVolume: NBD config");

        let state = self.state.clone();
        // The device + filesystem work is blocking; run it off the async runtime.
        let result = tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            if mode != encryption::Mode::None {
                encryption::check_memory(&state)?;
            }
            volume.prepare(luks)?;
            let raw_device = volume.attach(overlay_dirs.clone(), luks, || {
                // Build NBD listen address if NBD mode is enabled
                let nbd_listen = if use_nbd {
                    // Allocate a unique free port per volume so multiple volumes
                    // (or a remount racing a still-flushing previous server) on
                    // the same node don't collide on a single shared port.
                    let port = mount::find_free_port(&nbd_host, nbd_port_start, 1024)?;
                    let listen = format!("{}:{}", nbd_host, port);
                    info!(listen = %listen, "NBD mode enabled, will connect to NBD server");
                    Some(listen)
                } else {
                    info!("ublk mode enabled, will wait for /dev/ublkbN");
                    None
                };

                // Snapshot existing ublk devices *before* spawning the child so a
                // fast child that creates /dev/ublkbN before we look isn't already
                // in the "before" set (which would make it invisible as "new").
                let ublk_before = if nbd_listen.is_none() {
                    mount::list_ublk_devices()
                } else {
                    Default::default()
                };

                let child = mount::spawn_device(size, &env, nbd_listen.clone(), bitlocker.then_some(node_id.as_str()))?;
                Ok((
                    child,
                    move |child: &mut std::process::Child| match nbd_listen {
                        Some(addr) => mount::wait_and_connect_nbd(&addr, child, DEVICE_TIMEOUT),
                        None => mount::wait_for_new_device(&ublk_before, child, DEVICE_TIMEOUT),
                    },
                ))
            })?;

            let mut device = raw_device.clone();
            let outcome = (|| -> anyhow::Result<()> {
                let mut formatted = false;
                if bitlocker {
                    return mount::mount(&device, &target, "ntfs", &mount_flags, true);
                } else if luks {
                    let (mapper, mkfs_pending) = encryption::open(
                        &raw_device,
                        &node_id,
                        &volume_id,
                        &broker_volume,
                        readonly,
                        initialize,
                        |preparation| {
                            anyhow::ensure!(
                                mount::fs_profile(&fs_type).mkfs_options.is_some(),
                                "cannot format requested filesystem type"
                            );
                            // A missing header alone must not trigger a reformat.
                            // Verify the provisioner's marker and sparsity under the child lease.
                            let (_, account, container, blob) = super::parse_volume_id(&volume_id)?;
                            anyhow::ensure!(
                                req.volume_context.get("endpoint")
                                    == Some(&super::account_endpoint(&config, &account)),
                                "encrypted volume endpoint missing or differs from configured storage"
                            );
                            let (backend, auth) = super::build_backend_concrete(
                                &config,
                                &account,
                                &container,
                                &blob,
                                &req.secrets,
                            )?;
                            let backend =
                                backend.with_page_list(crate::auth::build_pipeline(&auth)?);
                            tokio::runtime::Handle::current()
                                .block_on(backend.verify_luks_initialization(preparation))
                        },
                    )?;
                    device = mapper;
                    // Never infer permission to mkfs from a failed probe of
                    // an existing decrypted volume.
                    if mkfs_pending {
                        mount::mkfs(&device, &fs_type)?;
                        encryption::finish_initialization(&raw_device, &device)?;
                        formatted = true;
                    }
                } else if mount::has_filesystem(&device) {
                    info!(device = %device, "existing filesystem detected; skipping mkfs");
                } else if from_template {
                    // The blob was copied from a golden-image template, which is
                    // already formatted; never reformat it.
                    info!(device = %device, "volume copied from template; skipping mkfs");
                } else if readonly {
                    // A read-only device has no filesystem we can create; the
                    // blob must already contain one.
                    anyhow::bail!(
                        "device {device} is read-only and has no filesystem; \
                         a read-only/snapshot volume must already be formatted"
                    );
                } else {
                    mount::mkfs(&device, &fs_type)?;
                    formatted = true;
                }
                // Optionally fsck an existing filesystem before mounting. A
                // freshly `mkfs`'d device is already clean, and a read-only
                // device can't be repaired in place, so skip fsck in both cases.
                if fsck_mode != mount::FsckMode::Off && !formatted && !readonly {
                    mount::fsck(&device, &fs_type, fsck_mode)?;
                }
                match &overlay_dirs {
                    // Ephemeral overlay: mount the immutable device read-only as
                    // the lower and stack a writable node-local upper at target.
                    Some(dirs) => {
                        mount::mount_overlay(&device, &target, &fs_type, &mount_flags, dirs)?;
                        volume.record_scratch(dirs)?;
                    }
                    None => mount::mount(&device, &target, &fs_type, &mount_flags, readonly)?,
                }
                Ok(())
            })();

            if let Err(e) = outcome {
                if let Err(rollback) = volume.teardown() {
                    warn!(%rollback, "publish rollback pending; retained device and journal");
                }
                return Err(e);
            }
            Ok(())
        })
        .await
        .map_err(|e| Status::internal(format!("publish task panicked: {e}")))?;

        result.map_err(|e| {
            error!(error = %format!("{e:#}"), "NodePublishVolume failed");
            Status::internal(format!("{e:#}"))
        })?;

        info!(volume_id = %req.volume_id, target = %req.target_path, "NodePublishVolume done");
        Ok(Response::new(NodePublishVolumeResponse {}))
    }

    #[instrument(skip(self, request))]
    async fn node_unpublish_volume(
        &self,
        request: Request<NodeUnpublishVolumeRequest>,
    ) -> Result<Response<NodeUnpublishVolumeResponse>, Status> {
        let req = request.into_inner();
        if req.volume_id.is_empty() {
            return Err(Status::invalid_argument("volume id is required"));
        }
        if req.target_path.is_empty() {
            return Err(Status::invalid_argument("target path is required"));
        }

        let mut volume = self.volumes.lock(&req.volume_id, &req.target_path).await;
        let result = tokio::task::spawn_blocking(move || volume.unpublish())
            .await
            .map_err(|e| Status::internal(format!("unpublish task panicked: {e}")))?;

        result.map_err(|e| {
            error!(error = %format!("{e:#}"), "NodeUnpublishVolume failed");
            Status::internal(format!("{e:#}"))
        })?;

        info!(volume_id = %req.volume_id, "NodeUnpublishVolume done");
        Ok(Response::new(NodeUnpublishVolumeResponse {}))
    }

    async fn node_get_capabilities(
        &self,
        _request: Request<NodeGetCapabilitiesRequest>,
    ) -> Result<Response<NodeGetCapabilitiesResponse>, Status> {
        // No staging and no online expansion: publish/unpublish do all the work.
        Ok(Response::new(NodeGetCapabilitiesResponse {
            capabilities: Vec::new(),
        }))
    }

    async fn node_get_info(
        &self,
        _request: Request<NodeGetInfoRequest>,
    ) -> Result<Response<NodeGetInfoResponse>, Status> {
        Ok(Response::new(NodeGetInfoResponse {
            node_id: self.node_id.clone(),
            max_volumes_per_node: 0,
            accessible_topology: None,
        }))
    }

    // ── Unimplemented node RPCs ───────────────────────────────────────────────

    async fn node_stage_volume(
        &self,
        _request: Request<NodeStageVolumeRequest>,
    ) -> Result<Response<NodeStageVolumeResponse>, Status> {
        Err(Status::unimplemented("NodeStageVolume"))
    }

    async fn node_unstage_volume(
        &self,
        _request: Request<NodeUnstageVolumeRequest>,
    ) -> Result<Response<NodeUnstageVolumeResponse>, Status> {
        Err(Status::unimplemented("NodeUnstageVolume"))
    }

    async fn node_get_volume_stats(
        &self,
        _request: Request<NodeGetVolumeStatsRequest>,
    ) -> Result<Response<NodeGetVolumeStatsResponse>, Status> {
        Err(Status::unimplemented("NodeGetVolumeStats"))
    }

    async fn node_expand_volume(
        &self,
        _request: Request<NodeExpandVolumeRequest>,
    ) -> Result<Response<NodeExpandVolumeResponse>, Status> {
        Err(Status::unimplemented("NodeExpandVolume"))
    }
}

#[cfg(test)]
mod tests {
    use super::{cache_share_pages, child_blob_url, split_opts, tuning_env};
    use crate::bloburl::parse_blob_url;
    use std::collections::HashMap;

    #[test]
    fn tuning_env_maps_present_nonempty_keys() {
        let ctx: HashMap<String, String> = [
            ("cacheDir", "/mnt/ssd/cache"),
            ("cachePageSize", "4194304"),
            ("cacheMaxBytes", "1073741824"),
            ("cacheSharePages", "true"),
            ("cacheWarmup", "true"),
            ("cacheWarmupBytes", "0"),
            ("cacheWarmupConcurrency", "8"),
            ("maxDirtyPages", "128"),
            ("pageSize", "0"),
            ("uploadBandwidth", "1048576"),
            ("flushConcurrency", "4"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let env: HashMap<String, String> = tuning_env(&ctx).into_iter().collect();
        assert_eq!(env.get("UBLK_CACHE_DIR").unwrap(), "/mnt/ssd/cache");
        assert_eq!(env.get("UBLK_CACHE_PAGE_SIZE").unwrap(), "4194304");
        assert_eq!(env.get("UBLK_CACHE_MAX_BYTES").unwrap(), "1073741824");
        assert_eq!(env.get("UBLK_CACHE_SHARE_PAGES").unwrap(), "true");
        assert_eq!(env.get("UBLK_CACHE_WARMUP").unwrap(), "true");
        assert_eq!(env.get("UBLK_CACHE_WARMUP_BYTES").unwrap(), "0");
        assert_eq!(env.get("UBLK_CACHE_WARMUP_CONCURRENCY").unwrap(), "8");
        assert_eq!(env.get("UBLK_MAX_DIRTY_PAGES").unwrap(), "128");
        assert_eq!(env.get("UBLK_PAGE_SIZE").unwrap(), "0");
        assert_eq!(env.get("UBLK_UPLOAD_BANDWIDTH").unwrap(), "1048576");
        assert_eq!(env.get("UBLK_FLUSH_CONCURRENCY").unwrap(), "4");
    }

    #[test]
    fn tuning_env_skips_absent_and_empty_keys() {
        // No tuning keys at all → no env (inherit the node DaemonSet defaults).
        assert!(tuning_env(&HashMap::new()).is_empty());
        // An explicitly-empty value is skipped (does not clobber the inherited
        // default with an empty override).
        let ctx: HashMap<String, String> = [("cacheDir".to_string(), String::new())]
            .into_iter()
            .collect();
        assert!(tuning_env(&ctx).is_empty());
    }

    #[test]
    fn empty_cache_share_pages_inherits_node_default() {
        let ctx = HashMap::from([("cacheSharePages".to_string(), String::new())]);
        assert!(cache_share_pages(&ctx, Some("true")));
        assert!(!cache_share_pages(&ctx, Some("false")));
    }

    #[test]
    fn split_opts_parses_mixed_separators() {
        // Comma, space, tab and newline all separate tokens; surrounding
        // whitespace is trimmed and empty tokens dropped.
        assert_eq!(
            split_opts("noatime, nodiratime\tro\nrw"),
            vec!["noatime", "nodiratime", "ro", "rw"]
        );
        // Leading/trailing/duplicate separators yield no empty tokens.
        assert_eq!(split_opts(" , noatime ,, ro , "), vec!["noatime", "ro"]);
        // A single option.
        assert_eq!(split_opts("ro"), vec!["ro"]);
        // All-whitespace / empty input yields nothing.
        assert!(split_opts("   \t\n ").is_empty());
        assert!(split_opts("").is_empty());
    }

    #[test]
    fn child_blob_url_subdomain_template_roundtrips() {
        let url = child_blob_url(
            "https://%s.blob.core.windows.net/",
            "myacct",
            "images",
            "golden/disk.vhd",
            None,
        );
        assert_eq!(
            url,
            "https://myacct.blob.core.windows.net/images/golden/disk.vhd"
        );
        let r = parse_blob_url(&url).unwrap();
        assert_eq!(r.account, "myacct");
        assert_eq!(r.container, "images");
        assert_eq!(r.blob, "golden/disk.vhd");
        assert_eq!(r.snapshot, None);
    }

    #[test]
    fn encrypted_child_must_target_the_provisioned_blob() {
        let dir = tempfile::tempdir().unwrap();
        let node = super::NodeService::new("node".into(), Default::default(), dir.path()).unwrap();
        let mut ctx: HashMap<String, String> = [
            ("encryption", "luks2"),
            ("account", "acct"),
            ("container", "disks"),
            ("endpoint", "https://acct.blob.core.windows.net/"),
            ("blob", "images/disk"),
        ]
        .into_iter()
        .map(|(k, v)| (k.into(), v.into()))
        .collect();
        let secrets = [("accountKey".into(), "test".into())].into();
        assert!(node.child_env(&ctx, &secrets, "id").is_ok());
        for name in ["disk?x=y", "disk#part", "other/../disk", "images//disk"] {
            ctx.insert("blob".into(), name.into());
            assert!(node.child_env(&ctx, &secrets, "id").is_err(), "{name}");
        }
    }

    #[tokio::test]
    async fn bitlocker_publish_rejects_mode_downgrade_or_snapshot_substitution() {
        use super::{encryption, Node, NodePublishVolumeRequest};
        use crate::csi::proto::{
            volume_capability::{access_mode::Mode, AccessMode, AccessType},
            VolumeCapability,
        };
        let dir = tempfile::tempdir().unwrap();
        let node =
            super::NodeService::new("worker".into(), Default::default(), dir.path()).unwrap();
        let mut ctx = HashMap::from([
            ("encryption".into(), "bitlocker".into()),
            (
                "templateBlobUrl".into(),
                "https://acct.blob.core.windows.net/images/disk?snapshot=2026-01-01T00:00:00Z"
                    .into(),
            ),
            ("snapshotPv".into(), "pv".into()),
            ("size".into(), "4096".into()),
        ]);
        let (id, _) = encryption::bitlocker_snapshot(&ctx, "pv").unwrap();
        for (key, value) in [
            ("encryption", "none"),
            ("encryption", "luks2"),
            ("snapshotPv", "other"),
        ] {
            let old = ctx.insert(key.into(), value.into()).unwrap();
            let req = NodePublishVolumeRequest {
                volume_id: id.clone(),
                volume_context: ctx.clone(),
                volume_capability: Some(VolumeCapability {
                    access_type: Some(AccessType::Mount(Default::default())),
                    access_mode: Some(AccessMode {
                        mode: Mode::MultiNodeReaderOnly as i32,
                    }),
                }),
                target_path: dir.path().join("target").to_str().unwrap().into(),
                ..Default::default()
            };
            let err = node
                .node_publish_volume(tonic::Request::new(req))
                .await
                .unwrap_err();
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
            ctx.insert(key.into(), old);
        }
    }

    #[test]
    fn child_blob_url_appends_snapshot() {
        let url = child_blob_url(
            "http://%s.blob.localhost:10000/",
            "devstoreaccount1",
            "c",
            "b",
            Some("2026-06-20T20:06:28.7995412Z"),
        );
        let r = parse_blob_url(&url).unwrap();
        assert_eq!(r.account, "devstoreaccount1");
        assert_eq!(r.container, "c");
        assert_eq!(r.blob, "b");
        assert_eq!(r.snapshot.as_deref(), Some("2026-06-20T20:06:28.7995412Z"));
    }

    #[test]
    fn child_blob_url_path_style_account_in_path() {
        // Azurite path-style endpoint already carrying the account segment.
        let url = child_blob_url(
            "http://127.0.0.1:10000/devstoreaccount1",
            "devstoreaccount1",
            "c",
            "b",
            None,
        );
        assert_eq!(url, "http://127.0.0.1:10000/devstoreaccount1/c/b");
        let r = parse_blob_url(&url).unwrap();
        assert_eq!(r.account, "devstoreaccount1");
        assert_eq!(r.container, "c");
        assert_eq!(r.blob, "b");
    }

    #[test]
    fn child_blob_url_path_style_account_prepended() {
        // Bare path-style endpoint (no account); account becomes the leading segment.
        let url = child_blob_url("http://127.0.0.1:10000/", "acct", "c", "b", None);
        assert_eq!(url, "http://127.0.0.1:10000/acct/c/b");
        let r = parse_blob_url(&url).unwrap();
        assert_eq!(r.account, "acct");
    }

    #[test]
    fn child_blob_url_k8s_e2e_subdomain_endpoint() {
        // Mirrors the k8s e2e endpoint: a `%s` account placeholder in the host
        // (production/subdomain style — account read from the host).
        let url = child_blob_url(
            "http://%s.azurite.kube-system.svc.cluster.local:10000/",
            "devstoreaccount1",
            "ublk-azblob-volumes",
            "default/volumes/pvc-abc",
            None,
        );
        assert_eq!(
            url,
            "http://devstoreaccount1.azurite.kube-system.svc.cluster.local:10000/ublk-azblob-volumes/default/volumes/pvc-abc"
        );
        let r = parse_blob_url(&url).unwrap();
        assert_eq!(r.account, "devstoreaccount1");
        assert_eq!(r.container, "ublk-azblob-volumes");
        assert_eq!(r.blob, "default/volumes/pvc-abc");
    }
}
