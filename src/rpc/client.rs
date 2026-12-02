use super::transport::{channel, connection::Connection, control, noise::Lane};
use super::{
    MESSAGE_LIMIT, PROTOCOL, SESSION_LIMIT,
    latency::{self, Path, Policy},
    wire,
};
use crate::cluster::{
    IdentityFile, NodeState,
    directory::{Discovery, Endpoint},
};
use anyhow::{Context, Result, ensure};
use std::{
    collections::HashSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{Mutex as AsyncMutex, Semaphore, mpsc},
    time::Instant,
};
use tonic::Status;
use uuid::Uuid;

mod adaptive;
mod routing;
mod session_route;
use routing::{Reason, Request};

const DEADLINE: Duration = Duration::from_secs(15);
const ATTEMPT: Duration = Duration::from_secs(5);

#[cfg(test)]
#[path = "../../tests/rpc/transport.rs"]
mod transport_tests;

struct Health {
    failures: u32,
    retry_at: Instant,
}

#[derive(Default)]
struct UnaryPath {
    control: Option<Uuid>,
    generation: u64,
    variable: bool,
    latency: Option<Path>,
    next_probe: Option<Instant>,
}

impl UnaryPath {
    fn observe(&mut self, id: Option<Uuid>, initial: Policy) {
        if self.control != id {
            self.variable |= self.control.is_some();
            self.generation = self.generation.wrapping_add(1);
            self.control = id;
            self.latency = id.map(|_| Path::new(initial, Instant::now()));
            self.next_probe = None;
        }
    }
}

struct Peer {
    tunnel: AsyncMutex<Option<super::transport::relay::Tunnel>>,
    address: Uuid,
    affinity: u64,
    samples: Mutex<[adaptive::Samples; 2]>,
    unary_attempts: AtomicU64,
    endpoint: Endpoint,
    route: Mutex<UnaryPath>,
    health: Mutex<Health>,
    statistics: Arc<crate::status::stats::Counters>,
}

impl Peer {
    fn failed(&self) {
        let mut health = self.health.lock().unwrap();
        health.failures = (health.failures + 1).min(6);
        health.retry_at = Instant::now()
            + Duration::from_millis(
                ((500u64 << health.failures) + u64::from(Uuid::new_v4().as_bytes()[0])).min(30_000),
            );
    }

    fn succeeded(&self) {
        let mut health = self.health.lock().unwrap();
        health.failures = 0;
        health.retry_at = Instant::now();
    }
}

struct Addresses {
    peers: Vec<Arc<Peer>>,
    revision: i64,
}

struct SessionRoute {
    address: String,
    ingress: Uuid,
    executor: Uuid,
    reason: Reason,
    latency: std::sync::Weak<Mutex<Path>>,
    probes: Arc<Mutex<SessionProbes>>,
}

#[derive(Default, serde::Serialize)]
struct SessionProbes {
    ingress_rtt_us: Option<u64>,
    executor_rtt_us: Option<u64>,
    ingress_misses: u32,
    executor_misses: u32,
}

pub(crate) struct Client {
    pub(crate) identity: NodeState,
    pub(crate) node_pool: std::sync::OnceLock<Arc<super::transport::pool::Pool>>,
    region: Option<String>,
    node_url: Option<String>,
    active_session: Mutex<Option<SessionRoute>>,
    pub(crate) file: IdentityFile,
    pub(crate) discovery: Arc<Discovery>,
    addresses: AsyncMutex<Addresses>,
    cursor: AtomicU64,
    method_cursors: [AtomicU64; 2],
    preferences: [Mutex<adaptive::Preference>; 2],
    last_calls: Mutex<[Option<(Uuid, Uuid, Reason)>; 2]>,
    requests: Semaphore,
    metrics: Arc<super::metrics::Metrics>,
}

impl Client {
    pub(crate) fn new(
        url: &str,
        path: &std::path::Path,
        file: IdentityFile,
        hosts: crate::cluster::hosts::Hosts,
    ) -> Result<Self> {
        let identity = file.state()?;
        ensure!(
            matches!(
                identity.role.as_str(),
                "data" | "worker" | "node" | "storage" | "relay"
            ),
            "control_url requires an API node identity"
        );
        let discovery = Arc::new(Discovery::new(url, path, hosts)?);
        Ok(Self {
            identity,
            node_pool: Default::default(),
            region: None,
            node_url: None,
            active_session: Default::default(),
            file,
            discovery,
            addresses: AsyncMutex::new(Addresses {
                peers: Vec::new(),
                revision: 0,
            }),
            method_cursors: Default::default(),
            preferences: Default::default(),
            last_calls: Default::default(),
            cursor: AtomicU64::new(u64::from_le_bytes(
                Uuid::new_v4().as_bytes()[..8].try_into().unwrap(),
            )),
            requests: Semaphore::new(64),
            metrics: Arc::default(),
        })
    }

    pub(crate) fn with_region(mut self, region: Option<String>) -> Self {
        self.region = region;
        self
    }

    pub(crate) fn with_node_url(mut self, url: Option<String>) -> Self {
        self.node_url = url;
        self
    }

    pub(crate) fn pool(&self) -> Result<&Arc<super::transport::pool::Pool>, Status> {
        self.node_pool
            .get()
            .ok_or_else(|| Status::unavailable("node transport is starting"))
    }

    pub(crate) async fn resolve_peer(
        &self,
        id: Uuid,
        certificate: Option<&crate::cluster::certificate::Certificate>,
    ) -> Result<Option<Endpoint>, Status> {
        let input = wire::PeerQuery {
            node_id: id.to_string(),
            certificate_json: certificate
                .map(serde_json::to_vec)
                .transpose()
                .map_err(|_| Status::invalid_argument("invalid peer certificate"))?
                .unwrap_or_default(),
        };
        let reply: wire::PeerReply = self
            .unary(input, wire::NodeMethod::NodeControlResolvePeer)
            .await?;
        if certificate.is_some() {
            return Ok(None);
        }
        serde_json::from_slice(&reply.endpoint_json)
            .map(Some)
            .map_err(|_| Status::data_loss("invalid peer endpoint"))
    }
    async fn peers(&self) -> Result<Vec<Arc<Peer>>, Status> {
        let mut current = self.addresses.lock().await;
        let now = Instant::now();
        let revision = *self.discovery.revision.borrow();
        if current.peers.is_empty() || current.revision != revision || !self.discovery.valid() {
            let (revision, controls) = self
                .discovery
                .versioned_controls(&self.file, false)
                .await
                .map_err(|_| {
                Status::unavailable("a current control announcement is required")
            })?;
            if let Some(pool) = self.node_pool.get() {
                pool.publish_controls(revision, &controls);
            }
            let mut next = Vec::with_capacity(controls.len());
            for endpoint in controls {
                if self.identity.role == "relay" && endpoint.certificate.claims.role != "control" {
                    continue;
                }
                if let Some(peer) = current.peers.iter().find(|p| {
                    p.endpoint.url == endpoint.url
                        && p.endpoint.certificate == endpoint.certificate
                        && p.endpoint.region == endpoint.region
                }) {
                    next.push(peer.clone());
                    continue;
                }
                next.push(Arc::new(Peer {
                    tunnel: Default::default(),
                    address: endpoint.certificate.claims.node_id,
                    affinity: routing::affinity(
                        self.identity.node_id,
                        endpoint.certificate.claims.node_id,
                    ),
                    samples: Default::default(),
                    unary_attempts: Default::default(),
                    endpoint,
                    route: Default::default(),
                    statistics: Default::default(),
                    health: Mutex::new(Health {
                        failures: 0,
                        retry_at: now,
                    }),
                }));
            }
            next.sort_by_key(|p| p.address);
            current.peers = next;
            current.revision = revision;
        }
        if current.peers.is_empty() {
            return Err(Status::unavailable("no authenticated control is available"));
        }
        Ok(current.peers.clone())
    }

    async fn connection(&self, peer: &Peer) -> Result<Connection, Status> {
        let pool = self.pool()?;
        if !self.discovery.permits(&peer.endpoint) {
            return Err(Status::unavailable("control announcement changed"));
        }
        if peer.endpoint.certificate.claims.role == "relay" {
            let mut tunnel = peer.tunnel.lock().await;
            let active = tunnel.as_ref().filter(|t| {
                !t.connection.is_closed()
                    && !t.ingress.is_closed()
                    && self.discovery.permits(&t.executor)
            });
            if let Some(active) = active
                && pool.uses_preferred_address(&active.ingress, &peer.endpoint.url)
            {
                return Ok(active.connection.clone());
            }
            let outer = pool
                .connection(&self.file, &peer.endpoint, Lane::Control)
                .await
                .map_err(|_| Status::unavailable("relay is unreachable"))?;
            if let Some(active) = active
                && active.ingress.same(&outer)
            {
                return Ok(active.connection.clone());
            }
            let interval = if self.region.is_some() && self.region == peer.endpoint.region {
                500
            } else {
                1000
            };
            let next =
                super::transport::relay::connect(&self.file, &self.discovery, &outer, interval)
                    .await?;
            if !self.discovery.permits(&peer.endpoint) || !self.discovery.permits(&next.executor) {
                next.connection.close();
                return Err(Status::unavailable("relay route was withdrawn"));
            }
            let conn = next.connection.clone();
            *tunnel = Some(next);
            return Ok(conn);
        }
        let cold = pool
            .established(&peer.endpoint.certificate, Lane::Control)
            .is_none();
        let conn = pool
            .connection(&self.file, &peer.endpoint, Lane::Control)
            .await
            .map_err(|_| Status::unavailable("control connection failed"))?;
        if cold {
            if !self.discovery.permits(&peer.endpoint) {
                return Err(Status::unavailable(
                    "control announcement changed while connecting",
                ));
            }
            pool.warm_data(&self.file, &peer.endpoint);
        }
        Ok(conn)
    }

    pub(crate) async fn upstream(
        &self,
        excluded: &HashSet<Uuid>,
    ) -> Result<(Endpoint, Connection), Status> {
        if self.identity.role != "relay" {
            return Err(Status::permission_denied("relay identity required"));
        }
        tokio::time::timeout(ATTEMPT, async {
            let mut tried = excluded.clone();
            for _ in 0..3 {
                let (peer, _) = self.select(&tried, Request::Session, false).await?;
                let attempt = if self
                    .peers()
                    .await?
                    .iter()
                    .any(|p| p.address != peer.address && !tried.contains(&p.address))
                {
                    ATTEMPT / 2
                } else {
                    ATTEMPT
                };
                if let Ok(Ok(connection)) =
                    tokio::time::timeout(attempt, self.connection(&peer)).await
                {
                    peer.succeeded();
                    return Ok((peer.endpoint.clone(), connection));
                }
                peer.failed();
                tried.insert(peer.address);
            }
            Err(Status::unavailable("no executing control is reachable"))
        })
        .await
        .map_err(|_| Status::unavailable("relay upstream connection timed out"))?
    }

    async fn select(
        &self,
        excluded: &HashSet<Uuid>,
        request: Request,
        reserve_remote: bool,
    ) -> Result<(Arc<Peer>, Reason), Status> {
        loop {
            let peers = self.peers().await?;
            let region = self.region.as_deref().filter(|value| !value.is_empty());
            let now = Instant::now();
            let mut next_retry: Option<Instant> = None;
            let mut ready = Vec::with_capacity(peers.len());
            let mut has_local = false;
            for peer in &peers {
                has_local |= region.is_some() && region == peer.endpoint.region.as_deref();
                if excluded.contains(&peer.address) {
                    continue;
                }
                let retry_at = peer.health.lock().unwrap().retry_at;
                if retry_at <= now {
                    ready.push(peer);
                } else {
                    next_retry = Some(next_retry.map_or(retry_at, |next| next.min(retry_at)));
                }
            }
            let method = match request {
                Request::Unary(method) if has_local => adaptive::index(method),
                _ => None,
            };
            // A repeated sequence of operations must give each method a sample on each local control.
            let cursor = method
                .map_or(&self.cursor, |i| &self.method_cursors[i])
                .fetch_add(1, Ordering::Relaxed);
            let preference = match (method, region) {
                (Some(index), Some(region)) if excluded.is_empty() => self.preferences[index]
                    .lock()
                    .unwrap()
                    .choose(&ready, region, index, now),
                _ => None,
            };
            if let Some((peer, reason)) = preference.or_else(|| {
                routing::choose(
                    &ready,
                    region,
                    has_local,
                    peers.len(),
                    request,
                    cursor,
                    reserve_remote,
                )
            }) {
                let mut health = peer.health.lock().unwrap();
                if health.retry_at > now {
                    continue;
                }
                if health.failures > 0 {
                    health.retry_at = now + ATTEMPT;
                }
                return Ok((peer.clone(), reason));
            }
            let Some(next_retry) = next_retry else {
                return Err(Status::unavailable(
                    "control addresses have already been attempted",
                ));
            };
            // Another request's success can end a cooldown before its timer expires.
            tokio::time::sleep_until(next_retry.min(now + Duration::from_millis(100))).await;
        }
    }

    pub(crate) async fn sync(
        &self,
        run: wire::Run,
        cached: Vec<wire::Revision>,
    ) -> Result<wire::SyncReply, Status> {
        self.unary(
            wire::SyncRequest {
                run: Some(run),
                cached,
            },
            wire::NodeMethod::NodeControlSyncNode,
        )
        .await
    }

    pub(crate) async fn read(&self, input: wire::ReadRequest) -> Result<wire::ReadReply, Status> {
        self.unary(input, wire::NodeMethod::NodeReadsOpenRead).await
    }

    pub(crate) async fn storage_read(
        &self,
        input: wire::NativeReadRequest,
    ) -> Result<wire::NativeReadReply, Status> {
        self.unary(input, wire::NodeMethod::NodeStorageRead).await
    }

    pub(crate) async fn storage_maintenance(
        &self,
        input: wire::NativeMaintenanceRequest,
    ) -> Result<wire::StorageResult, Status> {
        self.unary(input, wire::NodeMethod::NodeStorageMaintain)
            .await
    }

    pub(crate) async fn storage_replicate(
        &self,
        input: wire::NativeMaintenanceRequest,
    ) -> Result<wire::StorageResult, Status> {
        self.unary(input, wire::NodeMethod::NodeStorageReplicate)
            .await
    }

    pub(crate) async fn report_storage_damage(
        &self,
        run: wire::Run,
        report: &crate::model::storage_transfer::ReadDamage,
    ) -> anyhow::Result<()> {
        let _: wire::StorageResult = self
            .unary(
                wire::NativeMaintenanceRequest {
                    run: Some(run),
                    input_json: serde_json::to_vec(report)?,
                },
                wire::NodeMethod::NodeStorageReportReadDamage,
            )
            .await?;
        Ok(())
    }

    pub(crate) async fn authorize_relay(
        &self,
        run: wire::Run,
        claim: &crate::storage::relay::Claim,
    ) -> Result<Option<crate::storage::relay::Grant>> {
        let reply: wire::RelayReply = self
            .unary(
                wire::RelayRequest {
                    run: Some(run),
                    claim: serde_json::to_vec(claim)?,
                },
                wire::NodeMethod::NodeControlAuthorizeRelay,
            )
            .await?;
        Ok(serde_json::from_slice(&reply.grant)?)
    }

    pub(crate) async fn storage_read_renewal(
        &self,
        input: wire::NativeReadRenewal,
    ) -> Result<wire::StorageRequest, Status> {
        self.unary(input, wire::NodeMethod::NodeStorageRenewRead)
            .await
    }

    pub(crate) async fn storage_upload(
        &self,
        input: wire::NativeUploadRequest,
    ) -> Result<wire::NativePrepared, Status> {
        self.unary(input, wire::NodeMethod::NodeStoragePrepareUpload)
            .await
    }

    pub(crate) async fn storage_advance(
        &self,
        input: wire::NativeAdvance,
    ) -> Result<wire::NativeAdvanced, Status> {
        self.unary(input, wire::NodeMethod::NodeStorageAdvanceWindow)
            .await
    }

    pub(crate) async fn storage_write_window(
        &self,
        input: wire::NativeWriteWindow,
    ) -> Result<wire::StorageResult, Status> {
        self.unary(input, wire::NodeMethod::NodeStorageWriteWindow)
            .await
    }

    pub(crate) async fn storage_accept(
        &self,
        input: wire::NativeUploadResult,
    ) -> Result<wire::StorageResult, Status> {
        self.unary(input, wire::NodeMethod::NodeStorageAcceptUpload)
            .await
    }

    pub(crate) async fn storage_upload_renewal(
        &self,
        input: wire::NativeReadRenewal,
    ) -> Result<wire::StorageRequest, Status> {
        self.unary(input, wire::NodeMethod::NodeStorageRenewUpload)
            .await
    }

    pub(crate) async fn refresh_reads(
        &self,
        input: wire::RefreshReadsRequest,
    ) -> Result<wire::RefreshReadsReply, Status> {
        self.unary(input, wire::NodeMethod::NodeReadsRefreshReads)
            .await
    }

    pub(crate) async fn prepare_request(
        &self,
        input: wire::PrepareRequestInput,
    ) -> Result<wire::RequestReply, Status> {
        self.unary(input, wire::NodeMethod::NodeControlPrepareRequest)
            .await
    }

    pub(crate) async fn sample_storage(
        &self,
        input: wire::StorageSample,
    ) -> Result<wire::StorageSampleReply, Status> {
        self.unary(input, wire::NodeMethod::StorageControlSample)
            .await
    }

    pub(crate) async fn announce_storage(
        &self,
        input: wire::StorageAnnouncement,
    ) -> Result<wire::StorageRegistration, Status> {
        self.unary(input, wire::NodeMethod::StorageControlAnnounce)
            .await
    }

    pub(crate) async fn change_objects(
        &self,
        input: wire::ChangeObjectsRequest,
    ) -> Result<wire::ChangeObjectsReply, Status> {
        self.unary(input, wire::NodeMethod::NodeObjectsChangeObjects)
            .await
    }

    pub(crate) async fn create_multipart(
        &self,
        input: wire::CreateMultipartRequest,
    ) -> Result<wire::MultipartReply, Status> {
        self.unary(input, wire::NodeMethod::NodeMultipartCreateMultipart)
            .await
    }

    pub(crate) async fn prepare_local_part(
        &self,
        input: wire::PrepareLocalPartRequest,
    ) -> Result<wire::WriteReply, Status> {
        self.unary(input, wire::NodeMethod::NodeWritesPrepareLocalPart)
            .await
    }

    pub(crate) async fn begin_mirror(
        &self,
        input: wire::BeginMirrorRequest,
    ) -> Result<wire::WriteReply, Status> {
        self.unary(input, wire::NodeMethod::NodeWorkBeginMirror)
            .await
    }
    pub(crate) async fn mirror_read(
        &self,
        input: wire::ReadRequest,
    ) -> Result<wire::ReadReply, Status> {
        self.unary(input, wire::NodeMethod::NodeReadsMirrorRead)
            .await
    }
    pub(crate) async fn stage_raw_pages(
        &self,
        input: wire::StageNativePagesRequest,
    ) -> Result<wire::NativeFinishReply, Status> {
        self.unary(input, wire::NodeMethod::NodeWritesStageRawPages)
            .await
    }
    pub(crate) async fn progress_mirror(
        &self,
        input: wire::MirrorProgress,
    ) -> Result<wire::TransferCheckpointReply, Status> {
        self.unary(input, wire::NodeMethod::NodeWorkProgressMirror)
            .await
    }
    pub(crate) async fn report_origin(
        &self,
        input: wire::OriginReport,
    ) -> Result<wire::OriginReported, Status> {
        self.unary(input, wire::NodeMethod::NodeReadsReportOrigin)
            .await
    }
    pub(crate) async fn exchange_work(
        &self,
        input: wire::WorkRequest,
    ) -> Result<wire::WorkReply, Status> {
        self.unary(input, wire::NodeMethod::NodeWorkExchange).await
    }

    pub(crate) async fn read_migration(
        &self,
        input: wire::ReadMigrationRequest,
    ) -> Result<wire::ReadReply, Status> {
        self.unary(input, wire::NodeMethod::NodeWorkReadMigration)
            .await
    }

    pub(crate) async fn read_transfer(
        &self,
        input: wire::ReadTransferRequest,
    ) -> Result<wire::ReadTransferReply, Status> {
        self.unary(input, wire::NodeMethod::NodeWorkReadTransfer)
            .await
    }

    pub(crate) async fn checkpoint_raw_pages(
        &self,
        input: wire::RawPagesCheckpoint,
    ) -> Result<wire::TransferCheckpointReply, Status> {
        self.unary(input, wire::NodeMethod::NodeWorkCheckpointRawPages)
            .await
    }
    pub(crate) async fn checkpoint_upload(
        &self,
        input: wire::TransferCheckpointRequest,
    ) -> Result<wire::UploadCheckpointReply, Status> {
        self.unary(input, wire::NodeMethod::NodeWorkCheckpointUpload)
            .await
    }

    pub(crate) async fn checkpoint_transfer(
        &self,
        input: wire::TransferCheckpointRequest,
    ) -> Result<wire::TransferCheckpointReply, Status> {
        self.unary(input, wire::NodeMethod::NodeWorkCheckpointTransfer)
            .await
    }

    pub(crate) async fn claim_native(
        &self,
        input: wire::NativeClaimRequest,
    ) -> Result<wire::NativeWorkReply, Status> {
        self.unary(input, wire::NodeMethod::NodeMultipartClaimNative)
            .await
    }

    pub(crate) async fn finish_native(
        &self,
        input: wire::NativeFinishRequest,
    ) -> Result<wire::NativeFinishReply, Status> {
        self.unary(input, wire::NodeMethod::NodeMultipartFinishNative)
            .await
    }

    pub(crate) async fn check_local_files(
        &self,
        input: wire::LocalFilesRequest,
    ) -> Result<wire::FilesReply, Status> {
        self.unary(input, wire::NodeMethod::NodeMultipartCheckLocalFiles)
            .await
    }

    pub(crate) async fn check_raw_files(
        &self,
        input: wire::LocalFilesRequest,
    ) -> Result<wire::FilesReply, Status> {
        self.unary(input, wire::NodeMethod::NodeWritesCheckRawFiles)
            .await
    }

    pub(crate) async fn prepare_native_complete(
        &self,
        input: wire::NativeCompleteRequest,
    ) -> Result<wire::NativeCompleteReply, Status> {
        self.unary(input, wire::NodeMethod::NodeMultipartPrepareNativeComplete)
            .await
    }

    pub(crate) async fn stage_native_pages(
        &self,
        input: wire::StageNativePagesRequest,
    ) -> Result<wire::NativeFinishReply, Status> {
        self.unary(input, wire::NodeMethod::NodeMultipartStageNativePages)
            .await
    }

    pub(crate) async fn adopt_native_complete(
        &self,
        input: wire::AdoptNativeRequest,
    ) -> Result<wire::WriteReply, Status> {
        self.unary(input, wire::NodeMethod::NodeMultipartAdoptNativeComplete)
            .await
    }

    pub(crate) async fn begin_complete(
        &self,
        input: wire::BeginCompleteRequest,
    ) -> Result<wire::WriteReply, Status> {
        self.unary(input, wire::NodeMethod::NodeMultipartBeginComplete)
            .await
    }

    pub(crate) async fn read_complete(
        &self,
        input: wire::ReadCompleteRequest,
    ) -> Result<wire::CompleteSources, Status> {
        self.unary(input, wire::NodeMethod::NodeMultipartReadComplete)
            .await
    }

    pub(crate) async fn complete_status(
        &self,
        input: wire::CompleteStatusRequest,
    ) -> Result<wire::CompleteState, Status> {
        self.unary(input, wire::NodeMethod::NodeMultipartCompleteStatus)
            .await
    }

    pub(crate) async fn abort_multipart(
        &self,
        input: wire::AbortMultipartRequest,
    ) -> Result<wire::MultipartReply, Status> {
        self.unary(input, wire::NodeMethod::NodeMultipartAbortMultipart)
            .await
    }

    pub(crate) async fn report_read(
        &self,
        input: wire::ReadReportRequest,
    ) -> Result<wire::ReadReportReply, Status> {
        self.unary(input, wire::NodeMethod::NodeReadsReportRead)
            .await
    }

    pub(crate) async fn report_observations(
        &self,
        input: wire::ObservationRequest,
    ) -> Result<wire::ObservationReply, Status> {
        self.unary(input, wire::NodeMethod::NodeControlReportObservations)
            .await
    }

    pub(crate) async fn renew_pending(
        &self,
        run: wire::Run,
        g: &crate::cluster::pending::Grant,
    ) -> anyhow::Result<crate::cluster::pending::Permit> {
        let input = wire::PendingRenewal {
            run: Some(run),
            lease: g.lease.to_string(),
            window: g.window.to_string(),
            window_start: g.window_start,
            source: g.file.id().to_string(),
            offset: g.range.start,
            length: g.range.end - g.range.start,
        };
        let reply: wire::PendingPermit = self
            .unary(input, wire::NodeMethod::NodeReadsRenewPending)
            .await?;
        Ok(serde_json::from_slice(&reply.permit)?)
    }
    pub(crate) async fn read_window(
        &self,
        input: wire::ReadWindowRequest,
    ) -> Result<wire::ReadReply, Status> {
        self.unary(input, wire::NodeMethod::NodeReadsReadWindow)
            .await
    }

    pub(crate) async fn begin_write(
        &self,
        input: wire::BeginWriteRequest,
    ) -> Result<wire::WriteReply, Status> {
        self.unary(input, wire::NodeMethod::NodeWritesBeginWrite)
            .await
    }

    pub(crate) async fn write_status(
        &self,
        input: wire::WriteRequest,
    ) -> Result<wire::WriteReply, Status> {
        self.unary(input, wire::NodeMethod::NodeWritesWriteStatus)
            .await
    }

    pub(crate) async fn abort_write(
        &self,
        input: wire::WriteRequest,
    ) -> Result<wire::WriteReply, Status> {
        self.unary(input, wire::NodeMethod::NodeWritesAbortWrite)
            .await
    }

    pub(crate) async fn prepare_chunks(
        &self,
        input: wire::PrepareChunksRequest,
    ) -> Result<wire::PreparedChunks, Status> {
        self.unary(input, wire::NodeMethod::NodeWritesPrepareChunks)
            .await
    }

    pub(crate) async fn prepare_tail(
        &self,
        input: wire::PrepareTailRequest,
    ) -> Result<wire::PreparedTail, Status> {
        self.unary(input, wire::NodeMethod::NodeWritesPrepareTail)
            .await
    }

    pub(crate) async fn commit_tail(
        &self,
        input: wire::WriteRequest,
    ) -> Result<wire::PreparedTail, Status> {
        self.unary(input, wire::NodeMethod::NodeWritesCommitTail)
            .await
    }

    pub(crate) async fn prepare_raw(
        &self,
        input: wire::PrepareRawRequest,
    ) -> Result<wire::PreparedRaw, Status> {
        self.unary(input, wire::NodeMethod::NodeWritesPrepareRaw)
            .await
    }

    pub(crate) async fn commit_raw(
        &self,
        input: wire::CommitRawRequest,
    ) -> Result<wire::PreparedRaw, Status> {
        self.unary(input, wire::NodeMethod::NodeWritesCommitRaw)
            .await
    }

    pub(crate) async fn commit_chunks(
        &self,
        input: wire::CommitChunksRequest,
    ) -> Result<wire::WriteBatchReply, Status> {
        self.unary(input, wire::NodeMethod::NodeWritesCommitChunks)
            .await
    }

    pub(crate) async fn copy_references(
        &self,
        input: wire::CopyReferencesRequest,
    ) -> Result<wire::WriteBatchReply, Status> {
        self.unary(input, wire::NodeMethod::NodeWritesCopyReferences)
            .await
    }

    pub(crate) async fn publish_write(
        &self,
        input: wire::PublishWriteRequest,
    ) -> Result<wire::WriteReply, Status> {
        self.unary(input, wire::NodeMethod::NodeWritesPublishWrite)
            .await
    }

    pub(crate) async fn close(&self, run: wire::Run) -> Result<(), Status> {
        let _: wire::CloseNodeReply = self
            .unary(
                wire::CloseNodeRequest { run: Some(run) },
                wire::NodeMethod::NodeControlCloseNode,
            )
            .await?;
        Ok(())
    }

    pub(crate) async fn report(&self, input: wire::NodeReportRequest) -> Result<bool, Status> {
        let reply: wire::NodeReportReply = self
            .unary(input, wire::NodeMethod::NodeControlReportNode)
            .await?;
        Ok(reply.accepted)
    }

    async fn unary<I, O>(&self, input: I, method: wire::NodeMethod) -> Result<O, Status>
    where
        I: prost::Message + Default + Clone + 'static,
        O: prost::Message + Default + 'static,
    {
        let mut operation = self.metrics.unary.begin();
        let result = self.execute_unary(input, method).await;
        operation.finish(result.is_err());
        result
    }

    async fn execute_unary<I, O>(&self, input: I, method: wire::NodeMethod) -> Result<O, Status>
    where
        I: prost::Message + Default + Clone + 'static,
        O: prost::Message + Default + 'static,
    {
        let limit = method.input_limit();
        let bytes = input.encoded_len();
        if bytes > limit {
            return Err(Status::resource_exhausted(
                "node request exceeds message limit",
            ));
        }
        let _permit = self
            .requests
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("node control requests are busy"))?;
        let deadline = Instant::now() + DEADLINE;
        let trace = tracing::enabled!(target: "mokyu::rpc::timing", tracing::Level::TRACE)
            .then(Uuid::new_v4);
        tokio::time::timeout_at(deadline, async {
            let mut excluded = HashSet::new();
            let mut failures = 0;
            let mut attempts = 0;
            loop {
                let (peer, reason) = self.select(&excluded, Request::Unary(method), failures >= 2).await?;
                excluded.insert(peer.address);
                let started = Instant::now();
                peer.unary_attempts.fetch_add(1, Ordering::Relaxed);
                let mut measured = self.metrics.attempt(&peer.statistics, attempts > 0);
                attempts += 1;
                let attempt = deadline.min(Instant::now() + ATTEMPT);
                let result = tokio::time::timeout_at(attempt, async {
                    let conn = self.connection(&peer).await?;
                    let wide = method == wire::NodeMethod::NodeStorageAdvanceWindow
                        && peer.route.lock().unwrap().latency.as_ref().is_some_and(|path| {
                            let now = Instant::now();
                            path.measured(now) && path.policy(now) == Policy::Coalesced
                        });
                    if let Some(id) = trace {
                        tracing::trace!(target: "mokyu::rpc::timing", %id, ?method, control = %peer.address, attempts, bytes, "sending unary");
                    }
                    self.observe_unary(&peer, &conn);
                    let index = adaptive::index(method);
                    let sample = if attempts == 1 && !matches!(reason, Reason::Balanced | Reason::OnlyControl) {
                        index.map(|index| (index, Instant::now()))
                    } else {
                        None
                    };
                    let reply: O = control::call(&conn, method, &input, Some(u8::from(wide))).await?;
                    if let Some((index, start)) = sample && peer.route.lock().unwrap().control == conn.executor {
                        peer.samples.lock().unwrap()[index].record(Instant::now(), start.elapsed());
                    }
                    if let (Some(index),Some(executor)) = (index,conn.executor) {
                        self.last_calls.lock().unwrap()[index] = Some((peer.address, executor, reason));
                    }
                    if let Some(id) = trace {
                        tracing::trace!(target: "mokyu::rpc::timing", %id, ?method, control = %peer.address, bytes = reply.encoded_len(), elapsed_us = started.elapsed().as_micros() as u64, "received unary");
                    }
                    Ok(reply)
                })
                .await
                .unwrap_or_else(|_| Err(Status::deadline_exceeded("control attempt timed out")));
                measured.finish(&result);
                if let (Some(id), Err(error)) = (trace, &result) {
                    tracing::trace!(target: "mokyu::rpc::timing", %id, ?method, control = %peer.address, attempts, code = ?error.code(), elapsed_us = started.elapsed().as_micros() as u64, "unary attempt failed");
                }
                match result {
                    Ok(reply) => {
                        peer.succeeded();
                        return Ok(reply);
                    }
                    Err(error) if capacity_busy(&error) => {
                        peer.succeeded();
                        excluded.remove(&peer.address);
                        let jitter = u64::from(Uuid::new_v4().as_bytes()[0]);
                        tokio::time::sleep(Duration::from_millis(100 + jitter)).await;
                    }
                    Err(error) if retryable(&error) => {
                        {
                            let mut route = peer.route.lock().unwrap();
                            let generation = route.generation.wrapping_add(1);
                            *route = UnaryPath { generation, ..Default::default() };
                        }
                        peer.failed();
                        failures+=1;
                        if failures>=3 {return Err(error);}
                        if self.peers().await?.iter().all(|p|excluded.contains(&p.address)) { excluded.clear(); }
                    }
                    Err(error) => {
                        // An application rejection still proves that the control answered.
                        peer.succeeded();
                        return Err(error);
                    }
                }
            }
        })
        .await
        .unwrap_or_else(|_| Err(Status::deadline_exceeded("control deadline exceeded")))
    }

    fn observe_unary(&self, peer: &Arc<Peer>, conn: &Connection) {
        let mut route = peer.route.lock().unwrap();
        if route.control.is_some() && route.control != conn.executor {
            *peer.samples.lock().unwrap() = Default::default();
        }
        route.observe(
            conn.executor,
            Policy::initial(self.region.as_deref(), peer.endpoint.region.as_deref()),
        );
        let now = Instant::now();
        if route.next_probe.is_some_and(|next| next > now) {
            return;
        }
        route.next_probe = Some(now + latency::INTERVAL);
        let generation = route.generation;
        let (peer, conn) = (peer.clone(), conn.clone());
        tokio::spawn(async move {
            let start = Instant::now();
            let probe = wire::NodeEcho {
                nonce: Uuid::new_v4().as_u64_pair().0,
            };
            let result: Result<wire::NodeEcho, Status> =
                control::unary(&conn, wire::NodeMethod::NodeTransportEcho, &probe).await;
            if result.is_ok_and(|reply| reply.nonce == probe.nonce) {
                let mut route = peer.route.lock().unwrap();
                if route.generation == generation
                    && let Some(path) = &mut route.latency
                {
                    path.record(Instant::now(), start.elapsed());
                }
            }
        });
    }

    pub(crate) async fn open(
        &self,
        boot: Uuid,
        connection: Uuid,
        previous_epoch: u64,
    ) -> Result<Session, Status> {
        let mut operation = self.metrics.connect.begin();
        let result = self.connect_session(boot, connection, previous_epoch).await;
        operation.finish(result.is_err());
        result
    }

    async fn connect_session(
        &self,
        boot: Uuid,
        connection: Uuid,
        previous_epoch: u64,
    ) -> Result<Session, Status> {
        let deadline = Instant::now() + DEADLINE;
        tokio::time::timeout_at(deadline, async {
            let mut excluded = HashSet::new();
            let mut last = Status::unavailable("control is unavailable");
            for attempt in 0..3 {
                let (peer, reason) = self
                    .select(&excluded, Request::Session, attempt == 2)
                    .await?;
                excluded.insert(peer.address);
                let mut measured = self.metrics.attempt(&peer.statistics, attempt > 0);
                let started = Instant::now();
                let result = tokio::time::timeout_at(
                    deadline.min(started + ATTEMPT),
                    self.session_at(&peer, reason, boot, connection, previous_epoch, started),
                )
                .await
                .unwrap_or_else(|_| Err(Status::deadline_exceeded("session connection timed out")));
                measured.finish(&result);
                match result {
                    Ok(session) => {
                        peer.succeeded();
                        return Ok(session);
                    }
                    Err(error) if retryable(&error) || error.code() == tonic::Code::Internal => {
                        peer.failed();
                        last = error;
                        if self
                            .peers()
                            .await?
                            .iter()
                            .all(|p| excluded.contains(&p.address))
                        {
                            excluded.clear();
                        }
                    }
                    Err(error) => return Err(error),
                }
            }
            Err(last)
        })
        .await
        .unwrap_or_else(|_| Err(Status::deadline_exceeded("session deadline exceeded")))
    }

    async fn session_at(
        &self,
        peer: &Arc<Peer>,
        reason: Reason,
        boot: Uuid,
        connection: Uuid,
        previous_epoch: u64,
        started: Instant,
    ) -> Result<Session, Status> {
        let conn = self.connection(peer).await?;
        let requested_interval = if self.region.is_some() && self.region == peer.endpoint.region {
            500
        } else {
            1000
        };
        let (sender, mut incoming) = channel::open(
            &conn,
            wire::NodeMethod::NodeSessionsNodeSession,
            SESSION_LIMIT,
            SESSION_LIMIT,
        )
        .await?;
        sender
            .send(wire::SessionRequest {
                message: Some(wire::session_request::Message::Hello(wire::Hello {
                    protocol: PROTOCOL,
                    boot_id: boot.to_string(),
                    connection_id: connection.to_string(),
                    previous_epoch,
                    probe_interval_ms: requested_interval,
                    region: self.region.clone(),
                    node_url: self.node_url.clone(),
                })),
            })
            .await
            .map_err(|_| Status::unavailable("session hello could not be sent"))?;
        let Some(wire::SessionReply {
            message: Some(wire::session_reply::Message::Welcome(welcome)),
        }) = incoming.message().await?
        else {
            return Err(Status::data_loss("control did not send Welcome"));
        };
        let run = welcome
            .run
            .as_ref()
            .ok_or_else(|| Status::data_loss("control omitted node run"))?;
        if super::uuid(&run.boot_id)? != boot || welcome.epoch == 0 {
            return Err(Status::data_loss("control returned a different node run"));
        }
        super::uuid(&run.fence)?;
        let id = super::uuid(&welcome.control_id)?;
        if conn.executor != Some(id) {
            return Err(Status::unauthenticated(
                "welcome has a different control identity",
            ));
        }
        if !(requested_interval..=5000).contains(&welcome.probe_interval_ms) {
            return Err(Status::data_loss("invalid control probe interval"));
        }
        let (executor, ingress) = if id == peer.address {
            (peer.endpoint.clone(), None)
        } else {
            peer.tunnel
                .lock()
                .await
                .as_ref()
                .filter(|t| t.connection.same(&conn))
                .map(|t| (t.executor.clone(), Some((t.ingress.clone(), t.interval))))
                .ok_or_else(|| Status::unavailable("relay route changed during session setup"))?
        };
        let latency = Arc::new(Mutex::new(Path::new(
            Policy::initial(self.region.as_deref(), welcome.region.as_deref()),
            Instant::now(),
        )));
        let probes = Arc::new(Mutex::new(SessionProbes::default()));
        *self.active_session.lock().unwrap() = Some(SessionRoute {
            address: peer.endpoint.url.clone(),
            ingress: peer.address,
            executor: id,
            reason,
            latency: Arc::downgrade(&latency),
            probes: probes.clone(),
        });
        let valid_until = lease_deadline(started, welcome.valid_for_ms)?;
        Ok(Session {
            connection_id: connection,
            peer: peer.address,
            link: SessionLink {
                peer: peer.clone(),
                executor,
                ingress,
                connection: conn,
                interval: Duration::from_millis(u64::from(welcome.probe_interval_ms)),
                last_reply: Arc::new(Mutex::new(Instant::now())),
                probes,
            },
            address: peer.endpoint.url.clone(),
            sender,
            incoming,
            welcome,
            valid_until,
            last_received: Instant::now(),
            last_sent: Instant::now(),
            last_probe: Instant::now(),
            latency,
            nonce: 0,
            receipts: Vec::new(),
            receipt_due: None,
            work_available: false,
            settings: Vec::new(),
            metrics: self.metrics.clone(),
            on_notice: None,
            applied: Default::default(),
            state_changed: false,
        })
    }

    pub(crate) fn statistics(&self) -> serde_json::Value {
        let mut value = self.metrics.snapshot();
        if let Some(pool) = self.node_pool.get() {
            value["transport"] = serde_json::json!(pool.statistics());
        }
        value["directory_revision"] = serde_json::json!(*self.discovery.revision.borrow());
        value["session_path"] = self.active_session.lock().unwrap().as_ref().and_then(|route| {
            let state = route.latency.upgrade()?;
            Some(serde_json::json!({"address":route.address,"ingress_id":route.ingress,"control_id":route.executor,"reason":route.reason,"latency":state.lock().unwrap().snapshot(),"probes":*route.probes.lock().unwrap()}))
        }).unwrap_or_default();
        let last = self.last_calls.lock().unwrap();
        let describe = |route: Option<(Uuid, Uuid, Reason)>| {
            route.map(|(ingress, id, reason)| serde_json::json!({"ingress_id":ingress,"control_id":id,"reason":reason}))
        };
        value["last_calls"] =
            serde_json::json!({"open_read":describe(last[0]),"publish_write":describe(last[1])});
        drop(last);
        value["peers"] =
            self.addresses
                .try_lock()
                .ok()
                .map(|addresses| {
                    addresses.peers.iter().map(|peer| {
                let state = peer.statistics.snapshot();
                let route = peer.route.lock().unwrap();
                serde_json::json!({"address": peer.endpoint.url, "node_id": peer.address, "control_id": route.control, "region": peer.endpoint.region, "unary_attempts":peer.unary_attempts.load(Ordering::Relaxed), "variable":route.variable,"latency":route.latency.as_ref().map(Path::snapshot), "attempts": state["started"],
                    "failed": state["failed"], "canceled": state["canceled"],
                    "duration_ms": state["duration_ms"]})
            }).collect::<Vec<_>>()
                })
                .map_or(serde_json::Value::Null, |peers| serde_json::json!(peers));
        value
    }

    pub(crate) async fn contains(&self, address: Uuid) -> bool {
        self.peers()
            .await
            .is_ok_and(|peers| peers.iter().any(|peer| peer.address == address))
    }
}

#[derive(Clone)]
pub(crate) struct SessionLink {
    peer: Arc<Peer>,
    executor: Endpoint,
    ingress: Option<(Connection, Duration)>,
    connection: Connection,
    interval: Duration,
    last_reply: Arc<Mutex<Instant>>,
    probes: Arc<Mutex<SessionProbes>>,
}

pub(crate) struct Session {
    pub(crate) connection_id: Uuid,
    pub(crate) link: SessionLink,
    pub(crate) peer: Uuid,
    pub(crate) address: String,
    sender: mpsc::Sender<wire::SessionRequest>,
    incoming: channel::Receiver<wire::SessionReply>,
    pub(crate) welcome: wire::Welcome,
    pub(crate) valid_until: Instant,
    last_received: Instant,
    last_sent: Instant,
    last_probe: Instant,
    latency: Arc<Mutex<Path>>,
    nonce: u64,
    receipts: Vec<String>,
    receipt_due: Option<Instant>,
    work_available: bool,
    settings: Vec<wire::Revision>,
    metrics: Arc<super::metrics::Metrics>,
    pub(crate) on_notice:
        Option<Arc<dyn Fn(bool, &[crate::model::notification::Change]) + Send + Sync>>,
    applied: super::notifications::Applied,
    state_changed: bool,
}

impl Session {
    pub(crate) async fn notified(&mut self) -> Result<(), Status> {
        let message = self.incoming.message().await?;
        self.last_received = Instant::now();
        match message {
            Some(wire::SessionReply {
                message: Some(wire::session_reply::Message::Notice(notice)),
            }) => self.notice(notice).await,
            None => Err(Status::unavailable("node session closed")),
            _ => Err(Status::data_loss("unexpected node session message")),
        }
    }

    async fn notice(&mut self, notice: wire::Notice) -> Result<(), Status> {
        if notice.settings.len() > 5
            || notice.settings.iter().any(|r| {
                !(1..=5).contains(&r.section) || r.revision == 0 || r.revision > i64::MAX as u64
            })
        {
            return Err(Status::data_loss("invalid settings hint"));
        }
        let mut seen = HashSet::new();
        for revision in &notice.settings {
            if !seen.insert(revision.section) {
                return Err(Status::data_loss("duplicate settings hint"));
            }
            if let Some(previous) = self
                .settings
                .iter_mut()
                .find(|r| r.section == revision.section)
            {
                previous.revision = previous.revision.max(revision.revision);
            } else {
                self.settings.push(revision.clone());
            }
        }
        if notice.work_available {
            tracing::trace!(target:"mokyu::rpc::timing", peer=%self.peer, "work notice received");
        }
        self.work_available |= notice.work_available;
        self.state_changed |= notice.state_changed;
        let handler = self.on_notice.as_ref();
        let receipt = self.applied.apply(notice, |reset, changes| {
            if let Some(handler) = handler {
                handler(reset, changes);
            }
        })?;
        if handler.is_some() && !receipt.applied.is_empty() {
            if self.receipts.len() + receipt.applied.len() > crate::model::notification::LIMIT {
                self.flush_receipts().await?;
            }
            for id in receipt.applied {
                if !self.receipts.contains(&id) {
                    self.receipts.push(id);
                }
            }
            self.receipt_due
                .get_or_insert_with(|| Instant::now() + Duration::from_millis(50));
            if self.receipts.len() == crate::model::notification::LIMIT {
                self.flush_receipts().await?;
            }
        }
        Ok(())
    }

    pub(crate) fn take_work(&mut self) -> bool {
        std::mem::take(&mut self.work_available)
    }
    pub(crate) fn take_settings(&mut self) -> Vec<wire::Revision> {
        std::mem::take(&mut self.settings)
    }

    async fn send(&mut self, message: wire::session_request::Message) -> Result<(), Status> {
        tokio::time::timeout_at(
            self.valid_until
                .min(Instant::now() + Duration::from_secs(10)),
            self.sender.send(wire::SessionRequest {
                message: Some(message),
            }),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("node session send timed out"))?
        .map_err(|_| Status::unavailable("node session closed"))?;
        self.last_sent = Instant::now();
        Ok(())
    }

    async fn flush_receipts(&mut self) -> Result<(), Status> {
        if self.receipts.is_empty() {
            return Ok(());
        }
        let mut operation = self.metrics.receipts.begin();
        let applied = std::mem::take(&mut self.receipts);
        self.receipt_due = None;
        let result = self
            .send(wire::session_request::Message::Receipt(wire::Receipt {
                applied,
            }))
            .await;
        operation.finish(result.is_err());
        result
    }

    pub(crate) fn io_deadline(&self) -> Instant {
        let idle = self.last_sent.min(self.last_received).min(self.last_probe) + latency::INTERVAL;
        self.receipt_due
            .map_or(idle, |at| at.min(idle))
            .min(self.valid_until)
    }

    pub(crate) async fn service_io(&mut self) -> Result<(), Status> {
        if Instant::now() >= self.valid_until {
            return Err(Status::failed_precondition("node run expired"));
        }
        if self.receipt_due.is_some_and(|at| at <= Instant::now()) {
            self.flush_receipts().await?;
        }
        if self.last_sent.min(self.last_received).min(self.last_probe) + latency::INTERVAL
            <= Instant::now()
        {
            self.ping().await?;
        }
        Ok(())
    }

    pub(crate) async fn ping(&mut self) -> Result<(), Status> {
        let mut operation = self.metrics.ping.begin();
        self.nonce = self
            .nonce
            .checked_add(1)
            .ok_or_else(|| Status::data_loss("ping sequence exhausted"))?;
        let nonce = self.nonce;
        self.last_probe = Instant::now();
        let deadline = self
            .valid_until
            .min(Instant::now() + Duration::from_secs(10));
        let result = tokio::time::timeout_at(deadline, async {
            self.send(wire::session_request::Message::Ping(wire::Ping { nonce }))
                .await?;
            loop {
                let message = self.incoming.message().await?;
                self.last_received = Instant::now();
                match message.and_then(|r| r.message) {
                    Some(wire::session_reply::Message::Pong(pong)) if pong.nonce == nonce => {
                        *self.link.last_reply.lock().unwrap() = Instant::now();
                        self.latency
                            .lock()
                            .unwrap()
                            .record(self.last_received, self.last_received - self.last_probe);
                        return Ok(());
                    }
                    Some(wire::session_reply::Message::Notice(notice)) => {
                        self.notice(notice).await?
                    }
                    _ => return Err(Status::data_loss("invalid ping acknowledgement")),
                }
            }
        })
        .await
        .unwrap_or_else(|_| Err(Status::deadline_exceeded("node ping timed out")));
        operation.finish(result.is_err());
        result
    }

    pub(crate) fn policy(&self) -> Policy {
        self.latency.lock().unwrap().policy(Instant::now())
    }

    pub(crate) fn take_state_change(&mut self) -> bool {
        std::mem::take(&mut self.state_changed)
    }

    pub(crate) async fn during<T>(
        &mut self,
        future: impl std::future::Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        tokio::pin!(future);
        loop {
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(self.io_deadline()) => self.service_io().await?,
                result = &mut future => return result,
                notice = self.notified() => notice?,
            }
        }
    }

    pub(crate) async fn pulse(
        &mut self,
        sequence: u64,
        draining: bool,
    ) -> Result<wire::NodeState, Status> {
        self.pulse_resources(sequence, draining, Vec::new(), Vec::new())
            .await?
            .state
            .ok_or_else(|| Status::data_loss("control omitted node state"))
    }

    pub(crate) async fn pulse_resources(
        &mut self,
        sequence: u64,
        draining: bool,
        renew: Vec<wire::GrantRef>,
        release: Vec<wire::GrantRef>,
    ) -> Result<wire::PulseReply, Status> {
        self.maintain_resources(sequence, draining, renew, release, true)
            .await
    }

    pub(crate) async fn maintain_resources(
        &mut self,
        sequence: u64,
        draining: bool,
        renew: Vec<wire::GrantRef>,
        release: Vec<wire::GrantRef>,
        renew_run: bool,
    ) -> Result<wire::PulseReply, Status> {
        let mut operation = self.metrics.maintenance.begin();
        let result = self
            .exchange_pulse(sequence, draining, renew, release, renew_run)
            .await;
        operation.finish(result.is_err());
        result
    }

    async fn exchange_pulse(
        &mut self,
        sequence: u64,
        draining: bool,
        renew: Vec<wire::GrantRef>,
        release: Vec<wire::GrantRef>,
        renew_run: bool,
    ) -> Result<wire::PulseReply, Status> {
        super::read::keep_alive(renew.clone(), release.clone())?;
        let expected: Vec<_> = renew.iter().chain(&release).cloned().collect();
        let renew_count = renew.len();
        let started = Instant::now();
        let deadline = self
            .valid_until
            .min(self.last_received + Duration::from_secs(30))
            .min(started + Duration::from_secs(10));
        let reply = tokio::time::timeout_at(deadline, async {
            let applied = std::mem::take(&mut self.receipts);
            self.receipt_due = None;
            self.send(wire::session_request::Message::Pulse(wire::Pulse {
                sequence,
                draining,
                renew,
                release,
                renew_run,
                latency_policy: self.policy().code(),
                applied,
            }))
            .await?;
            loop {
                let message = self.incoming.message().await?;
                self.last_received = Instant::now();
                if let Some(wire::SessionReply {
                    message: Some(wire::session_reply::Message::Notice(notice)),
                }) = &message
                {
                    self.notice(notice.clone()).await?;
                    continue;
                }
                return Ok::<_, Status>(message);
            }
        })
        .await
        .map_err(|_| Status::deadline_exceeded("node heartbeat acknowledgement timed out"))??;
        let Some(wire::SessionReply {
            message: Some(wire::session_reply::Message::Pulse(reply)),
        }) = reply
        else {
            return Err(Status::unavailable(
                "node session did not acknowledge heartbeat",
            ));
        };
        if reply.sequence != sequence {
            return Err(Status::data_loss("node heartbeat sequence does not match"));
        }
        self.valid_until = lease_deadline(started, reply.valid_for_ms)?;
        if reply.state.is_some() != renew_run
            || reply.grants.len() != expected.len()
            || reply
                .grants
                .iter()
                .zip(&expected)
                .enumerate()
                .any(|(index, (result, expected))| {
                    result.grant.as_ref() != Some(expected)
                        || if index >= renew_count {
                            !result.accepted || result.valid_for_ms != 0
                        } else if result.accepted {
                            result.valid_for_ms == 0 || result.valid_for_ms > 90_000
                        } else {
                            result.valid_for_ms != 0
                        }
                })
        {
            return Err(Status::data_loss("invalid resource acknowledgement"));
        }
        self.last_received = Instant::now();
        *self.link.last_reply.lock().unwrap() = self.last_received;
        Ok(reply)
    }
}

fn capacity_busy(status: &Status) -> bool {
    status.code() == tonic::Code::ResourceExhausted
        && status
            .metadata()
            .get("mokyu-retryable")
            .is_some_and(|value| value == "read-capacity" || value == "write-capacity")
}

pub(crate) fn retryable(status: &Status) -> bool {
    matches!(
        status.code(),
        tonic::Code::Unavailable | tonic::Code::DeadlineExceeded
    )
}

pub(crate) fn lease_deadline(started: Instant, milliseconds: u64) -> Result<Instant, Status> {
    if !(2001..=90_000).contains(&milliseconds) {
        return Err(Status::failed_precondition(
            "node lease is expired or invalid",
        ));
    }
    let deadline = started + Duration::from_millis(milliseconds - 2000);
    if deadline <= Instant::now() {
        return Err(Status::deadline_exceeded("node lease expired in transit"));
    }
    Ok(deadline)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proxy_replacement_discards_the_previous_control_samples() {
        let mut route = UnaryPath::default();
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        route.observe(Some(a), Policy::Low);
        let now = Instant::now();
        for _ in 0..5 {
            route
                .latency
                .as_mut()
                .unwrap()
                .record(now, Duration::from_millis(180));
        }
        assert_eq!(
            route.latency.as_ref().unwrap().policy(now),
            Policy::Coalesced
        );
        let previous = route.generation;
        route.next_probe = Some(now + Duration::from_secs(10));
        route.observe(Some(b), Policy::Low);
        assert!(route.variable && route.generation != previous && route.next_probe.is_none());
        let fresh = route.latency.as_ref().unwrap();
        assert!(!fresh.measured(Instant::now()));
        assert_eq!(fresh.policy(Instant::now()), Policy::Low);
        route.observe(None, Policy::Baseline);
        assert!(route.control.is_none() && route.latency.is_none());
    }

    #[test]
    fn only_explicit_read_capacity_errors_wait_for_resources() {
        let mut busy = Status::resource_exhausted("node read capacity is busy");
        assert!(!capacity_busy(&busy));
        busy.metadata_mut()
            .insert("mokyu-retryable", "read-capacity".parse().unwrap());
        assert!(capacity_busy(&busy));
        busy.metadata_mut()
            .insert("mokyu-retryable", "write-capacity".parse().unwrap());
        assert!(capacity_busy(&busy));
        assert!(!retryable(&busy));
        let mut denied = Status::permission_denied("revoked");
        denied
            .metadata_mut()
            .insert("mokyu-retryable", "read-capacity".parse().unwrap());
        assert!(!capacity_busy(&denied));
    }

    #[test]
    fn only_interrupted_streams_and_deadlines_retry() {
        assert!(retryable(&super::super::transport::message::io(
            std::io::Error::from(std::io::ErrorKind::UnexpectedEof)
        )));
        assert!(retryable(&Status::deadline_exceeded("control deadline")));
        for closed in [
            Status::cancelled("cancelled by control"),
            Status::internal("server failure"),
            Status::data_loss("invalid frame"),
            Status::permission_denied("revoked"),
        ] {
            assert!(!retryable(&closed));
        }
    }

    #[test]
    fn control_identity_and_monotonic_lease_boundaries() {
        let started = Instant::now() - Duration::from_secs(30);
        assert!(lease_deadline(started, 90_000).unwrap() <= started + Duration::from_secs(88));
        assert!(lease_deadline(started, 10_000).is_err());
        assert!(lease_deadline(started, 90_001).is_err());
    }
}
