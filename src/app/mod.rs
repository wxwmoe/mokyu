use crate::model::Id;
use crate::{
    authorization::{Action, Permit, Principal},
    config::{self, Budget, Config, Secrets},
    content::codec::{Chunk, MAX},
    storage::Storage,
};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use s3s::{dto::StreamingBlob, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, RwLock},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use uuid::Uuid;

pub(crate) mod buckets;
pub(crate) mod checks;
pub(crate) mod chunks;
pub(crate) mod compression;
pub(crate) mod credential_activity;
pub(crate) mod extents;
pub(crate) mod listing;
pub(crate) mod mirroring;
pub(crate) mod public_reads;
pub(crate) mod publish;
pub(crate) mod quota;
pub(crate) mod raw;
pub(crate) mod readiness;
pub(crate) mod reads;
pub(crate) mod responses;
pub(crate) mod streams;
pub(crate) mod versions;

#[derive(Clone, Serialize, Deserialize)]
pub struct Bucket {
    pub id: Uuid,
    pub project_id: Uuid,
    pub name: String,
    pub storage_id: Option<Uuid>,
    pub state: String,
    #[serde(default)]
    pub version_mode: i16,
    pub settings_revision: i64,
    pub image_revision: i64,
    pub uploads_paused: bool,
    pub public_base_url: String,
    pub cors: crate::http::cors::Policy,
    pub website_enabled: bool,
    pub index_document: String,
    pub error_document: String,
    pub created_at: DateTime<Utc>,
}
#[derive(Clone, Serialize)]
pub struct StoredStream {
    pub id: Id,
    pub bucket_id: Uuid,
    pub object_key: String,
    pub stream_type: String,
    pub payload_type: String,
    #[serde(skip)]
    pub payload_revision: i64,
    pub state: String,
    pub size: i64,
    pub etag: String,
    pub metadata: Value,
    pub public_read: bool,
    pub checksums: Value,
    #[serde(skip)]
    pub http_compression: Value,
    pub created_at: DateTime<Utc>,
    pub touched_at: DateTime<Utc>,
}
#[derive(Clone, Serialize)]
pub struct Extent {
    pub stream_id: Id,
    pub offset_bytes: i64,
    pub length: i32,
    pub chunk_id: Option<Id>,
    pub fragment_id: Option<Id>,
    pub source_offset: i32,
}
impl Extent {
    fn slice(&self, data: Bytes) -> Result<Bytes> {
        let start = self.source_offset as usize;
        let end = start
            .checked_add(self.length as usize)
            .context("extent overflow")?;
        ensure!(end <= data.len(), "extent exceeds source");
        Ok(data.slice(start..end))
    }
}
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Metadata {
    pub content_type: Option<String>,
    pub cache_control: Option<String>,
    pub content_disposition: Option<String>,
    pub content_encoding: Option<String>,
    pub content_language: Option<String>,
    pub expires: Option<String>,
    pub user: Option<s3s::dto::Metadata>,
}
pub struct Active<T: Eq + std::hash::Hash = Id> {
    id: T,
    registry: Arc<Mutex<HashMap<T, usize>>>,
    wake: Arc<tokio::sync::Notify>,
    read_lease: Option<ReadLease>,
}
struct ReadLease {
    id: Uuid,
    replica: bool,
    store: Arc<dyn crate::model::cluster::ClusterStore>,
    ttl_seconds: i64,
    renewed_at: tokio::sync::Mutex<tokio::time::Instant>,
}
impl ReadLease {
    async fn renew(&self) -> Result<()> {
        let mut renewed_at = self.renewed_at.lock().await;
        let started = tokio::time::Instant::now();
        if started.duration_since(*renewed_at).as_secs() < (self.ttl_seconds / 3) as u64 {
            return Ok(());
        }
        self.store.renew_read(self.id, self.ttl_seconds).await?;
        // Count database latency against the next renewal interval.
        *renewed_at = started;
        Ok(())
    }
}
impl Drop for ReadLease {
    fn drop(&mut self) {
        let id = self.id;
        let store = self.store.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _ = store.release_read(id).await;
            });
        }
    }
}
impl<T: Eq + std::hash::Hash> Drop for Active<T> {
    fn drop(&mut self) {
        let mut registry = self.registry.lock().unwrap();
        if let Some(n) = registry.get_mut(&self.id) {
            *n -= 1;
            if *n == 0 {
                registry.remove(&self.id);
                self.wake.notify_one();
            }
        }
    }
}
impl Active {
    pub(crate) fn read_lease_id(&self) -> Option<Uuid> {
        self.read_lease.as_ref().map(|lease| lease.id)
    }
    pub(crate) async fn with_read_lease<T>(
        &self,
        future: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        let Some(lease) = &self.read_lease else {
            return future.await;
        };
        self.renew_read_lease().await?;
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(
            (lease.ttl_seconds / 3).max(1) as u64,
        ));
        // Renewal must not suspend work holding the only database connection.
        tokio::select! {
            result = future => result,
            result = async {
                loop {
                    tick.tick().await;
                    self.renew_read_lease().await?;
                }
            } => result,
        }
    }
    pub(crate) fn allow_replica(&mut self) {
        if let Some(lease) = &mut self.read_lease {
            lease.replica = true;
        }
    }
    pub(crate) async fn renew_read_lease(&self) -> Result<()> {
        if let Some(lease) = &self.read_lease {
            lease.renew().await?;
        }
        Ok(())
    }
}
pub struct App {
    pub(crate) control_admission: Arc<crate::cluster::handoff::Admission>,
    pub(crate) native_storage: Arc<crate::storage::native::control::Control>,
    pub(crate) storage_clusters: Arc<dyn crate::model::storage_cluster::StorageClusters>,
    pub(crate) mirror_readers: mirroring::Readers,
    pub(crate) mirroring: Arc<dyn crate::model::mirroring::MirroringStore>,
    pub(crate) journal: Arc<dyn crate::model::journal::JournalStore>,
    pub(crate) node_writes: Arc<dyn crate::model::cluster::NodeWrites>,
    pub(crate) node_reads: Arc<dyn crate::model::cluster::NodeReads>,
    pub(crate) node_requests: Arc<dyn crate::model::cluster::NodeRequests>,
    pub(crate) notices: Arc<dyn crate::model::cluster::NodeNotices>,
    pub(crate) node_work: Arc<dyn crate::model::cluster::NodeWork>,
    pub(crate) node_sessions: Arc<dyn crate::model::cluster::NodeSessions>,
    pub(crate) node_inventory: Arc<dyn crate::model::cluster::NodeInventory>,
    cluster: Option<Arc<dyn crate::model::cluster::ClusterStore>>,
    pub(crate) metrics: Arc<dyn crate::model::metrics::MetricsStore>,
    pub(crate) integrity_store: Arc<dyn crate::model::integrity::IntegrityStore>,
    pub(crate) maintenance_store: Arc<dyn crate::model::maintenance::MaintenanceStore>,
    pub(crate) physical: Arc<dyn crate::model::PhysicalStore>,
    pub(crate) packing: Arc<dyn crate::model::PackingStore>,
    pub role: String,
    pub recovery_required: std::sync::atomic::AtomicBool,
    pub config: Config,
    pub runtime_defaults: HashMap<String, Value>,
    pub runtime_revisions: RwLock<HashMap<String, i64>>,
    pub runtime_settings: Arc<dyn crate::model::RuntimeSettingsStore>,
    pub managed_keys: Arc<dyn crate::model::ManagedKeyStore>,
    pub storage_records: Arc<dyn crate::model::StorageRecordStore>,
    pub replications: Arc<dyn crate::model::replication::ReplicationStore>,
    pub redundancy: Arc<dyn crate::model::redundancy::RedundancyStore>,
    pub(crate) image_styles: Arc<dyn crate::model::image_styles::ImageStore>,
    pub(crate) tiering: Arc<dyn crate::model::tiering::TieringStore>,
    pub external_buckets: Arc<dyn crate::model::external::ExternalStore>,
    pub chunks: Arc<dyn crate::model::ChunkStore>,
    pub budget: Budget,
    pub secrets: Arc<Secrets>,
    pub runtime: Arc<dyn crate::model::runtime::RuntimeStore>,
    pub quota: Arc<dyn crate::model::QuotaStore>,
    pub objects: Arc<dyn crate::model::ObjectStore>,
    pub publish: Arc<dyn crate::model::PublishStore>,
    pub task_control: Arc<dyn crate::model::TaskControlStore>,
    pub authorization: Arc<dyn crate::model::AuthorizationStore>,
    pub audit: Arc<dyn crate::model::AuditStore>,
    pub administration: Arc<dyn crate::model::AdministrationStore>,
    pub upload_cache: Arc<dyn crate::model::UploadCacheStore>,
    pub multipart: Arc<dyn crate::model::MultipartStore>,
    pub buckets: Arc<dyn crate::model::BucketStore>,
    pub credentials: Arc<dyn crate::model::CredentialStore>,
    pub accounts: Arc<dyn crate::model::AccountStore>,
    pub task_execution: Arc<dyn crate::model::TaskExecutionStore>,
    pub storage_profiles: Arc<dyn crate::model::StorageProfileStore>,
    pub stream_store: Arc<dyn crate::model::StreamStore>,
    pub(crate) raw: Arc<dyn crate::model::raw::RawStore>,
    pub node: std::sync::OnceLock<crate::cluster::NodeState>,
    pub node_boot: std::sync::OnceLock<Uuid>,
    pub(crate) node_transport: std::sync::OnceLock<Arc<crate::rpc::transport::pool::Pool>>,
    pub(crate) directory: crate::cluster::directory::Publisher,
    pub storage: Arc<Storage>,
    pub images: Arc<crate::processing::image::job::Service>,
    pub statistics: crate::status::stats::Statistics,
    pub(crate) protection_samples: crate::model::storage_cluster::ProtectionSamples,
    pub compression_observations: Arc<compression::Observations>,
    pub(crate) credential_activity: Arc<credential_activity::Activity>,
    pub response_cache: Arc<responses::Cache>,
    pub(crate) file_delivery: crate::http::delivery::Counters,
    pub(crate) read_checks: Arc<checks::Checks>,
    pub(crate) cors_cache: Arc<crate::http::cors::Cache>,
    pub(crate) public_reads: Arc<public_reads::Cache>,
    pub cleanup_state: crate::worker::lifecycle::Cleanup,
    pub integrity_pacing: std::sync::Mutex<std::time::Instant>,
    pub local_cleanup: tokio::sync::Mutex<()>,
    pub coord: tokio::sync::Mutex<()>,
    pub active: Arc<Mutex<HashMap<Id, usize>>>,
    pub active_uploads: Arc<Mutex<HashMap<Uuid, usize>>>,
    pub uploads: Arc<Semaphore>,
    upload_waiters: Semaphore,
    pub(crate) completions: Arc<crate::upload::multipart::CompletionSlots>,
    pub reads: Arc<Semaphore>,
    pub slots: Arc<Semaphore>,
    pub maintenance: Arc<std::sync::atomic::AtomicBool>,
    pub(crate) draining: std::sync::atomic::AtomicBool,
    pub(crate) stop_connections: tokio::sync::watch::Sender<bool>,
    pub pack_creation_paused: std::sync::atomic::AtomicBool,
    pub gc_running: std::sync::atomic::AtomicBool,
    started_mode: String,
    pub(crate) started_mode_revision: i64,
    pub(crate) restart_required: Arc<std::sync::atomic::AtomicBool>,
    pub wake_gc: Arc<tokio::sync::Notify>,
    pub wake_tasks: Arc<tokio::sync::Notify>,
    pub(crate) wake_maintenance: tokio::sync::Notify,
    pub(crate) wake_local_journal: tokio::sync::Notify,
    pub(crate) notifications: Arc<crate::cluster::notifications::Hub>,
    pub(crate) raw_upload_worker: tokio::sync::Mutex<()>,
    pub(crate) pending_reads: readiness::Reads,
    pub wake_raw_uploads: Arc<tokio::sync::Notify>,
    hashes: crate::runtime::locks::Locks<(Uuid, [u8; 32])>,
    pub operation_locks: crate::runtime::locks::Locks<Uuid>,
    _file_lock: std::fs::File,
}
impl App {
    #[cfg(test)]
    pub async fn new(
        config: Config,
        secrets: Secrets,
        budget: Budget,
        start_maintenance: bool,
        use_storage: bool,
        role: &str,
    ) -> Result<(Arc<Self>, Box<dyn crate::model::runtime::Owner>)> {
        let lock = crate::runtime::lock_directory(&config.instance.data_path)?;
        Self::from_directory(
            config,
            secrets,
            budget,
            start_maintenance,
            use_storage,
            role,
            lock,
        )
        .await
    }

    pub(crate) async fn from_directory(
        mut config: Config,
        mut secrets: Secrets,
        budget: Budget,
        start_maintenance: bool,
        use_storage: bool,
        role: &str,
        lock: std::fs::File,
    ) -> Result<(Arc<Self>, Box<dyn crate::model::runtime::Owner>)> {
        let (stores, owner) = crate::model::connect(&config, &mut secrets, &budget, role).await?;
        crate::storage::journal::remote::resume_markers(&stores, &secrets).await?;
        let defaults = crate::model::runtime_defaults(&config);
        stores.runtime_settings.ensure(&defaults).await?;
        let runtime_defaults = defaults
            .into_iter()
            .map(|(section, value)| (section.to_owned(), value))
            .collect();
        let runtime_revisions =
            crate::model::load_runtime_settings(stores.runtime_settings.as_ref(), &mut config)
                .await?;
        let mut profiles = Vec::new();
        for storage in stores.storage_records.list().await? {
            let profile = stores.storage_profiles.load(storage.id).await?;
            crate::storage::profile::validate(&profile, &storage.storage_type)?;
            if storage.enabled {
                profiles.push(profile);
            }
        }
        let mut budget = config.budget_for(&profiles)?;
        for profile in &profiles {
            profile.validate_budget(&config, &budget)?;
        }
        if !matches!(role, "control" | "data") {
            budget.database_read_connections = 0;
        }
        if !matches!(role, "single" | "data") {
            budget.pack_memory_units = budget
                .pack_memory_units
                .saturating_add((budget.response_cache_bytes / 2 / (1024 * 1024)) as u32);
            budget.response_cache_bytes = 0;
        }
        let state = stores.runtime.initialize(start_maintenance).await?;
        let maintenance = Arc::new(std::sync::atomic::AtomicBool::new(state.maintenance));
        let pack_creation_paused = state.pack_creation_paused;
        let secrets = Arc::new(secrets);
        let native_storage = Arc::new(crate::storage::native::control::Control::new(
            stores.storage_clusters.clone(),
            stores.storage_payloads.clone(),
            secrets.clone(),
        ));
        let restart_required = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let storage = Arc::new(
            Storage::new(
                &config,
                secrets.clone(),
                native_storage.clone(),
                &budget,
                stores.physical.clone(),
                (state.mode != "single").then(|| stores.node_writes.clone()),
                (state.mode != "single").then(|| stores.staging.clone()),
                (state.mode != "single").then(|| stores.storage_permits.clone()),
                stores.storage_profiles.clone(),
                stores.raw.clone(),
                stores.managed_keys.clone(),
                stores.storage_records.clone(),
                stores.integrity_rates.clone(),
                maintenance.clone(),
                restart_required.clone(),
                role != "single",
                use_storage,
            )
            .await?,
        );
        if storage.enabled() {
            if let Err(error) = storage.check_identity(true).await {
                let pending = stores.runtime.pending_uploads().await?;
                if !pending || error.downcast_ref::<object_store::Error>().is_none() {
                    return Err(error);
                }
                tracing::warn!(error=%error,"backend identity unavailable; serving durable local uploads while remote operations wait for verification");
            }
        } else {
            tracing::info!("no store configured; configure a store before accepting objects");
        }
        let slots = Arc::new(Semaphore::new(budget.data_slots));
        let images = crate::processing::image::job::Service::new(
            crate::processing::image::job::Resources {
                disk: storage.disk.clone(),
                cpu: storage.cpu.clone(),
                work: storage.pack_work.clone(),
                slots: slots.clone(),
                memory: u64::from(budget.pack_memory_units) * 1024 * 1024,
                access: storage.access.clone(),
            },
            config::cache_bytes(&config.instance.image_cache_size)?,
        );
        if let Err(error) = images.cache.ready().await {
            tracing::warn!(%error, "image cache recovery incomplete");
        }
        let (compression_observations, compression_receiver) = compression::Observations::new();
        let (credential_activity, credential_receiver) = credential_activity::Activity::new();
        let response_cache = responses::Cache::new(budget.response_cache_bytes);
        let _ = storage.response_cache.set(Arc::downgrade(&response_cache));
        for id in storage.storage_ids() {
            response_cache.storage_policy(id, storage.profile(id)?.file_delivery != "application");
        }
        let read_checks = checks::Checks::new(storage.clone());
        let (cors_cache, cors_receiver) = crate::http::cors::Cache::new(
            crate::config::cache_bytes(&config.requests.cors_cache_size)? as usize,
            config.requests.cors_cache_entries,
        );
        let (public_reads, public_receiver) =
            public_reads::Cache::new(cors_cache.clone(), &response_cache);
        let app = Arc::new(Self {
            native_storage,
            node_writes: stores.node_writes,
            node_reads: stores.node_reads,
            node_requests: stores.node_requests,
            notices: stores.notices,
            node_work: stores.node_work,
            node_sessions: stores.node_sessions,
            storage_clusters: stores.storage_clusters,
            node_inventory: stores.node_inventory,
            cluster: stores.cluster,
            control_admission: crate::cluster::handoff::Admission::new(role == "control"),
            role: role.to_owned(),
            recovery_required: std::sync::atomic::AtomicBool::new(false),
            uploads: Arc::new(Semaphore::new(budget.upload_concurrency)),
            upload_waiters: Semaphore::new(budget.upload_concurrency),
            completions: Arc::new(crate::upload::multipart::CompletionSlots::new(
                budget.upload_concurrency,
            )),
            reads: Arc::new(Semaphore::new(budget.read_concurrency)),
            slots,
            config,
            runtime_defaults,
            runtime_revisions: RwLock::new(runtime_revisions),
            runtime_settings: stores.runtime_settings,
            metrics: stores.metrics,
            managed_keys: stores.managed_keys,
            storage_records: stores.storage_records,
            external_buckets: stores.external_buckets,
            mirroring: stores.mirroring,
            mirror_readers: Default::default(),
            replications: stores.replications,
            redundancy: stores.redundancy,
            image_styles: stores.image_styles,
            tiering: stores.tiering,
            chunks: stores.chunks,
            budget,
            secrets,
            runtime: stores.runtime,
            quota: stores.quota,
            objects: stores.objects,
            publish: stores.publish,
            task_control: stores.task_control,
            authorization: stores.authorization,
            audit: stores.audit,
            accounts: stores.accounts,
            physical: stores.physical,
            packing: stores.packing,
            maintenance_store: stores.maintenance,
            integrity_store: stores.integrity,
            upload_cache: stores.upload_cache,
            multipart: stores.multipart,
            buckets: stores.buckets,
            journal: stores.journal,
            credentials: stores.credentials,
            administration: stores.administration,
            task_execution: stores.task_execution,
            storage_profiles: stores.storage_profiles,
            stream_store: stores.streams,
            raw: stores.raw,
            node: std::sync::OnceLock::new(),
            node_boot: std::sync::OnceLock::new(),
            node_transport: Default::default(),
            directory: Default::default(),
            storage,
            images,
            statistics: crate::status::stats::Statistics::default(),
            protection_samples: Default::default(),
            compression_observations,
            credential_activity,
            response_cache,
            file_delivery: Default::default(),
            read_checks,
            public_reads,
            cors_cache,
            cleanup_state: crate::worker::lifecycle::Cleanup::default(),
            integrity_pacing: std::sync::Mutex::new(std::time::Instant::now()),
            local_cleanup: tokio::sync::Mutex::new(()),
            coord: tokio::sync::Mutex::new(()),
            active: Arc::new(Mutex::new(HashMap::new())),
            active_uploads: Arc::new(Mutex::new(HashMap::new())),
            maintenance,
            draining: false.into(),
            pack_creation_paused: pack_creation_paused.into(),
            gc_running: false.into(),
            started_mode: state.mode,
            started_mode_revision: state.mode_revision,
            restart_required,
            wake_gc: Arc::new(tokio::sync::Notify::new()),
            wake_tasks: Arc::new(tokio::sync::Notify::new()),
            wake_maintenance: tokio::sync::Notify::new(),
            wake_local_journal: tokio::sync::Notify::new(),
            notifications: Arc::default(),
            stop_connections: tokio::sync::watch::channel(false).0,
            raw_upload_worker: tokio::sync::Mutex::new(()),
            pending_reads: readiness::Reads::default(),
            wake_raw_uploads: Arc::new(tokio::sync::Notify::new()),
            hashes: Default::default(),
            operation_locks: Default::default(),
            _file_lock: lock,
        });
        compression::Observations::start(Arc::downgrade(&app), compression_receiver);
        credential_activity::Activity::start(Arc::downgrade(&app), credential_receiver);
        let _ = app
            .storage
            .relay
            .set(crate::storage::relay::sender::Origin::Embedded(
                Arc::downgrade(&app),
            ));
        app.read_checks.bind(Arc::downgrade(&app));
        tokio::spawn(public_reads::run(Arc::downgrade(&app), public_receiver));
        tokio::spawn(crate::http::cors::run(Arc::downgrade(&app), cors_receiver));
        Ok((app, owner))
    }
    pub fn pin(&self, id: Id) -> Active {
        self.pin_with_lease(id, None)
    }
    pub(crate) fn pin_reader(&self, stream: Id, lease: Uuid, ttl_seconds: i64) -> Active {
        self.pin_with_lease(
            stream,
            Some(ReadLease {
                id: lease,
                replica: false,
                store: self.cluster.as_ref().unwrap().clone(),
                ttl_seconds,
                renewed_at: tokio::sync::Mutex::new(tokio::time::Instant::now()),
            }),
        )
    }
    fn pin_with_lease(&self, id: Id, read_lease: Option<ReadLease>) -> Active {
        *self.active.lock().unwrap().entry(id).or_default() += 1;
        Active {
            id,
            registry: self.active.clone(),
            wake: self.wake_gc.clone(),
            read_lease,
        }
    }
    pub fn pin_upload(&self, id: Uuid) -> Active<Uuid> {
        *self.active_uploads.lock().unwrap().entry(id).or_default() += 1;
        Active {
            id,
            registry: self.active_uploads.clone(),
            wake: self.wake_gc.clone(),
            read_lease: None,
        }
    }
    pub fn is_upload_active(&self, id: Uuid) -> bool {
        self.active_uploads.lock().unwrap().contains_key(&id)
    }
    pub fn active_operations(&self) -> usize {
        self.active.lock().unwrap().len() + self.active_uploads.lock().unwrap().len()
    }
    pub fn is_active(&self, id: Id) -> bool {
        self.active.lock().unwrap().contains_key(&id)
    }
    pub fn writable(&self) -> Result<()> {
        self.ensure_mode()?;
        if self.maintenance.load(std::sync::atomic::Ordering::Acquire)
            || self.draining.load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(s3_error!(ServiceUnavailable, "gateway is in maintenance mode").into());
        }
        Ok(())
    }
    pub(crate) fn ensure_mode(&self) -> Result<()> {
        if !crate::model::runtime::accepts_role(&self.started_mode, &self.role)
            || self
                .restart_required
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(s3_error!(
                ServiceUnavailable,
                "restart in the configured deployment mode"
            )
            .into());
        }
        Ok(())
    }
}

impl App {
    pub(crate) fn work_queued(&self) {
        self.wake_tasks.notify_one();
        if self.deployment_mode() == "single_control" {
            self.notifications
                .hint(&crate::model::notification::Signal::Work(None));
            self.notifications.committed();
        }
    }

    pub(crate) fn cluster(&self) -> Result<&dyn crate::model::cluster::ClusterStore> {
        self.cluster.as_deref().ok_or_else(|| {
            s3_error!(NotImplemented, "cluster operations require PostgreSQL").into()
        })
    }
    pub(crate) fn multipart_processor(&self) -> crate::model::raw::Processor<'_> {
        self.node
            .get()
            .map(|n| (n, n.role.as_str(), &self.secrets.credential_key))
    }
    pub(crate) fn processor_node(&self) -> Option<&crate::cluster::NodeState> {
        // The exclusive local runtime owns the existing pending files, including across a mode change.
        if self.role == "single" {
            None
        } else {
            self.node.get()
        }
    }

    pub(crate) fn deployment_mode(&self) -> &str {
        &self.started_mode
    }

    pub(crate) fn shared_storage_only(&self) -> bool {
        self.started_mode != "single"
    }

    pub(crate) async fn change_mode(&self, principal: &Principal, mode: &str) -> Result<()> {
        use crate::model::runtime::ModeConflict;
        use std::sync::atomic::Ordering;
        let local = matches!(principal, Principal::Local) && self.role == "single"
            || matches!(principal, Principal::Node { id, role } if role == "control" && self.node.get().is_some_and(|local| local.node_id == *id));
        let recovery = matches!(principal, Principal::Bootstrap);
        ensure!(
            local || recovery,
            s3_error!(
                AccessDenied,
                "mode changes require a local control identity"
            )
        );
        ensure!(
            matches!(mode, "single" | "single_control" | "cluster"),
            s3_error!(InvalidArgument, "unknown deployment mode")
        );
        ensure!(
            mode != "cluster" || self.config.database.backend.supports_cluster(),
            ModeConflict("cluster mode requires PostgreSQL")
        );
        let _coord = self.coord.lock().await;
        let current = self.runtime.state().await?.mode;
        if current == mode {
            return Ok(());
        }
        ensure!(local, s3_error!(AccessDenied));
        ensure!(
            !self.restart_required.load(Ordering::Acquire),
            ModeConflict("restart before changing deployment mode again")
        );
        ensure!(
            self.maintenance.load(Ordering::Acquire),
            ModeConflict("enable maintenance before changing deployment mode")
        );
        ensure!(
            self.active_operations() == 0,
            ModeConflict("wait for active reads and writes to drain")
        );
        ensure!(
            !self.gc_running.load(Ordering::Acquire),
            ModeConflict("wait for the current GC batch")
        );
        if current == "single" && mode != "single" {
            let address =
                crate::cluster::directory::listen(&self.config.instance).map_err(|_| {
                    ModeConflict(
                        "configure node_url and listen_node before switching to a clustered mode",
                    )
                })?;
            tokio::net::TcpListener::bind(address)
                .await
                .map_err(|_| ModeConflict("node listener address is unavailable"))?;
        }
        let _cleanup = self
            .cleanup_state
            .running
            .try_lock()
            .map_err(|_| ModeConflict("wait for history cleanup"))?;
        let _local = self
            .local_cleanup
            .try_lock()
            .map_err(|_| ModeConflict("wait for local cleanup"))?;
        let control;
        let principal = if current == "single_control"
            && matches!(principal, Principal::Local)
            && let Some(cluster) = self.cluster.as_ref()
            && let Some(state) = crate::cluster::identity::read_state(
                &self.config.instance.data_path.join("node.json"),
            )
            .await?
        {
            cluster
                .heartbeat(&state, "control", &self.secrets.credential_key)
                .await?;
            control = Principal::Node {
                id: state.node_id,
                role: "control".into(),
            };
            &control
        } else {
            principal
        };
        // Cancellation or an uncertain commit must leave this process restricted.
        self.restart_required.store(true, Ordering::Release);
        let result = self.runtime.set_mode(principal, mode).await;
        #[cfg(feature = "fault-injection")]
        if result.is_ok() {
            crate::faults::point("mode-committed").await;
        }
        if result.is_err()
            && matches!(self.runtime.state().await, Ok(observed) if observed.mode == current)
        {
            self.restart_required.store(false, Ordering::Release);
        }
        result
    }
    pub async fn status(&self) -> Result<Value> {
        let state = self.runtime.state().await?;
        let (pool_size, pool_idle) = self.runtime.pool();
        let mismatch = self.started_mode_revision != state.mode_revision
            || self.started_mode != state.mode
            || !crate::model::runtime::accepts_role(&state.mode, &self.role)
            || self
                .restart_required
                .load(std::sync::atomic::Ordering::Acquire);
        let mut status = json!({"version":env!("CARGO_PKG_VERSION"),"role":self.role,"region":self.config.instance.region,"deployment_mode":state.mode,"deployment_mode_revision":state.mode_revision,"started_mode":self.started_mode,"started_mode_revision":self.started_mode_revision,"mode_mismatch":mismatch,"node_registered":self.node.get().is_some(),"image_processing":crate::processing::image::job::capacity(self.budget.pack_memory_units),"resources":self.budget,"local_bytes":self.storage.disk.used(),"gc_paused":state.gc_paused,"maintenance":state.maintenance,"backend_gets":self.storage.backend_gets.load(std::sync::atomic::Ordering::Relaxed),"cache_hits":self.storage.cache_hits.load(std::sync::atomic::Ordering::Relaxed),"backend_puts":self.storage.backend_puts.load(std::sync::atomic::Ordering::Relaxed),"backend_deletes":self.storage.backend_deletes.load(std::sync::atomic::Ordering::Relaxed),"backend_read_bytes":self.storage.backend_read_bytes.load(std::sync::atomic::Ordering::Relaxed),"backend_write_bytes":self.storage.backend_write_bytes.load(std::sync::atomic::Ordering::Relaxed),"cache_hit_bytes":self.storage.cache_hit_bytes.load(std::sync::atomic::Ordering::Relaxed),"db_pool_size":pool_size,"db_pool_idle":pool_idle,"data_slots_available":self.slots.available_permits(),"active_streams":self.active_operations()});
        status["supported_modes"] = if self.config.instance.testing {
            status["installation"] = json!("testing");
            json!(["single"])
        } else if self.config.database.backend.supports_cluster() {
            json!(["single", "single_control", "cluster"])
        } else {
            json!(["single", "single_control"])
        };
        if let Some(pool) = self.node_transport.get() {
            status["rpc"] = json!({"transport":pool.statistics()});
        }
        status["runtime"] = self.statistics.runtime();
        status["cache_jobs_active"] = json!(self.storage.cache_jobs_active());
        status["http_compression"] = self.compression_observations.snapshot();
        status["credential_activity"] = self.credential_activity.snapshot();
        status["response_cache"] = self.response_cache.snapshot();
        status["file_delivery"] = self.file_delivery.snapshot();
        status["read_checks"] = self.read_checks.snapshot();
        status["cors_cache"] = self.cors_cache.snapshot();
        status["public_read_cache"] = self.public_reads.snapshot();
        if self.shared_storage_only() {
            status["notifications"] = self.notifications.snapshot();
            status["read_refresh"] = self.node_reads.refresh_status();
        }
        status["read_replica"] = self.runtime.read_replica().unwrap_or_else(|| json!({"state":if self.config.replica_database.is_some() {"not_applicable"} else {"disabled"}}));
        status["cleanup"] = self.cleanup_status();
        status["storage"] = self.statistics.inventory(crate::config::seconds(
            &self.config.metrics.refresh_interval,
        )?);
        status["io"] = self.storage.statistics();
        status["data_directory"] = self.storage.disk.snapshot();
        status["upload_cache"] = self.upload_cache_status().await?;
        status["process_memory"] = crate::status::stats::process_memory().await;
        status["gc_running"] = json!(self.gc_running.load(std::sync::atomic::Ordering::Relaxed));
        status["upload_slots_available"] = json!(self.uploads.available_permits());
        status["read_slots_available"] = json!(self.reads.available_permits());
        Ok(status)
    }

    pub async fn mode_mismatch(&self) -> Result<bool> {
        Ok(self.ensure_mode().is_err())
    }

    pub fn recovery_required(&self) -> bool {
        self.recovery_required
            .load(std::sync::atomic::Ordering::Acquire)
    }
}
pub fn internal(error: anyhow::Error) -> s3s::S3Error {
    if error.is::<crate::cluster::pending::Unavailable>() {
        return crate::cluster::pending::unavailable_response();
    }
    if let Some(error) = crate::app::quota::database_error(&error) {
        return error;
    }
    if error.chain().any(|cause| cause.is::<tonic::Status>()) {
        return crate::node::delivery::error(error);
    }
    let error = match error.downcast::<object_store::Error>() {
        Ok(object_store::Error::Generic {
            store: "Mokyu",
            source,
        }) => match source.downcast::<s3s::S3Error>() {
            Ok(native) => return *native,
            Err(source) => anyhow::Error::from_boxed(source),
        },
        Ok(other) => other.into(),
        Err(other) => other,
    };
    match error.downcast::<s3s::S3Error>() {
        Ok(e) => e,
        Err(e) => {
            tracing::error!(error=%e,"request failed");
            s3_error!(InternalError, "request could not be completed")
        }
    }
}
