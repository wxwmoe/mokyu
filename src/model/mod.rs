pub(crate) mod account;
pub(crate) mod administration;
pub(crate) mod audit;
mod authorization;
mod backend;
pub(crate) use backend::sqlite::offline::OfflineCatalog;
pub(crate) mod bucket;
pub(crate) mod cache;
mod chunk;
pub(crate) mod cluster;
pub(crate) mod credential;
mod error;
pub(crate) mod external;
pub(crate) mod external_test;
pub(crate) mod history;
mod id;
pub(crate) mod image_styles;
pub(crate) mod integrity;
pub(crate) mod key;
pub(crate) mod key_replacement;
pub(crate) mod key_usage;
pub(crate) mod maintenance;
pub(crate) mod metrics;
pub(crate) mod mirroring;
pub(crate) mod multipart;
pub(crate) mod node;
pub(crate) mod node_chunk;
pub(crate) mod node_complete;
pub(crate) mod node_multipart;
pub(crate) mod node_native;
pub(crate) mod node_object;
pub(crate) mod node_observation;
pub(crate) mod node_pack;
pub(crate) mod node_raw;
pub(crate) mod node_read;
pub(crate) mod node_refresh;
pub(crate) mod node_request;
pub(crate) mod node_rotation;
pub(crate) mod node_tail;
pub(crate) mod node_work;
pub(crate) mod node_write;
pub(crate) mod notification;
pub(crate) mod object;
pub(crate) mod packing;
mod physical;
mod profile;
mod publish;
pub(crate) mod quota;
pub(crate) mod raw;
pub(crate) mod recovery;
pub(crate) mod redundancy;
pub(crate) mod replication;
pub(crate) mod runtime;
pub(crate) mod session;
pub(crate) mod settings;
pub(crate) mod source;
pub(crate) mod storage;
pub(crate) mod storage_backup;
pub(crate) mod storage_cluster;
pub(crate) mod storage_native;
pub(crate) mod storage_payload;
pub(crate) mod storage_recovery;
pub(crate) mod storage_repair;
pub(crate) mod storage_transfer;
mod stream;
pub(crate) mod task;
pub(crate) mod tiering;
pub(crate) mod time_recovery;
pub(crate) mod transfer;

use backend::postgres;
use std::sync::Arc;

pub(crate) use account::AccountStore;
pub(crate) use administration::AdministrationStore;
pub(crate) use audit::AuditStore;
pub(crate) use authorization::{AdminGuard, AuthorizationStore};

pub(crate) mod journal;
pub(crate) use bucket::BucketStore;
pub(crate) use cache::UploadCacheStore;
pub(crate) use chunk::Mapping;
pub(crate) use chunk::{ChunkCreate, ChunkStore, FragmentSource, ReadExtent};
pub(crate) use credential::CredentialStore;
pub(crate) use error::{Error, InputDetail};
pub(crate) use id::Id;
pub(crate) use multipart::MultipartStore;
pub(crate) use object::{ObjectChange, ObjectStore};
pub(crate) use packing::PackingStore;
pub(crate) use publish::{
    PublishReceipt, PublishStore, PublishingStream, ReplicaPending, check_write_conditions,
    replica_rejection, write_intent,
};

pub(crate) fn error(source: &anyhow::Error) -> Option<Error> {
    source
        .downcast_ref::<Error>()
        .copied()
        .or_else(|| {
            source
                .chain()
                .find_map(|cause| cause.downcast_ref::<Error>().copied())
        })
        .or_else(|| postgres::error(source))
        .or_else(|| backend::mysql::error(source))
        .or_else(|| backend::sqlite::error(source))
}
pub(crate) use key::{ManagedKeyRecord, ManagedKeyStore};
pub(crate) use physical::{PhysicalSource, PhysicalStore};
pub(crate) use profile::StorageProfileStore;
pub(crate) use quota::QuotaStore;
pub(crate) use settings::{
    RuntimeSettingsStore, apply_runtime_section, load_runtime_settings, runtime_defaults,
};
pub(crate) use storage::{StorageRecord, StorageRecordStore};
pub(crate) use stream::{
    CachedExtent, CachedStream, CompressionObservation, ReadBucket, ReadRoute, ReadSnapshot,
    StreamCreate, StreamPurpose, StreamStore, StreamTail,
};
pub(crate) use task::{TaskClaim, TaskControlStore, TaskExecutionStore, TaskFinish, TaskRecord};

pub(crate) struct Stores {
    pub(crate) storage_clusters: Arc<dyn storage_cluster::StorageClusters>,
    pub(crate) storage_payloads: Arc<dyn storage_payload::StoragePayloads>,
    pub(crate) mirroring: Arc<dyn mirroring::MirroringStore>,
    pub(crate) journal: Arc<dyn journal::JournalStore>,
    pub(crate) integrity_rates: Arc<crate::storage::rate::IntegrityRates>,
    pub(crate) runtime: Arc<dyn runtime::RuntimeStore>,
    pub(crate) staging: Arc<dyn cluster::StagingStore>,
    pub(crate) storage_permits: Arc<dyn cluster::StoragePermits>,
    pub(crate) node_writes: Arc<dyn cluster::NodeWrites>,
    pub(crate) node_reads: Arc<dyn cluster::NodeReads>,
    pub(crate) node_requests: Arc<dyn cluster::NodeRequests>,
    pub(crate) notices: Arc<dyn cluster::NodeNotices>,
    pub(crate) node_work: Arc<dyn cluster::NodeWork>,
    pub(crate) node_sessions: Arc<dyn cluster::NodeSessions>,
    pub(crate) node_inventory: Arc<dyn cluster::NodeInventory>,
    pub(crate) cluster: Option<Arc<dyn cluster::ClusterStore>>,
    pub(crate) metrics: Arc<dyn metrics::MetricsStore>,
    pub(crate) integrity: Arc<dyn integrity::IntegrityStore>,
    pub(crate) maintenance: Arc<dyn maintenance::MaintenanceStore>,
    pub(crate) packing: Arc<dyn PackingStore>,
    pub(crate) physical: Arc<dyn PhysicalStore>,
    pub(crate) upload_cache: Arc<dyn UploadCacheStore>,
    pub(crate) multipart: Arc<dyn MultipartStore>,
    pub(crate) buckets: Arc<dyn BucketStore>,
    pub(crate) credentials: Arc<dyn CredentialStore>,
    pub(crate) administration: Arc<dyn AdministrationStore>,
    pub(crate) accounts: Arc<dyn AccountStore>,
    pub(crate) authorization: Arc<dyn AuthorizationStore>,
    pub(crate) audit: Arc<dyn AuditStore>,
    pub(crate) objects: Arc<dyn ObjectStore>,
    pub(crate) publish: Arc<dyn PublishStore>,
    pub(crate) quota: Arc<dyn QuotaStore>,
    pub(crate) streams: Arc<dyn StreamStore>,
    pub(crate) raw: Arc<dyn raw::RawStore>,
    pub(crate) task_control: Arc<dyn TaskControlStore>,
    pub(crate) task_execution: Arc<dyn TaskExecutionStore>,
    pub(crate) storage_profiles: Arc<dyn StorageProfileStore>,
    pub(crate) runtime_settings: Arc<dyn RuntimeSettingsStore>,
    pub(crate) managed_keys: Arc<dyn ManagedKeyStore>,
    pub(crate) storage_records: Arc<dyn StorageRecordStore>,
    pub(crate) replications: Arc<dyn replication::ReplicationStore>,
    pub(crate) redundancy: Arc<dyn redundancy::RedundancyStore>,
    pub(crate) image_styles: Arc<dyn image_styles::ImageStore>,
    pub(crate) tiering: Arc<dyn tiering::TieringStore>,
    pub(crate) external_buckets: Arc<dyn external::ExternalStore>,
    pub(crate) chunks: Arc<dyn ChunkStore>,
}

pub(crate) async fn connect(
    config: &crate::config::Config,
    secrets: &mut crate::config::Secrets,
    budget: &crate::config::Budget,
    role: &str,
) -> anyhow::Result<(Stores, Box<dyn runtime::Owner>)> {
    config.validate_role(role)?;
    match config.database.backend {
        crate::config::DatabaseType::Postgres => {
            postgres::connect(config, secrets, budget, role).await
        }
        crate::config::DatabaseType::Mysql => {
            backend::mysql::connect(config, secrets, budget, role).await
        }
        crate::config::DatabaseType::Sqlite => {
            backend::sqlite::connect(config, secrets, budget, role).await
        }
    }
}

pub(crate) use task::REQUEST_ID;
