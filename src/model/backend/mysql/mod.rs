use queries::storage_recovery::begin as begin_recovery;
mod connection;
#[path = "../../shared/node/embedded_native.rs"]
mod embedded_native;
#[path = "../../shared/history.rs"]
mod history;
#[path = "../../shared/image.rs"]
mod image_transactions;
#[path = "../../shared/journal.rs"]
mod journal;
#[path = "../../shared/journal_restore.rs"]
mod journal_restore;
#[path = "../../shared/journal_snapshots.rs"]
mod journal_snapshots;
mod migration;
#[path = "../../shared/mirroring.rs"]
mod mirroring_transactions;
#[path = "../../shared/node/native_parts.rs"]
mod native_parts;
#[path = "../../shared/node/delete.rs"]
mod node_delete;
#[path = "../../shared/node/files.rs"]
mod node_files;
#[path = "../../shared/node_handoff.rs"]
mod node_handoff;
#[path = "../../shared/node/inventory.rs"]
mod node_inventory;
#[path = "../../shared/node/mutations.rs"]
mod node_mutations;
#[path = "../../shared/node/reads.rs"]
mod node_reads;
#[path = "../../shared/node/registry.rs"]
mod node_registry;
#[path = "../../shared/node/requests.rs"]
mod node_requests;
#[path = "../../shared/node/rotation.rs"]
mod node_rotation;
#[path = "../../shared/node/work.rs"]
mod node_work;
#[path = "../../shared/node/writes.rs"]
mod node_writes;
#[path = "../../shared/node/notices.rs"]
mod notices;
mod queries;
#[path = "../../shared/raw_pages.rs"]
mod raw_pages;
#[path = "../../shared/node/read_map.rs"]
mod read_map;
#[path = "../../shared/node/read_reports.rs"]
mod read_reports;
#[path = "../../shared/replica.rs"]
mod replica_transactions;
#[path = "../../shared/staging.rs"]
mod staging;
#[path = "../../shared/storage_backup.rs"]
mod storage_backup;
#[path = "../../shared/storage_capacity.rs"]
mod storage_capacity;
#[path = "../../shared/storage_cluster.rs"]
mod storage_cluster;
#[path = "../../shared/storage_journal.rs"]
mod storage_journal;
#[path = "../../shared/storage_native.rs"]
mod storage_native;
#[path = "../../shared/storage_payload.rs"]
mod storage_payload;
#[path = "../../shared/storage_recovery.rs"]
mod storage_recovery;
#[path = "../../shared/storage_repair.rs"]
mod storage_repair;
#[path = "../../shared/storage_runs.rs"]
mod storage_runs;
#[path = "../../shared/tier_access.rs"]
mod tier_access;
#[path = "../../shared/tier_moves.rs"]
mod tier_move_transactions;
#[path = "../../shared/tier.rs"]
mod tier_transactions;
#[path = "../../shared/time_recovery.rs"]
mod time_recovery;
mod transactions;
#[path = "../../shared/transfer_capture.rs"]
mod transfer_capture;
#[path = "../../shared/transfer_projection.rs"]
mod transfer_projection;
#[path = "../../shared/upload_staging.rs"]
mod upload_staging;
#[path = "../../shared/work/audit.rs"]
mod work_audit;
#[path = "../../shared/work/collect.rs"]
mod work_collect;
#[path = "../../shared/work/conversion.rs"]
mod work_conversion;
#[path = "../../shared/work/export.rs"]
mod work_export;
#[path = "../../shared/work/import.rs"]
mod work_import;
#[path = "../../shared/work/media.rs"]
mod work_media;
#[path = "../../shared/work/migration.rs"]
mod work_migration;
#[path = "../../shared/work/mirroring.rs"]
mod work_mirroring;
#[path = "../../shared/work/raw.rs"]
mod work_raw;
#[path = "../../shared/work/replication.rs"]
mod work_replication;
#[path = "../../shared/work/rewrite.rs"]
mod work_rewrite;
#[path = "../../shared/work/sources.rs"]
mod work_sources;
#[path = "../../shared/work/sweep.rs"]
mod work_sweep;

use sqlx::{MySqlConnection, MySqlPool};

pub(crate) use connection::connect;

fn server_error(source: &anyhow::Error) -> Option<&sqlx::mysql::MySqlDatabaseError> {
    source
        .downcast_ref::<sqlx::Error>()?
        .as_database_error()?
        .try_downcast_ref()
}

pub(crate) fn error(source: &anyhow::Error) -> Option<crate::model::Error> {
    let error = server_error(source)?;
    match error.number() {
        1644 if error.message() == "version_quota_exceeded" => {
            Some(crate::model::Error::QuotaExceeded)
        }
        3819 | 4025
            if error
                .message()
                .split(['\'', '`'])
                .any(|name| name == "redundancy_queue_full") =>
        {
            Some(crate::model::Error::RedundancyBacklog)
        }
        1020 | 1205 | 1213 => Some(crate::model::Error::OperationAborted),
        1317 | 1969 | 3024 => Some(crate::model::Error::QueryCancelled),
        _ => None,
    }
}

pub(crate) struct Backend {
    directory_retry: std::sync::Mutex<Option<std::time::Instant>>,
    drain_cursor: tokio::sync::Mutex<uuid::Uuid>,
    read_reports: tokio::sync::Mutex<()>,
    integrity_rates: std::sync::Arc<crate::storage::rate::IntegrityRates>,
    control_epoch: Option<(i64, i64)>,
    database_info: crate::model::runtime::DatabaseInfo,
    pool: MySqlPool,
    owner: tokio::sync::Mutex<MySqlConnection>,
    upload_admission: tokio::sync::Mutex<()>,
}

impl Backend {
    async fn check_owner(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            queries::owns_runtime()
                .fetch_one(&mut *self.owner.lock().await)
                .await?,
            "database runtime ownership was lost"
        );
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_runtime.rs"]
mod tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_accounts.rs"]
mod account_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_settings.rs"]
mod settings_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_authorization.rs"]
mod authorization_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_administration.rs"]
mod administration_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_credentials.rs"]
mod credential_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_audit.rs"]
mod audit_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_storage.rs"]
mod storage_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_keys.rs"]
mod key_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_content.rs"]
mod content_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_quota.rs"]
mod quota_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_multipart.rs"]
mod multipart_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_buckets.rs"]
mod bucket_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_objects.rs"]
mod object_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_tasks.rs"]
mod task_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_cache.rs"]
mod cache_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_task_execution.rs"]
mod task_execution_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_pack_queues.rs"]
mod pack_queue_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_pack_publication.rs"]
mod pack_publication_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_pack_tasks.rs"]
mod pack_task_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_rewrite.rs"]
mod rewrite_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_packing.rs"]
mod packing_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_integrity.rs"]
mod integrity_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_maintenance_controls.rs"]
mod maintenance_control_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_maintenance.rs"]
mod maintenance_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_metrics.rs"]
mod metrics_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_usage.rs"]
mod usage_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_inventory.rs"]
mod inventory_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_startup.rs"]
mod startup_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_compatibility.rs"]
mod compatibility_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_bootstrap.rs"]
mod bootstrap_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_source_locks.rs"]
mod source_lock_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_notices.rs"]
mod notice_tests;

#[cfg(test)]
#[path = "../../../../tests/recovery/mysql_raw_processing.rs"]
mod raw_processing_tests;
