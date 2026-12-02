use super::{Rows, Scalar, Statement};
use crate::model::Id;
use uuid::Uuid;
pub(in super::super) fn suggest_cached(source: Id, holder: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE tasks SET detail=json_set(detail,'$.cached_until',unixepoch()+15,'$.cached_by',?) WHERE execution_token=(SELECT u.token FROM raw_uploads u JOIN raw_sources r ON r.id=u.source_id WHERE u.source_id=? AND r.size>33554432)
        AND state='running' AND task_type='upload' AND CAST(json_extract(detail,'$.source_id') AS INTEGER)=?").bind(holder.to_string()).bind(source).bind(source)
}
pub(in super::super) fn upload_progress(
    task: Uuid,
    token: Uuid,
    detail: serde_json::Value,
) -> Statement<'static> {
    sqlx::query("UPDATE tasks SET detail=? WHERE id=? AND execution_token=? AND state='running'")
        .bind(detail)
        .bind(task)
        .bind(token)
}
pub(in super::super) fn cached_owner(
    offer: &crate::model::node_work::CachedUpload,
    node: Uuid,
) -> Scalar<'static, Uuid> {
    sqlx::query_scalar(
        "SELECT u.node_id FROM raw_sources r JOIN raw_uploads u ON u.source_id=r.id
        JOIN storages s ON s.id=r.storage_id JOIN storage_profiles p ON p.storage_id=s.id
        JOIN nodes n ON n.id=? AND n.data_region=p.relay_region
        WHERE r.id=? AND r.location_id=? AND r.digest=? AND r.pending_upload AND r.medium='local'
        AND r.state='ready' AND r.quarantine_code IS NULL AND u.node_id<>n.id
        AND s.enabled AND s.type='s3' AND p.cache_enabled AND n.data_url IS NOT NULL",
    )
    .bind(node)
    .bind(offer.source)
    .bind(offer.location)
    .bind(offer.digest.to_vec())
}
pub(in super::super) fn owner(id: Id) -> Scalar<'static, Option<Uuid>> {
    sqlx::query_scalar("SELECT node_id FROM raw_uploads WHERE source_id=?").bind(id)
}
pub(in super::super) fn name(id: Id, node: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE raw_uploads SET node_id=? WHERE source_id=? AND node_id IS NULL")
        .bind(node)
        .bind(id)
}
pub(in super::super) fn target(task: Uuid, node: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE tasks SET source_node=? WHERE id=?")
        .bind(node)
        .bind(task)
}
pub(in super::super) fn exists(source: Id) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM raw_uploads WHERE source_id=?)").bind(source)
}
pub(in super::super) fn snapshot(
    id: Uuid,
    node: Uuid,
) -> Rows<
    'static,
    (
        Option<Uuid>,
        i64,
        bool,
        bool,
        bool,
        Option<String>,
        Option<i64>,
    ),
> {
    sqlx::query_as("SELECT COALESCE(r.storage_id,w.storage_id),COALESCE(r.size,t.size,0),COALESCE(a.node_id=? OR (w.node_id=? AND w.phase='active' AND w.expires_at>CAST(unixepoch('subsec')*1000000 AS INTEGER)),FALSE),EXISTS(SELECT 1 FROM node_read_sources f JOIN node_read_windows v ON v.id=f.window_id JOIN node_reads q ON q.read_id=v.read_id WHERE f.location_id=? AND q.node_id=? AND q.expires_at>CAST(unixepoch('subsec')*1000000 AS INTEGER)),COALESCE(r.state='ready' AND r.medium='shared' AND NOT r.pending_upload AND r.quarantine_code IS NULL AND p.cache_enabled,FALSE),p.cache_soft_limit,p.cache_entries FROM (SELECT ? AS id) i LEFT JOIN raw_sources r ON r.location_id=i.id LEFT JOIN raw_uploads a ON a.source_id=r.id LEFT JOIN node_write_raw t ON t.location_id=i.id AND t.node_id=? LEFT JOIN node_writes w ON w.node_id=t.node_id AND w.operation_id=t.operation_id LEFT JOIN storage_profiles p ON p.storage_id=COALESCE(r.storage_id,w.storage_id)").bind(node).bind(node).bind(id).bind(node).bind(id).bind(node)
}

pub(in super::super) fn pending(node: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM tasks t WHERE t.source_node=? AND t.task_type='upload' AND t.state='queued' AND NOT EXISTS(SELECT 1 FROM raw_uploads u WHERE u.source_id=CAST(json_extract(t.detail,'$.source_id') AS INTEGER) AND u.next_attempt_at>CAST(unixepoch('subsec')*1000000 AS INTEGER)) AND NOT EXISTS(SELECT 1 FROM maintenance_controls WHERE policy='upload' AND paused))").bind(node)
}

pub(in super::super) fn share_conversion(source: Id) -> Statement<'static> {
    sqlx::query("UPDATE tasks SET source_node=NULL WHERE source_node IS NOT NULL AND id=(SELECT processing_task FROM raw_sources WHERE id=?)").bind(source)
}
