use crate::model::redundancy::{Placement, Reservation, Row, Settings};
use sqlx::{Postgres, types::Json};
use uuid::Uuid;

type Statement<'q> = sqlx::query::Query<'q, Postgres, <Postgres as sqlx::Database>::Arguments>;
type Rows<'q, T> = sqlx::query::QueryAs<'q, Postgres, T, <Postgres as sqlx::Database>::Arguments>;
type Scalar<'q, T> =
    sqlx::query::QueryScalar<'q, Postgres, T, <Postgres as sqlx::Database>::Arguments>;

pub(in super::super) fn lock_catalog() -> Statement<'static> {
    sqlx::query("SELECT singleton FROM redundancy_catalog FOR UPDATE")
}

pub(in super::super) fn candidates<'a>(
    source: Uuid,
    settings: &Settings,
    placement: &'a Placement,
) -> Rows<'a, Reservation> {
    sqlx::query_as("SELECT source_bucket,target_bucket,target_prefix,source_space,target_space,target_domain FROM redundancy_links WHERE source_bucket=$1 OR target_bucket=$2 OR source_bucket=$3 OR target_bucket=$4 OR source_domain=$5 OR target_domain IN ($6,$7)")
        .bind(source)
        .bind(source)
        .bind((!settings.target_external).then_some(settings.target_bucket))
        .bind((!settings.target_external).then_some(settings.target_bucket))
        .bind(&placement.target.domain)
        .bind(&placement.source.domain)
        .bind(&placement.target.domain)
}

pub(in super::super) fn insert<'a>(
    id: Uuid,
    source: Uuid,
    settings: &'a Settings,
    placement: &'a Placement,
) -> Statement<'a> {
    sqlx::query("INSERT INTO redundancy_links(id,source_bucket,target_bucket,external_bucket,target_prefix,source_domain,source_space,target_domain,target_space,settings,reconcile_prefix,synchronous) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'',$11)")
        .bind(id)
        .bind(source)
        .bind((!settings.target_external).then_some(settings.target_bucket))
        .bind(settings.target_external.then_some(settings.target_bucket))
        .bind(&settings.target_prefix)
        .bind(&placement.source.domain)
        .bind(&placement.source.path)
        .bind(&placement.target.domain)
        .bind(&placement.target.path)
        .bind(Json(settings))
        .bind(settings.mode == crate::model::redundancy::Mode::Synchronous)
}

pub(in super::super) fn backlog(id: Uuid, capacity: i32) -> Statement<'static> {
    sqlx::query("INSERT INTO redundancy_backlogs(id,max_pending_keys) VALUES($1,$2)")
        .bind(id)
        .bind(capacity)
}

pub(in super::super) fn mark(id: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE transfer_runs SET redundancy_id=task_id WHERE task_id=$1").bind(id)
}

pub(in super::super) fn link(id: Uuid) -> Rows<'static, Row> {
    sqlx::query_as("SELECT l.id,l.source_bucket,l.settings,l.revision,l.state,l.reconciled_at,r.progress,t.state AS task_state,COALESCE(NULLIF(t.error,'replica_pending'),(SELECT w.error FROM replica_targets v JOIN tasks w ON w.id=v.task_id WHERE v.link_id=l.id AND v.phase='preparing' AND w.state='failed' ORDER BY v.publication_id LIMIT 1)) AS error,b.queued_keys,b.queued_keys+(SELECT COUNT(*) FROM replica_targets v WHERE v.link_id=l.id AND v.phase IN ('admitted','preparing','prepared'))+(SELECT COUNT(*) FROM transfer_items i WHERE i.task_id=l.id AND i.state IN ('planning','planned','copying')) AS pending,(SELECT COUNT(*) FROM transfer_items i WHERE i.task_id=l.id AND i.source_version IS NOT NULL AND i.state IN ('completed','skipped') AND i.error IS NULL AND NOT EXISTS(SELECT 1 FROM transfer_changes c WHERE c.task_id=i.task_id AND c.object_key=i.source_key)) AS confirmed FROM redundancy_links l JOIN redundancy_backlogs b ON b.id=l.id JOIN transfer_runs r ON r.task_id=l.id JOIN tasks t ON t.id=l.id WHERE l.id=$1")
        .bind(id)
}

pub(in super::super) fn page(bucket: Uuid, after: Option<Uuid>, limit: i64) -> Rows<'static, Row> {
    sqlx::query_as("SELECT l.id,l.source_bucket,l.settings,l.revision,l.state,l.reconciled_at,r.progress,t.state AS task_state,COALESCE(NULLIF(t.error,'replica_pending'),(SELECT w.error FROM replica_targets v JOIN tasks w ON w.id=v.task_id WHERE v.link_id=l.id AND v.phase='preparing' AND w.state='failed' ORDER BY v.publication_id LIMIT 1)) AS error,b.queued_keys,b.queued_keys+(SELECT COUNT(*) FROM replica_targets v WHERE v.link_id=l.id AND v.phase IN ('admitted','preparing','prepared'))+(SELECT COUNT(*) FROM transfer_items i WHERE i.task_id=l.id AND i.state IN ('planning','planned','copying')) AS pending,(SELECT COUNT(*) FROM transfer_items i WHERE i.task_id=l.id AND i.source_version IS NOT NULL AND i.state IN ('completed','skipped') AND i.error IS NULL AND NOT EXISTS(SELECT 1 FROM transfer_changes c WHERE c.task_id=i.task_id AND c.object_key=i.source_key)) AS confirmed FROM redundancy_links l JOIN redundancy_backlogs b ON b.id=l.id JOIN transfer_runs r ON r.task_id=l.id JOIN tasks t ON t.id=l.id WHERE (l.source_bucket=$1 OR l.target_bucket=$2) AND ($3::uuid IS NULL OR l.id>$4) ORDER BY l.id LIMIT $5")
        .bind(bucket)
        .bind(bucket)
        .bind(after)
        .bind(after)
        .bind(limit)
}

pub(in super::super) fn state(id: Uuid) -> Scalar<'static, String> {
    sqlx::query_scalar("SELECT state FROM redundancy_links WHERE id=$1").bind(id)
}

pub(in super::super) fn transition<'a>(id: Uuid, state: &'a str) -> Statement<'a> {
    sqlx::query("UPDATE redundancy_links SET state=$1 WHERE id=$2")
        .bind(state)
        .bind(id)
}

pub(in super::super) fn command<'a>(
    id: Uuid,
    state: &'a str,
    prefix: &'a str,
    revision: i64,
) -> Statement<'a> {
    sqlx::query("UPDATE redundancy_links SET state=$1,reconcile_prefix=$2,revision=revision+1 WHERE id=$3 AND revision=$4")
        .bind(state)
        .bind(prefix)
        .bind(id)
        .bind(revision)
}

pub(in super::super) fn forget(id: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM redundancy_links WHERE id=$1 AND state='removing'").bind(id)
}

pub(in super::super) fn scope(id: Uuid) -> Scalar<'static, String> {
    sqlx::query_scalar("SELECT reconcile_prefix FROM redundancy_links WHERE id=$1").bind(id)
}

pub(in super::super) fn pending(id: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM transfer_changes WHERE task_id=$1)").bind(id)
}

pub(in super::super) fn source_window(id: Uuid, limit: i64) -> Rows<'static, (bool, i64)> {
    sqlx::query_as("SELECT EXISTS(SELECT 1 FROM transfer_changes WHERE task_id=$1), (SELECT COUNT(*) FROM (SELECT id FROM transfer_sources WHERE task_id=$1 LIMIT $2) held)").bind(id).bind(limit)
}

pub(in super::super) fn due(id: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM redundancy_links WHERE id=$1 AND next_reconcile_at<=now())",
    )
    .bind(id)
}

pub(in super::super) fn settled(id: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE redundancy_links SET reconciled_at=CASE WHEN state IN ('active','reconciling') AND reconcile_prefix='' THEN now() ELSE reconciled_at END,next_reconcile_at=CASE WHEN state IN ('active','reconciling') AND reconcile_prefix='' THEN now()+interval '1 hour' ELSE next_reconcile_at END,state='idle',reconcile_prefix='' WHERE id=$1")
        .bind(id)
}

pub(in super::super) fn admission(
    bucket: Uuid,
) -> Rows<'static, (String, bool, i32, i32, Option<String>)> {
    sqlx::query_as("SELECT b.state,b.uploads_paused,g.managed,g.required_targets,b.image_policy FROM buckets b JOIN bucket_change_gates g ON g.bucket_id=b.id WHERE b.id=$1 FOR SHARE").bind(bucket)
}

pub(in super::super) fn publication(
    id: Uuid,
    bucket: Uuid,
    key: &str,
    stream: Id,
) -> Statement<'_> {
    sqlx::query("INSERT INTO replica_publications(id,source_bucket,object_key,source_pin) VALUES($1,$2,$3,$4)")
        .bind(id)
        .bind(bucket)
        .bind(key)
        .bind(stream)
}

pub(in super::super) fn freeze_targets(id: Uuid, bucket: Uuid, key: &str) -> Statement<'_> {
    sqlx::query("INSERT INTO replica_targets(publication_id,link_id,link_revision,target_bucket,target_key,storage_id,profile_revision,authority,permissions,expected_version) SELECT $1,l.id,l.revision,l.target_bucket,(l.target_prefix || $3::text),r.storage_id,r.profile_revision,r.authority,r.options->>'permissions',o.stream_id FROM redundancy_links l JOIN transfer_runs r ON r.task_id=l.id LEFT JOIN objects o ON o.bucket_id=l.target_bucket AND o.object_key=(l.target_prefix || $3::text) WHERE l.source_bucket=$2 AND l.synchronous AND l.state NOT IN ('pausing','paused','removing') AND OCTET_LENGTH((l.target_prefix || $3::text)) BETWEEN 1 AND 1024 ORDER BY l.target_bucket,l.id")
        .bind(id)
        .bind(bucket)
        .bind(key)
}

pub(in super::super) fn attach_publication(id: Uuid, stream: Id) -> Statement<'static> {
    sqlx::query("UPDATE streams SET publication_id=$1 WHERE id=$2 AND publication_id IS NULL")
        .bind(id)
        .bind(stream)
}

pub(in super::super) fn gate(bucket: Uuid) -> Rows<'static, (i32, i32, Option<String>)> {
    sqlx::query_as(
        "SELECT g.managed,g.required_targets,b.image_policy FROM bucket_change_gates g JOIN buckets b ON b.id=g.bucket_id WHERE g.bucket_id=$1 FOR SHARE",
    )
    .bind(bucket)
}

pub(in super::super) fn count(bucket: Uuid, delta: i32) -> Statement<'static> {
    sqlx::query("UPDATE bucket_change_gates SET managed=managed+$1 WHERE bucket_id=$2")
        .bind(delta)
        .bind(bucket)
}

pub(in super::super) fn manager<'a>(bucket: Uuid, key: &'a str) -> Rows<'a, (Uuid, String)> {
    sqlx::query_as("SELECT id,state FROM redundancy_links WHERE target_bucket=$1 AND starts_with($2,target_prefix) LIMIT 1")
        .bind(bucket)
        .bind(key)
}

pub(in super::super) fn relocation(record: &crate::storage::model::Record) -> Scalar<'_, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storages s WHERE s.id=$1 AND (s.type IS DISTINCT FROM $2 OR s.path IS DISTINCT FROM $3 OR s.endpoint_url IS DISTINCT FROM $4 OR s.remote_bucket_name IS DISTINCT FROM $5 OR s.region IS DISTINCT FROM $6 OR s.prefix IS DISTINCT FROM $7 OR NOT $8) AND (EXISTS(SELECT 1 FROM buckets b JOIN redundancy_links l ON l.source_bucket=b.id OR l.target_bucket=b.id WHERE b.storage_id=s.id) OR EXISTS(SELECT 1 FROM bucket_tiering t WHERE t.hot_storage=s.id OR t.cold_storage=s.id) OR EXISTS(SELECT 1 FROM tier_locations h WHERE h.home_storage=s.id OR h.storage_id=s.id) OR EXISTS(SELECT 1 FROM tier_moves m WHERE m.source_storage=s.id OR m.target_storage=s.id)))").bind(record.id).bind(&record.r#type).bind(&record.path).bind(&record.endpoint_url).bind(&record.remote_bucket_name).bind(&record.region).bind(&record.prefix).bind(record.enabled)
}

pub(in super::super) fn profile(revision: i64, id: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE transfer_runs SET profile_revision=$1 WHERE task_id=$2")
        .bind(revision)
        .bind(id)
}

pub(in super::super) fn outgoing(bucket: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM redundancy_links WHERE source_bucket=$1)")
        .bind(bucket)
}

pub(in super::super) fn referenced(bucket: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM redundancy_links WHERE source_bucket=$1 OR target_bucket=$2)",
    )
    .bind(bucket)
    .bind(bucket)
}
use crate::model::{
    Id,
    replication::{Snapshot, changes::Change},
};

pub(in super::super) fn work(id: Uuid) -> Rows<'static, (String, String, i32, i32, i32)> {
    sqlx::query_as("SELECT l.state,l.reconcile_prefix,l.scan_credit,b.queued_keys,b.max_pending_keys FROM redundancy_links l JOIN redundancy_backlogs b ON b.id=l.id WHERE l.id=$1")
        .bind(id)
}

pub(in super::super) fn credit(id: Uuid, value: i32) -> Statement<'static> {
    sqlx::query("UPDATE redundancy_links SET scan_credit=$1 WHERE id=$2")
        .bind(value)
        .bind(id)
}

pub(in super::super) fn upper<'a>(
    id: Uuid,
    prefix: &'a str,
    limit: Option<&'a str>,
) -> Scalar<'a, String> {
    sqlx::query_scalar("SELECT source_key FROM transfer_items WHERE task_id=$1 AND source_key>=$2 AND ($3::text IS NULL OR source_key<$4) ORDER BY source_key DESC LIMIT 1")
        .bind(id)
        .bind(prefix)
        .bind(limit)
        .bind(limit)
}

pub(in super::super) fn history<'a>(
    id: Uuid,
    bucket: Uuid,
    prefix: &'a str,
    after: Option<&'a str>,
    end: &'a str,
) -> Rows<'a, (String, bool)> {
    sqlx::query_as("SELECT i.source_key,EXISTS(SELECT 1 FROM objects o WHERE o.bucket_id=$6 AND o.object_key=i.source_key AND o.stream_id IS NOT NULL) FROM transfer_items i WHERE task_id=$1 AND source_key>=$2 AND ($3::text IS NULL OR source_key>$4) AND source_key<=$5 ORDER BY source_key LIMIT 64")
        .bind(id)
        .bind(prefix)
        .bind(after)
        .bind(after)
        .bind(end)
        .bind(bucket)
}

pub(in super::super) fn enqueue<'a>(
    id: Uuid,
    key: &'a str,
    version: Option<Id>,
    snapshot: Option<&'a Snapshot>,
) -> Statement<'a> {
    sqlx::query("INSERT INTO transfer_changes(task_id,object_key,source_version,snapshot,reconcile) VALUES($1,$2,$3,$4,TRUE) ON CONFLICT(task_id,object_key) DO UPDATE SET reconcile=TRUE")
        .bind(id)
        .bind(key)
        .bind(version)
        .bind(snapshot.map(Json))
}

pub(in super::super) fn peek(id: Uuid) -> Rows<'static, Change> {
    sqlx::query_as("SELECT object_key,source_version,snapshot,revision,reconcile FROM transfer_changes WHERE task_id=$1 AND NOT EXISTS(SELECT 1 FROM streams s JOIN replica_targets v ON v.publication_id=s.publication_id WHERE s.id=transfer_changes.source_version AND v.link_id=transfer_changes.task_id AND v.phase IN ('preparing','prepared')) ORDER BY object_key LIMIT 1")
        .bind(id)
}

pub(in super::super) fn exact<'a>(id: Uuid, key: &'a str) -> Rows<'a, Change> {
    sqlx::query_as("SELECT object_key,source_version,snapshot,revision,reconcile FROM transfer_changes WHERE task_id=$1 AND object_key=$2 FOR UPDATE")
        .bind(id)
        .bind(key)
}

pub(in super::super) fn target_space(id: Uuid) -> Scalar<'static, String> {
    sqlx::query_scalar("SELECT target_space FROM redundancy_links WHERE id=$1").bind(id)
}

pub(in super::super) fn checking(id: Uuid, key: &str, revision: i64) -> Statement<'_> {
    sqlx::query("UPDATE transfer_changes SET reconcile=FALSE WHERE task_id=$1 AND object_key=$2 AND revision=$3").bind(id).bind(key).bind(revision)
}

pub(in super::super) fn missing(item: Id) -> Statement<'static> {
    sqlx::query("UPDATE transfer_items SET source_version=NULL,source_pin=NULL WHERE id=$1")
        .bind(item)
}
