use super::{Rows, Scalar, Statement};
use crate::content::fragment::Header;
use crate::model::storage_payload::Receipt;
use sqlx::types::Json;
use uuid::Uuid;

pub(in super::super) type Row = (
    Json<crate::model::storage_repair::StoredOrigin>,
    Option<Json<Header>>,
    String,
    bool,
    bool,
    i64,
    bool,
);

pub(in super::super) fn row(id: Uuid) -> Rows<'static, Row> {
    sqlx::query_as("SELECT original_receipt,candidate,state,original_removed,candidate_removed,protected_until,collecting FROM storage_repairs WHERE id=? FOR UPDATE")
        .bind(id)
}

pub(in super::super) fn retained(
    header: &Header,
    before: Uuid,
    now: i64,
    retry_reported: bool,
) -> Rows<'static, (Uuid, Json<crate::model::storage_repair::StoredOrigin>)> {
    sqlx::query_as("SELECT id,original_receipt FROM storage_repairs WHERE operation=? AND sequence=?
        AND state='installed' AND NOT COALESCE(CAST(JSON_UNQUOTE(JSON_EXTRACT(original_receipt,'$.damaged')) AS BINARY)=_binary'true',FALSE) AND NOT original_removed AND JSON_EXTRACT(original_receipt,'$.root') IS NOT NULL
        AND CAST(JSON_UNQUOTE(JSON_EXTRACT(original_receipt,'$.header.shard')) AS UNSIGNED)=?
        AND JSON_UNQUOTE(JSON_EXTRACT(original_receipt,'$.header.media'))<>JSON_UNQUOTE(JSON_EXTRACT(candidate,'$.media')) AND id<? AND (NOT collecting OR protected_until<=?)
        AND (? OR NOT COALESCE(CAST(JSON_UNQUOTE(JSON_EXTRACT(original_receipt,'$.retained_read_failed')) AS BINARY)=_binary'true',FALSE)) ORDER BY id DESC LIMIT 32")
        .bind(header.operation).bind(i64::from(header.sequence)).bind(i32::from(header.shard)).bind(before).bind(now).bind(retry_reported)
}

pub(in super::super) fn locate(id: Uuid) -> Scalar<'static, Uuid> {
    sqlx::query_scalar("SELECT operation FROM storage_fragments WHERE id=? AND root IS NOT NULL AND NOT deleted UNION SELECT operation FROM storage_repairs WHERE id=? LIMIT 1").bind(id).bind(id)
}

pub(in super::super) fn create(original: &crate::model::storage_repair::Origin) -> Statement<'_> {
    sqlx::query("INSERT INTO storage_repairs(id,operation,sequence,original_receipt) VALUES(?,?,?,?) ON DUPLICATE KEY UPDATE id=id")
        .bind(original.header().fragment).bind(original.header().operation).bind(i64::from(original.header().sequence)).bind(Json(original))
}

pub(in super::super) fn record_damage<'a>(
    id: Uuid,
    origin: &'a crate::model::storage_repair::StoredOrigin,
) -> Statement<'a> {
    sqlx::query("UPDATE storage_repairs SET original_receipt=? WHERE id=? AND state IN ('queued','writing','installed')")
        .bind(Json(origin))
        .bind(id)
}

pub(in super::super) fn prepare<'a>(
    id: Uuid,
    candidate: &'a Header,
    origin: &'a crate::model::storage_repair::StoredOrigin,
) -> Statement<'a> {
    sqlx::query("UPDATE storage_repairs SET candidate=?,candidate_id=?,original_receipt=?,state='writing' WHERE id=? AND state='queued'").bind(Json(candidate)).bind(candidate.fragment).bind(Json(origin)).bind(id)
}

pub(in super::super) fn healthy(id: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE storage_repairs SET state='healthy' WHERE id=? AND state='queued'").bind(id)
}

pub(in super::super) fn installed(id: Uuid, candidate: &Header, until: i64) -> Statement<'_> {
    sqlx::query(
        "UPDATE storage_repairs SET candidate=?,state='installed',protected_until=? WHERE id=? AND state='writing'",
    )
    .bind(Json(candidate))
    .bind(until).bind(id)
}

pub(in super::super) fn replace(
    original: Uuid,
    receipt: &Receipt,
    encoded: Vec<u8>,
) -> Statement<'static> {
    sqlx::query("UPDATE storage_fragments SET id=?,media_id=?,header=?,root=?,commitment=? WHERE id=? AND operation=? AND NOT deleted")
        .bind(receipt.header.fragment).bind(receipt.header.media).bind(encoded)
        .bind(receipt.root.to_vec()).bind(receipt.commitment.to_vec()).bind(original).bind(receipt.header.operation)
}

macro_rules! unreadable {
    () => {
        "((r.state IN ('queued','writing') AND COALESCE(CAST(JSON_UNQUOTE(JSON_EXTRACT(r.original_receipt,'$.damaged')) AS BINARY)=_binary'true',FALSE)) OR (r.state='writing' AND CAST(JSON_UNQUOTE(JSON_EXTRACT(r.candidate,'$.media')) AS BINARY)=CAST(JSON_UNQUOTE(JSON_EXTRACT(r.original_receipt,'$.header.media')) AS BINARY)))"
    };
}
pub(super) use unreadable;

pub(in super::super) fn pending(
    operation: Uuid,
    first: u32,
    end: u64,
) -> Rows<'static, (Uuid, Option<Json<Header>>, bool)> {
    sqlx::query_as(concat!(
        "SELECT r.id,r.candidate,EXISTS(SELECT 1 FROM tasks t WHERE t.id=r.id AND t.state='running') FROM storage_repairs r WHERE operation=? AND sequence>=? AND sequence<? AND ",
        unreadable!(),
        " ORDER BY r.id LIMIT 256"
    ))
    .bind(operation)
    .bind(i64::from(first))
    .bind(end as i64)
}

pub(in super::super) fn incomplete(operation: Uuid, media: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storage_repairs r JOIN storage_fragments f ON f.id=r.id WHERE r.operation=? AND f.media_id=? AND r.state='writing')")
        .bind(operation).bind(media)
}

pub(in super::super) fn reserve(
    operation: Uuid,
    media: Uuid,
    cluster: Uuid,
    bytes: i64,
) -> Statement<'static> {
    sqlx::query("INSERT INTO storage_reservations(operation,media_id,cluster_id,bytes) VALUES(?,?,?,?) ON DUPLICATE KEY UPDATE bytes=bytes+VALUES(bytes),complete=FALSE")
        .bind(operation).bind(media).bind(cluster).bind(bytes)
}

pub(in super::super) fn restart(id: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE storage_repairs SET state='queued' WHERE id=? AND state='healthy'").bind(id)
}

pub(in super::super) fn restart_task(id: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE tasks SET state='queued',execution_token=NULL WHERE id=? AND state IN ('completed','cancelled','failed')").bind(id)
}

pub(in super::super) fn operation(id: Uuid) -> Scalar<'static, Uuid> {
    sqlx::query_scalar("SELECT operation FROM storage_repairs WHERE id=?").bind(id)
}

pub(in super::super) fn garbage(operation: Uuid, after: Uuid) -> Rows<'static, Row> {
    sqlx::query_as("SELECT original_receipt,candidate,state,original_removed,candidate_removed,protected_until,collecting FROM storage_repairs WHERE operation=? AND ((state='installed' AND NOT original_removed AND id>?) OR (state='writing' AND NOT candidate_removed AND candidate_id>?)) ORDER BY CASE WHEN state='installed' THEN id ELSE candidate_id END LIMIT 64")
        .bind(operation).bind(after).bind(after)
}

pub(in super::super) fn removed_original(operation: Uuid, id: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE storage_repairs SET original_removed=TRUE WHERE operation=? AND id=?")
        .bind(operation)
        .bind(id)
}

pub(in super::super) fn removed_candidate(operation: Uuid, id: Uuid) -> Statement<'static> {
    sqlx::query(
        "UPDATE storage_repairs SET candidate_removed=TRUE WHERE operation=? AND candidate_id=?",
    )
    .bind(operation)
    .bind(id)
}

pub(in super::super) fn protect(id: Uuid, until: i64) -> Statement<'static> {
    sqlx::query("UPDATE storage_repairs SET collecting=FALSE,protected_until=CASE WHEN protected_until>? THEN protected_until ELSE ? END WHERE id=? AND state='installed' AND NOT original_removed AND (NOT collecting OR protected_until<=?)")
        .bind(until).bind(until).bind(id).bind(chrono::Utc::now().timestamp_micros())
}

pub(in super::super) fn live_garbage(operation: Uuid, after: Uuid, now: i64) -> Rows<'static, Row> {
    sqlx::query_as("SELECT original_receipt,candidate,state,original_removed,candidate_removed,protected_until,collecting FROM storage_repairs WHERE operation=? AND id>? AND state='installed' AND NOT original_removed AND (collecting OR protected_until<=?) ORDER BY id LIMIT 64")
        .bind(operation).bind(after).bind(now)
}

pub(in super::super) fn collecting(id: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE storage_repairs SET collecting=TRUE,protected_until=? WHERE id=? AND state='installed' AND NOT original_removed")
        .bind(crate::model::storage_repair::delete_deadline()).bind(id)
}

pub(in super::super) fn handoff(operation: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM storage_journal_sources WHERE operation=? AND published_revision<revision)").bind(operation)
}

#[cfg(test)]
pub(in super::super) fn test_expire(operation: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE storage_repairs SET protected_until=0 WHERE operation=?").bind(operation)
}

pub(in super::super) fn writing_target(operation: Uuid, media: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storage_repairs r WHERE r.operation=? AND r.state='writing' AND LOWER(HEX(?))=REPLACE(CAST(JSON_UNQUOTE(JSON_EXTRACT(r.candidate,'$.media')) AS BINARY),'-',''))").bind(operation).bind(media)
}
