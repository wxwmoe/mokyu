use super::{Rows, Scalar, Statement};
use crate::model::storage_cluster::{Accounting, Manifest, Policy};
use sqlx::types::Json;
use uuid::Uuid;

pub(in super::super) fn allocation(
    cluster: Uuid,
) -> Rows<'static, (Json<Policy>, Json<Manifest>, Option<Uuid>)> {
    sqlx::query_as(
        "SELECT policy,manifest,allocation_group FROM storage_clusters WHERE id=? FOR UPDATE",
    )
    .bind(cluster)
}

pub(in super::super) fn cursor(cluster: Uuid, group: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE storage_clusters SET allocation_group=? WHERE id=?")
        .bind(group)
        .bind(cluster)
}

pub(in super::super) fn totals(cluster: Uuid) -> Rows<'static, (Uuid, i64)> {
    sqlx::query_as("SELECT media_id,CAST(SUM(bytes) AS SIGNED) FROM storage_reservations WHERE cluster_id=? GROUP BY media_id")
        .bind(cluster)
}

pub(in super::super) fn settle(media: Uuid, stamp: Accounting) -> Statement<'static> {
    sqlx::query("DELETE FROM storage_reservations WHERE media_id=? AND complete AND accounting_boot IS NOT NULL AND (accounting_boot<>? OR accounting_revision<=?)")
        .bind(media).bind(stamp.boot).bind(stamp.revision as i64)
}

pub(in super::super) fn settle_backup(media: Uuid, stamp: Accounting) -> Statement<'static> {
    sqlx::query(
        "DELETE FROM storage_reservations WHERE media_id=?
         AND (accounting_boot IS NULL OR accounting_boot<>? OR accounting_revision<=?)
         AND ((complete AND accounting_boot IS NOT NULL) OR (NOT complete AND EXISTS (
             SELECT 1 FROM storage_member_moves j JOIN storage_backup_moves m ON m.job_id=j.id
             WHERE j.cluster_id=storage_reservations.cluster_id AND j.target_media=storage_reservations.media_id
             AND j.state IN ('undo_cleanup','cancelled') AND m.removed AND NOT m.copied
             AND m.backup_id IN (SELECT id FROM storage_backups WHERE operation=storage_reservations.operation)
         ) AND NOT EXISTS (
             SELECT 1 FROM storage_backup_files f WHERE f.media_id=storage_reservations.media_id
             AND f.verified_at IS NULL AND f.backup_id IN (SELECT id FROM storage_backups WHERE operation=storage_reservations.operation)
         ) AND NOT EXISTS (
             SELECT 1 FROM storage_member_moves j JOIN storage_backup_moves m ON m.job_id=j.id
             WHERE j.cluster_id=storage_reservations.cluster_id AND j.target_media=storage_reservations.media_id
             AND NOT m.copied AND NOT m.removed
             AND m.backup_id IN (SELECT id FROM storage_backups WHERE operation=storage_reservations.operation)
         )))",
    )
    .bind(media)
    .bind(stamp.boot)
    .bind(stamp.revision as i64)
}

pub(in super::super) fn abandoned(cluster: Uuid, now: i64) -> Statement<'static> {
    sqlx::query("DELETE FROM storage_reservations WHERE cluster_id=? AND operation IN (SELECT p.operation FROM storage_payloads p WHERE p.cluster_id=? AND p.state='retired' AND p.write_until<=? AND NOT EXISTS(SELECT 1 FROM storage_fragments f WHERE f.operation=p.operation AND NOT f.deleted) AND NOT EXISTS(SELECT 1 FROM storage_repairs r WHERE r.operation=p.operation AND r.state='writing' AND NOT r.candidate_removed))")
        .bind(cluster).bind(cluster).bind(now)
}

pub(in super::super) fn reserved(operation: Uuid, media: Uuid) -> Scalar<'static, i64> {
    sqlx::query_scalar("SELECT bytes FROM storage_reservations WHERE operation=? AND media_id=?")
        .bind(operation)
        .bind(media)
}

pub(in super::super) fn lock_published(operation: Uuid) -> Scalar<'static, Uuid> {
    sqlx::query_scalar("SELECT id FROM storage_clusters WHERE id=(SELECT cluster_id FROM storage_payloads WHERE operation=? AND state='published') FOR UPDATE").bind(operation)
}

pub(in super::super) fn slot_received(
    operation: Uuid,
    copy: u16,
    shard: u16,
) -> Scalar<'static, i64> {
    sqlx::query_scalar("SELECT count(*) FROM storage_fragments WHERE operation=? AND copy_index=? AND shard_index=? AND root IS NOT NULL AND NOT deleted").bind(operation).bind(i32::from(copy)).bind(i32::from(shard))
}

pub(in super::super) fn source_pending(operation: Uuid, media: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storage_fragments f WHERE f.operation=? AND f.media_id=? AND NOT f.deleted AND f.root IS NULL UNION ALL SELECT 1 FROM storage_repairs r WHERE r.operation=? AND LOWER(HEX(?))=REPLACE(CAST(JSON_UNQUOTE(JSON_EXTRACT(r.original_receipt,'$.header.media')) AS BINARY),'-','') AND r.state='installed' AND NOT r.original_removed)").bind(operation).bind(media).bind(operation).bind(media)
}

pub(in super::super) fn release(operation: Uuid, media: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM storage_reservations WHERE operation=? AND media_id=?")
        .bind(operation)
        .bind(media)
}

pub(in super::super) fn complete_reservation(operation: Uuid, media: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE storage_reservations SET complete=TRUE WHERE operation=? AND media_id=? AND NOT complete").bind(operation).bind(media)
}

pub(in super::super) fn received(operation: Uuid, media: Uuid) -> Scalar<'static, i64> {
    sqlx::query_scalar("SELECT count(*) FROM storage_fragments WHERE operation=? AND media_id=? AND root IS NOT NULL AND NOT deleted")
        .bind(operation).bind(media)
}

pub(in super::super) fn insert(
    operation: Uuid,
    media: Uuid,
    cluster: Uuid,
    bytes: i64,
) -> Statement<'static> {
    sqlx::query(
        "INSERT INTO storage_reservations(operation,media_id,cluster_id,bytes) VALUES(?,?,?,?)",
    )
    .bind(operation)
    .bind(media)
    .bind(cluster)
    .bind(bytes)
}

pub(in super::super) fn stamp(
    operation: Uuid,
    media: Uuid,
    stamp: Accounting,
    complete: bool,
) -> Statement<'static> {
    sqlx::query("UPDATE storage_reservations SET accounting_revision=CASE WHEN accounting_boot=? AND accounting_revision>? THEN accounting_revision ELSE ? END,accounting_boot=?,complete=? WHERE operation=? AND media_id=?")
        .bind(stamp.boot).bind(stamp.revision as i64).bind(stamp.revision as i64).bind(stamp.boot).bind(complete).bind(operation).bind(media)
}
