use super::{Rows, Scalar, Statement};
use crate::model::{storage_backup::DiscardKey, storage_payload::Receipt};
use sqlx::types::Json;
use uuid::Uuid;

pub(in super::super) fn latest(cluster: Uuid) -> Scalar<'static, Uuid> {
    sqlx::query_scalar("SELECT operation FROM storage_payloads WHERE cluster_id=$1 ORDER BY operation DESC LIMIT 1").bind(cluster)
}
pub(in super::super) fn schedule(
    cluster: Uuid,
    through: Uuid,
    verify: i64,
    now: i64,
) -> Statement<'static> {
    sqlx::query("INSERT INTO storage_backup_scans(cluster_id,after_id,through_id,verify_since,last_served) VALUES($1,$2,$3,$4,$5) ON CONFLICT(cluster_id) DO UPDATE SET after_id=excluded.after_id,through_id=excluded.through_id,verify_since=GREATEST(storage_backup_scans.verify_since,excluded.verify_since)").bind(cluster).bind(Uuid::nil()).bind(through).bind(verify).bind(now)
}
pub(in super::super) fn queued_checks(operation: Uuid, stamp: i64) -> Scalar<'static, Uuid> {
    sqlx::query_scalar(
        "SELECT id FROM storage_backups WHERE operation=$1 AND verify_since<$2 ORDER BY ordinal",
    )
    .bind(operation)
    .bind(stamp)
}
pub(in super::super) fn reset(id: Uuid, stamp: i64) -> Statement<'static> {
    sqlx::query("UPDATE storage_backups SET verify_since=$1,verified_at=NULL WHERE id=$2")
        .bind(stamp)
        .bind(id)
}
pub(in super::super) fn stale(id: Uuid) -> Rows<'static, (i64, i64)> {
    sqlx::query_as("SELECT CAST(f.sequence AS BIGINT),CAST(f.shard AS BIGINT) FROM storage_backup_files f JOIN storage_backups b ON b.id=f.backup_id WHERE f.backup_id=$1 AND f.verified_at<b.verify_since ORDER BY f.verified_at,f.sequence,f.shard LIMIT 1").bind(id)
}
pub(in super::super) fn cutoff(id: Uuid) -> Scalar<'static, i64> {
    sqlx::query_scalar("SELECT verify_since FROM storage_backups WHERE id=$1").bind(id)
}
pub(in super::super) fn due() -> Rows<'static, (Uuid, Uuid, Uuid, i64)> {
    sqlx::query_as(
        "SELECT cluster_id,after_id,through_id,verify_since FROM storage_backup_scans ORDER BY last_served,cluster_id LIMIT 1 FOR UPDATE SKIP LOCKED",
    )
}
#[cfg(test)]
pub(in super::super) fn cursor(cluster: Uuid) -> Rows<'static, (Uuid, Uuid, i64)> {
    sqlx::query_as(
        "SELECT after_id,through_id,verify_since FROM storage_backup_scans WHERE cluster_id=$1 FOR UPDATE",
    )
    .bind(cluster)
}
pub(in super::super) fn scan(cluster: Uuid, after: Uuid, through: Uuid) -> Scalar<'static, Uuid> {
    sqlx::query_scalar("SELECT p.operation FROM storage_payloads p WHERE p.cluster_id=$1 AND (p.state IN ('prepared','published') OR EXISTS(SELECT 1 FROM storage_journal_sources s WHERE s.operation=p.operation) OR EXISTS(SELECT 1 FROM storage_backups b JOIN storage_backup_files f ON f.backup_id=b.id WHERE b.operation=p.operation AND f.verified_at IS NULL)) AND p.operation>$2 AND p.operation<=$3 ORDER BY p.operation LIMIT 16").bind(cluster).bind(after).bind(through)
}
pub(in super::super) fn advance(cluster: Uuid, after: Uuid, now: i64) -> Statement<'static> {
    sqlx::query("UPDATE storage_backup_scans SET after_id=$1,last_served=$2 WHERE cluster_id=$3")
        .bind(after)
        .bind(now)
        .bind(cluster)
}
pub(in super::super) fn end(cluster: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM storage_backup_scans WHERE cluster_id=$1").bind(cluster)
}
pub(in super::super) fn namespaces(cluster: Uuid, after: Uuid) -> Rows<'static, (Uuid, String)> {
    sqlx::query_as("SELECT id,name FROM storages WHERE cluster_id=$1 AND id>$2 ORDER BY id LIMIT 9")
        .bind(cluster)
        .bind(after)
}
pub(in super::super) fn gaps(storage: Uuid, group: &str) -> Rows<'_, (i64, i64)> {
    sqlx::query_as("SELECT COUNT(CASE WHEN p.intent->>'area'='blocks' THEN 1 END),COUNT(CASE WHEN p.intent->>'area'='recovery' THEN 1 END) FROM storage_payloads p LEFT JOIN storage_backup_scans v ON v.cluster_id=p.cluster_id WHERE p.namespace_id=$1 AND (p.state='published' OR EXISTS(SELECT 1 FROM storage_journal_sources s WHERE s.operation=p.operation)) AND NOT EXISTS(SELECT 1 FROM storage_backups b WHERE b.operation=p.operation AND b.storage_group=$2 AND b.verified_at IS NOT NULL AND b.verify_since>=COALESCE(v.verify_since,0))").bind(storage).bind(group)
}
pub(in super::super) fn slots(operation: Uuid) -> Scalar<'static, i64> {
    sqlx::query_scalar("SELECT COUNT(*) FROM storage_backups WHERE operation=$1").bind(operation)
}

pub(in super::super) fn copies(cluster: Uuid) -> Scalar<'static, i64> {
    sqlx::query_scalar(
        "SELECT (policy->>'backup_copies')::bigint FROM storage_clusters WHERE id=$1",
    )
    .bind(cluster)
}

pub(in super::super) fn add(
    id: Uuid,
    operation: Uuid,
    ordinal: i32,
    now: i64,
) -> Statement<'static> {
    sqlx::query("INSERT INTO storage_backups(id,operation,ordinal,created_at) VALUES($1,$2,$3,$4)")
        .bind(id)
        .bind(operation)
        .bind(ordinal)
        .bind(now)
}

pub(in super::super) fn subject(id: Uuid) -> Rows<'static, (Uuid, Uuid)> {
    sqlx::query_as("SELECT b.operation,p.cluster_id FROM storage_backups b JOIN storage_payloads p ON p.operation=b.operation WHERE b.id=$1").bind(id)
}

pub(in super::super) fn row(id: Uuid) -> Rows<'static, (Uuid, Option<String>, Option<i64>)> {
    sqlx::query_as(
        "SELECT operation,storage_group,verified_at FROM storage_backups WHERE id=$1 FOR UPDATE",
    )
    .bind(id)
}

pub(in super::super) fn stats() -> Rows<
    'static,
    (
        Uuid,
        Option<String>,
        i64,
        i64,
        i64,
        Option<i64>,
        Option<i64>,
    ),
> {
    sqlx::query_as(
        "SELECT p.cluster_id,b.storage_group,COUNT(*)-COUNT(b.verified_at),COUNT(b.verified_at),CAST(COALESCE(SUM(CASE WHEN b.verified_at IS NULL THEN (p.intent->>'total')::bigint ELSE 0 END),0) AS BIGINT),MIN(CASE WHEN b.verified_at IS NULL THEN b.created_at END),MAX(CAST(b.verified_at AS bigint)) FROM storage_backups b JOIN storage_payloads p ON p.operation=b.operation JOIN storage_clusters c ON c.id=p.cluster_id WHERE b.verified_at IS NOT NULL OR b.ordinal<(c.policy->>'backup_copies')::bigint GROUP BY p.cluster_id,b.storage_group ORDER BY p.cluster_id,b.storage_group",
    )
}

pub(in super::super) fn groups(operation: Uuid) -> Scalar<'static, String> {
    sqlx::query_scalar("SELECT storage_group FROM storage_backups WHERE operation=$1 AND storage_group IS NOT NULL").bind(operation)
}

pub(in super::super) fn assign(id: Uuid, group: &str) -> Statement<'_> {
    sqlx::query("UPDATE storage_backups SET storage_group=$1 WHERE id=$2 AND storage_group IS NULL")
        .bind(group)
        .bind(id)
}

pub(in super::super) fn file(
    id: Uuid,
    sequence: u32,
    shard: u16,
) -> Rows<'static, (Uuid, Json<Receipt>, Option<i64>)> {
    sqlx::query_as("SELECT media_id,receipt,verified_at FROM storage_backup_files WHERE backup_id=$1 AND sequence=$2 AND shard=$3 FOR UPDATE").bind(id).bind(i64::from(sequence)).bind(i32::from(shard))
}

pub(in super::super) fn insert(id: Uuid, media: Uuid, receipt: &Receipt) -> Statement<'_> {
    sqlx::query("INSERT INTO storage_backup_files(backup_id,sequence,shard,media_id,receipt) VALUES($1,$2,$3,$4,$5)").bind(id).bind(i64::from(receipt.header.sequence)).bind(i32::from(receipt.header.shard)).bind(media).bind(Json(receipt))
}

pub(in super::super) fn count(id: Uuid) -> Scalar<'static, i64> {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM storage_backup_files WHERE backup_id=$1 AND verified_at IS NOT NULL",
    )
    .bind(id)
}

pub(in super::super) fn checked(
    id: Uuid,
    sequence: u32,
    shard: u16,
    now: i64,
) -> Statement<'static> {
    sqlx::query("UPDATE storage_backup_files SET verified_at=$1 WHERE backup_id=$2 AND sequence=$3 AND shard=$4").bind(now).bind(id).bind(i64::from(sequence)).bind(i32::from(shard))
}

pub(in super::super) fn finish(id: Uuid, now: i64) -> Statement<'static> {
    sqlx::query("UPDATE storage_backups SET verified_at=$1 WHERE id=$2 AND verified_at IS NULL")
        .bind(now)
        .bind(id)
}

pub(in super::super) fn publication(namespace: Uuid, operation: Uuid) -> Scalar<'static, i64> {
    sqlx::query_scalar("SELECT p.revision FROM storage_journal_publications p WHERE p.namespace_id=$1 AND (p.proof #>> '{publication,parts,0,intent,operation}')::uuid=$2 AND p.settled ORDER BY p.revision DESC LIMIT 1").bind(namespace).bind(operation)
}

pub(in super::super) fn outstanding(media: Uuid, operation: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storage_backup_files f JOIN storage_backups b ON b.id=f.backup_id WHERE f.media_id=$1 AND b.operation=$2 AND f.verified_at IS NULL UNION ALL SELECT 1 FROM storage_backup_moves m JOIN storage_member_moves j ON j.id=m.job_id JOIN storage_backups b ON b.id=m.backup_id WHERE j.target_media=$3 AND b.operation=$4 AND NOT m.copied AND NOT m.removed)").bind(media).bind(operation).bind(media).bind(operation)
}

pub(in super::super) fn image(
    id: Uuid,
    hash: Vec<u8>,
) -> Rows<'static, (String, bool, Json<crate::model::storage_payload::Intent>)> {
    sqlx::query_as("SELECT path,published,intent FROM storage_recovery_objects WHERE catalog=$1 AND path_hash=$2").bind(id).bind(hash)
}
pub(in super::super) fn put_image<'a>(
    id: Uuid,
    hash: Vec<u8>,
    path: &'a str,
    intent: &'a crate::model::storage_payload::Intent,
    published: bool,
) -> Statement<'a> {
    sqlx::query("INSERT INTO storage_recovery_objects(catalog,path_hash,path,revision,published,intent) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(catalog,path_hash) DO UPDATE SET revision=excluded.revision,published=excluded.published,intent=excluded.intent").bind(id).bind(hash).bind(path).bind(intent.revision as i64).bind(published).bind(Json(intent))
}
pub(in super::super) fn shard(id: Uuid, r: &Receipt) -> Scalar<'static, Json<Receipt>> {
    let h = &r.header;
    sqlx::query_scalar("SELECT receipt FROM storage_recovery_shards WHERE catalog=$1 AND operation=$2 AND sequence=$3 AND shard_index=$4 AND copy_index=$5 FOR UPDATE").bind(id).bind(h.operation).bind(i64::from(h.sequence)).bind(i32::from(h.shard)).bind(i32::from(h.copy))
}
pub(in super::super) fn put_shard(id: Uuid, r: &Receipt) -> Statement<'_> {
    let h = &r.header;
    sqlx::query("INSERT INTO storage_recovery_shards(catalog,operation,sequence,shard_index,copy_index,receipt) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(catalog,operation,sequence,shard_index,copy_index) DO UPDATE SET receipt=excluded.receipt").bind(id).bind(h.operation).bind(i64::from(h.sequence)).bind(i32::from(h.shard)).bind(i32::from(h.copy)).bind(Json(r))
}
pub(in super::super) fn shards(id: Uuid, op: Uuid, seq: u32) -> Scalar<'static, Json<Receipt>> {
    sqlx::query_scalar("SELECT receipt FROM storage_recovery_shards WHERE catalog=$1 AND operation=$2 AND sequence=$3 ORDER BY shard_index,copy_index LIMIT 257").bind(id).bind(op).bind(i64::from(seq))
}
pub(in super::super) fn recheck_history(cluster: Uuid, media: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE storage_journal_receipts SET revision=0 WHERE media_id=$1 AND revision>0 AND namespace_id IN (SELECT id FROM storages WHERE cluster_id=$2)")
        .bind(media)
        .bind(cluster)
}
pub(in super::super) fn reset_evidence(namespace: Uuid, media: Uuid) -> Statement<'static> {
    sqlx::query(
        "UPDATE storage_journal_receipts SET revision=0 WHERE namespace_id=$1 AND media_id=$2",
    )
    .bind(namespace)
    .bind(media)
}
pub(in super::super) fn unfinished(operation: Uuid, copies: i64) -> Scalar<'static, Uuid> {
    sqlx::query_scalar("SELECT id FROM storage_backups WHERE operation=$1 AND ordinal<$2 AND verified_at IS NULL ORDER BY ordinal").bind(operation).bind(copies)
}
pub(in super::super) fn required(id: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storage_backups b JOIN storage_payloads p ON p.operation=b.operation JOIN storage_clusters c ON c.id=p.cluster_id WHERE b.id=$1 AND b.ordinal<(c.policy->>'backup_copies')::bigint)").bind(id)
}
pub(in super::super) fn pending(operation: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storage_backups b JOIN storage_payloads p ON p.operation=b.operation JOIN storage_clusters c ON c.id=p.cluster_id WHERE b.operation=$1 AND b.verified_at IS NULL AND b.ordinal<(c.policy->>'backup_copies')::bigint)").bind(operation)
}

pub(in super::super) fn surplus(
    operation: Uuid,
    copies: i64,
) -> Rows<'static, (Uuid, Uuid, Json<Receipt>)> {
    sqlx::query_as("SELECT b.id,f.media_id,f.receipt FROM storage_backups b JOIN storage_backup_files f ON f.backup_id=b.id WHERE b.operation=$1 AND b.ordinal>=$2 AND f.verified_at IS NULL ORDER BY b.ordinal,f.sequence,f.shard").bind(operation).bind(copies)
}

pub(in super::super) fn forget(id: Uuid, r: &Receipt) -> Statement<'static> {
    sqlx::query("DELETE FROM storage_backup_files WHERE backup_id=$1 AND sequence=$2 AND shard=$3 AND verified_at IS NULL").bind(id).bind(i64::from(r.header.sequence)).bind(i32::from(r.header.shard))
}

pub(in super::super) fn unassign(id: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE storage_backups SET storage_group=NULL WHERE id=$1 AND NOT EXISTS(SELECT 1 FROM storage_backup_files WHERE backup_id=$2)").bind(id).bind(id)
}

pub(in super::super) fn staged_moves(
    id: Uuid,
    media: Uuid,
    r: &Receipt,
) -> Rows<'static, (Uuid, Uuid)> {
    sqlx::query_as("SELECT j.id,j.target_media FROM storage_backup_moves m JOIN storage_member_moves j ON j.id=m.job_id WHERE m.backup_id=$1 AND m.sequence=$2 AND m.shard=$3 AND NOT m.copied AND NOT m.removed AND j.source_media=$4").bind(id).bind(i64::from(r.header.sequence)).bind(i32::from(r.header.shard)).bind(media)
}

pub(in super::super) fn drop_reservation(op: Uuid, media: Uuid, bytes: i64) -> Statement<'static> {
    sqlx::query("DELETE FROM storage_reservations WHERE operation=$1 AND media_id=$2 AND bytes<=$3")
        .bind(op)
        .bind(media)
        .bind(bytes)
}

pub(in super::super) fn shrink_reservation(
    op: Uuid,
    media: Uuid,
    bytes: i64,
    complete: bool,
) -> Statement<'static> {
    sqlx::query("UPDATE storage_reservations SET bytes=bytes-$1,complete=$2 WHERE operation=$3 AND media_id=$4 AND bytes>$5").bind(bytes).bind(complete).bind(op).bind(media).bind(bytes)
}

pub(in super::super) fn discard(media: Uuid, r: &Receipt, after: i64) -> Statement<'_> {
    sqlx::query("INSERT INTO storage_backup_discards(media_id,fragment_id,receipt,ready_at) VALUES($1,$2,$3,$4) ON CONFLICT(media_id,fragment_id) DO NOTHING").bind(media).bind(r.header.fragment).bind(Json(r)).bind(after)
}

pub(in super::super) fn reuse(media: Uuid, fragment: Uuid, now: i64) -> Statement<'static> {
    sqlx::query("DELETE FROM storage_backup_discards WHERE media_id=$1 AND fragment_id=$2 AND (token IS NULL OR (removed AND ready_at<=$3))").bind(media).bind(fragment).bind(now)
}

pub(in super::super) fn discard_exists(media: Uuid, fragment: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM storage_backup_discards WHERE media_id=$1 AND fragment_id=$2)",
    )
    .bind(media)
    .bind(fragment)
}

fn purge_discards(now: i64) -> Statement<'static> {
    sqlx::query("DELETE FROM storage_backup_discards WHERE (media_id,fragment_id) IN (SELECT media_id,fragment_id FROM storage_backup_discards WHERE removed AND ready_at<=$1 ORDER BY ready_at,media_id,fragment_id LIMIT 16 FOR UPDATE SKIP LOCKED)").bind(now)
}

macro_rules! live_discard_media {
    () => {
        "SELECT d.media_id,d.cluster_id FROM storage_devices d JOIN nodes n ON n.id=d.node_id
         JOIN node_sessions s ON s.node_id=n.id AND s.credential_generation=n.credential_generation
         WHERE d.cluster_id IS NOT NULL AND n.enabled AND n.role='storage' AND s.expires_at>clock_timestamp()"
    };
}

macro_rules! pending_on_medium {
    () => {
        "x.media_id=m.media_id AND (x.receipt #>> '{header,cluster}')::uuid=m.cluster_id AND NOT x.removed"
    };
}

macro_rules! due_discard {
    ($fields:literal, $key:literal) => {
        concat!(
            "SELECT ", $fields, " FROM storage_backup_discards x WHERE NOT x.removed AND x.ready_at<=$1
             ", $key, " AND x.media_id<>ALL($2::uuid[]) AND x.witness_media<>ALL($2::uuid[])
             AND EXISTS (SELECT 1 FROM (", live_discard_media!(), ") m
                 WHERE m.media_id=x.media_id AND m.cluster_id=(x.receipt #>> '{header,cluster}')::uuid)
             ORDER BY x.ready_at,x.media_id,x.fragment_id LIMIT 1 FOR UPDATE OF x SKIP LOCKED"
        )
    };
}

pub(in super::super) async fn find_discard(
    backend: &super::super::Backend,
    busy: &[Uuid],
    now: i64,
) -> anyhow::Result<Option<(Uuid, Uuid)>> {
    let mut tx = super::storage_payload::begin(backend).await?;
    purge_discards(now).execute(&mut *tx).await?;
    let key = sqlx::query_as(due_discard!("x.media_id,x.fragment_id", ""))
        .bind(now)
        .bind(busy)
        .fetch_optional(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(key)
}

pub(in super::super) async fn discard_candidate(
    tx: &mut super::storage_payload::Tx<'_>,
    key: DiscardKey,
    busy: &[Uuid],
    now: i64,
) -> anyhow::Result<Option<(Uuid, Uuid, Json<Receipt>)>> {
    let exact = sqlx::query_as(due_discard!(
        "x.media_id,x.fragment_id,x.receipt",
        "AND x.media_id=$3 AND x.fragment_id=$4"
    ))
    .bind(now)
    .bind(busy)
    .bind(key.media)
    .bind(key.fragment)
    .fetch_optional(&mut **tx)
    .await?;
    if exact.is_some() {
        return Ok(exact);
    }
    // Seek past each busy witness in one index step, then compare the oldest
    // due fragment in each remaining group.
    let next = sqlx::query_as(concat!(
        "WITH RECURSIVE lanes(media_id,cluster_id,witness_media) AS (
             SELECT m.media_id,m.cluster_id,p.witness_media FROM (",
        live_discard_media!(),
        ") m
             CROSS JOIN LATERAL (
                 SELECT x.witness_media FROM storage_backup_discards x WHERE ",
        pending_on_medium!(),
        "
                 ORDER BY x.witness_media LIMIT 1
             ) p WHERE m.media_id<>ALL($2::uuid[])
             UNION ALL
             SELECT m.media_id,m.cluster_id,p.witness_media FROM lanes m
             CROSS JOIN LATERAL (
                 SELECT x.witness_media FROM storage_backup_discards x WHERE ",
        pending_on_medium!(),
        " AND x.witness_media>m.witness_media
                 ORDER BY x.witness_media LIMIT 1
             ) p
         ), heads AS MATERIALIZED (
             SELECT m.media_id,m.cluster_id,m.witness_media FROM lanes m
             CROSS JOIN LATERAL (
                 SELECT x.ready_at,x.fragment_id FROM storage_backup_discards x WHERE ",
        pending_on_medium!(),
        "
                 AND x.witness_media=m.witness_media AND x.ready_at<=$1
                 ORDER BY x.ready_at,x.fragment_id LIMIT 1
             ) p WHERE m.witness_media<>ALL($2::uuid[])
             ORDER BY p.ready_at,m.media_id,p.fragment_id
         )
         SELECT picked.media_id,picked.fragment_id,picked.receipt FROM heads m
         CROSS JOIN LATERAL (
             SELECT x.media_id,x.fragment_id,x.receipt FROM storage_backup_discards x WHERE ",
        pending_on_medium!(),
        "
             AND x.witness_media=m.witness_media AND x.ready_at<=$1
             ORDER BY x.ready_at,x.fragment_id LIMIT 1 FOR UPDATE OF x SKIP LOCKED
         ) picked LIMIT 1"
    ))
    .bind(now)
    .bind(busy)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(next)
}

pub(in super::super) fn claim_discard(
    media: Uuid,
    fragment: Uuid,
    token: Uuid,
    next: i64,
) -> Statement<'static> {
    sqlx::query("UPDATE storage_backup_discards SET token=$1,ready_at=$2 WHERE media_id=$3 AND fragment_id=$4 AND NOT removed").bind(token).bind(next).bind(media).bind(fragment)
}

pub(in super::super) fn discard_state(
    media: Uuid,
    fragment: Uuid,
) -> Rows<'static, (Option<Uuid>, bool, i64)> {
    sqlx::query_as("SELECT token,removed,ready_at FROM storage_backup_discards WHERE media_id=$1 AND fragment_id=$2 FOR UPDATE")
        .bind(media).bind(fragment)
}

pub(in super::super) fn hold_discard(
    media: Uuid,
    fragment: Uuid,
    until: i64,
) -> Statement<'static> {
    sqlx::query("UPDATE storage_backup_discards SET token=NULL,ready_at=CASE WHEN ready_at<$1 THEN $2 ELSE ready_at END WHERE media_id=$3 AND fragment_id=$4 AND NOT removed")
        .bind(until).bind(until).bind(media).bind(fragment)
}

pub(in super::super) fn defer_discard(
    item: &crate::model::storage_backup::Discard,
    retry_at: Option<i64>,
) -> Statement<'static> {
    sqlx::query("UPDATE storage_backup_discards SET token=NULL,ready_at=COALESCE($1,ready_at) WHERE media_id=$2 AND fragment_id=$3 AND token=$4 AND NOT removed")
        .bind(retry_at).bind(item.media).bind(item.receipt.header.fragment).bind(item.token)
}

pub(in super::super) fn discard_witness(
    item: &crate::model::storage_backup::Discard,
) -> Rows<'static, (Uuid, Uuid, Json<Receipt>, Option<i64>)> {
    sqlx::query_as(
        "SELECT w.backup_id,w.media_id,w.receipt,w.verified_at FROM storage_backup_discards d
         CROSS JOIN LATERAL storage_discard_witness(d.media_id,d.receipt) w
         WHERE d.media_id=$1 AND d.fragment_id=$2 AND d.token=$3 AND NOT d.removed",
    )
    .bind(item.media)
    .bind(item.receipt.header.fragment)
    .bind(item.token)
}

pub(in super::super) fn withdrawn_candidate(
    item: &crate::model::storage_backup::Discard,
) -> Scalar<'static, Json<Receipt>> {
    sqlx::query_scalar("SELECT d.receipt FROM storage_backup_discards d
        WHERE d.media_id=$1 AND d.fragment_id=$2 AND d.token=$3 AND NOT d.removed
        AND NOT EXISTS (SELECT 1 FROM storage_fragments f WHERE f.id=d.fragment_id AND NOT f.deleted)
        AND NOT EXISTS (SELECT 1 FROM storage_repairs r WHERE r.operation=$4 AND r.candidate_id=d.fragment_id
            AND r.state IN ('writing','installed'))
        AND NOT EXISTS (SELECT 1 FROM storage_repairs r WHERE r.id=d.fragment_id AND NOT r.original_removed
            AND r.state IN ('queued','writing','installed'))")
        .bind(item.media).bind(item.receipt.header.fragment).bind(item.token)
        .bind(item.receipt.header.operation)
}

pub(in super::super) fn relocated_discard(
    item: &crate::model::storage_backup::Discard,
) -> Scalar<'static, bool> {
    let h = &item.receipt.header;
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storage_backup_discards d WHERE d.media_id=$1 AND d.fragment_id=$2 AND d.token=$3 AND NOT d.removed
         AND EXISTS (SELECT 1 FROM storage_member_moves j JOIN storage_backup_moves m ON m.job_id=j.id
             WHERE j.cluster_id=$4 AND m.removed AND m.sequence=$5 AND m.shard=$6 AND m.receipt=d.receipt
             AND m.backup_id IN (SELECT id FROM storage_backups WHERE operation=$7)
             AND ((j.source_media=d.media_id AND m.copied) OR (j.target_media=d.media_id AND NOT m.copied AND EXISTS (
                 SELECT 1 FROM storage_backup_files f WHERE f.backup_id=m.backup_id AND f.sequence=m.sequence AND f.shard=m.shard
                 AND f.media_id=j.source_media AND f.verified_at IS NOT NULL AND f.receipt=m.receipt)))))")
        .bind(item.media).bind(h.fragment).bind(item.token).bind(h.cluster)
        .bind(i64::from(h.sequence)).bind(i32::from(h.shard)).bind(h.operation)
}

pub(in super::super) fn finish_discard(
    media: Uuid,
    fragment: Uuid,
    token: Uuid,
) -> Statement<'static> {
    sqlx::query("UPDATE storage_backup_discards SET removed=TRUE WHERE media_id=$1 AND fragment_id=$2 AND token=$3").bind(media).bind(fragment).bind(token)
}
