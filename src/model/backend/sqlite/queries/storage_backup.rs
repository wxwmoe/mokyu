use super::{Rows, Scalar, Statement};
use crate::model::{storage_backup::DiscardKey, storage_payload::Receipt};
use sqlx::types::Json;
use uuid::Uuid;

pub(in super::super) fn latest(cluster: Uuid) -> Scalar<'static, Uuid> {
    sqlx::query_scalar(
        "SELECT operation FROM storage_payloads WHERE cluster_id=? ORDER BY operation DESC LIMIT 1",
    )
    .bind(cluster)
}
pub(in super::super) fn schedule(
    cluster: Uuid,
    through: Uuid,
    verify: i64,
    now: i64,
) -> Statement<'static> {
    sqlx::query("INSERT INTO storage_backup_scans(cluster_id,after_id,through_id,verify_since,last_served) VALUES(?,?,?,?,?) ON CONFLICT(cluster_id) DO UPDATE SET after_id=excluded.after_id,through_id=excluded.through_id,verify_since=MAX(storage_backup_scans.verify_since,excluded.verify_since)").bind(cluster).bind(Uuid::nil()).bind(through).bind(verify).bind(now)
}
pub(in super::super) fn queued_checks(operation: Uuid, stamp: i64) -> Scalar<'static, Uuid> {
    sqlx::query_scalar(
        "SELECT id FROM storage_backups WHERE operation=? AND verify_since<? ORDER BY ordinal",
    )
    .bind(operation)
    .bind(stamp)
}
pub(in super::super) fn reset(id: Uuid, stamp: i64) -> Statement<'static> {
    sqlx::query("UPDATE storage_backups SET verify_since=?,verified_at=NULL WHERE id=?")
        .bind(stamp)
        .bind(id)
}
pub(in super::super) fn stale(id: Uuid) -> Rows<'static, (i64, i64)> {
    sqlx::query_as("SELECT f.sequence,f.shard FROM storage_backup_files f JOIN storage_backups b ON b.id=f.backup_id WHERE f.backup_id=? AND f.verified_at<b.verify_since ORDER BY f.verified_at,f.sequence,f.shard LIMIT 1").bind(id)
}
pub(in super::super) fn cutoff(id: Uuid) -> Scalar<'static, i64> {
    sqlx::query_scalar("SELECT verify_since FROM storage_backups WHERE id=?").bind(id)
}
pub(in super::super) fn due() -> Rows<'static, (Uuid, Uuid, Uuid, i64)> {
    sqlx::query_as(
        "SELECT cluster_id,after_id,through_id,verify_since FROM storage_backup_scans ORDER BY last_served,cluster_id LIMIT 1",
    )
}
#[cfg(test)]
pub(in super::super) fn cursor(cluster: Uuid) -> Rows<'static, (Uuid, Uuid, i64)> {
    sqlx::query_as(
        "SELECT after_id,through_id,verify_since FROM storage_backup_scans WHERE cluster_id=?",
    )
    .bind(cluster)
}
pub(in super::super) fn scan(cluster: Uuid, after: Uuid, through: Uuid) -> Scalar<'static, Uuid> {
    sqlx::query_scalar("SELECT p.operation FROM storage_payloads p WHERE p.cluster_id=? AND (p.state IN ('prepared','published') OR EXISTS(SELECT 1 FROM storage_journal_sources s WHERE s.operation=p.operation) OR EXISTS(SELECT 1 FROM storage_backups b JOIN storage_backup_files f ON f.backup_id=b.id WHERE b.operation=p.operation AND f.verified_at IS NULL)) AND p.operation>? AND p.operation<=? ORDER BY p.operation LIMIT 16").bind(cluster).bind(after).bind(through)
}
pub(in super::super) fn advance(cluster: Uuid, after: Uuid, now: i64) -> Statement<'static> {
    sqlx::query("UPDATE storage_backup_scans SET after_id=?,last_served=? WHERE cluster_id=?")
        .bind(after)
        .bind(now)
        .bind(cluster)
}
pub(in super::super) fn end(cluster: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM storage_backup_scans WHERE cluster_id=?").bind(cluster)
}
pub(in super::super) fn namespaces(cluster: Uuid, after: Uuid) -> Rows<'static, (Uuid, String)> {
    sqlx::query_as("SELECT id,name FROM storages WHERE cluster_id=? AND id>? ORDER BY id LIMIT 9")
        .bind(cluster)
        .bind(after)
}
pub(in super::super) fn gaps(storage: Uuid, group: &str) -> Rows<'_, (i64, i64)> {
    sqlx::query_as("SELECT COUNT(CASE WHEN json_extract(p.intent,'$.area')='blocks' THEN 1 END),COUNT(CASE WHEN json_extract(p.intent,'$.area')='recovery' THEN 1 END) FROM storage_payloads p LEFT JOIN storage_backup_scans v ON v.cluster_id=p.cluster_id WHERE p.namespace_id=? AND (p.state='published' OR EXISTS(SELECT 1 FROM storage_journal_sources s WHERE s.operation=p.operation)) AND NOT EXISTS(SELECT 1 FROM storage_backups b WHERE b.operation=p.operation AND b.storage_group=? AND b.verified_at IS NOT NULL AND b.verify_since>=COALESCE(v.verify_since,0))").bind(storage).bind(group)
}
pub(in super::super) fn slots(operation: Uuid) -> Scalar<'static, i64> {
    sqlx::query_scalar("SELECT COUNT(*) FROM storage_backups WHERE operation=?").bind(operation)
}

pub(in super::super) fn copies(cluster: Uuid) -> Scalar<'static, i64> {
    sqlx::query_scalar("SELECT CAST(json_extract(policy,'$.backup_copies') AS INTEGER) FROM storage_clusters WHERE id=?").bind(cluster)
}

pub(in super::super) fn add(
    id: Uuid,
    operation: Uuid,
    ordinal: i32,
    now: i64,
) -> Statement<'static> {
    sqlx::query("INSERT INTO storage_backups(id,operation,ordinal,created_at) VALUES(?,?,?,?)")
        .bind(id)
        .bind(operation)
        .bind(ordinal)
        .bind(now)
}

pub(in super::super) fn subject(id: Uuid) -> Rows<'static, (Uuid, Uuid)> {
    sqlx::query_as("SELECT b.operation,p.cluster_id FROM storage_backups b JOIN storage_payloads p ON p.operation=b.operation WHERE b.id=?").bind(id)
}

pub(in super::super) fn row(id: Uuid) -> Rows<'static, (Uuid, Option<String>, Option<i64>)> {
    sqlx::query_as("SELECT operation,storage_group,verified_at FROM storage_backups WHERE id=?")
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
        "SELECT p.cluster_id,b.storage_group,COUNT(*)-COUNT(b.verified_at),COUNT(b.verified_at),COALESCE(SUM(CASE WHEN b.verified_at IS NULL THEN CAST(json_extract(p.intent,'$.total') AS INTEGER) ELSE 0 END),0),MIN(CASE WHEN b.verified_at IS NULL THEN b.created_at END),MAX(b.verified_at) FROM storage_backups b JOIN storage_payloads p ON p.operation=b.operation JOIN storage_clusters c ON c.id=p.cluster_id WHERE b.verified_at IS NOT NULL OR b.ordinal<CAST(json_extract(c.policy,'$.backup_copies') AS INTEGER) GROUP BY p.cluster_id,b.storage_group ORDER BY p.cluster_id,b.storage_group",
    )
}

pub(in super::super) fn groups(operation: Uuid) -> Scalar<'static, String> {
    sqlx::query_scalar(
        "SELECT storage_group FROM storage_backups WHERE operation=? AND storage_group IS NOT NULL",
    )
    .bind(operation)
}

pub(in super::super) fn assign(id: Uuid, group: &str) -> Statement<'_> {
    sqlx::query("UPDATE storage_backups SET storage_group=? WHERE id=? AND storage_group IS NULL")
        .bind(group)
        .bind(id)
}

pub(in super::super) fn file(
    id: Uuid,
    sequence: u32,
    shard: u16,
) -> Rows<'static, (Uuid, Json<Receipt>, Option<i64>)> {
    sqlx::query_as("SELECT media_id,receipt,verified_at FROM storage_backup_files WHERE backup_id=? AND sequence=? AND shard=?").bind(id).bind(i64::from(sequence)).bind(i32::from(shard))
}

pub(in super::super) fn insert(id: Uuid, media: Uuid, receipt: &Receipt) -> Statement<'_> {
    sqlx::query("INSERT INTO storage_backup_files(backup_id,sequence,shard,media_id,receipt) VALUES(?,?,?,?,?)").bind(id).bind(i64::from(receipt.header.sequence)).bind(i32::from(receipt.header.shard)).bind(media).bind(Json(receipt))
}

pub(in super::super) fn count(id: Uuid) -> Scalar<'static, i64> {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM storage_backup_files WHERE backup_id=? AND verified_at IS NOT NULL",
    )
    .bind(id)
}

pub(in super::super) fn checked(
    id: Uuid,
    sequence: u32,
    shard: u16,
    now: i64,
) -> Statement<'static> {
    sqlx::query("UPDATE storage_backup_files SET verified_at=? WHERE backup_id=? AND sequence=? AND shard=?").bind(now).bind(id).bind(i64::from(sequence)).bind(i32::from(shard))
}

pub(in super::super) fn finish(id: Uuid, now: i64) -> Statement<'static> {
    sqlx::query("UPDATE storage_backups SET verified_at=? WHERE id=? AND verified_at IS NULL")
        .bind(now)
        .bind(id)
}

pub(in super::super) fn publication(namespace: Uuid, operation: Uuid) -> Scalar<'static, i64> {
    sqlx::query_scalar("SELECT p.revision FROM storage_journal_publications p WHERE p.namespace_id=? AND lower(hex(?))=replace(json_extract(p.proof,'$.publication.parts[0].intent.operation'),'-','') AND p.settled ORDER BY p.revision DESC LIMIT 1").bind(namespace).bind(operation)
}

pub(in super::super) fn outstanding(media: Uuid, operation: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storage_backup_files f JOIN storage_backups b ON b.id=f.backup_id WHERE f.media_id=? AND b.operation=? AND f.verified_at IS NULL UNION ALL SELECT 1 FROM storage_backup_moves m JOIN storage_member_moves j ON j.id=m.job_id JOIN storage_backups b ON b.id=m.backup_id WHERE j.target_media=? AND b.operation=? AND NOT m.copied AND NOT m.removed)").bind(media).bind(operation).bind(media).bind(operation)
}

pub(in super::super) fn image(
    id: Uuid,
    hash: Vec<u8>,
) -> Rows<'static, (String, bool, Json<crate::model::storage_payload::Intent>)> {
    sqlx::query_as("SELECT path,published,intent FROM storage_recovery_objects WHERE catalog=? AND path_hash=?").bind(id).bind(hash)
}
pub(in super::super) fn put_image<'a>(
    id: Uuid,
    hash: Vec<u8>,
    path: &'a str,
    intent: &'a crate::model::storage_payload::Intent,
    published: bool,
) -> Statement<'a> {
    sqlx::query("INSERT INTO storage_recovery_objects(catalog,path_hash,path,revision,published,intent) VALUES(?,?,?,?,?,?) ON CONFLICT(catalog,path_hash) DO UPDATE SET revision=excluded.revision,published=excluded.published,intent=excluded.intent").bind(id).bind(hash).bind(path).bind(intent.revision as i64).bind(published).bind(Json(intent))
}
pub(in super::super) fn shard(id: Uuid, r: &Receipt) -> Scalar<'static, Json<Receipt>> {
    let h = &r.header;
    sqlx::query_scalar("SELECT receipt FROM storage_recovery_shards WHERE catalog=? AND operation=? AND sequence=? AND shard_index=? AND copy_index=?").bind(id).bind(h.operation).bind(i64::from(h.sequence)).bind(i32::from(h.shard)).bind(i32::from(h.copy))
}
pub(in super::super) fn put_shard(id: Uuid, r: &Receipt) -> Statement<'_> {
    let h = &r.header;
    sqlx::query("INSERT INTO storage_recovery_shards(catalog,operation,sequence,shard_index,copy_index,receipt) VALUES(?,?,?,?,?,?) ON CONFLICT(catalog,operation,sequence,shard_index,copy_index) DO UPDATE SET receipt=excluded.receipt").bind(id).bind(h.operation).bind(i64::from(h.sequence)).bind(i32::from(h.shard)).bind(i32::from(h.copy)).bind(Json(r))
}
pub(in super::super) fn shards(id: Uuid, op: Uuid, seq: u32) -> Scalar<'static, Json<Receipt>> {
    sqlx::query_scalar("SELECT receipt FROM storage_recovery_shards WHERE catalog=? AND operation=? AND sequence=? ORDER BY shard_index,copy_index LIMIT 257").bind(id).bind(op).bind(i64::from(seq))
}
pub(in super::super) fn recheck_history(cluster: Uuid, media: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE storage_journal_receipts SET revision=0 WHERE media_id=? AND revision>0 AND namespace_id IN (SELECT id FROM storages WHERE cluster_id=?)")
        .bind(media)
        .bind(cluster)
}
pub(in super::super) fn reset_evidence(namespace: Uuid, media: Uuid) -> Statement<'static> {
    sqlx::query(
        "UPDATE storage_journal_receipts SET revision=0 WHERE namespace_id=? AND media_id=?",
    )
    .bind(namespace)
    .bind(media)
}
pub(in super::super) fn unfinished(operation: Uuid, copies: i64) -> Scalar<'static, Uuid> {
    sqlx::query_scalar("SELECT id FROM storage_backups WHERE operation=? AND ordinal<? AND verified_at IS NULL ORDER BY ordinal").bind(operation).bind(copies)
}
pub(in super::super) fn required(id: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storage_backups b JOIN storage_payloads p ON p.operation=b.operation JOIN storage_clusters c ON c.id=p.cluster_id WHERE b.id=? AND b.ordinal<CAST(json_extract(c.policy,'$.backup_copies') AS INTEGER))").bind(id)
}
pub(in super::super) fn pending(operation: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storage_backups b JOIN storage_payloads p ON p.operation=b.operation JOIN storage_clusters c ON c.id=p.cluster_id WHERE b.operation=? AND b.verified_at IS NULL AND b.ordinal<CAST(json_extract(c.policy,'$.backup_copies') AS INTEGER))").bind(operation)
}

pub(in super::super) fn surplus(
    operation: Uuid,
    copies: i64,
) -> Rows<'static, (Uuid, Uuid, Json<Receipt>)> {
    sqlx::query_as("SELECT b.id,f.media_id,f.receipt FROM storage_backups b JOIN storage_backup_files f ON f.backup_id=b.id WHERE b.operation=? AND b.ordinal>=? AND f.verified_at IS NULL ORDER BY b.ordinal,f.sequence,f.shard").bind(operation).bind(copies)
}

pub(in super::super) fn forget(id: Uuid, r: &Receipt) -> Statement<'static> {
    sqlx::query("DELETE FROM storage_backup_files WHERE backup_id=? AND sequence=? AND shard=? AND verified_at IS NULL").bind(id).bind(i64::from(r.header.sequence)).bind(i32::from(r.header.shard))
}

pub(in super::super) fn unassign(id: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE storage_backups SET storage_group=NULL WHERE id=? AND NOT EXISTS(SELECT 1 FROM storage_backup_files WHERE backup_id=?)").bind(id).bind(id)
}

pub(in super::super) fn staged_moves(
    id: Uuid,
    media: Uuid,
    r: &Receipt,
) -> Rows<'static, (Uuid, Uuid)> {
    sqlx::query_as("SELECT j.id,j.target_media FROM storage_backup_moves m JOIN storage_member_moves j ON j.id=m.job_id WHERE m.backup_id=? AND m.sequence=? AND m.shard=? AND NOT m.copied AND NOT m.removed AND j.source_media=?").bind(id).bind(i64::from(r.header.sequence)).bind(i32::from(r.header.shard)).bind(media)
}

pub(in super::super) fn drop_reservation(op: Uuid, media: Uuid, bytes: i64) -> Statement<'static> {
    sqlx::query("DELETE FROM storage_reservations WHERE operation=? AND media_id=? AND bytes<=?")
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
    sqlx::query("UPDATE storage_reservations SET bytes=bytes-?,complete=? WHERE operation=? AND media_id=? AND bytes>?").bind(bytes).bind(complete).bind(op).bind(media).bind(bytes)
}

pub(in super::super) fn discard(media: Uuid, r: &Receipt, after: i64) -> Statement<'_> {
    sqlx::query("INSERT INTO storage_backup_discards(media_id,fragment_id,receipt,ready_at) VALUES(?,?,?,?) ON CONFLICT(media_id,fragment_id) DO NOTHING").bind(media).bind(r.header.fragment).bind(Json(r)).bind(after)
}

pub(in super::super) fn reuse(media: Uuid, fragment: Uuid, now: i64) -> Statement<'static> {
    sqlx::query("DELETE FROM storage_backup_discards WHERE media_id=? AND fragment_id=? AND (token IS NULL OR (removed AND ready_at<=?))").bind(media).bind(fragment).bind(now)
}

pub(in super::super) fn discard_exists(media: Uuid, fragment: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM storage_backup_discards WHERE media_id=? AND fragment_id=?)",
    )
    .bind(media)
    .bind(fragment)
}

fn purge_discards(now: i64) -> Statement<'static> {
    sqlx::query("DELETE FROM storage_backup_discards WHERE (media_id,fragment_id) IN (SELECT media_id,fragment_id FROM storage_backup_discards WHERE removed=1 AND ready_at<=? ORDER BY ready_at,media_id,fragment_id LIMIT 16)").bind(now)
}

// Scheduling and locked verification must choose the same current witness.
macro_rules! discard_witness_query {
    ($fields:literal, $row:literal) => {
        concat!(
            "SELECT ", $fields, " FROM storage_backup_discards d
             JOIN storage_backups b ON b.operation=unhex(replace(json_extract(d.receipt,'$.header.operation'),'-',''))
             JOIN storage_backup_files f ON f.backup_id=b.id AND f.sequence=json_extract(d.receipt,'$.header.sequence') AND f.shard=json_extract(d.receipt,'$.header.shard')
             WHERE ", $row, " AND EXISTS (
                 SELECT 1 FROM storage_backup_moves m JOIN storage_member_moves j ON j.id=m.job_id
                 WHERE m.backup_id=f.backup_id AND m.sequence=f.sequence AND m.shard=f.shard
                 AND j.cluster_id=unhex(replace(json_extract(d.receipt,'$.header.cluster'),'-','')) AND m.removed AND m.receipt=d.receipt
                 AND ((m.copied AND j.source_media=d.media_id) OR (NOT m.copied AND j.target_media=d.media_id AND f.verified_at IS NOT NULL)))
             ORDER BY CASE WHEN f.media_id=d.media_id THEN 0 ELSE 1 END,f.backup_id LIMIT 1"
        )
    };
}

macro_rules! eligible_discard {
    () => {
        concat!(
            "x.media_id NOT IN (SELECT media_id FROM busy)
             AND (NOT EXISTS (SELECT 1 FROM busy) OR x.media_id=unhex(replace(json_extract(x.receipt,'$.header.media'),'-',''))
                  OR COALESCE((",
            discard_witness_query!("f.media_id", "d.media_id=x.media_id AND d.fragment_id=x.fragment_id"),
            "),x.media_id) NOT IN (SELECT media_id FROM busy))
             AND EXISTS (SELECT 1 FROM storage_devices d JOIN nodes n ON n.id=d.node_id
                 WHERE d.media_id=x.media_id AND hex(d.cluster_id)=upper(replace(json_extract(x.receipt,'$.header.cluster'),'-',''))
                 AND n.enabled AND n.role='storage' AND json_extract(n.run_state,'$.closed')=0
                 AND json_extract(n.run_state,'$.control')=(SELECT control_epoch FROM mokyu_meta WHERE id=1)
                 AND julianday(json_extract(n.run_state,'$.expires'))>julianday('now'))"
        )
    };
}

pub(in super::super) async fn find_discard(
    backend: &super::super::Backend,
    busy: &[Uuid],
    now: i64,
) -> anyhow::Result<Option<(Uuid, Uuid)>> {
    let purge: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM storage_backup_discards WHERE removed=1 AND ready_at<=?)",
    )
    .bind(now)
    .fetch_one(&backend.read)
    .await?;
    if purge {
        let mut tx = super::storage_payload::begin(backend).await?;
        purge_discards(now).execute(&mut *tx).await?;
        tx.commit().await?;
    }
    let mut after = (i64::MIN, Uuid::nil(), Uuid::nil());
    const PAGE: usize = 64;
    loop {
        // Release the connection after each page, including when the reader shares the writer pool.
        let mut view = super::storage_cluster::begin_view(backend).await?;
        let page: Vec<(i64, Uuid, Uuid, bool)> = sqlx::query_as(concat!(
            "WITH busy(media_id) AS (SELECT unhex(replace(value,'-','')) FROM json_each(?)),
             page AS MATERIALIZED (SELECT ready_at,media_id,fragment_id,receipt FROM storage_backup_discards
                 WHERE removed=0 AND ready_at<=? AND (ready_at,media_id,fragment_id)>(?,?,?)
                 ORDER BY ready_at,media_id,fragment_id LIMIT ?)
             SELECT x.ready_at,x.media_id,x.fragment_id,CASE WHEN ", eligible_discard!(),
            " THEN 1 ELSE 0 END FROM page x ORDER BY x.ready_at,x.media_id,x.fragment_id"
        )).bind(Json(busy)).bind(now).bind(after.0).bind(after.1).bind(after.2)
            .bind(PAGE as i64).fetch_all(&mut *view).await?;
        view.commit().await?;
        #[cfg(all(test, feature = "fault-injection"))]
        crate::faults::point("backup-discard-scan").await;
        for &(ready, media, fragment, eligible) in &page {
            after = (ready, media, fragment);
            if eligible {
                return Ok(Some((media, fragment)));
            }
        }
        if page.len() < PAGE {
            break;
        }
    }
    Ok(None)
}

pub(in super::super) async fn discard_candidate(
    tx: &mut super::storage_payload::Tx<'_>,
    key: DiscardKey,
    busy: &[Uuid],
    now: i64,
) -> anyhow::Result<Option<(Uuid, Uuid, Json<Receipt>)>> {
    let row = sqlx::query_as(concat!(
        "WITH busy(media_id) AS (SELECT unhex(replace(value,'-','')) FROM json_each(?))
         SELECT x.media_id,x.fragment_id,x.receipt FROM storage_backup_discards x WHERE x.media_id=?
         AND x.fragment_id=? AND NOT x.removed AND x.ready_at<=? AND ",
        eligible_discard!()
    ))
    .bind(Json(busy))
    .bind(key.media)
    .bind(key.fragment)
    .bind(now)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(row)
}

pub(in super::super) fn claim_discard(
    media: Uuid,
    fragment: Uuid,
    token: Uuid,
    next: i64,
) -> Statement<'static> {
    sqlx::query("UPDATE storage_backup_discards SET token=?,ready_at=? WHERE media_id=? AND fragment_id=? AND NOT removed").bind(token).bind(next).bind(media).bind(fragment)
}

pub(in super::super) fn discard_state(
    media: Uuid,
    fragment: Uuid,
) -> Rows<'static, (Option<Uuid>, bool, i64)> {
    sqlx::query_as("SELECT token,removed,ready_at FROM storage_backup_discards WHERE media_id=? AND fragment_id=?")
        .bind(media).bind(fragment)
}

pub(in super::super) fn hold_discard(
    media: Uuid,
    fragment: Uuid,
    until: i64,
) -> Statement<'static> {
    sqlx::query("UPDATE storage_backup_discards SET token=NULL,ready_at=CASE WHEN ready_at<? THEN ? ELSE ready_at END WHERE media_id=? AND fragment_id=? AND NOT removed")
        .bind(until).bind(until).bind(media).bind(fragment)
}

pub(in super::super) fn defer_discard(
    item: &crate::model::storage_backup::Discard,
    retry_at: Option<i64>,
) -> Statement<'static> {
    sqlx::query("UPDATE storage_backup_discards SET token=NULL,ready_at=COALESCE(?,ready_at) WHERE media_id=? AND fragment_id=? AND token=? AND NOT removed")
        .bind(retry_at).bind(item.media).bind(item.receipt.header.fragment).bind(item.token)
}

pub(in super::super) fn discard_witness(
    item: &crate::model::storage_backup::Discard,
) -> Rows<'static, (Uuid, Uuid, Json<Receipt>, Option<i64>)> {
    sqlx::query_as(discard_witness_query!(
        "f.backup_id,f.media_id,f.receipt,f.verified_at",
        "d.media_id=? AND d.fragment_id=? AND d.token=? AND NOT d.removed"
    ))
    .bind(item.media)
    .bind(item.receipt.header.fragment)
    .bind(item.token)
}

pub(in super::super) fn withdrawn_candidate(
    item: &crate::model::storage_backup::Discard,
) -> Scalar<'static, Json<Receipt>> {
    sqlx::query_scalar("SELECT d.receipt FROM storage_backup_discards d
        WHERE d.media_id=? AND d.fragment_id=? AND d.token=? AND NOT d.removed
        AND NOT EXISTS (SELECT 1 FROM storage_fragments f WHERE f.id=d.fragment_id AND NOT f.deleted)
        AND NOT EXISTS (SELECT 1 FROM storage_repairs r WHERE r.operation=? AND r.candidate_id=d.fragment_id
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
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storage_backup_discards d WHERE d.media_id=? AND d.fragment_id=? AND d.token=? AND NOT d.removed
         AND EXISTS (SELECT 1 FROM storage_member_moves j JOIN storage_backup_moves m ON m.job_id=j.id
             WHERE j.cluster_id=? AND m.removed AND m.sequence=? AND m.shard=? AND m.receipt=d.receipt
             AND m.backup_id IN (SELECT id FROM storage_backups WHERE operation=?)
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
    sqlx::query("UPDATE storage_backup_discards SET removed=TRUE WHERE media_id=? AND fragment_id=? AND token=?").bind(media).bind(fragment).bind(token)
}
