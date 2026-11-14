use super::{Rows, Scalar, Statement};
use uuid::Uuid;

pub(in super::super) type Row = (
    Uuid,
    Uuid,
    Uuid,
    Uuid,
    Uuid,
    String,
    i64,
    bool,
    Option<Uuid>,
);

pub(in super::super) fn list() -> Rows<'static, Row> {
    sqlx::query_as(
        "SELECT id,cluster_id,group_id,source_media,target_media,state,bytes_per_second,interrupted,handoff_operation FROM storage_member_moves ORDER BY CASE WHEN state IN ('cancelled','completed') THEN 1 ELSE 0 END,created_at DESC,id DESC LIMIT 256",
    )
}
pub(in super::super) fn job(id: Uuid) -> Rows<'static, Row> {
    sqlx::query_as("SELECT id,cluster_id,group_id,source_media,target_media,state,bytes_per_second,interrupted,handoff_operation FROM storage_member_moves WHERE id=? FOR UPDATE").bind(id)
}
pub(in super::super) fn protects_source(job: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storage_member_moves WHERE id=? AND state IN ('moving','paused','reverting') AND NOT interrupted)").bind(job)
}

pub(in super::super) fn assigned(cluster: Uuid, media: Uuid) -> Rows<'static, Row> {
    sqlx::query_as("SELECT id,cluster_id,group_id,CASE WHEN state='reverting' THEN target_media ELSE source_media END,CASE WHEN state='reverting' THEN source_media ELSE target_media END,state,bytes_per_second,interrupted,handoff_operation FROM storage_member_moves WHERE cluster_id=? AND ((source_media=? AND state IN ('moving','paused')) OR (target_media=? AND state='reverting')) ORDER BY created_at DESC LIMIT 1").bind(cluster).bind(media).bind(media)
}
pub(in super::super) fn add(
    job: &crate::model::storage_cluster::MemberMove,
    now: i64,
) -> Statement<'_> {
    sqlx::query("INSERT INTO storage_member_moves(id,cluster_id,group_id,source_media,target_media,state,bytes_per_second,created_at) VALUES(?,?,?,?,?,?,?,?)").bind(job.id).bind(job.cluster).bind(job.group).bind(job.source).bind(job.target).bind(&job.state).bind(job.bytes_per_second).bind(now)
}
pub(in super::super) fn state(id: Uuid, state: &str) -> Statement<'_> {
    sqlx::query("UPDATE storage_member_moves SET state=?,checked_at=0,io_only_until=0,copy_token=NULL WHERE id=?")
        .bind(state)
        .bind(id)
}
pub(in super::super) fn due(now: i64, allow_io: bool) -> Scalar<'static, Uuid> {
    sqlx::query_scalar(
        "SELECT id FROM storage_member_moves
         WHERE state IN ('moving','reverting','cleaning','undo_cleanup') AND checked_at<=? AND (? OR io_only_until<=?)
         ORDER BY checked_at,id LIMIT 1",
    )
    .bind(now).bind(allow_io).bind(now)
}
pub(in super::super) fn defer_io(id: Uuid, now: i64, next: i64) -> Statement<'static> {
    sqlx::query("UPDATE storage_member_moves SET checked_at=?,io_only_until=? WHERE id=?")
        .bind(now)
        .bind(next)
        .bind(id)
}
pub(in super::super) fn take_due(id: Uuid, now: i64, next: i64) -> Statement<'static> {
    sqlx::query(
        "UPDATE storage_member_moves SET checked_at=?,copy_token=NULL WHERE id=? AND checked_at<=?",
    )
    .bind(next)
    .bind(id)
    .bind(now)
}
pub(in super::super) fn claim_copy(id: Uuid, token: Uuid, until: i64) -> Statement<'static> {
    sqlx::query("UPDATE storage_member_moves SET copy_token=?,checked_at=? WHERE id=? AND copy_token IS NULL").bind(token).bind(until).bind(id)
}
pub(in super::super) fn renew_copy(
    id: Uuid,
    token: Uuid,
    now: i64,
    until: i64,
) -> Statement<'static> {
    sqlx::query("UPDATE storage_member_moves SET checked_at=? WHERE id=? AND copy_token=? AND checked_at>? AND NOT interrupted AND state IN ('moving','reverting')").bind(until).bind(id).bind(token).bind(now)
}
pub(in super::super) fn release_copy(id: Uuid, token: Uuid, next: i64) -> Statement<'static> {
    sqlx::query(
        "UPDATE storage_member_moves SET copy_token=NULL,checked_at=? WHERE id=? AND copy_token=?",
    )
    .bind(next)
    .bind(id)
    .bind(token)
}
pub(in super::super) fn copy_owner(id: Uuid) -> Rows<'static, (Option<Uuid>, i64)> {
    sqlx::query_as("SELECT copy_token,checked_at FROM storage_member_moves WHERE id=? FOR UPDATE")
        .bind(id)
}
#[cfg(test)]
pub(in super::super) fn checked(id: Uuid, next: i64) -> Statement<'static> {
    sqlx::query("UPDATE storage_member_moves SET checked_at=? WHERE id=?")
        .bind(next)
        .bind(id)
}
pub(in super::super) fn root_path(op: Uuid) -> Scalar<'static, String> {
    sqlx::query_scalar("SELECT o.path FROM storage_objects o WHERE o.head=? AND (o.path='mokyu.json' OR o.path LIKE '%/mokyu.json') AND EXISTS(SELECT 1 FROM storage_journal_publications j WHERE j.namespace_id=o.namespace_id AND j.settled)").bind(op)
}
pub(in super::super) fn waiting(media: Uuid) -> Rows<'static, super::storage_payload::FragmentRow> {
    sqlx::query_as("SELECT f.header,f.root,f.commitment,f.deleted FROM storage_fragments f JOIN storage_payloads p ON p.operation=f.operation WHERE f.media_id=? AND p.state='published' AND NOT f.deleted AND NOT EXISTS(SELECT 1 FROM storage_repairs r WHERE r.id=f.id AND r.state IN ('writing','queued')) ORDER BY f.operation,f.id LIMIT 1").bind(media)
}
pub(in super::super) fn first_live(
    media: Uuid,
) -> Rows<'static, super::storage_payload::FragmentRow> {
    sqlx::query_as("SELECT f.header,f.root,f.commitment,f.deleted FROM storage_fragments f JOIN storage_payloads p ON p.operation=f.operation WHERE f.media_id=? AND p.state='published' AND NOT f.deleted ORDER BY f.operation,f.id LIMIT 1").bind(media)
}
// Resolve the same immutable slot for scheduling and failure-domain checks, including rotated writes.
macro_rules! outside_slot {
    () => {
        "CAST(JSON_UNQUOTE(JSON_EXTRACT(p.intent,'$.group')) AS BINARY)<>spec.group_id OR
          CASE WHEN COALESCE(JSON_LENGTH(p.intent,'$.members'),0)=0 THEN f.copy_index*spec.slot_width+f.shard_index<>spec.slot_no
          ELSE CAST(JSON_UNQUOTE(JSON_EXTRACT(p.intent,CONCAT('$.members[',f.copy_index*spec.slot_width+f.shard_index,']'))) AS BINARY) <> (
            SELECT CAST(JSON_UNQUOTE(JSON_EXTRACT(h.manifest,CONCAT('$.groups[',g.pos-1,'].members[',spec.slot_no,']'))) AS BINARY)
            FROM storage_cluster_history h JOIN JSON_TABLE(h.manifest,'$.groups[*]' COLUMNS(pos FOR ORDINALITY,gid CHAR(36) PATH '$.id')) g ON TRUE
            WHERE h.cluster_id=p.cluster_id AND h.revision=CAST(JSON_UNQUOTE(JSON_EXTRACT(p.intent,'$.layout_revision')) AS UNSIGNED) AND CAST(g.gid AS BINARY)=spec.group_id
          ) END"
    };
}

pub(in super::super) fn first_for_slot(
    media: Uuid,
    group: Uuid,
    slot: i32,
    width: i32,
    outside: bool,
) -> Rows<'static, super::storage_payload::FragmentRow> {
    sqlx::query_as(concat!(
        "WITH spec AS (SELECT CAST(? AS BINARY) AS group_id, CAST(? AS SIGNED) AS slot_no, CAST(? AS SIGNED) AS slot_width)
         SELECT f.header,f.root,f.commitment,f.deleted FROM storage_fragments f
         JOIN storage_payloads p ON p.operation=f.operation CROSS JOIN spec
         WHERE f.media_id=? AND p.state='published' AND NOT f.deleted AND (",
        outside_slot!(),
        ") = ? ORDER BY f.operation,f.id LIMIT 1"
    ))
    .bind(group.to_string())
    .bind(slot)
    .bind(width)
    .bind(media)
    .bind(outside)
}

// Resolve the slot in the immutable layout even when the writer rotated its member order.
pub(in super::super) fn sourced_slots(source: Uuid) -> Rows<'static, (String, i64)> {
    sqlx::query_as("SELECT DISTINCT g.gid,CAST(g.slot_index-1 AS SIGNED) FROM storage_fragments f JOIN storage_payloads p ON p.operation=f.operation
        JOIN storage_cluster_history h ON h.cluster_id=p.cluster_id AND h.revision=CAST(JSON_UNQUOTE(JSON_EXTRACT(p.intent,'$.layout_revision')) AS UNSIGNED)
        JOIN JSON_TABLE(h.manifest,'$.groups[*]' COLUMNS(gid CHAR(36) PATH '$.id', k INT PATH '$.layout.data_shards', parity INT PATH '$.layout.parity_shards',
            NESTED PATH '$.members[*]' COLUMNS(slot_index FOR ORDINALITY, mid CHAR(36) PATH '$'))) g ON g.gid=JSON_UNQUOTE(JSON_EXTRACT(p.intent,'$.group'))
        WHERE f.media_id=? AND NOT f.deleted AND p.state IN ('prepared','published')
        AND CASE WHEN COALESCE(JSON_LENGTH(p.intent,'$.members'),0)=0 THEN g.slot_index-1=f.copy_index*(g.k+g.parity)+f.shard_index
            ELSE g.mid=JSON_UNQUOTE(JSON_EXTRACT(p.intent,CONCAT('$.members[',f.copy_index*(g.k+g.parity)+f.shard_index,']'))) END").bind(source)
}

pub(in super::super) fn shares_stripe(
    peer: Uuid,
    source: Uuid,
    target: Uuid,
    slot: Option<(Uuid, i32, i32)>,
) -> Scalar<'static, bool> {
    sqlx::query_scalar(concat!(
        "WITH spec AS (SELECT CAST(? AS BINARY) AS group_id, CAST(? AS SIGNED) AS slot_no, CAST(? AS SIGNED) AS slot_width)
         SELECT EXISTS(SELECT 1 FROM storage_fragments peer JOIN storage_fragments f
         ON f.operation=peer.operation AND f.sequence=peer.sequence AND f.id<>peer.id
         JOIN storage_payloads p ON p.operation=f.operation CROSS JOIN spec
         WHERE peer.media_id=? AND f.media_id<>? AND NOT peer.deleted AND NOT f.deleted
         AND p.state IN ('prepared','published') AND (peer.media_id=? OR CAST(JSON_UNQUOTE(JSON_EXTRACT(p.intent,'$.layout.parity_shards')) AS UNSIGNED)>0 OR CAST(JSON_UNQUOTE(JSON_EXTRACT(p.intent,'$.layout.extra_copies')) AS UNSIGNED)>0)
         AND (f.media_id=? OR (spec.group_id IS NOT NULL AND NOT (",
        outside_slot!(),
        "))))"
    )).bind(slot.map(|(g,_,_)| g.to_string())).bind(slot.map(|(_,i,_)| i)).bind(slot.map(|(_,_,w)| w))
      .bind(peer).bind(target).bind(target).bind(source)
}

pub(in super::super) fn stripe_peers(
    operation: Uuid,
    sequence: u32,
    original: Uuid,
) -> Scalar<'static, Uuid> {
    sqlx::query_scalar("SELECT media_id FROM storage_fragments WHERE operation=? AND sequence=? AND id<>? AND NOT deleted").bind(operation).bind(i64::from(sequence)).bind(original)
}

pub(in super::super) fn former_targets(
    cluster: Uuid,
    source: Uuid,
    group: Uuid,
) -> Scalar<'static, Uuid> {
    sqlx::query_scalar("SELECT DISTINCT target_media FROM storage_member_moves WHERE cluster_id=? AND source_media=? AND group_id=? AND handoff_operation IS NOT NULL ORDER BY target_media").bind(cluster).bind(source).bind(group)
}

pub(in super::super) fn live(media: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storage_fragments f JOIN storage_payloads p ON p.operation=f.operation WHERE f.media_id=? AND NOT f.deleted AND p.state IN ('prepared','published'))").bind(media)
}
pub(in super::super) fn prepared(cluster: Uuid, media: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storage_payloads p WHERE p.cluster_id=? AND p.state='prepared' AND JSON_CONTAINS(JSON_EXTRACT(p.intent,'$.members'),JSON_QUOTE(?)))").bind(cluster).bind(media.to_string())
}
pub(in super::super) fn remains(media: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storage_repairs r WHERE LOWER(HEX(?))=REPLACE(CAST(JSON_UNQUOTE(JSON_EXTRACT(r.original_receipt,'$.header.media')) AS BINARY),'-','') AND NOT r.original_removed AND r.state='installed' UNION ALL SELECT 1 FROM storage_fragments f WHERE f.media_id=? AND NOT f.deleted UNION ALL SELECT 1 FROM storage_reservations WHERE media_id=?)").bind(media).bind(media).bind(media)
}
pub(in super::super) fn cleared_reservations(media: Uuid, now: i64) -> Scalar<'static, Uuid> {
    sqlx::query_scalar(
        "SELECT s.operation FROM storage_reservations s JOIN storage_payloads p ON p.operation=s.operation
         WHERE s.media_id=? AND p.state='published' AND p.collect_after<=?
         AND NOT EXISTS(SELECT 1 FROM storage_fragments f WHERE f.operation=s.operation AND f.media_id=s.media_id AND NOT f.deleted)
         AND EXISTS(SELECT 1 FROM storage_repairs r WHERE r.operation=s.operation AND r.state='installed' AND r.original_removed AND LOWER(HEX(s.media_id))=REPLACE(CAST(JSON_UNQUOTE(JSON_EXTRACT(r.original_receipt,'$.header.media')) AS BINARY),'-',''))
         ORDER BY p.collect_after,s.operation LIMIT 16"
    ).bind(media).bind(now)
}

pub(in super::super) fn retired(
    media: Uuid,
    now: i64,
) -> Scalar<'static, sqlx::types::Json<crate::model::storage_payload::Intent>> {
    sqlx::query_scalar("SELECT p.intent FROM storage_payloads p WHERE p.state='retired' AND p.collect_after<=? AND EXISTS(SELECT 1 FROM storage_fragments f WHERE f.operation=p.operation AND f.media_id=? AND NOT f.deleted) ORDER BY p.collect_after,p.operation LIMIT 1").bind(now).bind(media)
}
pub(in super::super) fn cleanup(
    media: Uuid,
    now: i64,
) -> Scalar<'static, sqlx::types::Json<crate::model::storage_payload::Intent>> {
    sqlx::query_scalar("SELECT p.intent FROM storage_repairs r JOIN storage_payloads p ON p.operation=r.operation WHERE LOWER(HEX(?))=REPLACE(CAST(JSON_UNQUOTE(JSON_EXTRACT(r.original_receipt,'$.header.media')) AS BINARY),'-','') AND r.state='installed' AND NOT r.original_removed AND r.protected_until<=? AND p.collect_after<=? ORDER BY p.collect_after,r.id LIMIT 1").bind(media).bind(now).bind(now)
}
pub(in super::super) fn started(job: Uuid, media: Uuid, target: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storage_repairs r WHERE LOWER(HEX(?))=REPLACE(CAST(JSON_UNQUOTE(JSON_EXTRACT(r.original_receipt,'$.header.media')) AS BINARY),'-','') AND LOWER(HEX(?))=REPLACE(CAST(JSON_UNQUOTE(JSON_EXTRACT(r.candidate,'$.media')) AS BINARY),'-','') AND (JSON_EXTRACT(r.original_receipt,'$.move_id') IS NULL OR LOWER(HEX(?))=REPLACE(CAST(JSON_UNQUOTE(JSON_EXTRACT(r.original_receipt,'$.move_id')) AS BINARY),'-','')) AND r.state IN ('writing','installed'))").bind(media).bind(target).bind(job)
}
pub(in super::super) fn candidate(
    job: Uuid,
    media: Uuid,
    target: Uuid,
) -> Rows<'static, (Uuid, Uuid)> {
    sqlx::query_as("SELECT r.id,r.operation FROM storage_repairs r WHERE LOWER(HEX(?))=REPLACE(CAST(JSON_UNQUOTE(JSON_EXTRACT(r.original_receipt,'$.header.media')) AS BINARY),'-','') AND LOWER(HEX(?))=REPLACE(CAST(JSON_UNQUOTE(JSON_EXTRACT(r.candidate,'$.media')) AS BINARY),'-','') AND (JSON_EXTRACT(r.original_receipt,'$.move_id') IS NULL OR LOWER(HEX(?))=REPLACE(CAST(JSON_UNQUOTE(JSON_EXTRACT(r.original_receipt,'$.move_id')) AS BINARY),'-','')) AND r.state='writing' ORDER BY r.id LIMIT 1").bind(media).bind(target).bind(job)
}
pub(in super::super) fn owned_candidate(job: Uuid) -> Rows<'static, (Uuid, Uuid)> {
    sqlx::query_as("SELECT r.id,r.operation FROM storage_repairs r WHERE LOWER(HEX(?))=REPLACE(CAST(JSON_UNQUOTE(JSON_EXTRACT(r.original_receipt,'$.move_id')) AS BINARY),'-','') AND r.state='writing' ORDER BY r.id LIMIT 1").bind(job)
}

pub(in super::super) fn lagging(source: Uuid, target: Uuid) -> Rows<'static, (Uuid, i64, i64)> {
    sqlx::query_as("SELECT s.namespace_id,s.revision,COALESCE(t.revision,0) FROM storage_journal_receipts s LEFT JOIN storage_journal_receipts t ON t.namespace_id=s.namespace_id AND t.media_id=? WHERE s.media_id=? AND s.revision>COALESCE(t.revision,0) ORDER BY s.namespace_id LIMIT 1").bind(target).bind(source)
}

pub(in super::super) fn draining(after: Uuid) -> Rows<'static, (Uuid, Uuid, Uuid, Uuid)> {
    sqlx::query_as(
        "SELECT h.node_id,d.cluster_id,d.media_id,h.operation FROM node_handoffs h JOIN storage_devices d ON d.node_id=h.node_id WHERE h.state='preparing' AND d.cluster_id IS NOT NULL AND h.node_id>? ORDER BY h.node_id LIMIT 256",
    ).bind(after)
}

pub(in super::super) fn retains_data(media: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storage_fragments f JOIN storage_payloads p ON p.operation=f.operation WHERE f.media_id=? AND NOT f.deleted AND p.state<>'retired') OR EXISTS(SELECT 1 FROM storage_journal_receipts WHERE media_id=? AND revision>0)").bind(media).bind(media)
}

pub(in super::super) fn occupied(source: Uuid, target: Uuid) -> Scalar<'static, bool> {
    occupied_except(source, target, None)
}

pub(in super::super) fn occupied_except(
    source: Uuid,
    target: Uuid,
    except: Option<Uuid>,
) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM storage_member_moves WHERE state NOT IN ('completed','cancelled') AND NOT (interrupted AND state='undo_cleanup') AND
        ((source_media IN (?,?) AND (state<>'undo_cleanup' OR group_id=?)) OR
         (target_media IN (?,?) AND (state<>'cleaning' OR interrupted OR group_id=?))) AND NOT (id <=> ?))")
        .bind(source).bind(target).bind(Uuid::nil()).bind(source).bind(target).bind(Uuid::nil()).bind(except)
}

pub(in super::super) fn status(media: Uuid) -> Rows<'static, (i64, i64, i64, i64, i64)> {
    sqlx::query_as("SELECT (SELECT COUNT(*) FROM storage_fragments WHERE media_id=? AND NOT deleted)+(SELECT COUNT(*) FROM storage_backup_files WHERE media_id=?),
        (SELECT COUNT(*) FROM storage_member_moves WHERE state NOT IN ('completed','cancelled') AND
          ((source_media=? AND (state<>'undo_cleanup' OR interrupted OR group_id=?)) OR
           (target_media=? AND NOT (interrupted AND state='undo_cleanup') AND (state<>'cleaning' OR interrupted OR group_id=?)))),
        (SELECT COUNT(*) FROM storage_reservations WHERE media_id=?),(SELECT COUNT(*) FROM storage_journal_receipts WHERE media_id=? AND revision>0),(SELECT COUNT(*) FROM storage_backup_discards WHERE media_id=? AND NOT removed)+(SELECT COUNT(*) FROM storage_repairs r WHERE LOWER(HEX(?))=REPLACE(CAST(JSON_UNQUOTE(JSON_EXTRACT(r.original_receipt,'$.header.media')) AS BINARY),'-','') AND r.state='installed' AND NOT r.original_removed)")
        .bind(media).bind(media).bind(media).bind(Uuid::nil()).bind(media).bind(Uuid::nil()).bind(media).bind(media).bind(media).bind(media)
}

pub(in super::super) fn clear_evidence(media: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM storage_journal_receipts WHERE media_id=?").bind(media)
}

pub(in super::super) fn backup_ref(
    media: Uuid,
) -> Rows<
    'static,
    (
        Uuid,
        bool,
        sqlx::types::Json<crate::model::storage_payload::Receipt>,
    ),
> {
    sqlx::query_as("SELECT backup_id,verified_at IS NOT NULL,receipt FROM storage_backup_files WHERE media_id=? ORDER BY backup_id,sequence,shard LIMIT 1").bind(media)
}

pub(in super::super) fn preparing_handoff(operation: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM node_handoffs WHERE operation=? AND state='preparing')",
    )
    .bind(operation)
}

pub(in super::super) fn redirected_backup(operation: Uuid, source: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM node_handoffs h JOIN storage_devices d ON d.node_id=h.node_id WHERE h.operation=? AND d.media_id=?)")
        .bind(operation).bind(source)
}

pub(in super::super) fn backup_drain(media: Uuid) -> Scalar<'static, Uuid> {
    sqlx::query_scalar("SELECT h.operation FROM storage_devices d JOIN node_handoffs h ON h.node_id=d.node_id WHERE d.media_id=? AND h.state='preparing' FOR UPDATE")
        .bind(media)
}

pub(in super::super) fn queued_backup(
    retained: Uuid,
    current: Uuid,
    fragment: Option<Uuid>,
) -> Rows<
    'static,
    (
        Uuid,
        sqlx::types::Json<crate::model::storage_payload::Receipt>,
    ),
> {
    sqlx::query_as("SELECT f.backup_id,f.receipt FROM storage_backup_files f
        WHERE f.media_id=? AND f.verified_at IS NOT NULL
        AND EXISTS (SELECT 1 FROM storage_backup_discards d JOIN storage_member_moves j ON (
            j.source_media=d.media_id OR j.target_media=d.media_id) JOIN storage_backup_moves m ON m.job_id=j.id
            WHERE d.media_id=? AND d.fragment_id=COALESCE(?,d.fragment_id) AND NOT d.removed AND m.backup_id=f.backup_id AND m.sequence=f.sequence AND m.shard=f.shard
            AND m.removed AND m.receipt=f.receipt AND d.receipt=m.receipt
            AND ((m.copied AND j.source_media=d.media_id) OR (? AND NOT m.copied AND j.target_media=d.media_id)))
        ORDER BY f.backup_id,f.sequence,f.shard LIMIT 1")
        .bind(current).bind(retained).bind(fragment).bind(fragment.is_some())
}

pub(in super::super) fn stranded_backup(
    operation: Uuid,
    media: Uuid,
) -> Rows<
    'static,
    (
        Uuid,
        bool,
        sqlx::types::Json<crate::model::storage_payload::Receipt>,
    ),
> {
    sqlx::query_as("SELECT f.backup_id,f.verified_at IS NOT NULL,f.receipt FROM storage_backup_files f
        WHERE f.media_id=? AND EXISTS (SELECT 1 FROM storage_member_moves j JOIN storage_backup_moves m ON m.job_id=j.id
            WHERE j.handoff_operation=? AND j.interrupted AND j.target_media=f.media_id AND m.copied AND NOT m.removed
            AND m.backup_id=f.backup_id AND m.sequence=f.sequence AND m.shard=f.shard AND m.receipt=f.receipt)
        ORDER BY f.backup_id,f.sequence,f.shard LIMIT 1").bind(media).bind(operation)
}

pub(in super::super) fn retained_backups(
    slot: Uuid,
    r: &crate::model::storage_payload::Receipt,
) -> Rows<
    'static,
    (
        Uuid,
        sqlx::types::Json<crate::model::storage_payload::Receipt>,
        bool,
    ),
> {
    sqlx::query_as("SELECT CASE WHEN m.copied THEN j.source_media ELSE j.target_media END AS media,m.receipt,m.removed
        FROM storage_backup_moves m JOIN storage_member_moves j ON j.id=m.job_id
        WHERE m.backup_id=? AND m.sequence=? AND m.shard=? AND j.cluster_id=?
        AND ((NOT m.removed AND m.copied AND j.interrupted) OR (m.removed AND EXISTS (
            SELECT 1 FROM storage_backup_discards d WHERE d.fragment_id=? AND NOT d.removed
            AND d.media_id=CASE WHEN m.copied THEN j.source_media ELSE j.target_media END)))
        ORDER BY media")
        .bind(slot).bind(i64::from(r.header.sequence)).bind(i32::from(r.header.shard)).bind(r.header.cluster).bind(r.header.fragment)
}

pub(in super::super) fn backup_list(
    job: Uuid,
    cleanup: bool,
) -> Rows<
    'static,
    (
        Uuid,
        sqlx::types::Json<crate::model::storage_payload::Receipt>,
    ),
> {
    sqlx::query_as("SELECT backup_id,receipt FROM storage_backup_moves WHERE job_id=? AND copied=? AND NOT removed ORDER BY backup_id,sequence,shard LIMIT 1").bind(job).bind(cleanup)
}

pub(in super::super) fn backup_stage(
    job: Uuid,
    id: Uuid,
    r: &crate::model::storage_payload::Receipt,
) -> Statement<'static> {
    sqlx::query("INSERT INTO storage_backup_moves(job_id,backup_id,sequence,shard,receipt) VALUES(?,?,?,?,?)").bind(job).bind(id).bind(i64::from(r.header.sequence)).bind(i32::from(r.header.shard)).bind(sqlx::types::Json(r.clone()))
}

pub(in super::super) fn backup_confirm(
    job: Uuid,
    id: Uuid,
    sequence: u32,
    shard: u16,
) -> Statement<'static> {
    sqlx::query("UPDATE storage_backup_moves SET copied=TRUE WHERE job_id=? AND backup_id=? AND sequence=? AND shard=? AND NOT copied").bind(job).bind(id).bind(i64::from(sequence)).bind(i32::from(shard))
}

pub(in super::super) fn backup_removed(
    job: Uuid,
    id: Uuid,
    sequence: u32,
    shard: u16,
) -> Statement<'static> {
    sqlx::query("UPDATE storage_backup_moves SET removed=TRUE WHERE job_id=? AND backup_id=? AND sequence=? AND shard=? AND copied").bind(job).bind(id).bind(i64::from(sequence)).bind(i32::from(shard))
}

pub(in super::super) fn backup_switch(
    id: Uuid,
    r: &crate::model::storage_payload::Receipt,
    source: Uuid,
    target: Uuid,
    now: i64,
) -> Statement<'static> {
    sqlx::query("UPDATE storage_backup_files SET media_id=?,verified_at=? WHERE backup_id=? AND sequence=? AND shard=? AND media_id=?").bind(target).bind(now).bind(id).bind(i64::from(r.header.sequence)).bind(i32::from(r.header.shard)).bind(source)
}

pub(in super::super) fn backup_release(op: Uuid, media: Uuid) -> Statement<'static> {
    sqlx::query(
        "DELETE FROM storage_reservations WHERE operation=? AND media_id=?
         AND NOT EXISTS (SELECT 1 FROM storage_backup_files f WHERE f.media_id=storage_reservations.media_id
             AND f.backup_id IN (SELECT id FROM storage_backups WHERE operation=storage_reservations.operation))
         AND NOT EXISTS (SELECT 1 FROM storage_member_moves j JOIN storage_backup_moves m ON m.job_id=j.id
             WHERE j.cluster_id=storage_reservations.cluster_id AND j.target_media=storage_reservations.media_id
             AND NOT m.copied AND NOT m.removed
             AND m.backup_id IN (SELECT id FROM storage_backups WHERE operation=storage_reservations.operation))",
    )
    .bind(op)
    .bind(media)
}

pub(in super::super) fn excluded(cluster: Uuid) -> Scalar<'static, Uuid> {
    sqlx::query_scalar("SELECT d.media_id FROM storage_devices d JOIN node_handoffs h ON h.node_id=d.node_id WHERE d.cluster_id=? AND h.state<>'serving' UNION SELECT CASE WHEN state='undo_cleanup' THEN target_media ELSE source_media END FROM storage_member_moves WHERE cluster_id=? AND NOT interrupted AND state NOT IN ('completed','cancelled')").bind(cluster).bind(cluster)
}

pub(in super::super) fn uncapture(media: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM storage_repairs WHERE state='queued' AND candidate IS NULL AND id IN (SELECT f.id FROM storage_fragments f WHERE f.media_id=? AND f.root IS NULL AND NOT f.deleted)").bind(media)
}

pub(in super::super) fn backup_remaining(
    job: Uuid,
) -> Rows<
    'static,
    (
        Uuid,
        sqlx::types::Json<crate::model::storage_payload::Receipt>,
    ),
> {
    sqlx::query_as("SELECT backup_id,receipt FROM storage_backup_moves WHERE job_id=? AND NOT removed ORDER BY backup_id,sequence,shard LIMIT 1").bind(job)
}

pub(in super::super) fn backup_restored(
    job: Uuid,
    id: Uuid,
    seq: u32,
    shard: u16,
) -> Statement<'static> {
    sqlx::query("UPDATE storage_backup_moves SET copied=FALSE WHERE job_id=? AND backup_id=? AND sequence=? AND shard=? AND NOT removed").bind(job).bind(id).bind(i64::from(seq)).bind(i32::from(shard))
}

pub(in super::super) fn backup_discarded(
    job: Uuid,
    id: Uuid,
    seq: u32,
    shard: u16,
) -> Statement<'static> {
    sqlx::query("UPDATE storage_backup_moves SET removed=TRUE WHERE job_id=? AND backup_id=? AND sequence=? AND shard=? AND NOT copied AND NOT removed").bind(job).bind(id).bind(i64::from(seq)).bind(i32::from(shard))
}

pub(in super::super) fn transfer_task(media: Uuid) -> Scalar<'static, Uuid> {
    sqlx::query_scalar("SELECT r.id FROM storage_repairs r JOIN storage_fragments f ON f.id=r.id JOIN storage_payloads p ON p.operation=r.operation WHERE f.media_id=? AND NOT f.deleted AND p.state='published' AND r.state IN ('queued','writing') ORDER BY r.id LIMIT 1").bind(media)
}

pub(in super::super) fn track_handoff(job: Uuid, operation: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE storage_member_moves SET handoff_operation=? WHERE id=?")
        .bind(operation)
        .bind(job)
}

pub(in super::super) fn handoff_jobs(operation: Uuid) -> Scalar<'static, Uuid> {
    sqlx::query_scalar("SELECT id FROM storage_member_moves WHERE handoff_operation=? AND state IN ('moving','paused','reverting') ORDER BY id").bind(operation)
}

pub(in super::super) fn interrupt(job: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE storage_member_moves SET interrupted=TRUE,state='cleaning',checked_at=0,io_only_until=0,copy_token=NULL WHERE id=? AND state IN ('moving','paused','reverting')").bind(job)
}

pub(in super::super) fn interrupt_backup(job: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE storage_member_moves SET interrupted=TRUE,state='cleaning',checked_at=0,io_only_until=0,copy_token=NULL WHERE id=? AND state IN ('moving','reverting','cleaning')").bind(job)
}

pub(in super::super) fn interrupt_candidate(id: Uuid, fragment: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE storage_repairs SET candidate_id=NULL,candidate=NULL,state='queued',candidate_removed=FALSE,collecting=FALSE WHERE id=? AND candidate_id=? AND state='writing'").bind(id).bind(fragment)
}

pub(in super::super) fn retained_original(
    job: Uuid,
    source: Uuid,
    target: Uuid,
) -> Rows<
    'static,
    (
        sqlx::types::Json<crate::model::storage_payload::Intent>,
        i64,
        i64,
    ),
> {
    sqlx::query_as("SELECT p.intent,r.protected_until,p.collect_after FROM storage_repairs r JOIN storage_payloads p ON p.operation=r.operation WHERE LOWER(HEX(?))=REPLACE(CAST(JSON_UNQUOTE(JSON_EXTRACT(r.original_receipt,'$.header.media')) AS BINARY),'-','') AND LOWER(HEX(?))=REPLACE(CAST(JSON_UNQUOTE(JSON_EXTRACT(r.candidate,'$.media')) AS BINARY),'-','') AND (JSON_EXTRACT(r.original_receipt,'$.move_id') IS NULL OR LOWER(HEX(?))=REPLACE(CAST(JSON_UNQUOTE(JSON_EXTRACT(r.original_receipt,'$.move_id')) AS BINARY),'-','')) AND r.state='installed' AND NOT r.original_removed ORDER BY CASE WHEN r.protected_until>p.collect_after THEN r.protected_until ELSE p.collect_after END,r.id LIMIT 1").bind(source).bind(target).bind(job)
}
