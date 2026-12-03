pub(in super::super) use super::journal_restore::{admin, begin, read, write};
use super::*;
use crate::model::journal::snapshots::{Garbage, Item, Job, Part, Scope};
use crate::storage::journal::snapshot::Page;
use sqlx::types::Json;

pub(in super::super) fn count_log(
    bytes: i64,
    file: Uuid,
    inc: i64,
    threshold: i64,
    storage: Uuid,
) -> Statement<'static> {
    sqlx::query("UPDATE journal_stores SET snapshot_log_bytes=snapshot_log_bytes+$1,snapshot_auto_due=snapshot_auto_due OR (EXISTS(SELECT 1 FROM journal_file_entries m JOIN journal_entries e ON e.bucket_id=m.bucket_id AND e.seq=m.seq WHERE m.file_id=$2 AND e.operation IN ('put','delete')) AND snapshot_log_bytes+$3>=$4) WHERE storage_id=$5").bind(bytes).bind(file).bind(inc).bind(threshold).bind(storage)
}

pub(in super::super) fn sources() -> Scalar<'static, Uuid> {
    sqlx::query_scalar(
        "SELECT s.storage_id FROM journal_stores s JOIN storages b ON b.id=s.storage_id WHERE b.enabled AND s.marker_installed AND ((s.snapshot_auto_due AND NOT EXISTS(SELECT 1 FROM journal_snapshots f WHERE f.storage_id=s.storage_id AND f.state='failed')) OR EXISTS(SELECT 1 FROM journal_snapshots j WHERE j.storage_id=s.storage_id AND (j.state IN ('queued','building','prepared') OR (j.state='failed' AND j.retry_after<=clock_timestamp()) OR (j.state='retained' AND j.gc_after<=clock_timestamp()))) OR (s.snapshot_gc_error IS NULL AND NOT EXISTS(SELECT 1 FROM journal_snapshots f WHERE f.storage_id=s.storage_id AND f.state='failed') AND EXISTS(SELECT 1 FROM journal_snapshot_gc g WHERE g.storage_id=s.storage_id AND g.reclaim_at<=clock_timestamp()))) ORDER BY s.storage_id",
    )
}

pub(in super::super) fn claim(token: Uuid, storage: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE journal_stores SET snapshot_token=$1,snapshot_lease_until=clock_timestamp()+INTERVAL '60 seconds' WHERE storage_id=$2 AND EXISTS(SELECT 1 FROM storages b WHERE b.id=journal_stores.storage_id AND b.enabled) AND (snapshot_token IS NULL OR snapshot_lease_until<=clock_timestamp())").bind(token).bind(storage)
}

pub(in super::super) fn renew(storage: Uuid, token: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE journal_stores SET snapshot_lease_until=clock_timestamp()+INTERVAL '60 seconds' WHERE storage_id=$1 AND snapshot_token=$2 AND snapshot_lease_until>clock_timestamp()").bind(storage).bind(token)
}

pub(in super::super) fn release(storage: Uuid, token: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE journal_stores SET snapshot_token=NULL,snapshot_lease_until=NULL WHERE storage_id=$1 AND snapshot_token=$2").bind(storage).bind(token)
}

pub(in super::super) fn fence(storage: Uuid, token: Uuid) -> Scalar<'static, Uuid> {
    sqlx::query_scalar("SELECT storage_id FROM journal_stores WHERE storage_id=$1 AND snapshot_token=$2 AND snapshot_lease_until>clock_timestamp() FOR UPDATE").bind(storage).bind(token)
}

pub(in super::super) fn installed(storage: Uuid) -> Scalar<'static, Uuid> {
    sqlx::query_scalar(
        "SELECT storage_id FROM journal_stores WHERE storage_id=$1 AND marker_installed FOR UPDATE",
    )
    .bind(storage)
}

pub(in super::super) fn job(id: Uuid) -> Rows<'static, Job> {
    sqlx::query_as("SELECT encrypt_frames,id,storage_id,kind,state,parent,revision,sequence_no,digest,epoch,page_limit,covered_bytes,manifest_etag,index_etag FROM journal_snapshots WHERE id=$1").bind(id)
}

pub(in super::super) fn next(storage: Uuid) -> Rows<'static, Job> {
    sqlx::query_as("SELECT encrypt_frames,id,storage_id,kind,state,parent,revision,sequence_no,digest,epoch,page_limit,covered_bytes,manifest_etag,index_etag FROM journal_snapshots WHERE storage_id=$1 AND state IN ('building','prepared','queued','failed') ORDER BY planned_at,id LIMIT 1 FOR UPDATE").bind(storage)
}

pub(in super::super) fn first(
    storage: Uuid,
) -> Rows<'static, (Uuid, String, String, Option<String>)> {
    sqlx::query_as("SELECT id,kind,state,error_detail FROM journal_snapshots WHERE storage_id=$1 AND state IN ('building','prepared','queued','failed') ORDER BY planned_at,id LIMIT 1").bind(storage)
}

pub(in super::super) fn request<'a>(id: Uuid, storage: Uuid, kind: &'a str) -> Statement<'a> {
    sqlx::query("INSERT INTO journal_snapshots(id,storage_id,kind,state,encrypt_frames) VALUES($1,$2,$3,'queued',(SELECT block_key_id IS NOT NULL FROM storages WHERE id=$2))")
        .bind(id)
        .bind(storage)
        .bind(kind)
}

pub(in super::super) fn auto(storage: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT snapshot_auto_due FROM journal_stores WHERE storage_id=$1")
        .bind(storage)
}

pub(in super::super) fn retry(id: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE journal_snapshots SET state=CASE WHEN root_index IS NULL THEN 'building' ELSE 'prepared' END,error_detail=NULL WHERE id=$1 AND state='failed'").bind(id)
}

pub(in super::super) fn sync(storage: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE journal_stores SET flush_requested=TRUE WHERE storage_id=$1 AND open_file IS NOT NULL").bind(storage)
}

pub(in super::super) fn ready(storage: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT allocated_seq=emitted_seq AND open_file IS NULL AND NOT EXISTS(SELECT 1 FROM journal_files f WHERE f.storage_id=journal_stores.storage_id AND f.state='sealed') AND (lease_token IS NULL OR lease_until<=clock_timestamp()) AND NOT EXISTS(SELECT 1 FROM journal_buckets b JOIN bucket_change_gates g ON g.bucket_id=b.bucket_id WHERE b.storage_id=journal_stores.storage_id AND g.journal_mode=1 AND (b.scanning OR b.prepared_generation<>b.generation)) AND NOT EXISTS(SELECT 1 FROM journal_file_entries m JOIN journal_files f ON f.id=m.file_id JOIN journal_buckets j ON j.bucket_id=m.bucket_id WHERE f.storage_id=journal_stores.storage_id AND f.state='published' AND m.seq>j.published_seq) FROM journal_stores WHERE storage_id=$1").bind(storage)
}

pub(in super::super) fn point(
    storage: Uuid,
) -> Rows<
    'static,
    (
        Option<Uuid>,
        i64,
        i64,
        Option<Vec<u8>>,
        i64,
        Json<crate::model::journal::policy::Policy>,
        Json<crate::storage::marker::Journal>,
    ),
> {
    sqlx::query_as("SELECT snapshot_id,snapshot_revision,emitted_seq,seal_digest,snapshot_log_bytes,policy,descriptor FROM journal_stores WHERE storage_id=$1 FOR UPDATE").bind(storage)
}

pub(in super::super) fn freeze<'a>(
    parent: Option<Uuid>,
    revision: i64,
    seq: i64,
    tail: &'a [u8],
    epoch: Uuid,
    page: i64,
    bytes: i64,
    id: Uuid,
) -> Statement<'a> {
    sqlx::query("UPDATE journal_snapshots SET state='building',parent=$1,revision=$2,sequence_no=$3,digest=$4,epoch=$5,page_limit=$6,covered_bytes=$7,error_detail=NULL WHERE id=$8").bind(parent).bind(revision).bind(seq).bind(tail).bind(epoch).bind(page).bind(bytes).bind(id)
}

pub(in super::super) fn reset_dictionary(storage: Uuid, epoch: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_dictionary WHERE storage_id=$1 AND epoch=$2")
        .bind(storage)
        .bind(epoch)
}

pub(in super::super) fn clear_work(id: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_snapshot_work WHERE snapshot_id=$1").bind(id)
}

pub(in super::super) fn clear_refs(id: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_snapshot_refs WHERE snapshot_id=$1").bind(id)
}

pub(in super::super) fn clear_scopes(id: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_snapshot_buckets WHERE snapshot_id=$1").bind(id)
}

pub(in super::super) fn clear_members(id: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_snapshot_members WHERE owner=$1").bind(id)
}

pub(in super::super) fn clear_pages(id: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_snapshot_pages WHERE owner=$1").bind(id)
}

pub(in super::super) fn scope(id: Uuid, storage: Uuid) -> Statement<'static> {
    sqlx::query("INSERT INTO journal_snapshot_buckets(snapshot_id,bucket_id,bucket_name,generation,watermark,included,mode_revision) SELECT $1,j.bucket_id,j.bucket_name,j.generation,j.published_seq,(COALESCE(g.journal_mode,0)=1 AND j.prepared_generation=j.generation),COALESCE(b.settings_revision,0) FROM journal_buckets j LEFT JOIN bucket_change_gates g ON g.bucket_id=j.bucket_id LEFT JOIN buckets b ON b.id=j.bucket_id WHERE j.storage_id=$2 AND j.published_seq>0").bind(id).bind(storage)
}

pub(in super::super) fn scopes(id: Uuid) -> Rows<'static, Scope> {
    sqlx::query_as("SELECT bucket_id,bucket_name,generation,watermark,included,mode_revision FROM journal_snapshot_buckets WHERE snapshot_id=$1 ORDER BY bucket_id").bind(id)
}

pub(in super::super) fn changed(id: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM journal_snapshot_buckets sc LEFT JOIN buckets b ON b.id=sc.bucket_id LEFT JOIN bucket_change_gates g ON g.bucket_id=sc.bucket_id WHERE sc.snapshot_id=$1 AND (sc.mode_revision<>COALESCE(b.settings_revision,0) OR sc.included<>(COALESCE(g.journal_mode,0)=1)))").bind(id)
}

pub(in super::super) fn deltas(job: Uuid, cut: Uuid, parent: Option<Uuid>) -> Statement<'static> {
    sqlx::query("INSERT INTO journal_snapshot_work(snapshot_id,bucket_id,object_key,generation,seq,deleted) SELECT $1,e.bucket_id,CASE WHEN e.history_subject OR NOT (left(e.object_key,1)='~') THEN e.object_key ELSE ('~' || e.object_key) END,e.generation,e.seq,e.operation='delete' FROM journal_entries e JOIN (SELECT d.bucket_id,CASE WHEN d.history_subject OR NOT (left(d.object_key,1)='~') THEN d.object_key ELSE ('~' || d.object_key) END AS slot_key,MAX(d.seq) AS seq FROM journal_entries d JOIN journal_snapshot_buckets b ON b.snapshot_id=$2 AND b.bucket_id=d.bucket_id AND b.included AND d.generation=b.generation AND d.seq<=b.watermark LEFT JOIN journal_snapshot_buckets p ON p.snapshot_id=$3 AND p.bucket_id=d.bucket_id WHERE d.operation IN ('put','delete') AND d.seq>COALESCE(p.watermark,0) GROUP BY d.bucket_id,CASE WHEN d.history_subject OR NOT (left(d.object_key,1)='~') THEN d.object_key ELSE ('~' || d.object_key) END) latest ON latest.bucket_id=e.bucket_id AND latest.seq=e.seq").bind(job).bind(cut).bind(parent)
}

pub(in super::super) fn current(
    job: Uuid,
    cut: Uuid,
    storage: Uuid,
    again: Uuid,
) -> Statement<'static> {
    sqlx::query("INSERT INTO journal_snapshot_work(snapshot_id,bucket_id,object_key,generation,seq,deleted) SELECT $1,c.bucket_id,c.object_key,c.generation,c.seq,c.deleted FROM journal_snapshot_current c JOIN journal_snapshot_buckets b ON b.snapshot_id=$2 AND b.bucket_id=c.bucket_id AND b.included AND b.generation=c.generation WHERE c.storage_id=$3 AND NOT c.deleted AND NOT EXISTS(SELECT 1 FROM journal_snapshot_work w WHERE w.snapshot_id=$4 AND w.bucket_id=c.bucket_id AND w.object_key=c.object_key)").bind(job).bind(cut).bind(storage).bind(again)
}

pub(in super::super) fn hot_items(
    job: Uuid,
    cut: Uuid,
    owner: Uuid,
    family: i64,
    storage: Uuid,
    again: Uuid,
) -> Statement<'static> {
    sqlx::query("INSERT INTO journal_snapshot_work(snapshot_id,bucket_id,object_key,generation,seq,deleted) SELECT $1,c.bucket_id,c.object_key,c.generation,c.seq,c.deleted FROM journal_snapshot_current c JOIN journal_snapshot_buckets b ON b.snapshot_id=$2 AND b.bucket_id=c.bucket_id AND b.included AND b.generation=c.generation JOIN journal_snapshot_members m ON m.owner=$3 AND m.family=$4 AND m.bucket_id=c.bucket_id AND m.seq=c.seq WHERE c.storage_id=$5 AND NOT EXISTS(SELECT 1 FROM journal_snapshot_work w WHERE w.snapshot_id=$6 AND w.bucket_id=c.bucket_id AND w.object_key=c.object_key)").bind(job).bind(cut).bind(owner).bind(family).bind(storage).bind(again)
}

pub(in super::super) fn scores(
    cut: Uuid,
    job: Uuid,
    storage: Uuid,
    parent: Uuid,
) -> Rows<'static, (Uuid, i64, i64, i64)> {
    sqlx::query_as("SELECT m.owner,m.family,CAST(SUM(m.encoded_bytes) AS BIGINT),CAST(SUM(CASE WHEN b.included AND m.generation=b.generation AND m.seq=COALESCE(w.seq,c.seq) THEN 0 ELSE m.encoded_bytes END) AS BIGINT) FROM journal_snapshot_refs r JOIN journal_snapshot_members m ON m.owner=r.owner AND m.family=r.page_no LEFT JOIN journal_snapshot_buckets b ON b.snapshot_id=$1 AND b.bucket_id=m.bucket_id LEFT JOIN journal_snapshot_work w ON w.snapshot_id=$2 AND w.bucket_id=m.bucket_id AND w.object_key=m.object_key LEFT JOIN journal_snapshot_current c ON c.storage_id=$3 AND c.bucket_id=m.bucket_id AND c.object_key=m.object_key WHERE r.snapshot_id=$4 GROUP BY m.owner,m.family").bind(cut).bind(job).bind(storage).bind(parent)
}

pub(in super::super) fn omit_deletes(job: Uuid, against: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE journal_snapshot_work SET output_row=FALSE WHERE snapshot_id=$1 AND deleted AND NOT EXISTS(SELECT 1 FROM journal_snapshot_refs r JOIN journal_snapshot_members m ON m.owner=r.owner AND m.family=r.page_no WHERE r.snapshot_id=$2 AND m.bucket_id=journal_snapshot_work.bucket_id AND m.object_key=journal_snapshot_work.object_key AND m.generation=journal_snapshot_work.generation AND m.seq<journal_snapshot_work.seq AND NOT m.deleted)").bind(job).bind(against)
}

pub(in super::super) fn pages(id: Uuid) -> Rows<'static, Part> {
    sqlx::query_as("SELECT p.owner,p.page_no,p.family,p.bucket_id,p.description,p.etag FROM journal_snapshot_refs r JOIN journal_snapshot_pages p ON p.owner=r.owner AND p.page_no=r.page_no WHERE r.snapshot_id=$1 ORDER BY r.position_no").bind(id)
}

pub(in super::super) fn reference(
    id: Uuid,
    pos: i64,
    owner: Uuid,
    page: i64,
) -> Statement<'static> {
    sqlx::query("INSERT INTO journal_snapshot_refs(snapshot_id,position_no,owner,page_no) VALUES($1,$2,$3,$4)").bind(id).bind(pos).bind(owner).bind(page)
}

pub(in super::super) fn items<'a>(
    job: Uuid,
    bucket: Uuid,
    after: Option<&'a str>,
    limit: i64,
    frame_limit: i64,
) -> Rows<'a, Item> {
    sqlx::query_as(
        "SELECT w.bucket_id,w.generation,w.seq,CAST(w.object_key AS text) AS object_key,w.deleted,
                CASE WHEN octet_length(COALESCE(d.encrypted,i.encrypted))<=$6
                  AND NOT EXISTS(SELECT 1 FROM journal_drafts x WHERE x.bucket_id=w.bucket_id AND x.seq=w.seq AND x.page>0)
                  AND NOT EXISTS(SELECT 1 FROM journal_snapshot_inputs x WHERE x.bucket_id=w.bucket_id AND x.seq=w.seq AND x.page>0)
                  THEN COALESCE(d.encrypted,i.encrypted) END AS input
         FROM (SELECT w.bucket_id,w.generation,w.seq,w.object_key,w.deleted FROM journal_snapshot_work w
                WHERE w.snapshot_id=$1 AND w.bucket_id=$2 AND w.object_key>=$3
                  AND ($4 OR w.object_key>$3) AND w.output_row
                ORDER BY w.object_key LIMIT $5) w
         LEFT JOIN journal_drafts d ON NOT w.deleted AND d.bucket_id=w.bucket_id AND d.seq=w.seq AND d.page=0
         LEFT JOIN journal_snapshot_inputs i ON NOT w.deleted AND d.page IS NULL AND i.bucket_id=w.bucket_id AND i.seq=w.seq AND i.page=0
         ORDER BY w.object_key",
    )
    .bind(job)
    .bind(bucket)
    .bind(after.unwrap_or_default())
    .bind(after.is_none())
    .bind(limit)
    .bind(frame_limit)
}

pub(in super::super) fn inputs(
    bucket: Uuid,
    seq: i64,
    page: i32,
    bucket2: Uuid,
    seq2: i64,
    page2: i32,
) -> Rows<'static, (i32, Vec<u8>)> {
    sqlx::query_as("SELECT page,encrypted FROM journal_drafts WHERE bucket_id=$1 AND seq=$2 AND page>$3 UNION ALL SELECT i.page,i.encrypted FROM journal_snapshot_inputs i WHERE i.bucket_id=$4 AND i.seq=$5 AND i.page>$6 AND NOT EXISTS(SELECT 1 FROM journal_drafts d WHERE d.bucket_id=i.bucket_id AND d.seq=i.seq AND d.page=i.page) ORDER BY page LIMIT 8").bind(bucket).bind(seq).bind(page).bind(bucket2).bind(seq2).bind(page2)
}

pub(in super::super) fn page<'a>(
    owner: Uuid,
    number: i64,
    family: i64,
    bucket: Uuid,
    desc: &'a Page,
    bytes: &'a [u8],
    size: i64,
) -> Statement<'a> {
    sqlx::query("INSERT INTO journal_snapshot_pages(owner,page_no,family,bucket_id,description,encrypted,byte_count) VALUES($1,$2,$3,$4,$5,$6,$7)").bind(owner).bind(number).bind(family).bind(bucket).bind(Json(desc)).bind(bytes).bind(size)
}

pub(in super::super) fn members() -> sqlx::QueryBuilder<sqlx::Postgres> {
    sqlx::QueryBuilder::new(
        "INSERT INTO journal_snapshot_members(owner,family,bucket_id,generation,seq,object_key,deleted,encoded_bytes) ",
    )
}

pub(in super::super) fn member_key(key: &str) -> &str {
    key
}

pub(in super::super) fn archive(bucket: Uuid, seqs: &[i64]) -> Statement<'_> {
    sqlx::query("INSERT INTO journal_snapshot_inputs(bucket_id,seq,page,encrypted) SELECT bucket_id,seq,page,encrypted FROM journal_drafts WHERE bucket_id=$1 AND seq=ANY($2) ON CONFLICT DO NOTHING").bind(bucket).bind(seqs)
}

pub(in super::super) fn hold(bucket: Uuid, seqs: &[i64]) -> Statement<'_> {
    sqlx::query("INSERT INTO journal_snapshot_holds(bucket_id,seq,storage_id,unit,address,block_key) SELECT bucket_id,seq,storage_id,unit,address,block_key FROM journal_holds WHERE bucket_id=$1 AND seq=ANY($2) ON CONFLICT DO NOTHING").bind(bucket).bind(seqs)
}

pub(in super::super) fn seal<'a>(
    manifest: &'a [u8],
    root: &'a [u8],
    checkpoint: Option<&'a [u8]>,
    job: Uuid,
) -> Statement<'a> {
    sqlx::query("UPDATE journal_snapshots SET manifest=$1,root_index=$2,manifest_size=$3,index_size=$4,checkpoint_body=$5,checkpoint_size=$6,state='prepared' WHERE id=$7 AND state='building'").bind(manifest).bind(root).bind(manifest.len() as i64).bind(root.len() as i64).bind(checkpoint).bind(checkpoint.map_or(root.len(), <[u8]>::len) as i64).bind(job)
}

pub(in super::super) fn blobs(job: Uuid) -> Rows<'static, (Vec<u8>, Vec<u8>, Vec<u8>)> {
    sqlx::query_as("SELECT manifest,root_index,COALESCE(checkpoint_body,root_index) FROM journal_snapshots WHERE id=$1").bind(job)
}

pub(in super::super) fn bytes(owner: Uuid, number: i64) -> Scalar<'static, Vec<u8>> {
    sqlx::query_scalar("SELECT encrypted FROM journal_snapshot_pages WHERE owner=$1 AND page_no=$2")
        .bind(owner)
        .bind(number)
}

pub(in super::super) fn receipt<'a>(
    etag: &'a str,
    version: Option<&'a str>,
    job: Uuid,
    page: i64,
) -> Statement<'a> {
    sqlx::query("UPDATE journal_snapshot_pages SET etag=$1,remote_version=$2,encrypted=NULL WHERE owner=$3 AND page_no=$4").bind(etag).bind(version).bind(job).bind(page)
}

pub(in super::super) fn manifest<'a>(
    etag: &'a str,
    version: Option<&'a str>,
    job: Uuid,
) -> Statement<'a> {
    sqlx::query("UPDATE journal_snapshots SET manifest_etag=$1,manifest_version=$2 WHERE id=$3")
        .bind(etag)
        .bind(version)
        .bind(job)
}

pub(in super::super) fn parent_etag(id: Uuid) -> Scalar<'static, String> {
    sqlx::query_scalar("SELECT index_etag FROM journal_snapshots WHERE id=$1").bind(id)
}

pub(in super::super) fn retire(grace: i64, id: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE journal_snapshots SET state='retained',gc_after=clock_timestamp()+($1::bigint*INTERVAL '1 second') WHERE id=$2 AND state='current'").bind(grace).bind(id)
}

pub(in super::super) fn activate<'a>(
    etag: &'a str,
    checkpoint: &'a str,
    version: Option<&'a str>,
    job: Uuid,
) -> Statement<'a> {
    sqlx::query("UPDATE journal_snapshots SET state='current',index_etag=$1,checkpoint_etag=$2,checkpoint_version=$3,manifest=NULL,root_index=NULL,checkpoint_body=NULL,confirmed_at=clock_timestamp() WHERE id=$4 AND state='prepared'").bind(etag).bind(checkpoint).bind(version).bind(job)
}

pub(in super::super) fn remove_values(storage: Uuid, cut: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_snapshot_current WHERE storage_id=$1 AND NOT EXISTS(SELECT 1 FROM journal_snapshot_buckets b WHERE b.snapshot_id=$2 AND b.bucket_id=journal_snapshot_current.bucket_id AND b.included AND b.generation=journal_snapshot_current.generation)").bind(storage).bind(cut)
}

pub(in super::super) fn remove_changes(storage: Uuid, cut: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_snapshot_current WHERE storage_id=$1 AND EXISTS(SELECT 1 FROM journal_snapshot_work w WHERE w.snapshot_id=$2 AND w.bucket_id=journal_snapshot_current.bucket_id AND w.object_key=journal_snapshot_current.object_key)").bind(storage).bind(cut)
}

pub(in super::super) fn values(storage: Uuid, cut: Uuid) -> Statement<'static> {
    sqlx::query("INSERT INTO journal_snapshot_current(storage_id,bucket_id,object_key,generation,seq,deleted) SELECT $1,bucket_id,object_key,generation,seq,deleted FROM journal_snapshot_work WHERE snapshot_id=$2 AND output_row").bind(storage).bind(cut)
}

pub(in super::super) fn dirty(job: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE journal_buckets SET dirty=TRUE WHERE EXISTS(SELECT 1 FROM journal_snapshot_buckets b WHERE b.snapshot_id=$1 AND b.bucket_id=journal_buckets.bucket_id AND NOT b.included AND b.generation=journal_buckets.generation)").bind(job)
}

pub(in super::super) fn stats(storage: Uuid, job: Uuid) -> Rows<'static, (i64, i64)> {
    sqlx::query_as("SELECT CAST(COALESCE(SUM(CASE WHEN m.deleted AND c.seq=m.seq THEN m.encoded_bytes ELSE 0 END),0) AS BIGINT),CAST(COALESCE(SUM(CASE WHEN c.seq=m.seq THEN 0 ELSE m.encoded_bytes END),0) AS BIGINT) FROM journal_snapshot_refs r JOIN journal_snapshot_members m ON m.owner=r.owner AND m.family=r.page_no LEFT JOIN journal_snapshot_current c ON c.bucket_id=m.bucket_id AND c.object_key=m.object_key AND c.generation=m.generation AND c.storage_id=$1 WHERE r.snapshot_id=$2").bind(storage).bind(job)
}

pub(in super::super) fn settle(
    job: Uuid,
    rev: i64,
    deleted: i64,
    invalid: i64,
    threshold: i64,
    covered: i64,
    bytes: i64,
    storage: Uuid,
) -> Statement<'static> {
    sqlx::query("UPDATE journal_stores SET snapshot_gc_error=NULL,snapshot_id=$1,snapshot_revision=$2,snapshot_delete_bytes=$3,snapshot_invalid_bytes=$4,snapshot_auto_due=snapshot_log_bytes>=$5+$6,snapshot_log_bytes=snapshot_log_bytes-$7 WHERE storage_id=$8").bind(job).bind(rev).bind(deleted).bind(invalid).bind(threshold).bind(covered).bind(bytes).bind(storage)
}

pub(in super::super) fn failed<'a>(retryable: bool, error: &'a str, id: Uuid) -> Statement<'a> {
    sqlx::query("UPDATE journal_snapshots SET attempts=attempts+1,retry_after=CASE WHEN $1 THEN clock_timestamp()+LEAST(attempts+1,20)*INTERVAL '15 seconds' END,state='failed',error_detail=$2 WHERE id=$3").bind(retryable).bind(error).bind(id)
}

pub(in super::super) fn status(
    storage: Uuid,
) -> Rows<'static, (Option<Uuid>, i64, i64, i64, i64, i64, i64, i64, i64)> {
    sqlx::query_as("SELECT s.snapshot_id,s.snapshot_revision,s.snapshot_log_bytes,s.snapshot_delete_bytes,s.snapshot_invalid_bytes,CAST(COALESCE((SELECT SUM(g.byte_count) FROM journal_snapshot_gc g WHERE g.storage_id=s.storage_id),0) AS BIGINT),CAST((SELECT COUNT(*) FROM journal_snapshot_refs r WHERE r.snapshot_id=s.snapshot_id) AS BIGINT),CAST((SELECT COUNT(*) FROM journal_entries e JOIN journal_buckets b ON b.bucket_id=e.bucket_id WHERE b.storage_id=s.storage_id) AS BIGINT),CAST((SELECT COUNT(*) FROM journal_snapshot_refs r JOIN journal_snapshot_members m ON m.owner=r.owner AND m.family=r.page_no WHERE r.snapshot_id=s.snapshot_id AND m.deleted) AS BIGINT) FROM journal_stores s WHERE s.storage_id=$1").bind(storage)
}

pub(in super::super) fn segments(
    storage: Uuid,
    epoch: Uuid,
    h: i64,
) -> Rows<'static, (Uuid, i64, String, Option<String>, i64)> {
    sqlx::query_as("SELECT id,first_seq,etag,object_version,byte_count FROM journal_files WHERE storage_id=$1 AND epoch=$2 AND last_seq<=$3 AND state='published' ORDER BY first_seq").bind(storage).bind(epoch).bind(h)
}

pub(in super::super) fn log_gc(id: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE journal_files SET state='gc' WHERE id=$1 AND state='published'").bind(id)
}

pub(in super::super) fn queue_gc<'a>(
    storage: Uuid,
    id: Uuid,
    page: i64,
    kind: &'a str,
    path: &'a str,
    etag: &'a str,
    version: Option<&'a str>,
    size: i64,
    grace: i64,
) -> Statement<'a> {
    sqlx::query("INSERT INTO journal_snapshot_gc(storage_id,object_id,page_no,kind,file_path,etag,remote_version,byte_count,reclaim_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,clock_timestamp()+($9::bigint*INTERVAL '1 second')) ON CONFLICT DO NOTHING").bind(storage).bind(id).bind(page).bind(kind).bind(path).bind(etag).bind(version).bind(size).bind(grace)
}

pub(in super::super) fn pinned(storage: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM journal_recoveries WHERE source_storage=$1 AND state IN ('preview','queued','verifying','claiming','importing','failed'))").bind(storage)
}

pub(in super::super) fn retained(
    storage: Uuid,
) -> Rows<
    'static,
    (
        Uuid,
        String,
        Option<String>,
        i64,
        Uuid,
        i64,
        String,
        Option<String>,
        i64,
    ),
> {
    sqlx::query_as("SELECT id,manifest_etag,manifest_version,manifest_size,epoch,revision,checkpoint_etag,checkpoint_version,checkpoint_size FROM journal_snapshots WHERE storage_id=$1 AND state='retained' AND gc_after<=clock_timestamp() ORDER BY revision LIMIT 8").bind(storage)
}

pub(in super::super) fn gone(id: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE journal_snapshots SET state='gone' WHERE id=$1 AND state='retained'")
        .bind(id)
}

pub(in super::super) fn unreferenced(
    storage: Uuid,
) -> Rows<'static, (Uuid, i64, String, Option<String>, i64)> {
    sqlx::query_as("SELECT p.owner,p.page_no,p.etag,p.remote_version,p.byte_count FROM journal_snapshot_pages p JOIN journal_snapshots j ON j.id=p.owner WHERE j.storage_id=$1 AND p.gc_state='live' AND p.etag IS NOT NULL AND NOT EXISTS(SELECT 1 FROM journal_snapshot_refs r WHERE r.owner=p.owner AND r.page_no=p.page_no) ORDER BY p.owner,p.page_no LIMIT 64").bind(storage)
}

pub(in super::super) fn page_pending(id: Uuid, page: i64) -> Statement<'static> {
    sqlx::query("UPDATE journal_snapshot_pages SET gc_state='pending' WHERE owner=$1 AND page_no=$2 AND gc_state='live'").bind(id).bind(page)
}

pub(in super::super) fn gc(storage: Uuid) -> Rows<'static, Garbage> {
    sqlx::query_as("SELECT storage_id,object_id,page_no,kind,file_path,etag,remote_version,byte_count FROM journal_snapshot_gc WHERE storage_id=$1 AND reclaim_at<=clock_timestamp() ORDER BY reclaim_at,object_id,page_no LIMIT 32").bind(storage)
}

pub(in super::super) fn log_gone(id: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE journal_files SET state='gone' WHERE id=$1 AND state='gc'").bind(id)
}

pub(in super::super) fn remove_parts(id: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_parts WHERE file_id=$1").bind(id)
}

pub(in super::super) fn remove_file_entries(id: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_file_entries WHERE file_id=$1").bind(id)
}

pub(in super::super) fn drop_drafts(storage: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_drafts WHERE EXISTS(SELECT 1 FROM journal_snapshot_buckets b JOIN journal_stores s ON s.snapshot_id=b.snapshot_id WHERE s.storage_id=$1 AND b.bucket_id=journal_drafts.bucket_id AND b.watermark>=journal_drafts.seq) AND NOT EXISTS(SELECT 1 FROM journal_file_entries m WHERE m.bucket_id=journal_drafts.bucket_id AND m.seq=journal_drafts.seq)").bind(storage)
}

pub(in super::super) fn drop_holds(storage: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_holds WHERE EXISTS(SELECT 1 FROM journal_snapshot_buckets b JOIN journal_stores s ON s.snapshot_id=b.snapshot_id WHERE s.storage_id=$1 AND b.bucket_id=journal_holds.bucket_id AND b.watermark>=journal_holds.seq) AND NOT EXISTS(SELECT 1 FROM journal_file_entries m WHERE m.bucket_id=journal_holds.bucket_id AND m.seq=journal_holds.seq)").bind(storage)
}

pub(in super::super) fn drop_entries(storage: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_entries WHERE EXISTS(SELECT 1 FROM journal_snapshot_buckets b JOIN journal_stores s ON s.snapshot_id=b.snapshot_id WHERE s.storage_id=$1 AND b.bucket_id=journal_entries.bucket_id AND b.watermark>=journal_entries.seq) AND NOT EXISTS(SELECT 1 FROM journal_file_entries m WHERE m.bucket_id=journal_entries.bucket_id AND m.seq=journal_entries.seq)").bind(storage)
}

pub(in super::super) fn page_gone(id: Uuid, page: i64) -> Statement<'static> {
    sqlx::query("UPDATE journal_snapshot_pages SET gc_state='gone' WHERE owner=$1 AND page_no=$2")
        .bind(id)
        .bind(page)
}

pub(in super::super) fn drop_members(id: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_snapshot_members WHERE owner=$1 AND NOT EXISTS(SELECT 1 FROM journal_snapshot_pages p WHERE p.owner=journal_snapshot_members.owner AND p.family=journal_snapshot_members.family AND p.gc_state<>'gone')").bind(id)
}

pub(in super::super) fn drop_inputs(storage: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_snapshot_inputs WHERE EXISTS(SELECT 1 FROM journal_buckets b WHERE b.storage_id=$1 AND b.bucket_id=journal_snapshot_inputs.bucket_id) AND NOT EXISTS(SELECT 1 FROM journal_snapshot_members m WHERE m.bucket_id=journal_snapshot_inputs.bucket_id AND m.seq=journal_snapshot_inputs.seq)").bind(storage)
}

pub(in super::super) fn drop_snap_holds(storage: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_snapshot_holds WHERE EXISTS(SELECT 1 FROM journal_buckets b WHERE b.storage_id=$1 AND b.bucket_id=journal_snapshot_holds.bucket_id) AND NOT EXISTS(SELECT 1 FROM journal_snapshot_members m WHERE m.bucket_id=journal_snapshot_holds.bucket_id AND m.seq=journal_snapshot_holds.seq)").bind(storage)
}

pub(in super::super) fn dequeue<'a>(s: Uuid, id: Uuid, k: &'a str, p: i64) -> Statement<'a> {
    sqlx::query("DELETE FROM journal_snapshot_gc WHERE storage_id=$1 AND object_id=$2 AND kind=$3 AND page_no=$4").bind(s).bind(id).bind(k).bind(p)
}
pub(in super::super) fn bucket_log(
    id: Uuid,
    again: Uuid,
    sign: i64,
    start: i64,
) -> Statement<'static> {
    sqlx::query("UPDATE journal_buckets SET confirmed_log_bytes=confirmed_log_bytes+COALESCE((SELECT SUM(m.encoded_bytes) FROM journal_file_entries m WHERE m.bucket_id=journal_buckets.bucket_id AND m.file_id=$1 AND m.byte_offset>=$4),0)*$2 WHERE bucket_id IN(SELECT bucket_id FROM journal_file_entries WHERE file_id=$3)").bind(id).bind(sign).bind(again).bind(start)
}
pub(in super::super) fn clear_usage(storage: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_snapshot_usage WHERE storage_id=$1").bind(storage)
}
pub(in super::super) fn usage(storage: Uuid, again: Uuid, job: Uuid) -> Statement<'static> {
    sqlx::query("INSERT INTO journal_snapshot_usage(storage_id,bucket_id,page_bytes,invalid_bytes) SELECT $1,m.bucket_id,SUM(m.encoded_bytes),SUM(CASE WHEN c.seq=m.seq THEN 0 ELSE m.encoded_bytes END) FROM journal_snapshot_refs r JOIN journal_snapshot_members m ON m.owner=r.owner AND m.family=r.page_no LEFT JOIN journal_snapshot_current c ON c.storage_id=$2 AND c.bucket_id=m.bucket_id AND c.object_key=m.object_key AND c.generation=m.generation WHERE r.snapshot_id=$3 GROUP BY m.bucket_id").bind(storage).bind(again).bind(job)
}
pub(in super::super) fn waste(storage: Uuid) -> Scalar<'static, i64> {
    sqlx::query_scalar("SELECT CAST(COALESCE(SUM(CASE WHEN COALESCE(g.journal_mode,0)=1 THEN COALESCE(u.invalid_bytes,0) ELSE b.confirmed_log_bytes+COALESCE(u.page_bytes,0) END),0) AS BIGINT) FROM journal_buckets b LEFT JOIN journal_snapshot_usage u ON u.storage_id=b.storage_id AND u.bucket_id=b.bucket_id LEFT JOIN bucket_change_gates g ON g.bucket_id=b.bucket_id WHERE b.storage_id=$1").bind(storage)
}
pub(in super::super) fn retry_due(id: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT retry_after IS NOT NULL AND retry_after<=clock_timestamp() FROM journal_snapshots WHERE id=$1").bind(id)
}
pub(in super::super) fn gc_failure<'a>(
    error: &'a str,
    storage: Uuid,
    token: Uuid,
) -> Statement<'a> {
    sqlx::query(
        "UPDATE journal_stores SET snapshot_gc_error=$1 WHERE storage_id=$2 AND snapshot_token=$3",
    )
    .bind(error)
    .bind(storage)
    .bind(token)
}
pub(in super::super) fn gc_error(storage: Uuid) -> Scalar<'static, Option<String>> {
    sqlx::query_scalar("SELECT snapshot_gc_error FROM journal_stores WHERE storage_id=$1")
        .bind(storage)
}
pub(in super::super) fn abandoned(id: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE journal_snapshots SET state='gone',manifest=NULL,root_index=NULL WHERE id=$1 AND state='prepared'").bind(id)
}
pub(in super::super) fn abandoned_manifest(
    id: Uuid,
) -> Rows<'static, (String, Option<String>, i64)> {
    sqlx::query_as("SELECT manifest_etag,manifest_version,manifest_size FROM journal_snapshots WHERE id=$1 AND manifest_etag IS NOT NULL").bind(id)
}
pub(in super::super) fn reopened(id: Uuid) -> Scalar<'static, Uuid> {
    sqlx::query_scalar("SELECT b.bucket_id FROM journal_snapshot_buckets b JOIN bucket_change_gates g ON g.bucket_id=b.bucket_id JOIN journal_buckets j ON j.bucket_id=b.bucket_id WHERE b.snapshot_id=$1 AND NOT b.included AND b.generation=j.generation AND g.journal_mode=1 ORDER BY b.bucket_id").bind(id)
}
pub(in super::super) fn prune_pages(id: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_snapshot_pages WHERE owner=$1 AND gc_state='gone' AND NOT EXISTS(SELECT 1 FROM journal_snapshot_members m WHERE m.owner=journal_snapshot_pages.owner AND m.family=journal_snapshot_pages.page_no)").bind(id)
}
pub(in super::super) fn prune_log(id: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_files WHERE id=$1 AND state='gone' AND NOT EXISTS(SELECT 1 FROM journal_dictionary d WHERE d.first_file=journal_files.id)").bind(id)
}
pub(in super::super) fn prune_job(id: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM journal_snapshots WHERE id=$1 AND state='gone' AND NOT EXISTS(SELECT 1 FROM journal_snapshot_pages p WHERE p.owner=journal_snapshots.id) AND NOT EXISTS(SELECT 1 FROM journal_snapshot_gc g WHERE g.object_id=journal_snapshots.id) AND NOT EXISTS(SELECT 1 FROM journal_snapshot_buckets b WHERE b.snapshot_id=journal_snapshots.id)").bind(id)
}
