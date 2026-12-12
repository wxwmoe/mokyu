use super::*;
use crate::model::{node_work as work, session::Run};

#[derive(sqlx::FromRow)]
pub(crate) struct Batch {
    pub credential_generation: i64,
    pub boot_id: Uuid,
    pub fence: Uuid,
    pub request_hash: Vec<u8>,
    pub task_id: Option<Uuid>,
    pub token: Uuid,
    pub maintenance_token: Uuid,
    pub plan: Option<sqlx::types::Json<work::Plan>>,
    pub storage_encrypted: Option<Vec<u8>>,
    pub valid_for_ms: i64,
    pub result_hash: Option<Vec<u8>>,
}

pub(crate) fn writable() -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT NOT maintenance FROM mokyu_meta WHERE singleton FOR SHARE")
}

pub(crate) fn task_write(id: Uuid) -> Rows<'static, (bool, bool)> {
    sqlx::query_as("SELECT task_type='storage_migration',COALESCE(detail->>'operation'='replication',false) FROM tasks WHERE id=$1")
        .bind(id)
}

pub(crate) fn batch(node: Uuid, operation: Uuid) -> Rows<'static, Batch> {
    sqlx::query_as("SELECT credential_generation,boot_id,fence,request_hash,task_id,token,maintenance_token,plan,storage_encrypted,GREATEST(0,(extract(epoch FROM(expires_at-clock_timestamp()))*1000)::bigint) AS valid_for_ms,result_hash FROM node_work WHERE node_id=$1 AND operation_id=$2 FOR UPDATE")
        .bind(node).bind(operation)
}

pub(crate) fn insert<'a>(
    node: &'a NodeState,
    input: &'a work::Exchange,
    hash: &'a [u8],
    task: Option<Uuid>,
    token: Uuid,
    maintenance: Uuid,
    plan: Option<&'a work::Plan>,
    storage: Option<&'a [u8]>,
) -> Statement<'a> {
    sqlx::query("INSERT INTO node_work(node_id,operation_id,credential_generation,boot_id,fence,request_hash,task_id,token,maintenance_token,plan,storage_encrypted,expires_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,clock_timestamp()+interval '60 seconds')")
        .bind(node.node_id).bind(input.operation).bind(node.credential_generation).bind(input.run.boot).bind(input.run.fence).bind(hash).bind(task).bind(token).bind(maintenance).bind(plan.map(sqlx::types::Json)).bind(storage)
}

pub(crate) fn cleanup(node: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM node_work WHERE node_id=$1 AND operation_id IN (SELECT operation_id FROM node_work WHERE node_id=$1 AND expires_at<clock_timestamp()-interval '24 hours' ORDER BY expires_at LIMIT 128)").bind(node)
}

pub(crate) fn active(node: Uuid) -> Scalar<'static, i64> {
    sqlx::query_scalar("SELECT count(*) FROM node_work WHERE node_id=$1 AND plan IS NOT NULL AND result_hash IS NULL AND expires_at>clock_timestamp()").bind(node)
}

pub(crate) fn task(
    id: Uuid,
    token: Uuid,
    node: Uuid,
) -> Rows<'static, (String, Value, Option<Uuid>)> {
    sqlx::query_as("SELECT task_type,detail,parent_task_id FROM tasks WHERE id=$1 AND lease_token=$2 AND lease_node_id=$3 AND (execution_scope<>'node' OR target_node_id=$3 OR (task_type='upload' AND detail->>'operation' IN ('cache','cdc'))) AND state='running' AND lease_expires_at>clock_timestamp() FOR UPDATE").bind(id).bind(token).bind(node)
}

pub(crate) fn task_lease(id: Uuid, token: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE tasks SET lease_expires_at=clock_timestamp()+interval '60 seconds' WHERE id=$1 AND lease_token=$2 AND state='running'").bind(id).bind(token)
}

pub(crate) fn metadata_progress(id: Uuid, token: Uuid, count: i64) -> Statement<'static> {
    sqlx::query("UPDATE tasks SET processed=processed+$3 WHERE id=$1 AND lease_token=$2 AND state='running'").bind(id).bind(token).bind(count)
}

pub(crate) fn result<'a>(node: Uuid, operation: Uuid, hash: &'a [u8]) -> Statement<'a> {
    sqlx::query("UPDATE node_work SET result_hash=$3,plan=CASE WHEN plan->>'action' IN ('external_test','external_transfer','scan_transfer') THEN NULL ELSE plan END,storage_encrypted=CASE WHEN plan->>'action' IN ('external_test','external_transfer','scan_transfer') THEN NULL ELSE storage_encrypted END,expires_at=clock_timestamp() WHERE node_id=$1 AND operation_id=$2 AND result_hash IS NULL").bind(node).bind(operation).bind(hash)
}

pub(crate) fn finish(
    task: Uuid,
    token: Uuid,
    count: i64,
    complete: bool,
    error: Option<&str>,
) -> Statement<'_> {
    sqlx::query("WITH changed AS (UPDATE tasks SET processed=processed+$3,state=CASE WHEN $5::text='backend_io_failed' AND task_type='storage_migration' AND detail ? 'job' AND (SELECT deployment_mode FROM mokyu_meta WHERE singleton)='single_control' THEN 'queued' WHEN $5::text IS NOT NULL THEN 'failed' WHEN $4 THEN 'completed' ELSE 'queued' END,error=$5,lease_node_id=NULL,lease_token=NULL,lease_expires_at=NULL,updated_at=clock_timestamp() WHERE id=$1 AND lease_token=$2 AND state IN ('running','completed') RETURNING parent_task_id,state) UPDATE tasks SET state='failed',error=$5,updated_at=clock_timestamp() WHERE $5::text IS NOT NULL AND id=(SELECT parent_task_id FROM changed WHERE state='failed') AND state IN ('queued','running')").bind(task).bind(token).bind(count).bind(complete).bind(error)
}

pub(crate) fn physical_active(location: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM node_work w WHERE w.result_hash IS NULL AND w.expires_at>clock_timestamp() AND (w.plan->>'location'=$1::uuid::text OR w.plan->'source'->>'location_id'=$1::uuid::text OR EXISTS(SELECT 1 FROM jsonb_array_elements(w.plan->'items') i WHERE i->>'location'=$1::uuid::text OR i->'source'->>'location_id'=$1::uuid::text) OR EXISTS(SELECT 1 FROM jsonb_array_elements(w.plan->'batch'->'sources') s WHERE s->'chunk'->>'location_id'=$1::uuid::text OR s->'pack'->>'location_id'=$1::uuid::text) OR EXISTS(SELECT 1 FROM jsonb_array_elements(w.plan->'batch'->'chunks') c WHERE c->>'location'=$1::uuid::text) OR EXISTS(SELECT 1 FROM jsonb_array_elements(w.plan->'batch'->'packs') p WHERE p->>'location'=$1::uuid::text)))").bind(location)
}

pub(crate) fn sweep_pending() -> Scalar<'static, bool> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM tasks WHERE task_type='sweep' AND detail->>'dry_run'='false' AND state IN ('queued','running')) OR EXISTS(SELECT 1 FROM node_work WHERE result_hash IS NULL AND expires_at>clock_timestamp() AND plan->>'action'='sweep_delete')",
    )
}

pub(crate) fn sweep_drained(task: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM stream_leases WHERE expires_at>clock_timestamp()) AND NOT EXISTS(SELECT 1 FROM node_native_work WHERE result_hash IS NULL AND expires_at>clock_timestamp()) AND NOT EXISTS(SELECT 1 FROM node_work WHERE task_id<>$1 AND plan IS NOT NULL AND result_hash IS NULL AND expires_at>clock_timestamp())")
        .bind(task)
}

pub(crate) fn live_permits(tokens: &[Uuid]) -> Scalar<'_, bool> {
    sqlx::query_scalar("SELECT count(*)=cardinality($1) FROM storage_permits WHERE token=ANY($1) AND expires_at>clock_timestamp()").bind(tokens)
}

pub(crate) fn release_permits(tokens: &[Uuid]) -> Statement<'_> {
    sqlx::query("DELETE FROM storage_permits WHERE token=ANY($1)").bind(tokens)
}

pub(crate) fn renew<'a>(
    node: &'a NodeState,
    run: Run,
    ids: &'a [Uuid],
    release: bool,
) -> Rows<'a, (Uuid, i64)> {
    sqlx::query_as(
        "WITH leases AS (
            SELECT node_id,operation_id,ARRAY[token,maintenance_token] || ARRAY(
                SELECT id::uuid FROM jsonb_array_elements_text(plan->'source_permits') id
            ) AS tokens FROM node_work WHERE node_id=$1 AND token=ANY($5)
         ), owned AS (
            UPDATE node_work w SET expires_at=clock_timestamp()+
                CASE WHEN $6 THEN interval '0 seconds' ELSE interval '60 seconds' END
            FROM leases l WHERE w.node_id=l.node_id AND w.operation_id=l.operation_id
              AND w.credential_generation=$2 AND w.boot_id=$3 AND w.fence=$4
              AND w.token=ANY($5) AND w.expires_at>clock_timestamp() AND w.result_hash IS NULL
              AND ($6 OR (
                EXISTS(SELECT 1 FROM tasks t WHERE t.id=w.task_id AND t.state='running'
                    AND t.lease_token=w.token AND t.lease_node_id=$1 AND t.lease_expires_at>clock_timestamp())
                AND (w.plan->>'action'<>'upload_raw' OR NOT EXISTS(
                    SELECT 1 FROM jsonb_array_elements(w.plan->'items') i WHERE NOT EXISTS(
                        SELECT 1 FROM tasks t WHERE t.id=(i->>'task')::uuid AND t.state='running'
                          AND t.lease_token=w.token AND t.lease_node_id=$1 AND t.lease_expires_at>clock_timestamp())))
                AND (w.plan->>'action'='external_test'
                    OR w.plan->>'action'='external_transfer' AND w.plan->'options'->>'target_external'='true'
                    OR (SELECT count(*) FROM storage_permits p WHERE p.token=ANY(l.tokens)
                        AND p.expires_at>clock_timestamp())=cardinality(l.tokens))))
            RETURNING w.token,w.task_id,w.expires_at,w.plan,l.tokens
         ), permits AS (
            UPDATE storage_permits p SET expires_at=o.expires_at FROM owned o WHERE p.token=ANY(o.tokens)
         ), tasks AS (
            UPDATE tasks t SET lease_expires_at=o.expires_at FROM owned o
            WHERE t.lease_token=o.token AND t.lease_node_id=$1 AND (t.id=o.task_id OR
                (o.plan->>'action'='upload_raw' AND EXISTS(
                    SELECT 1 FROM jsonb_array_elements(o.plan->'items') i WHERE i->>'task'=t.id::text)))
         ), uploads AS (
            UPDATE raw_uploads u SET lease_expires_at=o.expires_at FROM owned o
            WHERE u.token=o.token AND u.node_id=$1 AND u.lease_expires_at>clock_timestamp()
         ) SELECT token,CASE WHEN $6 THEN 0 ELSE 60000 END::bigint FROM owned",
    )
        .bind(node.node_id).bind(node.credential_generation).bind(run.boot).bind(run.fence).bind(ids).bind(release)
}

pub(crate) fn pending(node: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM tasks t CROSS JOIN mokyu_meta m WHERE ((t.task_type='upload' AND t.detail->>'operation'='cache') OR (t.task_type='upload' AND t.detail->>'operation' IN ('cdc','deduplicate') AND NOT m.maintenance AND (NOT EXISTS(SELECT 1 FROM raw_processing w WHERE w.token=t.id) OR EXISTS(SELECT 1 FROM raw_processing w WHERE w.token=t.id AND w.next_attempt_at<=clock_timestamp())) OR t.task_type='sweep' OR t.task_type IN ('rewrite','pack','unpack','storage_migration') AND NOT m.maintenance AND NOT EXISTS(SELECT 1 FROM maintenance_controls c WHERE c.policy=CASE WHEN t.task_type='pack' THEN t.detail->>'policy' ELSE t.task_type END AND c.paused) OR t.task_type='gc' AND NOT m.maintenance AND NOT m.gc_paused OR t.task_type='cleanup' AND t.detail->>'storage_id' IS NOT NULL AND NOT EXISTS(SELECT 1 FROM maintenance_controls c WHERE c.policy='cleanup' AND c.paused) OR t.task_type='integrity' AND (t.detail->>'operation'='external_test' OR t.detail ? 'source_operation' OR (t.detail->>'mode' IN ('head','full') AND t.detail->>'phase' IN ('raw','chunks'))) AND NOT EXISTS(SELECT 1 FROM maintenance_controls c WHERE c.policy='integrity' AND c.paused))) AND (t.state='queued' OR (t.state='paused' AND EXISTS(SELECT 1 FROM redundancy_links rl WHERE rl.id=t.id AND rl.state='idle' AND (rl.next_reconcile_at<=now() OR EXISTS(SELECT 1 FROM transfer_changes rc WHERE rc.task_id=rl.id)))) OR (t.state='failed' AND (t.detail->>'operation' IN ('cdc','deduplicate','cache','native') OR EXISTS(SELECT 1 FROM redundancy_links rl WHERE rl.id=t.id AND rl.state<>'paused')) AND t.updated_at<clock_timestamp()-interval '30 seconds') OR (t.state='running' AND t.lease_expires_at<clock_timestamp())) AND (t.detail->>'operation' IS DISTINCT FROM 'cdc' OR t.state<>'queued' OR NOT t.detail ? 'node_conversion' OR t.updated_at<clock_timestamp()-interval '1 second') AND t.detail->>'role' IS DISTINCT FROM 'parent' AND ((t.execution_scope='node' AND t.target_node_id=$1) OR (t.execution_scope<>'node' AND EXISTS(SELECT 1 FROM nodes n WHERE n.id=$1 AND n.enabled AND n.role IN ('worker','node'))))) OR EXISTS(SELECT 1 FROM raw_processing w JOIN streams s ON s.id=w.stream_id JOIN raw_sources r ON r.id=w.source_id JOIN storages st ON st.id=r.storage_id CROSS JOIN mokyu_meta m WHERE EXISTS(SELECT 1 FROM nodes n WHERE n.id=$1 AND n.enabled AND n.role IN ('worker','node')) AND NOT m.maintenance AND st.enabled AND st.type IN ('s3','mokyu') AND r.medium='shared' AND r.state='ready' AND NOT EXISTS(SELECT 1 FROM raw_uploads u WHERE u.source_id=r.id) AND s.state<>'writing' AND w.next_attempt_at<=clock_timestamp() AND (w.token IS NULL OR w.lease_expires_at IS NULL OR w.lease_expires_at<clock_timestamp()) AND NOT EXISTS(SELECT 1 FROM tasks t WHERE t.id=w.token AND t.state IN ('queued','running','paused','failed')))").bind(node)
}

pub(crate) fn upload(source: Id) -> Scalar<'static, Option<String>> {
    sqlx::query_scalar("SELECT upload_id FROM raw_sources WHERE id=$1").bind(source)
}

pub(in super::super) fn defer_delete(file: crate::model::maintenance::GcFile<'_>) -> Statement<'_> {
    use crate::model::maintenance::GcFile;
    let (table, column, id) = match file {
        GcFile::Encoding(id) => ("chunk_encodings", "encoding_id", id),
        GcFile::Pack(id) => ("packs", "id", id),
        GcFile::Raw(id) => ("raw_sources", "id", id),
        GcFile::Staging(storage, key) => {
            return sqlx::query("UPDATE staging_objects SET gc_retry_at=clock_timestamp()+interval '30 seconds' WHERE storage_id=$1 AND object_key=$2").bind(storage).bind(key);
        }
    };
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {table} SET gc_retry_at=clock_timestamp()+interval '30 seconds' WHERE {column}=$1"
    )))
    .bind(id)
}

pub(in super::super) fn gc_cursor(storage: Uuid) -> Scalar<'static, i16> {
    sqlx::query_scalar("SELECT gc_next_kind FROM storages WHERE id=$1").bind(storage)
}

pub(in super::super) fn set_gc_cursor(storage: Uuid, first: i16, next: i16) -> Statement<'static> {
    sqlx::query("UPDATE storages SET gc_next_kind=$1 WHERE id=$2 AND gc_next_kind=$3")
        .bind(next)
        .bind(storage)
        .bind(first)
}

pub(crate) fn staging(storage: Uuid, maximum: i64) -> Rows<'static, (String,)> {
    sqlx::query_as("SELECT s.object_key FROM staging_objects s WHERE s.storage_id=$1 AND s.created_at<clock_timestamp()-interval '5 minutes' AND NOT EXISTS(SELECT 1 FROM pending_uploads p WHERE p.staging_storage_id=s.storage_id AND p.staging_object_key=s.object_key) AND NOT EXISTS(SELECT 1 FROM fragments f WHERE f.staging_storage_id=s.storage_id AND f.staging_object_key=s.object_key) AND NOT EXISTS(SELECT 1 FROM uploads u WHERE u.staging_storage_id=s.storage_id AND u.staging_object_key=s.object_key) AND NOT EXISTS(SELECT 1 FROM multipart_tails t JOIN upload_staging j ON j.upload_id=t.upload_id WHERE j.storage_id=s.storage_id AND t.object_key=s.object_key) AND (s.gc_retry_at IS NULL OR s.gc_retry_at<=clock_timestamp()) ORDER BY COALESCE(s.gc_retry_at,s.created_at),s.object_key LIMIT $2 FOR UPDATE OF s SKIP LOCKED").bind(storage).bind(maximum)
}

pub(crate) fn remove_staging(storage: Uuid, key: &str) -> Statement<'_> {
    sqlx::query("DELETE FROM staging_objects s WHERE s.storage_id=$1 AND s.object_key=$2 AND NOT EXISTS(SELECT 1 FROM pending_uploads p WHERE p.staging_storage_id=s.storage_id AND p.staging_object_key=s.object_key) AND NOT EXISTS(SELECT 1 FROM fragments f WHERE f.staging_storage_id=s.storage_id AND f.staging_object_key=s.object_key) AND NOT EXISTS(SELECT 1 FROM uploads u WHERE u.staging_storage_id=s.storage_id AND u.staging_object_key=s.object_key) AND NOT EXISTS(SELECT 1 FROM multipart_tails t JOIN upload_staging j ON j.upload_id=t.upload_id WHERE j.storage_id=s.storage_id AND t.object_key=s.object_key)").bind(storage).bind(key)
}
