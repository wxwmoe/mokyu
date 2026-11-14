use super::super::Backend;
use super::{Rows, Scalar, Statement};
use crate::{
    authorization::Principal,
    cluster::NodeState,
    content::codec::Key,
    model::{Error, session::Run, storage_cluster::*},
};
use anyhow::{Result, ensure};
use sqlx::types::Json;
use uuid::Uuid;

pub(in super::super) type Tx<'a> = sqlx::Transaction<'a, sqlx::MySql>;
type ClusterRow = (Uuid, String, i64, Json<Policy>, Json<Manifest>);
type DeviceRow = (Uuid, Uuid, Option<Uuid>, i64, Json<Announcement>);

pub(in super::super) async fn begin_sample(backend: &Backend) -> Result<Tx<'_>> {
    let mut tx = super::node_registry::begin(backend).await?;
    check_mode(&mut tx).await?;
    Ok(tx)
}

pub(in super::super) async fn begin_view(backend: &Backend) -> Result<Tx<'_>> {
    super::node_registry::epoch(backend)?;
    let mut connection = backend.pool.acquire().await?;
    super::inventory_isolation()
        .execute(&mut *connection)
        .await?;
    let mut tx = sqlx::Transaction::begin(connection, None).await?;
    backend.fence_control(&mut tx).await?;
    check_mode(&mut tx).await?;
    Ok(tx)
}

async fn check_mode(tx: &mut Tx<'_>) -> Result<()> {
    let mode: String = sqlx::query_scalar("SELECT deployment_mode FROM mokyu_meta WHERE id=1")
        .fetch_one(&mut **tx)
        .await?;
    ensure!(
        matches!(mode.as_str(), "single_control" | "cluster"),
        Error::NodeInactive
    );
    Ok(())
}

pub(in super::super) async fn begin(backend: &Backend) -> Result<Tx<'_>> {
    let mut tx = begin_sample(backend).await?;
    // Topology changes share one lock; capacity samples lock their device row.
    sqlx::query("UPDATE storage_cluster_lock SET id=id WHERE id=1")
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

pub(in super::super) async fn admin(tx: &mut Tx<'_>, principal: &Principal) -> Result<()> {
    ensure!(
        super::validate_identity(principal, &mut **tx, true).await?,
        s3s::s3_error!(AccessDenied)
    );
    Ok(())
}

pub(in super::super) async fn authenticate(
    tx: &mut Tx<'_>,
    node: &NodeState,
    key: &Key,
    run: Run,
) -> Result<()> {
    super::super::node_registry::authenticated(tx, node, key).await?;
    super::super::node_registry::validate_run(tx, node, run).await?;
    Ok(())
}

pub(in super::super) async fn node_active(tx: &mut Tx<'_>, id: Uuid) -> Result<bool> {
    let row: Option<(bool, Option<Json<serde_json::Value>>)> =
        sqlx::query_as("SELECT enabled,run_state FROM nodes WHERE id=?")
            .bind(id)
            .fetch_optional(&mut **tx)
            .await?;
    let Some((true, Some(state))) = row else {
        return Ok(false);
    };
    Ok(state["closed"] == false
        && state["expires"]
            .as_str()
            .and_then(|s| s.parse::<chrono::DateTime<chrono::Utc>>().ok())
            .is_some_and(|time| time > chrono::Utc::now()))
}

pub(in super::super) fn deployment() -> Scalar<'static, Uuid> {
    sqlx::query_scalar("SELECT deployment_id FROM mokyu_meta WHERE id=1")
}

pub(in super::super) async fn targets(
    backend: &Backend,
    tx: &mut Tx<'_>,
    cluster: Option<Uuid>,
    media: Option<Uuid>,
    locked: bool,
) -> Result<Vec<Target>> {
    type Row = (
        Uuid,
        Uuid,
        i64,
        Json<Announcement>,
        bool,
        i64,
        Option<Vec<u8>>,
        Option<Json<super::super::node_registry::Lease>>,
    );
    let control = super::node_registry::epoch(backend)?;
    let rows: Vec<Row> = if locked {
        let mut ids: Vec<Uuid> = sqlx::query_scalar("SELECT node_id FROM storage_devices WHERE cluster_id <=> ? AND (? IS NULL OR media_id=?) ORDER BY media_id LIMIT 257")
            .bind(cluster).bind(media).bind(media).fetch_all(&mut **tx).await?;
        ensure!(
            ids.len() <= MEMBER_LIMIT,
            "storage cluster has too many devices"
        );
        ids.sort_unstable();
        ids.dedup();
        if ids.is_empty() {
            return Ok(vec![]);
        }
        // Announcements lock node identity before device state; preserve that order.
        let mut query = sqlx::QueryBuilder::<sqlx::MySql>::new(
            "SELECT id,enabled,credential_generation,credential_encrypted,run_state FROM nodes WHERE role='storage' AND id IN (",
        );
        let mut values = query.separated(",");
        for id in ids {
            values.push_bind(id);
        }
        query.push(") ORDER BY id LOCK IN SHARE MODE");
        type NodeRow = (
            Uuid,
            bool,
            i64,
            Option<Vec<u8>>,
            Option<Json<super::super::node_registry::Lease>>,
        );
        let nodes = query
            .build_query_as::<NodeRow>()
            .fetch_all(&mut **tx)
            .await?;
        let mut nodes: std::collections::HashMap<_, _> = nodes
            .into_iter()
            .map(|(id, enabled, generation, credential, run)| {
                (id, (enabled, generation, credential, run))
            })
            .collect();
        let devices: Vec<(Uuid, Uuid, i64, Json<Announcement>)> = sqlx::query_as("SELECT media_id,node_id,observed_at,announcement FROM storage_devices WHERE cluster_id <=> ? AND (? IS NULL OR media_id=?) ORDER BY media_id LIMIT 257 LOCK IN SHARE MODE")
            .bind(cluster).bind(media).bind(media).fetch_all(&mut **tx).await?;
        let mut rows = Vec::with_capacity(devices.len());
        for (id, node, observed, announcement) in devices {
            let (enabled, generation, credential, run) =
                nodes.remove(&node).ok_or(Error::OperationAborted)?;
            rows.push((
                id,
                node,
                observed,
                announcement,
                enabled,
                generation,
                credential,
                run,
            ));
        }
        rows
    } else {
        sqlx::query_as("SELECT d.media_id,d.node_id,d.observed_at,d.announcement,n.enabled,n.credential_generation,n.credential_encrypted,n.run_state FROM storage_devices d JOIN nodes n ON n.id=d.node_id AND n.role='storage' WHERE d.cluster_id <=> ? AND (? IS NULL OR d.media_id=?) ORDER BY d.media_id LIMIT 257")
            .bind(cluster).bind(media).bind(media).fetch_all(&mut **tx).await?
    };
    ensure!(
        rows.len() <= MEMBER_LIMIT,
        "storage cluster has too many devices"
    );
    Ok(rows
        .into_iter()
        .map(|row| {
            let run = row
                .7
                .and_then(|lease| lease.storage_run(control))
                .filter(|_| row.4);
            Target {
                device: Device {
                    media_id: row.0,
                    node_id: row.1,
                    cluster_id: cluster,
                    observed_at: row.2,
                    announcement: row.3.0,
                },
                run: run.map(|(run, _)| run),
                expires: run.map_or(0, |(_, expires)| expires),
                generation: row.5,
                credential: row.6,
            }
        })
        .collect())
}

pub(in super::super) fn clusters() -> Rows<'static, ClusterRow> {
    sqlx::query_as(
        "SELECT id,name,revision,policy,manifest FROM storage_clusters ORDER BY name,id LIMIT 257",
    )
}

#[cfg(test)]
#[tokio::test]
#[ignore = "requires an isolated initialized MySQL or MariaDB storage cluster"]
async fn allocation_waits_for_node_before_locking_device() -> Result<()> {
    use std::{sync::Arc, time::Duration};
    let backend = Arc::new(super::storage_payload::test_backend().await?);
    let (media, node, cluster): (Uuid, Uuid, Uuid) = sqlx::query_as("SELECT media_id,node_id,cluster_id FROM storage_devices WHERE cluster_id IS NOT NULL ORDER BY media_id LIMIT 1")
        .fetch_one(&backend.pool).await?;
    let mut announcement = super::node_registry::begin(&backend).await?;
    super::node_registry::node(node)
        .fetch_one(&mut *announcement)
        .await?;
    let other = backend.clone();
    let (started, waiting) = tokio::sync::oneshot::channel();
    let mut allocation = tokio::spawn(async move {
        let mut tx = super::storage_payload::begin(&other).await?;
        let _ = started.send(());
        let rows = targets(&other, &mut tx, Some(cluster), None, true).await?;
        tx.commit().await?;
        Ok::<_, anyhow::Error>(rows.len())
    });
    waiting.await?;
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut allocation)
            .await
            .is_err()
    );
    tokio::time::timeout(
        Duration::from_secs(2),
        device_for_update(media).fetch_one(&mut *announcement),
    )
    .await??;
    announcement.commit().await?;
    assert!(tokio::time::timeout(Duration::from_secs(2), allocation).await??? > 0);
    Ok(())
}

pub(in super::super) fn cluster(id: Uuid) -> Rows<'static, ClusterRow> {
    sqlx::query_as("SELECT id,name,revision,policy,manifest FROM storage_clusters WHERE id=?")
        .bind(id)
}

pub(in super::super) fn devices() -> Rows<'static, DeviceRow> {
    sqlx::query_as(
        "SELECT media_id,node_id,cluster_id,observed_at,announcement FROM storage_devices ORDER BY media_id LIMIT 1025",
    )
}

pub(in super::super) fn device(id: Uuid) -> Rows<'static, DeviceRow> {
    sqlx::query_as("SELECT media_id,node_id,cluster_id,observed_at,announcement FROM storage_devices WHERE media_id=?").bind(id)
}

pub(in super::super) fn device_for_update(id: Uuid) -> Rows<'static, DeviceRow> {
    sqlx::query_as("SELECT media_id,node_id,cluster_id,observed_at,announcement FROM storage_devices WHERE media_id=? FOR UPDATE").bind(id)
}

pub(in super::super) fn node_media(id: Uuid) -> Scalar<'static, Uuid> {
    sqlx::query_scalar("SELECT media_id FROM storage_devices WHERE node_id=?").bind(id)
}

pub(in super::super) fn insert(value: &Cluster) -> Statement<'_> {
    sqlx::query("INSERT INTO storage_clusters(id,name,revision,policy,manifest) VALUES(?,?,?,?,?)")
        .bind(value.id)
        .bind(&value.name)
        .bind(value.revision)
        .bind(Json(&value.policy))
        .bind(Json(&value.manifest))
}

pub(in super::super) fn save(value: &Cluster) -> Statement<'_> {
    sqlx::query("UPDATE storage_clusters SET name=?,revision=?,policy=?,manifest=? WHERE id=? AND revision=?")
        .bind(&value.name).bind(value.revision).bind(Json(&value.policy)).bind(Json(&value.manifest)).bind(value.id).bind(value.revision-1)
}

pub(in super::super) fn history<'a>(value: &'a Cluster, hash: &'a str) -> Statement<'a> {
    sqlx::query(
        "INSERT INTO storage_cluster_history(cluster_id,revision,manifest,digest) VALUES(?,?,?,?)",
    )
    .bind(value.id)
    .bind(value.revision)
    .bind(Json(&value.manifest))
    .bind(hash)
}

pub(in super::super) fn historical_hash(id: Uuid, revision: i64) -> Scalar<'static, String> {
    sqlx::query_scalar(
        "SELECT digest FROM storage_cluster_history WHERE cluster_id=? AND revision=?",
    )
    .bind(id)
    .bind(revision)
}

pub(in super::super) fn histories(id: Uuid, after: i64) -> Scalar<'static, Json<Manifest>> {
    sqlx::query_scalar("SELECT manifest FROM storage_cluster_history WHERE cluster_id=? AND revision>? ORDER BY revision LIMIT 16").bind(id).bind(after)
}

pub(in super::super) fn assign(media: Uuid, cluster: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE storage_devices SET cluster_id=? WHERE media_id=? AND cluster_id IS NULL")
        .bind(cluster)
        .bind(media)
}

pub(in super::super) fn revision(id: Uuid) -> Scalar<'static, i64> {
    sqlx::query_scalar("SELECT revision FROM storage_clusters WHERE id=?").bind(id)
}

pub(in super::super) fn announce(node: Uuid, value: &Announcement, observed: i64) -> Statement<'_> {
    sqlx::query("INSERT INTO storage_devices(media_id,node_id,observed_at,announcement) VALUES(?,?,?,?) ON DUPLICATE KEY UPDATE node_id=VALUES(node_id),observed_at=VALUES(observed_at),announcement=VALUES(announcement)")
        .bind(value.media.media_id).bind(node).bind(observed).bind(Json(value))
}

pub(in super::super) fn member_node(node: Uuid) -> Scalar<'static, bool> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM storage_devices WHERE node_id=? AND cluster_id IS NOT NULL)",
    )
    .bind(node)
}

pub(in super::super) fn recovered_history(
    catalog: Uuid,
    after: i64,
) -> Rows<'static, (Vec<u8>, Json<crate::model::storage_recovery::CatalogEntry>)> {
    sqlx::query_as("SELECT content_hash,content FROM storage_recovery_entries WHERE catalog=? AND category=0 AND position>? ORDER BY position,id LIMIT 16")
        .bind(catalog).bind(after)
}

pub(in super::super) fn recovered_count(catalog: Uuid) -> Scalar<'static, i64> {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM storage_recovery_entries WHERE catalog=? AND category=0",
    )
    .bind(catalog)
}

pub(in super::super) fn protection(
    id: Uuid,
    online: Vec<(Uuid, Uuid)>,
) -> Rows<'static, (i64, i64, i64, i64, Option<i64>)> {
    sqlx::query_as(concat!("WITH payload AS (
 SELECT p.operation,CAST(JSON_UNQUOTE(JSON_EXTRACT(p.intent,'$.layout.data_shards')) AS SIGNED) AS k,CAST(JSON_UNQUOTE(JSON_EXTRACT(p.intent,'$.layout.parity_shards')) AS SIGNED) AS m,CAST(JSON_UNQUOTE(JSON_EXTRACT(p.intent,'$.layout.extra_copies')) AS SIGNED)+1 AS copies,CAST(JSON_UNQUOTE(JSON_EXTRACT(p.intent,'$.total')) AS SIGNED) AS bytes,
 CASE WHEN CAST(JSON_UNQUOTE(JSON_EXTRACT(p.intent,'$.total')) AS SIGNED)=0 THEN 1 ELSE ((CAST(JSON_UNQUOTE(JSON_EXTRACT(p.intent,'$.total')) AS SIGNED)-1) DIV (1073741824*CAST(JSON_UNQUOTE(JSON_EXTRACT(p.intent,'$.layout.data_shards')) AS SIGNED)))+1 END AS sequences
 FROM storage_payloads p JOIN storage_objects o ON o.head=p.operation AND o.namespace_id=p.namespace_id AND o.payload_id=p.payload_id
 WHERE p.cluster_id=? AND p.state='published'
), online_media AS (
 SELECT UNHEX(REPLACE(j.media,'-','')) AS media,UNHEX(REPLACE(j.domain_id,'-','')) AS domain_id FROM JSON_TABLE(?, '$[*]' COLUMNS(media VARCHAR(36) PATH '$[0]',domain_id VARCHAR(36) PATH '$[1]')) AS j
), good AS (
 SELECT f.operation,f.sequence,f.copy_index,f.shard_index,
 CASE WHEN p.m>0 OR p.copies>1 THEN d.domain_id ELSE d.media END AS fault_domain
 FROM payload p JOIN storage_fragments f ON f.operation=p.operation JOIN online_media d ON d.media=f.media_id
 LEFT JOIN storage_repairs r ON r.id=f.id AND ", super::storage_repair::unreadable!(), "
 WHERE f.root IS NOT NULL AND NOT f.deleted AND r.id IS NULL
), stripe AS (
 SELECT operation,sequence,COUNT(DISTINCT shard_index) AS pieces FROM good GROUP BY operation,sequence
), readable AS (
 SELECT p.operation,COUNT(*) AS stripes FROM payload p JOIN stripe s ON s.operation=p.operation WHERE s.pieces>=p.k GROUP BY p.operation
), copy_stripes AS (
 SELECT operation,copy_index,sequence,COUNT(DISTINCT fault_domain) AS pieces FROM good GROUP BY operation,copy_index,sequence
), full_sets AS (
 SELECT s.operation,s.copy_index,COUNT(*) AS stripes,MAX(p.sequences) AS needed FROM copy_stripes s JOIN payload p ON p.operation=s.operation
 WHERE s.pieces=p.k+p.m GROUP BY s.operation,s.copy_index
), ranked AS (
 SELECT g.operation,g.copy_index,ROW_NUMBER() OVER (PARTITION BY g.operation,g.sequence,g.fault_domain ORDER BY g.copy_index) AS domain_rank
 FROM good g JOIN full_sets s ON s.operation=g.operation AND s.copy_index=g.copy_index AND s.stripes=s.needed
), sets AS (
 SELECT operation,copy_index,COUNT(*) AS pieces FROM ranked WHERE domain_rank=1 GROUP BY operation,copy_index
), copies_ready AS (
 SELECT s.operation,COUNT(*) AS complete FROM sets s JOIN payload p ON p.operation=s.operation
 WHERE s.pieces=p.sequences*(p.k+p.m) GROUP BY s.operation
)
SELECT COUNT(*),CAST(COALESCE(SUM(CASE WHEN r.stripes=p.sequences THEN 1 ELSE 0 END),0) AS SIGNED),
CAST(COALESCE(SUM(CASE WHEN c.complete=p.copies THEN 1 ELSE 0 END),0) AS SIGNED),
CAST(COALESCE(SUM(CASE WHEN COALESCE(c.complete,0)<p.copies THEN p.bytes ELSE 0 END),0) AS SIGNED),
CAST(MIN(COALESCE(c.complete,0)) AS SIGNED) FROM payload p LEFT JOIN readable r ON r.operation=p.operation LEFT JOIN copies_ready c ON c.operation=p.operation")).bind(id).bind(Json(online))
}
