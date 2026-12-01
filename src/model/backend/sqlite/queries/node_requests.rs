use super::super::Backend;
pub(in super::super) use super::node_registry::begin;
pub(in super::super) use super::storage_profile;
use super::{Rows, Scalar};
use crate::{
    cluster::NodeState,
    content::codec::Key,
    model::{
        Error, ReadRoute,
        multipart::{Upload, UploadPart, UploadSummary},
        node_request,
        session::Run,
    },
};
use anyhow::{Result, ensure};
use uuid::Uuid;
pub(in super::super) type Connection = sqlx::SqliteConnection;
pub(in super::super) async fn admit(
    b: &Backend,
    tx: &mut super::node_registry::Tx<'_>,
    node: &NodeState,
    key: &Key,
    run: Run,
) -> Result<()> {
    ensure!(
        matches!(node.role.as_str(), "data" | "node"),
        Error::NodeAuthentication
    );
    let ready = super::super::node_registry::require_work(b, tx, node, key, run).await?;
    ensure!(ready && sqlx::query_scalar::<_,bool>("SELECT NOT maintenance AND deployment_mode='single_control' FROM mokyu_meta WHERE id=1").fetch_one(&mut **tx).await?,Error::NodeInactive);
    Ok(())
}
pub(in super::super) fn node_read_credential(access: &str) -> Rows<'_, (i64, Vec<u8>)> {
    sqlx::query_as("SELECT authorization_revision,secret_encrypted FROM s3_credentials WHERE access_key_id=? AND enabled AND (expires_at IS NULL OR expires_at>CAST(unixepoch('subsec')*1000000 AS INTEGER))").bind(access)
}
pub(in super::super) fn node_read_bucket(
    route: &crate::model::ReadRoute,
) -> Rows<'_, crate::model::ReadBucket> {
    use crate::model::ReadRoute;
    match route.base() {
        ReadRoute::Image { .. } => unreachable!(),
        ReadRoute::Host { host, .. } => sqlx::query_as(
            "SELECT b.*, FALSE AS alias_matched FROM published_buckets b JOIN bucket_domains d ON d.bucket_id=b.id WHERE d.host=?"
        ).bind(host),
        ReadRoute::Bucket { name, alias: None, .. } => sqlx::query_as(
            "SELECT b.*, FALSE AS alias_matched FROM published_buckets b WHERE b.name=?"
        ).bind(name),
        ReadRoute::Bucket { name, alias: Some((host, _)), .. } => sqlx::query_as(
            "WITH binding AS (SELECT bucket_id FROM bucket_domains WHERE host=?) SELECT b.*, EXISTS(SELECT 1 FROM binding) AS alias_matched FROM published_buckets b WHERE b.id=COALESCE((SELECT bucket_id FROM binding),(SELECT id FROM published_buckets WHERE name=?))"
        ).bind(host).bind(name),
    }
}
pub(in super::super) fn node_request_allowed(
    access: &str,
    project: Uuid,
    bucket: Uuid,
    action: &str,
) -> Scalar<'static, bool> {
    let mask = match action {
        "object.read" => 2,
        "object.versions.read" => 256,
        "object.versions.restore" => 1024,
        "object.versions.list" => 128,
        "bucket.settings" => 32,
        "bucket.list" => 1,
        _ => 0,
    };
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM s3_credential_grants g JOIN s3_credentials c ON c.access_key_id=g.access_key WHERE g.access_key=? AND c.project_id=? AND g.bucket_id=? AND c.enabled AND (c.expires_at IS NULL OR c.expires_at>CAST(unixepoch('subsec')*1000000 AS INTEGER)) AND (g.actions & ?)<>0)").bind(access.to_owned()).bind(project).bind(bucket).bind(mask)
}
pub(in super::super) fn node_object_acl(bucket: Uuid, key: &str) -> Scalar<'_, bool> {
    sqlx::query_scalar("SELECT s.public_read FROM objects o JOIN streams s ON s.id=o.stream_id WHERE o.bucket_id=? AND o.object_key=? AND s.state='ready'").bind(bucket).bind(key.as_bytes())
}
pub(in super::super) fn node_catalog_buckets<'a>(
    access: &'a str,
    prefix: &'a str,
    after: &'a str,
    region: Option<&'a str>,
    expected: &'a str,
    limit: i64,
) -> Rows<'a, node_request::Bucket> {
    sqlx::query_as("SELECT b.name,strftime('%Y-%m-%dT%H:%M:%fZ',b.created_at/1000000.0,'unixepoch') AS created_at FROM published_buckets b JOIN s3_credential_grants g ON g.bucket_id=b.id JOIN s3_credentials c ON c.access_key_id=g.access_key WHERE g.access_key=? AND c.enabled AND (c.expires_at IS NULL OR c.expires_at>CAST(unixepoch('subsec')*1000000 AS INTEGER)) AND c.project_id=b.project_id AND (g.actions&1)<>0 AND substr(b.name,1,length(?))=? AND b.name>? AND (? IS NULL OR ?=?) ORDER BY b.name LIMIT ?").bind(access).bind(prefix).bind(prefix).bind(after).bind(region).bind(region).bind(expected).bind(limit)
}
pub(in super::super) async fn node_catalog_objects(
    _backend: &super::super::Backend,
    connection: &mut sqlx::SqliteConnection,
    bucket: Uuid,
    prefix: &str,
    key: &str,
    inclusive: bool,
    limit: i64,
    delimiter: &str,
    ready_only: bool,
) -> anyhow::Result<Vec<crate::model::node_request::Object>> {
    if let Some(step) = crate::app::listing::successor(delimiter) {
        const SQL: &str = r#"WITH RECURSIVE params(bucket,start_key,prefix,d,step,skip,cap,ready_only) AS (SELECT ?,?,?,?,?,?,?,?), walk(n,k) AS (
 SELECT 1,(SELECT o.object_key FROM objects o CROSS JOIN streams r ON r.id=o.stream_id AND (NOT p.ready_only OR r.state='ready') WHERE o.bucket_id=p.bucket AND o.object_key>=p.start_key ORDER BY o.object_key LIMIT 1) FROM params p
 UNION ALL
 SELECT w.n+1,(SELECT o.object_key FROM objects o CROSS JOIN streams r ON r.id=o.stream_id AND (NOT p.ready_only OR r.state='ready') WHERE o.bucket_id=p.bucket AND o.object_key>=CAST(CASE WHEN instr(substr(w.k,p.skip+1),p.d)=0 THEN w.k || X'00' ELSE substr(w.k,1,p.skip+instr(substr(w.k,p.skip+1),p.d)-1) || p.step END AS BLOB) ORDER BY o.object_key LIMIT 1)
 FROM walk w CROSS JOIN params p WHERE w.n<p.cap AND w.k IS NOT NULL AND substr(w.k,1,p.skip)=p.prefix
)
SELECT w.k AS object_key,s.size,s.etag,s.touched_at FROM walk w CROSS JOIN params p CROSS JOIN objects o ON o.bucket_id=p.bucket AND o.object_key=w.k CROSS JOIN streams s ON s.id=o.stream_id
WHERE substr(w.k,1,p.skip)=p.prefix ORDER BY w.n"#;
        let mut start = key.max(prefix).as_bytes().to_vec();
        if key >= prefix && !inclusive {
            start.push(0);
        }
        return Ok(sqlx::query(SQL)
            .bind(bucket)
            .bind(start)
            .bind(prefix.as_bytes())
            .bind(delimiter.as_bytes())
            .bind(step.into_bytes())
            .bind(i64::try_from(prefix.len())?)
            .bind(limit)
            .bind(ready_only)
            .try_map(|row| {
                use sqlx::Row as _;
                Ok(crate::model::node_request::Object {
                    key: super::object_key(&row)?,
                    size: row.try_get("size")?,
                    etag: row.try_get("etag")?,
                    modified_at: super::date(&row, "touched_at")?,
                })
            })
            .fetch_all(connection)
            .await?);
    }
    use sqlx::Row as _;
    let mut query = super::buckets::object_page(
        "SELECT o.object_key,s.size,s.etag,s.touched_at",
        bucket,
        prefix,
        key,
        inclusive,
        ready_only,
        limit,
    );
    Ok(query
        .build()
        .try_map(|row| {
            Ok(crate::model::node_request::Object {
                key: super::object_key(&row)?,
                size: row.try_get("size")?,
                etag: row.try_get("etag")?,
                modified_at: super::date(&row, "touched_at")?,
            })
        })
        .fetch_all(connection)
        .await?)
}
pub(in super::super) fn node_upload_page<'a>(
    bucket: Uuid,
    access: &'a str,
    prefix: &'a str,
    after: &'a str,
    inclusive: bool,
    id: Option<Uuid>,
) -> Rows<'a, UploadSummary> {
    sqlx::query_as("SELECT id,CAST(object_key AS TEXT) AS object_key,strftime('%Y-%m-%dT%H:%M:%fZ',created_at/1000000.0,'unixepoch') AS created_at,checksum_algorithm,checksum_type FROM uploads WHERE bucket_id=? AND access_key=? AND state IN ('active','completing') AND substr(object_key,1,length(?))=? AND (object_key>? OR (object_key=? AND (? OR id>?))) ORDER BY object_key,id LIMIT 64").bind(bucket).bind(access).bind(prefix.as_bytes()).bind(prefix.as_bytes()).bind(after.as_bytes()).bind(after.as_bytes()).bind(inclusive).bind(id)
}
pub(in super::super) fn multipart_upload<'a>(
    id: Uuid,
    bucket: Uuid,
    key: &'a str,
    access: &'a str,
) -> Rows<'a, Upload> {
    sqlx::query_as("SELECT * FROM uploads WHERE id=? AND bucket_id=? AND object_key=? AND access_key=? AND state<>'aborted'").bind(id).bind(bucket).bind(key.as_bytes()).bind(access)
}
pub(in super::super) fn upload_parts_page(
    id: Uuid,
    after: i32,
    limit: i64,
) -> Rows<'static, UploadPart> {
    sqlx::query_as("SELECT p.part_number,s.size,s.etag,strftime('%Y-%m-%dT%H:%M:%fZ',s.touched_at/1000000.0,'unixepoch') AS touched_at,s.checksums FROM parts p JOIN streams s ON s.id=p.stream_id WHERE p.upload_id=? AND p.part_number>? ORDER BY p.part_number LIMIT ?").bind(id).bind(after).bind(limit)
}

pub(in super::super) use super::super::node_mutations::{change_objects, multipart_operation};
