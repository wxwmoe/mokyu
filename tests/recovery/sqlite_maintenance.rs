use super::{Backend, cache_tests, connection, queries};
use crate::authorization::Principal;
use crate::config::Config;
use crate::model::Id;
use crate::model::bucket::CreateBucket;
use crate::model::maintenance::MaintenanceStore;
use crate::model::multipart::MultipartStore;
use crate::model::{
    AccountStore, BucketStore, ChunkStore, PhysicalStore, QuotaStore, StreamStore, StreamTail,
    TaskControlStore,
};
use anyhow::{Context, Result};
use chrono::{Duration, Utc};
use serde_json::json;
use sqlx::Connection;
use uuid::Uuid;

#[tokio::test]
async fn snapshot_pages_keep_only_the_requested_bucket_and_sequences() -> Result<()> {
    use crate::model::journal::snapshots::{Item, Member};

    let mut db = sqlx::SqliteConnection::connect("sqlite::memory:").await?;
    super::migration::run(&mut db).await?;
    let mut tx = db.begin().await?;
    sqlx::query("PRAGMA defer_foreign_keys=ON")
        .execute(&mut *tx)
        .await?;
    let storage = Uuid::new_v4();
    let bucket = Uuid::new_v4();
    let other = Uuid::new_v4();
    for (id, backend) in [(bucket, storage), (other, Uuid::new_v4())] {
        sqlx::query(
            "INSERT INTO journal_buckets(bucket_id,storage_id,bucket_name) VALUES(?,?,'test')",
        )
        .bind(id)
        .bind(backend)
        .execute(&mut *tx)
        .await?;
        for seq in [255_i64, 256, 257, 258] {
            sqlx::query("INSERT INTO journal_drafts(bucket_id,seq,page,end_offset,range_count,range_digest,final_page,encrypted)
                         SELECT ?,?,column1,0,0,X'',column1=1,X'AA' FROM (VALUES(0),(1))")
                .bind(id).bind(seq).execute(&mut *tx).await?;
            sqlx::query("INSERT INTO journal_holds(bucket_id,seq,storage_id,unit,address) VALUES(?,?,?,'raw',X'01')")
                .bind(id).bind(seq).bind(backend).execute(&mut *tx).await?;
        }
        sqlx::query("INSERT INTO journal_snapshot_inputs VALUES(?,258,0,X'CC')")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("INSERT INTO journal_snapshot_holds VALUES(?,258,?,'raw',X'02',NULL)")
            .bind(id)
            .bind(backend)
            .execute(&mut *tx)
            .await?;
    }
    sqlx::query("INSERT INTO journal_snapshot_inputs VALUES(?,255,0,X'BB')")
        .bind(bucket)
        .execute(&mut *tx)
        .await?;

    let members: Vec<_> = (1..=257)
        .map(|seq| Member {
            item: Item {
                bucket_id: bucket,
                generation: 1,
                seq,
                object_key: format!("key-{seq}"),
                deleted: seq == 256,
                input: None,
            },
            bytes: seq + 10,
        })
        .collect();
    queries::journal_members::save(&mut tx, Uuid::new_v4(), 0, bucket, &members).await?;
    let stored: (i64, i64, i64) = sqlx::query_as(
        "SELECT COUNT(*),SUM(deleted),SUM(encoded_bytes) FROM journal_snapshot_members",
    )
    .fetch_one(&mut *tx)
    .await?;
    assert_eq!(stored, (257, 1, members.iter().map(|m| m.bytes).sum()));
    queries::journal_snapshots::drop_inputs(storage)
        .execute(&mut *tx)
        .await?;
    queries::journal_snapshots::drop_snap_holds(storage)
        .execute(&mut *tx)
        .await?;
    let kept: Vec<(i64, i64, String)> = sqlx::query_as(
        "SELECT seq,page,hex(encrypted) FROM journal_snapshot_inputs WHERE bucket_id=? ORDER BY seq,page",
    ).bind(bucket).fetch_all(&mut *tx).await?;
    assert_eq!(
        kept,
        [
            (255, 0, "BB".into()),
            (255, 1, "AA".into()),
            (257, 0, "AA".into()),
            (257, 1, "AA".into())
        ]
    );
    let holds: Vec<i64> =
        sqlx::query_scalar("SELECT seq FROM journal_snapshot_holds WHERE bucket_id=? ORDER BY seq")
            .bind(bucket)
            .fetch_all(&mut *tx)
            .await?;
    assert_eq!(holds, [255, 257]);
    let external: (i64, i64) = sqlx::query_as("SELECT (SELECT COUNT(*) FROM journal_snapshot_inputs WHERE bucket_id=?),(SELECT COUNT(*) FROM journal_snapshot_holds WHERE bucket_id=?)")
        .bind(other).bind(other).fetch_one(&mut *tx).await?;
    assert_eq!(external, (1, 1));
    tx.rollback().await?;
    Ok(())
}

async fn history(backend: &Backend, section: &str, batch: i64) -> Result<u64> {
    // SQLite timestamps must advance before the strict zero-age history cutoff.
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    writer_idle(backend).await?;
    backend
        .cleanup_history(section, 0., batch, &[], 1000)
        .await
        .with_context(|| format!("cleanup {section}"))
}

async fn writer_idle(backend: &Backend) -> Result<()> {
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while backend.write.num_idle() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    Ok(())
}
async fn claim_fragment(
    backend: &Backend,
    id: Id,
) -> Result<crate::model::maintenance::FragmentCleanup> {
    writer_idle(backend).await?;
    backend
        .claim_fragment(id)
        .await?
        .context("expected reclaimable fragment")
}
#[tokio::test]
#[ignore = "requires MOKYU_TEST_SQLITE_CONFIG pointing to a fresh isolated SQLite database"]
async fn sqlite_maintenance_contract() -> Result<()> {
    assert_eq!(
        std::env::var("MOKYU_TEST_ALLOW_STATE_CHANGES")?,
        "isolated-only"
    );
    let path = std::env::var("MOKYU_TEST_SQLITE_CONFIG")?;
    let (config, secrets, budget) = Config::load(std::path::Path::new(&path))?;
    let backend = connection::open(&config, &secrets, &budget, "single").await?;
    let db = &backend.write;
    let admin = backend.initialize_admin("admin", "password", false).await?;
    let storage = super::storage_tests::fixture(&backend).await?;
    let bucket = BucketStore::create(
        &backend,
        &Principal::Local,
        CreateBucket {
            name: "maintenance".into(),
            project_id: None,
            storage_id: Some(storage),
        },
    )
    .await?
    .id;
    for section in [
        "maintenance_previews",
        "media_operations",
        "audit_events",
        "chunks",
        "packs",
        "chunk_encodings",
        "uploads",
        "integrity_issues",
        "tasks",
        "sessions",
        "refresh_tokens",
    ] {
        assert_eq!(
            backend
                .cleanup_history(section, 86400., 10, &[], 1000)
                .await?,
            0,
            "{section}"
        );
    }
    assert!(history(&backend, "invalid", 1).await.is_err());
    assert_eq!(backend.storages().await?, vec![storage]);
    let stream = cache_tests::stream(&backend, bucket, "abandoned").await?;
    backend.reserve(stream, 72, false, None).await?;
    let mut chunks = Vec::new();
    for n in 0..2u8 {
        let chunk = cache_tests::chunk(&backend, storage, stream, n + 1).await?;
        backend.register_encoding(&chunk).await?;
        ChunkStore::complete(&backend, stream, i64::from(n) * 32, &chunk).await?;
        chunks.push(chunk);
    }
    let fragment = Uuid::new_v4();
    backend
        .append_tail(StreamTail {
            fragment,
            stream,
            offset: 64,
            size: 8,
            hash: [9; 32],
            staging_storage: None,
            staging_key: None,
            file: None,
            file_offset: None,
        })
        .await?;
    assert!(backend.fragment_exists(fragment).await?);
    let location_id = fragment;
    let fragment: Id = sqlx::query_scalar("SELECT id FROM fragments WHERE location_id=?")
        .bind(location_id)
        .fetch_one(db)
        .await?;
    let recovery = backend.recovery_fragments(Id::default(), None).await?;
    assert_eq!(recovery[0].source.location_id, location_id);
    assert_eq!(recovery.len(), 1);
    assert_eq!(
        (
            recovery[0].id,
            recovery[0].source.size,
            recovery[0].source.hash.clone()
        ),
        (fragment, 8, vec![9; 32])
    );
    assert!(
        recovery[0].source.staging_storage_id.is_none()
            && recovery[0].source.staging_object_key.is_none()
    );
    assert!(backend.recovery_fragments(fragment, None).await?.is_empty());
    let file = Uuid::new_v4();
    let owner = Uuid::new_v4();
    sqlx::query("INSERT INTO multipart_files(id,storage_id,node_id) VALUES(?,?,?)")
        .bind(file)
        .bind(storage)
        .bind(owner)
        .execute(db)
        .await?;
    sqlx::query("UPDATE fragments SET file_id=?,file_offset=0 WHERE id=?")
        .bind(file)
        .bind(fragment)
        .execute(db)
        .await?;
    for (node, count) in [(None, 0), (Some(Uuid::new_v4()), 0), (Some(owner), 1)] {
        assert_eq!(
            backend.recovery_fragments(Id::default(), node).await?.len(),
            count
        );
    }
    sqlx::query("UPDATE multipart_files SET state='sealed',reclaim_pending=true WHERE id=?")
        .bind(file)
        .execute(db)
        .await?;
    let other = Some(Uuid::new_v4());
    for (node, count) in [(None, 0), (other, 0), (Some(owner), 1)] {
        assert_eq!(
            backend
                .pending_files(Some(storage), node, true, 10)
                .await?
                .len(),
            count
        );
    }
    assert_eq!(
        backend.local_ranges(stream, 64).await?[0].fragment_id,
        Some(fragment)
    );
    sqlx::query("UPDATE fragments SET file_id=NULL,file_offset=NULL,staging_storage_id=?,staging_object_key='shared' WHERE id=?")
        .bind(storage)
        .bind(fragment)
        .execute(db)
        .await?;
    assert!(
        backend.local_ranges(stream, 64).await?[0]
            .fragment_id
            .is_none()
    );
    for (node, count) in [(None, 0), (other, 0), (Some(owner), 1)] {
        assert_eq!(
            backend
                .unused_files(Some(storage), node, true, 10)
                .await?
                .len(),
            count
        );
    }
    sqlx::query("UPDATE multipart_files SET node_id=NULL WHERE id=?")
        .bind(file)
        .execute(db)
        .await?;
    for include_unowned in [false, true] {
        assert_eq!(
            backend
                .unused_files(Some(storage), other, include_unowned, 10)
                .await?
                .len(),
            usize::from(include_unowned)
        );
        assert_eq!(
            backend
                .pending_files(Some(storage), other, include_unowned, 10)
                .await?
                .len(),
            usize::from(include_unowned)
        );
    }
    sqlx::query("UPDATE fragments SET staging_storage_id=NULL,staging_object_key=NULL WHERE id=?")
        .bind(fragment)
        .execute(db)
        .await?;
    sqlx::query("DELETE FROM multipart_files WHERE id=?")
        .bind(file)
        .execute(db)
        .await?;
    assert!(backend.claim_fragment(fragment).await?.is_none());
    assert!(
        backend
            .stale_streams(&[stream], 10, None, None)
            .await?
            .is_empty()
    );
    assert!(
        !backend
            .claim_stream(stream, Some(Uuid::new_v4()), None)
            .await?
    );
    assert_eq!(backend.cleanup_stream(stream, 10).await?, 0);
    let task = TaskControlStore::enqueue(&backend, "pack", None, json!({})).await?;
    let token = Uuid::new_v4();
    queries::claim_task(task, token).execute(db).await?;
    sqlx::query("UPDATE streams SET owner_task_id=?,owner_execution_token=? WHERE id=?")
        .bind(task)
        .bind(token)
        .bind(stream)
        .execute(db)
        .await?;
    assert!(!backend.claim_stream(stream, None, None).await?);
    let pack = cache_tests::pack(&backend, storage, task).await?;
    for (ordinal, chunk) in chunks.iter().enumerate() {
        sqlx::query(
            "INSERT INTO pack_members(pack_id,ordinal,chunk_id,offset_bytes,encoding_uuid,encoded_size,compressed,encryption_algorithm) VALUES(?,?,?,?,?,32,FALSE,'none')",
        )
        .bind(pack)
        .bind(ordinal as i32)
        .bind(chunk.id)
        .bind(8 + ordinal as i64 * 32)
        .bind(chunk.location_id)
        .execute(db)
        .await?;
        sqlx::query("UPDATE chunks SET pack_id=? WHERE id=?")
            .bind(pack)
            .bind(chunk.id)
            .execute(db)
            .await?;
    }
    sqlx::query("UPDATE packs SET state='ready',stored_size=64 WHERE id=?")
        .bind(pack)
        .execute(db)
        .await?;
    let interrupted_pack = cache_tests::pack(&backend, storage, task).await?;
    let incomplete = cache_tests::chunk(&backend, storage, stream, 20).await?;
    backend.register_encoding(&incomplete).await?;
    sqlx::query("INSERT INTO pack_inputs(task_id,chunk_id) VALUES(?,?)")
        .bind(task)
        .bind(chunks[0].id)
        .execute(db)
        .await?;
    let upload = Uuid::new_v4();
    sqlx::query("INSERT INTO uploads(id,bucket_id,object_key,access_key,state,output_stream,durable_at) VALUES(?,?,CAST('completed' AS BLOB),'fixture','completed',?,CAST(unixepoch('subsec')*1000000 AS INTEGER))").bind(upload).bind(bucket).bind(stream).execute(db).await?;
    let pending = Uuid::new_v4();
    sqlx::query("INSERT INTO uploads(id,bucket_id,object_key,access_key,state,touched_at) VALUES(?,?,CAST('pending' AS BLOB),'fixture','completing',946684800000000)").bind(pending).bind(bucket).execute(db).await?;
    sqlx::query("INSERT INTO parts(upload_id,part_number,stream_id,write_token) VALUES(?,1,?,?)")
        .bind(pending)
        .bind(stream)
        .bind(stream)
        .execute(db)
        .await?;
    assert_eq!(backend.fragment_uploads(fragment).await?, vec![pending]);
    sqlx::query("DELETE FROM parts WHERE upload_id=?")
        .bind(pending)
        .execute(db)
        .await?;
    sqlx::query("UPDATE storage_profiles SET multipart_idle_timeout='60s' WHERE storage_id=?")
        .bind(storage)
        .execute(db)
        .await?;
    // A frozen upload without an execution lease can still expire.
    assert!(backend.expired_uploads(100, None).await?.contains(&pending));
    let expiring = Uuid::new_v4();
    sqlx::query("INSERT INTO uploads(id,bucket_id,object_key,access_key,state,touched_at) VALUES(?,?,CAST('expiring' AS BLOB),'fixture','active',CAST(unixepoch('subsec')*1000000 AS INTEGER)-3600000000)").bind(expiring).bind(bucket).execute(db).await?;
    assert!(
        backend
            .expired_uploads(100, Some(storage))
            .await?
            .contains(&expiring)
    );
    crate::model::MultipartStore::touch(&backend, expiring).await?;
    assert!(!crate::model::MultipartStore::expire(&backend, expiring).await?);
    sqlx::query("UPDATE uploads SET touched_at=CAST(unixepoch('subsec')*1000000 AS INTEGER)-3600000000 WHERE id=?").bind(expiring).execute(db).await?;
    sqlx::query("UPDATE storage_profiles SET multipart_idle_timeout='2h' WHERE storage_id=?")
        .bind(storage)
        .execute(db)
        .await?;
    assert!(!crate::model::MultipartStore::expire(&backend, expiring).await?);
    sqlx::query("UPDATE storage_profiles SET multipart_idle_timeout='60s' WHERE storage_id=?")
        .bind(storage)
        .execute(db)
        .await?;
    sqlx::query("UPDATE uploads SET state='completing',completion_token=?,completion_expires_at=CAST(unixepoch('subsec')*1000000 AS INTEGER)+3600000000 WHERE id=?")
        .bind(Uuid::new_v4()).bind(expiring).execute(db).await?;
    assert!(
        !backend
            .expired_uploads(100, None)
            .await?
            .contains(&expiring)
    );
    assert!(!crate::model::MultipartStore::expire(&backend, expiring).await?);
    sqlx::query("UPDATE uploads SET completion_expires_at=1 WHERE id=?")
        .bind(expiring)
        .execute(db)
        .await?;
    assert!(
        backend
            .expired_uploads(100, Some(storage))
            .await?
            .contains(&expiring)
    );
    assert!(crate::model::MultipartStore::expire(&backend, expiring).await?);
    assert!(!crate::model::MultipartStore::expire(&backend, expiring).await?);
    assert!(!crate::model::MultipartStore::expire(&backend, Uuid::new_v4()).await?);
    sqlx::query("DELETE FROM uploads WHERE id=?")
        .bind(expiring)
        .execute(db)
        .await?;
    let gc = TaskControlStore::enqueue(&backend, "gc", None, json!({})).await?;
    queries::claim_task(gc, Uuid::new_v4()).execute(db).await?;
    backend.recover(true).await?;
    assert_eq!(backend.raw(task).await?.unwrap()["state"], "paused");
    assert_eq!(backend.raw(gc).await?.unwrap()["state"], "queued");
    assert!(backend.raw(task).await?.unwrap()["execution_token"].is_null());
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT state FROM chunks WHERE id=?")
            .bind(incomplete.id)
            .fetch_one(db)
            .await?,
        "failed"
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT state FROM packs WHERE id=?")
            .bind(interrupted_pack)
            .fetch_one(db)
            .await?,
        "retired"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM pack_inputs")
            .fetch_one(db)
            .await?,
        0
    );
    assert!(
        backend
            .expired_uploads(100, Some(storage))
            .await?
            .contains(&pending)
    );
    assert!(
        backend
            .expired_uploads(100, Some(Uuid::new_v4()))
            .await?
            .is_empty()
    );
    assert_eq!(
        backend.expired_uploads(1, Some(storage)).await?,
        vec![pending]
    );
    assert!(!backend.claim_stream(stream, None, Some(86400.)).await?);
    let mut held = db.begin_with(queries::BEGIN_WRITE).await?;
    sqlx::query("SELECT id FROM streams WHERE id=?")
        .bind(stream)
        .execute(&mut *held)
        .await?;
    assert!(!backend.claim_stream(stream, None, None).await?);
    held.rollback().await?;
    writer_idle(&backend).await?;
    assert!(backend.claim_stream(stream, Some(storage), None).await?);
    assert_eq!(backend.cleanup_stream(stream, 1).await?, 2);
    let quota = backend.read(&Principal::Local, "bucket", bucket).await?;
    assert_eq!(
        (quota.reserved_bytes, quota.inflight_bytes),
        (Some("0".into()), Some("0".into()))
    );
    assert_eq!(backend.extents(stream, 0, 100).await?.len(), 2);
    assert_eq!(backend.cleanup_stream(stream, 1).await?, 1);
    assert_eq!(backend.cleanup_stream(stream, 1).await?, 1);
    assert_eq!(
        backend
            .stale_fragments(10, &[stream], Some(storage))
            .await?,
        vec![fragment]
    );
    let deletion = claim_fragment(&backend, fragment).await?;
    assert!(deletion.sealed && deletion.storage.is_none() && deletion.key.is_none());
    assert!(backend.claim_fragment(fragment).await?.is_none());
    drop(deletion);
    let deletion = claim_fragment(&backend, fragment).await?;
    deletion.deletion.finish().await?;
    assert!(!backend.fragment_exists(location_id).await?);
    assert_eq!(backend.cleanup_stream(stream, 1).await?, 1);
    assert_eq!(backend.cleanup_stream(stream, 1).await?, 0);
    assert!(
        sqlx::query_scalar::<_, Option<Uuid>>("SELECT output_stream FROM uploads WHERE id=?")
            .bind(upload)
            .fetch_one(db)
            .await?
            .is_none()
    );
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT durable_at IS NOT NULL FROM uploads WHERE id=?")
            .bind(upload)
            .fetch_one(db)
            .await?
    );
    assert!(
        backend
            .chunk_candidates(Uuid::new_v4(), 0., 10)
            .await?
            .is_empty()
    );
    assert_eq!(
        backend.chunk_candidates(storage, 86400., 10).await?.len(),
        0
    );
    assert_eq!(backend.chunk_candidates(storage, 0., 1).await?.len(), 1);
    for chunk in &chunks {
        let locations = backend
            .retire_chunk(chunk.id, storage, 0., &[])
            .await?
            .unwrap();
        assert!(locations.contains(&chunk.location_id));
        backend.delete_chunk(chunk.id, storage).await?;
    }
    backend.retire_packs(storage).await?;
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT state FROM packs WHERE id=?")
            .bind(pack)
            .fetch_one(db)
            .await?,
        "retired"
    );
    assert_eq!(history(&backend, "chunks", 10).await?, 0);
    let physical = backend
        .physical_candidates(false, 0., 10, 86400., storage)
        .await?;
    assert!(!physical.iter().any(|r| r.0 == chunks[0].encoding_id));
    sqlx::query("UPDATE chunk_encodings SET stored_at=NULL WHERE encoding_id=?")
        .bind(chunks[0].encoding_id)
        .execute(db)
        .await?;
    let physical = backend
        .physical_candidates(false, 0., 10, 86400., storage)
        .await?;
    assert!(physical.iter().any(|r| r.0 == chunks[0].encoding_id && r.2));
    backend
        .physical_age(false, chunks[0].encoding_id, Utc::now())
        .await?;
    backend
        .physical_age(
            false,
            chunks[0].encoding_id,
            Utc::now() - Duration::days(10),
        )
        .await?;
    assert!(
        !backend
            .claim_physical(false, chunks[0].encoding_id, 0., 86400.)
            .await?
    );
    for chunk in &chunks {
        assert!(
            backend
                .claim_physical(false, chunk.encoding_id, 0., 0.)
                .await?
        );
        backend
            .defer_delete(crate::model::maintenance::GcFile::Encoding(
                chunk.encoding_id,
            ))
            .await?;
        let due = backend
            .physical_candidates(false, 0., 10, 0., storage)
            .await?;
        assert!(due.iter().all(|row| row.0 != chunk.encoding_id));
        assert!(
            !backend
                .claim_physical(false, chunk.encoding_id, 0., 0.)
                .await?
        );
        sqlx::query("UPDATE chunk_encodings SET gc_retry_at=CAST(unixepoch('subsec')*1000000 AS INTEGER)-1000000 WHERE encoding_id=?")
            .bind(chunk.encoding_id).execute(db).await?;
        assert!(
            backend
                .claim_physical(false, chunk.encoding_id, 0., 0.)
                .await?
        );
        backend
            .delete_physical(false, chunk.encoding_id, 0.)
            .await?;
    }
    assert_eq!(history(&backend, "chunks", 10).await?, 0);
    backend
        .physical_age(true, pack.into(), Utc::now() - Duration::days(10))
        .await?;
    assert!(
        backend
            .physical_candidates(true, 0., 10, 86400., storage)
            .await?
            .iter()
            .any(|r| r.0 == pack.into() && !r.2)
    );
    assert!(
        backend
            .claim_physical(true, pack.into(), 0., 86400.)
            .await?
    );
    backend.delete_physical(true, pack.into(), 0.).await?;
    assert_eq!(history(&backend, "packs", 1).await?, 0);
    for table in ["packs", "chunks", "chunk_encodings"] {
        sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE {table} SET deleted_at=CAST(unixepoch('subsec')*1000000 AS INTEGER)-691200000000 WHERE state='deleted'"))).execute(db).await?;
    }
    assert_eq!(history(&backend, "packs", 1).await?, 1);
    assert_eq!(history(&backend, "chunks", 1).await?, 1);
    assert_eq!(history(&backend, "chunks", 10).await?, 1);
    assert_eq!(history(&backend, "chunk_encodings", 10).await?, 0);
    assert_eq!(
        backend
            .cleanup_history("uploads", 0., 10, &[upload], 1000)
            .await?,
        0
    );
    assert_eq!(history(&backend, "uploads", 10).await?, 0);
    sqlx::query("UPDATE uploads SET touched_at=CAST(unixepoch('subsec')*1000000 AS INTEGER)-691200000000 WHERE id=?").bind(upload).execute(db).await?;
    assert_eq!(history(&backend, "uploads", 10).await?, 1);
    assert!(!backend.gc_status().await?.0.is_empty());
    assert!(!backend.gc_paused().await?);
    backend.mode(true).await?;
    assert!(backend.gc_paused().await?);
    backend.mode(false).await?;

    let cache_stream = cache_tests::stream(&backend, bucket, "cache").await?;
    let cached = cache_tests::chunk(&backend, storage, cache_stream, 30).await?;
    cache_tests::stage(&backend, &cached, cache_stream, 0, true).await?;
    backend.recover(false).await?;
    assert!(
        !backend
            .chunk_candidates(storage, 0., 50)
            .await?
            .iter()
            .any(|r| r.0 == cached.id)
    );
    assert!(
        backend
            .retire_chunk(cached.id, storage, 0., &[])
            .await?
            .is_none()
    );
    let live = cache_tests::stream(&backend, bucket, "live").await?;
    let orphan = cache_tests::chunk(&backend, storage, live, 31).await?;
    sqlx::query("UPDATE chunks SET state='failed',unreferenced_at=946684800000000 WHERE id=?")
        .bind(orphan.id)
        .execute(db)
        .await?;
    assert!(
        backend
            .retire_chunk(orphan.id, storage, 0., &[live])
            .await?
            .is_none()
    );
    sqlx::query(
        "UPDATE chunks SET state='ready',owner_stream=NULL,unreferenced_at=NULL WHERE id=?",
    )
    .bind(orphan.id)
    .execute(db)
    .await?;
    assert_eq!(backend.mark_orphans().await?, 1);
    assert_eq!(backend.mark_orphans().await?, 0);
    sqlx::query("INSERT INTO pack_inputs(task_id,chunk_id) VALUES(?,?)")
        .bind(task)
        .bind(orphan.id)
        .execute(db)
        .await?;
    assert!(
        backend
            .retire_chunk(orphan.id, storage, 0., &[])
            .await?
            .is_none()
    );
    sqlx::query("DELETE FROM pack_inputs WHERE chunk_id=?")
        .bind(orphan.id)
        .execute(db)
        .await?;
    assert!(
        backend
            .retire_chunk(orphan.id, storage, 0., &[])
            .await?
            .is_some()
    );
    let unsealed = Uuid::new_v4();
    let inserted = sqlx::query(
        "INSERT INTO fragments(location_id,owner_stream,sealed,size,hash) VALUES(?,?,FALSE,8,?)",
    )
    .bind(unsealed)
    .bind(live)
    .bind([0u8; 32].as_slice())
    .execute(db)
    .await?;
    let unsealed: Id = inserted.last_insert_rowid().into();
    assert!(
        !backend
            .stale_fragments(100, &[], Some(storage))
            .await?
            .contains(&unsealed)
    );
    let cleanup = claim_fragment(&backend, unsealed).await?;
    assert!(!cleanup.sealed && cleanup.owner == Some(live));
    drop(cleanup);
    assert_eq!(
        backend
            .cleanup_tombstones(Some(Uuid::new_v4()), 100)
            .await?,
        0
    );
    assert!(backend.cleanup_tombstones(Some(storage), 1).await? > 0);
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM objects WHERE bucket_id=? AND object_key=CAST('live' AS BLOB))"
        )
        .bind(bucket)
        .fetch_one(db)
        .await?
    );

    let issue_task = TaskControlStore::enqueue(&backend, "integrity", None, json!({})).await?;
    sqlx::query("UPDATE tasks SET state='completed',updated_at=946684800000000 WHERE id=?")
        .bind(issue_task)
        .execute(db)
        .await?;
    sqlx::query("INSERT INTO integrity_issues(task_id,subject,code) VALUES(?,'subject','fixture')")
        .bind(issue_task)
        .execute(db)
        .await?;
    assert_eq!(history(&backend, "tasks", 100).await?, 0);
    assert_eq!(history(&backend, "integrity_issues", 1).await?, 1);
    assert_eq!(history(&backend, "tasks", 1).await?, 1);
    for n in 0..2 {
        sqlx::query("INSERT INTO maintenance_previews(id,actor_id,action,parameters,fingerprint,expires_at) VALUES(?,?,'sweep',JSON_OBJECT(),'0000000000000000000000000000000000000000000000000000000000000000',946684800000000)").bind(Uuid::new_v4()).bind(admin).execute(db).await?;
        sqlx::query("INSERT INTO media_operations(id,user_id,client_id,request_hash,created_at) VALUES(?,?,?,?, 946684800000000)").bind(Uuid::new_v4()).bind(admin).bind(Uuid::new_v4()).bind([n as u8;32].as_slice()).execute(db).await?;
    }
    let mut held = db.begin_with(queries::BEGIN_WRITE).await?;
    sqlx::query("SELECT id FROM maintenance_previews")
        .execute(&mut *held)
        .await?;
    assert!(
        backend
            .cleanup_history("maintenance_previews", 0., 1, &[], 20)
            .await
            .is_err()
    );
    held.rollback().await?;
    for section in ["maintenance_previews", "media_operations"] {
        assert_eq!(history(&backend, section, 1).await?, 1);
        assert_eq!(history(&backend, section, 10).await?, 1);
    }
    assert_eq!(history(&backend, "audit_events", 1).await?, 1);
    let session = Uuid::new_v4();
    let family = Uuid::new_v4();
    let refresh = Uuid::new_v4();
    sqlx::query("INSERT INTO sessions(id,token_hash,user_id,csrf_hash,expires_at) VALUES(?,?,?,?, 946684800000000)").bind(session).bind([1u8;32].as_slice()).bind(admin).bind([2u8;32].as_slice()).execute(db).await?;
    sqlx::query("INSERT INTO session_refresh_tokens(id,session_id,family_id,token_hash,expires_at) VALUES(?,?,?,?,CAST(unixepoch('subsec')*1000000 AS INTEGER)+86400000000)").bind(refresh).bind(session).bind(family).bind([3u8;32].as_slice()).execute(db).await?;
    sqlx::query("INSERT INTO session_refresh_tokens(id,session_id,family_id,token_hash,expires_at,revoked_at,replaced_by) VALUES(?,?,?,?,946684800000000,946684800000000,?)").bind(Uuid::new_v4()).bind(session).bind(family).bind([4u8;32].as_slice()).bind(refresh).execute(db).await?;
    assert_eq!(history(&backend, "sessions", 10).await?, 0);
    assert_eq!(history(&backend, "refresh_tokens", 10).await?, 0);
    sqlx::query("UPDATE session_refresh_tokens SET revoked_at=946684800000000 WHERE id=?")
        .bind(refresh)
        .execute(db)
        .await?;
    assert_eq!(history(&backend, "refresh_tokens", 1).await?, 1);
    assert_eq!(history(&backend, "refresh_tokens", 10).await?, 1);
    assert_eq!(history(&backend, "sessions", 10).await?, 1);
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(
            config
                .database
                .sqlite_path(&config.instance.data_path)
                .unwrap(),
        )
        .create_if_missing(false);
    let mut external = sqlx::SqliteConnection::connect_with(&options).await?;
    let held = external.begin_with(queries::BEGIN_WRITE).await?;
    let started = std::time::Instant::now();
    let error = backend
        .cleanup_history("audit_events", 0., 1, &[], 50)
        .await
        .unwrap_err();
    assert_eq!(
        crate::model::error(&error),
        Some(crate::model::Error::QueryCancelled)
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(1));
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(20),
            backend.cleanup_history("audit_events", 0., 1, &[], 1000)
        )
        .await
        .is_err()
    );
    let available: i32 = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        sqlx::query_scalar("SELECT 7").fetch_one(db),
    )
    .await??;
    assert_eq!(available, 7);
    held.rollback().await?;
    external.close().await?;
    history(&backend, "audit_events", 1).await?;
    let mut connections = Vec::new();
    for _ in 0..1 {
        connections.push(db.acquire().await?);
    }
    let error = backend
        .cleanup_history("audit_events", 0., 1, &[], 20)
        .await
        .unwrap_err();
    assert_eq!(
        crate::model::error(&error),
        Some(crate::model::Error::QueryCancelled)
    );
    drop(connections);

    backend.check_owner()?;
    backend.read.close().await;
    backend.write.close().await;
    Ok(())
}
