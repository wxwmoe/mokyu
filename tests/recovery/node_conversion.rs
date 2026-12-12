use super::*;
use crate::model::cluster::NodeWrites;
use crate::model::{
    Id, node_chunk as chunk, node_pack as packing, node_write as write, raw::Conversion,
};

pub(super) async fn check(
    backend: &Backend,
    peer: &Backend,
    admin: &Principal,
    key: &Key,
) -> Result<()> {
    check_case(backend, peer, admin, key, false, false).await?;
    check_case(backend, peer, admin, key, true, false).await?;
    check_case(backend, peer, admin, key, true, true).await
}

async fn check_case(
    backend: &Backend,
    peer: &Backend,
    admin: &Principal,
    key: &Key,
    packed: bool,
    cached: bool,
) -> Result<()> {
    let name = if cached {
        "node-cdc-cached"
    } else if packed {
        "node-cdc-packed"
    } else {
        "node-cdc"
    };
    let pool = &backend.pool;
    let role = if cached { "node" } else { "worker" };
    let node = backend.provision_node(admin, name, role, key).await?;
    let session = backend
        .open_session(
            &node,
            key,
            Open {
                boot: Uuid::new_v4(),
                connection: Uuid::new_v4(),
                previous_epoch: 0,
            },
        )
        .await?;
    let run = session.run;
    let storage = Uuid::now_v7();
    sqlx::query("INSERT INTO storages(id,name,type,endpoint_url,remote_bucket_name,region,access_key_encrypted,secret_key_encrypted,identity_marker) VALUES($1,$5,'s3','http://backend:8333',$5,'us-east-1',$2,$3,$4)")
        .bind(storage).bind(codec::protect(b"access",key,format!("storage-{storage}-access").as_bytes())?)
        .bind(codec::protect(b"secret",key,format!("storage-{storage}-secret").as_bytes())?)
        .bind(crate::storage::model::identity_marker(node.deployment_id,storage)?).bind(name).execute(pool).await?;
    sqlx::query("INSERT INTO storage_profiles(storage_id,control_concurrency,maintenance_concurrency,upload_concurrency,pack_enabled,compression_enabled) VALUES($1,1,1,1,false,false)").bind(storage).execute(pool).await?;
    let bucket: Uuid =
        sqlx::query_scalar("INSERT INTO buckets(name,storage_id) VALUES($2,$1) RETURNING id")
            .bind(storage)
            .bind(name)
            .fetch_one(pool)
            .await?;
    let location = Uuid::now_v7();
    let source = Id::from(location);
    let etag = "02".repeat(16);
    sqlx::query("INSERT INTO raw_sources(id,storage_id,medium,state,size,digest,profile_revision) VALUES($1,$2,'shared','ready',16,$3,1)").bind(source).bind(storage).bind(vec![2u8;16]).execute(pool).await?;
    let stream:Id=sqlx::query_scalar("INSERT INTO streams(bucket_id,object_key,stream_type,state,size,payload_type,etag) VALUES($1,'original','object','ready',16,'raw',$2) RETURNING id").bind(bucket).bind(&etag).fetch_one(pool).await?;
    sqlx::query("INSERT INTO raw_ranges(stream_id,offset_bytes,length,source_offset,source_id) VALUES($1,0,16,0,$2)").bind(stream).bind(source).execute(pool).await?;
    sqlx::query("INSERT INTO objects(bucket_id,object_key,stream_id,write_token) VALUES($1,'original',$2,uuidv7())").bind(bucket).bind(stream).execute(pool).await?;
    let encoding = crate::model::cache::EncodingPolicy {
        compression: crate::content::compression::Config {
            enabled: false,
            ..Default::default()
        },
        pack_enabled: packed,
        pack_max_size: "8MiB".into(),
        pack_flush_timeout: "1s".into(),
        algorithm: "none".into(),
        block_key_id: None,
    };
    let mut detail = serde_json::to_value(Conversion {
        stream,
        source,
        bucket,
        object_key: "original".into(),
        payload_revision: 1,
        encoding,
        target_key_id: None,
    })?;
    detail["operation"] = serde_json::json!("cdc");
    let task = Uuid::now_v7();
    queries::insert_task(task, "upload", Some(bucket), detail, None)
        .execute(pool)
        .await?;
    queries::conversion_link(source, task).execute(pool).await?;
    let exchange = |operation, completion| work::Exchange {
        cached_upload: None,
        transfer_memory_mib: None,
        protected: vec![],
        run,
        operation,
        completion,
        class: 2,
        max_items: 64,
        cached: vec![],
    };
    if cached {
        let owner = backend
            .provision_node(admin, "cdc-owner", "data", key)
            .await?;
        sqlx::query("UPDATE storage_profiles SET cache_enabled=true,upload_cache=true,relay_region='jp' WHERE storage_id=$1")
            .bind(storage).execute(pool).await?;
        sqlx::query("UPDATE raw_sources SET medium='local',durability='buffered',pending_upload=true WHERE id=$1")
            .bind(source).execute(pool).await?;
        queries::raw_queue(source, false, false, Some(owner.node_id))
            .execute(pool)
            .await?;
        let offer = |digest| work::Exchange {
            cached_upload: Some(work::CachedUpload {
                source,
                location,
                digest,
            }),
            ..exchange(Uuid::now_v7(), None)
        };
        let unmatched = backend.exchange_work(&node, key, offer([2; 16])).await?;
        assert!(unmatched.plan.is_none());
        sqlx::query("UPDATE nodes SET data_region='jp',data_url='tcp://cache:9003' WHERE id=$1")
            .bind(node.node_id)
            .execute(pool)
            .await?;
        let wrong = backend.exchange_work(&node, key, offer([3; 16])).await?;
        assert!(wrong.plan.is_none());
        let claim = backend.exchange_work(&node, key, offer([2; 16])).await?;
        assert!(matches!(
            claim.plan,
            Some(work::Plan::ConvertRaw { original_node: Some(id), sealed: false, .. })
                if id == owner.node_id
        ));
        let second = peer.exchange_work(&node, key, offer([2; 16])).await?;
        assert!(second.plan.is_none());
        let retry = work::Completion {
            operation: claim.operation,
            outcomes: vec![work::Outcome::Retry],
        };
        let returned = peer
            .exchange_work(&node, key, exchange(Uuid::now_v7(), Some(retry)))
            .await?;
        assert_eq!(returned.wake_owner, Some(owner.node_id));
        assert_eq!(
            sqlx::query_as::<_, (Uuid, Uuid, String)>(
                "SELECT u.node_id,t.target_node_id,t.state FROM raw_uploads u JOIN raw_sources r ON r.id=u.source_id JOIN tasks t ON t.id=r.processing_task WHERE r.id=$1 AND r.pending_upload AND u.token IS NULL"
            )
            .bind(source)
            .fetch_one(pool)
            .await?,
            (owner.node_id, owner.node_id, "queued".into())
        );
        sqlx::query(
            "UPDATE tasks SET updated_at=clock_timestamp()-interval '2 seconds' WHERE id=$1",
        )
        .bind(task)
        .execute(pool)
        .await?;
        let repeated = peer.exchange_work(&node, key, offer([2; 16])).await?;
        assert!(repeated.plan.is_none());
        let session = backend
            .open_session(
                &owner,
                key,
                Open {
                    boot: Uuid::new_v4(),
                    connection: Uuid::new_v4(),
                    previous_epoch: 0,
                },
            )
            .await?;
        let input = work::Exchange {
            run: session.run,
            ..exchange(Uuid::now_v7(), None)
        };
        let resumed = backend.exchange_work(&owner, key, input).await?;
        assert!(matches!(
            resumed.plan,
            Some(work::Plan::ConvertRaw {
                original_node: None,
                sealed: false,
                ..
            })
        ));
        return Ok(());
    }
    let first = Uuid::now_v7();
    let work::Plan::ConvertRaw {
        write: operation,
        sealed,
        ..
    } = backend
        .exchange_work(&node, key, exchange(first, None))
        .await?
        .plan
        .unwrap()
    else {
        panic!("expected CDC plan")
    };
    assert!(!sealed);
    let lookup = || write::Lookup { run, operation };
    let admitted = peer.write_status(&node, key, lookup(), false).await?;
    assert_eq!(admitted.phase, write::Phase::Active);
    assert!(!admitted.materials.is_empty() && !admitted.grants.is_empty());
    let candidate = Id::from(admitted.stream.unwrap());
    assert_ne!(candidate, stream);
    assert_eq!(
        sqlx::query_scalar::<_, Id>(
            "SELECT stream_id FROM objects WHERE bucket_id=$1 AND object_key='original'"
        )
        .bind(bucket)
        .fetch_one(pool)
        .await?,
        stream
    );
    let input = chunk::Prepare {
        run,
        operation,
        batch: 1,
        offset: 0,
        parallelism: 1,
        cached: vec![],
        items: (0..if packed { 2 } else { 1 })
            .map(|index| chunk::Input {
                hash: [4 + index; 32],
                raw_size: if packed { 8 } else { 16 },
                payload_hash: [4 + index; 32],
                payload_size: if packed { 8 } else { 16 },
                compressed: false,
            })
            .collect(),
    };
    let prepared = backend.prepare_chunks(&node, key, input.clone()).await?;
    assert_eq!(prepared.ready, packed);
    let ready = backend.activate_chunks(&node, key, input, vec![]).await?;
    assert_eq!(ready.packing.is_some(), packed);
    use base64::Engine;
    let outcome = if let Some(batch) = &ready.packing {
        assert_eq!(batch.packs.len(), 1);
        let pack = batch.pack(storage, 0)?;
        let size = crate::content::pack::frame::HEADER.len() as i64 + pack.raw_size;
        Some(packing::Encoded {
            chunks: batch
                .chunks
                .iter()
                .map(|c| packing::encoded(i64::from(c.size), false))
                .collect::<Result<_>>()?,
            packs: vec![(
                0,
                packing::encoded(size, false)?,
                base64::engine::general_purpose::STANDARD.encode([9; 32]),
            )],
        })
    } else {
        None
    };
    let completion = |packed| chunk::Commit {
        packed,
        run,
        operation,
        batch: 1,
        encoded: if outcome.is_some() {
            vec![]
        } else {
            vec![chunk::Encoded {
                chunk: ready.items[0].chunk.uuid,
                digest: [5; 32],
            }]
        },
    };
    if let Some(mut invalid) = outcome.clone() {
        invalid.chunks[0] = 0;
        assert!(
            backend
                .commit_chunks(&node, key, completion(Some(invalid)))
                .await
                .is_err()
        );
    }
    assert_eq!(
        backend
            .commit_chunks(&node, key, completion(outcome.clone()))
            .await?,
        16
    );
    assert_eq!(
        peer.commit_chunks(&node, key, completion(outcome.clone()))
            .await?,
        16
    );
    let publish = |etag: String| write::Publish {
        run,
        operation,
        size: 16,
        etag,
        checksums: Default::default(),
        if_match: None,
        if_none: None,
    };
    assert!(
        backend
            .publish_write(&node, key, publish("wrong".into()))
            .await
            .is_err()
    );
    assert_eq!(
        backend
            .publish_write(&node, key, publish(etag.clone()))
            .await?
            .phase,
        write::Phase::Published
    );
    assert_eq!(
        peer.publish_write(&node, key, publish(etag.clone()))
            .await?
            .phase,
        write::Phase::Published
    );
    let lease:Uuid=sqlx::query_scalar("INSERT INTO stream_leases(stream_id,lease_type,expires_at) VALUES($1,'read',clock_timestamp()+interval '1 minute') RETURNING id").bind(stream).fetch_one(pool).await?;
    let completed = |operation| {
        Some(work::Completion {
            operation,
            outcomes: vec![work::Outcome::Converted],
        })
    };
    assert!(
        backend
            .exchange_work(&node, key, exchange(Uuid::now_v7(), completed(first)))
            .await?
            .plan
            .is_none()
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT payload_type FROM streams WHERE id=$1")
            .bind(stream)
            .fetch_one(pool)
            .await?,
        "raw"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT (SELECT count(*) FROM packs WHERE owner_task=$1 AND state='preparing')+(SELECT count(*) FROM chunk_encodings WHERE owner_task=$1 AND state='uploading')"
        )
        .bind(task)
        .fetch_one(pool)
        .await?,
        0
    );
    sqlx::query("DELETE FROM stream_leases WHERE id=$1")
        .bind(lease)
        .execute(pool)
        .await?;
    sqlx::query("UPDATE tasks SET updated_at=clock_timestamp()-interval '2 seconds' WHERE id=$1")
        .bind(task)
        .execute(pool)
        .await?;
    let resumed = Uuid::now_v7();
    let work::Plan::ConvertRaw { write, sealed, .. } = peer
        .exchange_work(&node, key, exchange(resumed, None))
        .await?
        .plan
        .unwrap()
    else {
        panic!("expected sealed candidate")
    };
    assert!(sealed);
    assert_eq!(write, operation);
    assert!(
        peer.exchange_work(&node, key, exchange(Uuid::now_v7(), completed(resumed)))
            .await?
            .plan
            .is_none()
    );
    assert_eq!(
        sqlx::query_as::<_, (String, i64, String)>(
            "SELECT payload_type,payload_revision,etag FROM streams WHERE id=$1"
        )
        .bind(stream)
        .fetch_one(pool)
        .await?,
        ("chunks".into(), 2, etag)
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT state FROM streams WHERE id=$1")
            .bind(candidate)
            .fetch_one(pool)
            .await?,
        "abandoned"
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT state FROM tasks WHERE id=$1")
            .bind(task)
            .fetch_one(pool)
            .await?,
        "completed"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM quota_reservations WHERE stream_id=$1")
            .bind(candidate)
            .fetch_one(pool)
            .await?,
        0
    );
    Ok(())
}
