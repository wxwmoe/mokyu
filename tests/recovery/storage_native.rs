use super::*;
use crate::{
    content::fragment::{self, Area, Header},
    model::storage_payload::{Intent, Receipt, StoragePayloads},
    model::storage_recovery::RecoveryCatalog,
};

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn native_takeover_requires_complete_history_and_preserves_layout() -> Result<()> {
    use crate::{
        authorization::Principal,
        model::{
            cluster::NodeSessions,
            session::Open,
            storage_cluster::{Group, Manifest, Member, StorageClusters, Takeover},
        },
        node::storage::TestNode,
    };
    assert_eq!(
        std::env::var("MOKYU_TEST_ALLOW_STATE_CHANGES")?,
        "isolated-only"
    );
    let config = std::env::var("MOKYU_TEST_PAYLOAD_CONFIG")?;
    let (_, secrets, _) = crate::config::Config::load(std::path::Path::new(&config))?;
    let backend = physical::test_backend().await?;
    let key = &secrets.credential_key;
    let principal = Principal::Local;
    let state = backend
        .provision_node(
            &principal,
            &format!("takeover-{}", Uuid::now_v7()),
            "storage",
            key,
        )
        .await?;
    let run = backend
        .open_session(
            &state,
            key,
            Open {
                boot: Uuid::now_v7(),
                connection: Uuid::now_v7(),
                previous_epoch: 0,
            },
        )
        .await?
        .run;
    let node = TestNode::new(state, run).await?;
    let report = node.announcement()?;
    let media = report.media.media_id;
    let second_state = backend
        .provision_node(
            &principal,
            &format!("late-{}", Uuid::now_v7()),
            "storage",
            key,
        )
        .await?;
    let second_run = backend
        .open_session(
            &second_state,
            key,
            Open {
                boot: Uuid::now_v7(),
                connection: Uuid::now_v7(),
                previous_epoch: 0,
            },
        )
        .await?
        .run;
    let second = TestNode::new(second_state, second_run).await?;
    let second_report = second.announcement()?;
    let second_media = second_report.media.media_id;
    let old_key = crate::content::codec::Key::new("aes-256-gcm", [74; 32])?;
    let id = Uuid::now_v7();
    let initial = Manifest {
        format_version: 1,
        record_id: Uuid::now_v7(),
        cluster_id: id,
        deployment_id: Uuid::now_v7(),
        publication_key: crate::model::storage_recovery::public_key(&old_key, id)?,
        takeover_epoch: 1,
        revision: 1,
        previous: None,
        members: vec![],
        groups: vec![],
    };
    let mut members = Manifest {
        revision: 2,
        record_id: Uuid::now_v7(),
        previous: Some(initial.digest()?),
        ..initial.clone()
    };
    members.members.push(Member {
        media_id: media,
        node_id: Uuid::now_v7(),
        state: "available".into(),
        topology: report.topology.clone(),
    });
    members.members.push(Member {
        media_id: second_media,
        node_id: Uuid::now_v7(),
        state: "available".into(),
        topology: crate::model::storage_cluster::Topology {
            url: "tcp://old-location.invalid:9003".into(),
            ..second_report.topology
        },
    });
    let mut head = Manifest {
        revision: 3,
        record_id: Uuid::now_v7(),
        previous: Some(members.digest()?),
        ..members.clone()
    };
    head.groups.push(Group {
        replacing: None,
        id: Uuid::now_v7(),
        layout: Default::default(),
        members: head.members.iter().map(|m| m.media_id).collect(),
    });
    second
        .historical_layout(
            head.clone(),
            vec![initial.clone(), members.clone(), head.clone()],
        )
        .await?;
    node.historical_layout(head.clone(), vec![initial.clone(), members, head.clone()])
        .await?;
    node.apply(
        backend
            .announce(&node.state, key, run, node.announcement()?)
            .await?,
    )
    .await?;
    let request = || Takeover {
        name: format!("recovered-{id}"),
        media_ids: vec![media],
    };
    node.layout_file(&initial, true).await?;
    assert!(
        crate::storage::native::recovery::takeover(
            &backend,
            &principal,
            key,
            request(),
            crate::rpc::transport::peers::Routes::Fixture
        )
        .await
        .is_err()
    );
    assert!(
        backend.placement_snapshot(id).await.is_err(),
        "partial history must not create a cluster"
    );
    node.layout_file(&initial, false).await?;
    let adopted = crate::storage::native::recovery::takeover(
        &backend,
        &principal,
        key,
        request(),
        crate::rpc::transport::peers::Routes::Fixture,
    )
    .await?;
    assert_eq!(adopted.manifest.groups, head.groups);
    assert_eq!(adopted.manifest.members[0].media_id, media);
    assert_eq!(adopted.manifest.members[0].node_id, node.state.node_id);
    assert_eq!(adopted.manifest.members[1], head.members[1]);
    assert_eq!(adopted.manifest.takeover_epoch, 2);
    assert_eq!(adopted.manifest.deployment_id, node.state.deployment_id);
    adopted.manifest.follows(&head)?;
    assert_eq!(
        crate::storage::native::recovery::takeover(
            &backend,
            &principal,
            key,
            request(),
            crate::rpc::transport::peers::Routes::Fixture
        )
        .await?
        .manifest,
        adopted.manifest,
        "retries must not create another takeover revision"
    );
    node.apply(
        backend
            .announce(&node.state, key, run, node.announcement()?)
            .await?,
    )
    .await?;
    assert_eq!(
        node.announcement()?.manifest,
        Some(adopted.manifest.clone())
    );
    node.apply(
        backend
            .announce(&node.state, key, run, node.announcement()?)
            .await?,
    )
    .await?;
    second
        .apply(
            backend
                .announce(&second.state, key, second_run, second.announcement()?)
                .await?,
        )
        .await?;
    let both = || Takeover {
        name: format!("recovered-{id}"),
        media_ids: vec![media, second_media],
    };
    let extended = crate::storage::native::recovery::takeover(
        &backend,
        &principal,
        key,
        both(),
        crate::rpc::transport::peers::Routes::Fixture,
    )
    .await?;
    assert_eq!(
        extended.manifest.takeover_epoch,
        adopted.manifest.takeover_epoch
    );
    assert_eq!(extended.revision, adopted.revision + 1);
    assert_eq!(extended.manifest.groups, head.groups);
    let late = &extended.manifest.members[1];
    assert_eq!(
        (late.media_id, late.node_id),
        (second_media, second.state.node_id)
    );
    assert_eq!(late.topology.url, second.url);
    assert_eq!(
        crate::storage::native::recovery::takeover(
            &backend,
            &principal,
            key,
            both(),
            crate::rpc::transport::peers::Routes::Fixture
        )
        .await?
        .manifest,
        extended.manifest
    );
    Ok(())
}

async fn received(
    backend: &Backend,
    intent: &Intent,
    copies: std::ops::Range<u16>,
    value: u8,
) -> Result<()> {
    for copy in copies {
        let data = vec![value; intent.total as usize];
        let mut header = Header {
            area: intent.area,
            namespace: intent.namespace,
            payload: intent.payload,
            fragment: Uuid::now_v7(),
            media: intent.members[copy as usize],
            cluster: intent.cluster,
            group: intent.group,
            operation: intent.operation,
            layout_revision: intent.layout_revision,
            revision: intent.revision,
            generation: 0,
            takeover_epoch: intent.takeover_epoch,
            offset: 0,
            length: intent.total,
            total: intent.total,
            shard_bytes: intent.total,
            sequence: 0,
            layout: intent.layout.clone(),
            copy,
            shard: 0,
            digest: [0; 32],
        };
        backend.stage(intent.operation, &[header.clone()]).await?;
        header.digest = *blake3::hash(&data).as_bytes();
        let leaves: Vec<_> = data
            .chunks(fragment::UNIT)
            .enumerate()
            .map(|(i, bytes)| fragment::leaf(i, bytes))
            .collect();
        let root = fragment::tree(&header, &leaves)?[0];
        let receipt = Receipt {
            commitment: fragment::commitment(&header, &root)?,
            header,
            root,
        };
        backend.receipts(intent.operation, &[receipt]).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn native_journal_tracks_only_dependencies_and_fences_changes() -> Result<()> {
    use crate::{
        model::{
            journal::{JournalStore, native::NativeJournal, publication, record::Hold},
            storage_recovery::Physical,
        },
        storage::{
            journal::Format,
            marker::Journal,
            native::{
                control::{Control, WriteRequest},
                transport::Pool,
                writer,
            },
        },
    };
    use futures_util::StreamExt;
    use std::{sync::Arc, time::Duration};
    let (backend, cluster, _nodes, secrets) = live_fixture().await?;
    let (namespace, _) = native_backend(&backend, &cluster, true).await?;
    let control = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let pool = Pool::new(Duration::from_secs(30));
    let owner = Uuid::now_v7();
    let path = crate::storage::location::Layout::S3
        .object(owner)
        .to_string();
    let object = control
        .reserve(WriteRequest {
            namespace,
            cluster: cluster.id,
            path: &path,
            owner,
            condition: Condition::Create,
            area: Area::Blocks,
            total: 8192,
            region: None,
        })
        .await?;
    writer::write(
        control.as_ref(),
        &pool,
        &object.payload.intent,
        futures_util::stream::iter([Ok(bytes::Bytes::from(vec![61; 8192]))]).boxed(),
        None,
    )
    .await?;
    control
        .publish(namespace, object.payload.intent.payload, owner)
        .await?;
    let token = Uuid::now_v7();
    let mut ledger = backend
        .claim(namespace, token)
        .await?
        .context("journal lease missing")?;
    let descriptor = Journal::create(namespace, &secrets.credential_key)?;
    backend.descriptor(namespace, token, &descriptor).await?;
    ledger.descriptor = Some(sqlx::types::Json(descriptor.clone()));
    let key = descriptor.unlock(namespace, &secrets.credential_key)?;
    let format = Format {
        storage: namespace,
        journal: descriptor.journal_id,
        epoch: descriptor.writer_epoch,
        key: &key,
        encrypted: true,
    };
    assert!(
        backend.native_capture(namespace, token).await?.is_none(),
        "unreferenced carriers must not produce recovery records"
    );
    let mut tx = physical::begin(backend.as_ref()).await?;
    let hold = Hold {
        unit: "raw",
        storage: namespace,
        address: owner,
        key: None,
    };
    super::super::storage_journal::track(&mut tx, &hold).await?;
    super::super::storage_journal::track(&mut tx, &hold).await?;
    tx.commit().await?;
    let capture = backend
        .native_capture(namespace, token)
        .await?
        .context("missing physical capture")?;
    assert_eq!(capture.revision, 1);
    assert_eq!(capture.records.len(), 4);
    assert!(capture.complete);
    assert!(
        matches!(&capture.records[0], Physical::Payload { path: actual, intent, .. }
        if actual == &path && intent == &object.payload.intent)
    );
    let plan =
        publication::allocate_native(&ledger, vec![], capture.records.clone(), vec![], &format)?;
    backend
        .native_allocate(namespace, token, &capture, &plan)
        .await?;
    assert!(backend.native_capture(namespace, token).await?.is_none());
    assert!(
        backend
            .native_allocate(namespace, token, &capture, &plan)
            .await
            .is_err()
    );
    let mut tx = physical::begin(backend.as_ref()).await?;
    super::super::queries::storage_journal::dirty(capture.operation)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    let mut tx = physical::begin(backend.as_ref()).await?;
    ledger = super::super::queries::journal::ledger(namespace)
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    let stale = backend
        .native_capture(namespace, token)
        .await?
        .context("missing changed capture")?;
    let stale_plan =
        publication::allocate_native(&ledger, vec![], stale.records.clone(), vec![], &format)?;
    backend
        .remove_object(namespace, &path, Some(capture.operation))
        .await?;
    assert!(
        backend
            .native_allocate(namespace, token, &stale, &stale_plan)
            .await
            .is_err()
    );
    let mut tx = physical::begin(backend.as_ref()).await?;
    let unchanged = super::super::queries::journal::ledger(namespace)
        .fetch_one(&mut *tx)
        .await?;
    assert_eq!(
        unchanged.allocated_seq, ledger.allocated_seq,
        "stale capture must roll back its journal allocation"
    );
    tx.commit().await?;
    JournalStore::release(backend.as_ref(), namespace, token, None).await?;
    drop(control);
    drop(backend);
    let reopened = physical::test_backend().await?;
    let token = Uuid::now_v7();
    let ledger = reopened
        .claim(namespace, token)
        .await?
        .context("restart lost journal lease")?;
    let latest = reopened
        .native_capture(namespace, token)
        .await?
        .context("restart lost changed source")?;
    assert!(latest.revision > stale.revision && latest.after.is_nil());
    assert!(matches!(
        latest.records.last(),
        Some(Physical::State {
            published: false,
            ..
        })
    ));
    let plan =
        publication::allocate_native(&ledger, vec![], latest.records.clone(), vec![], &format)?;
    reopened
        .native_allocate(namespace, token, &latest, &plan)
        .await?;
    let mut tx = physical::begin(&reopened).await?;
    super::super::queries::storage_journal::test_expire(capture.operation)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    assert!(
        reopened
            .reclaim_page(capture.operation, false)
            .await
            .is_err(),
        "retirement must preserve the old recovery location"
    );
    assert!(
        !reopened
            .collect_candidates(namespace, 64)
            .await?
            .contains(&capture.operation)
    );
    JournalStore::release(&reopened, namespace, token, None).await?;
    use super::super::queries::storage_backup as backup;
    use crate::model::{storage_backup::Backups, storage_cluster::StorageClusters};
    let id = Uuid::now_v7();
    let mut tx = physical::begin(&reopened).await?;
    let missing = backup::gaps(namespace, "archive")
        .fetch_one(&mut *tx)
        .await?;
    backup::add(id, capture.operation, 0, 1)
        .execute(&mut *tx)
        .await?;
    backup::assign(id, "archive").execute(&mut *tx).await?;
    backup::finish(id, 1).execute(&mut *tx).await?;
    let trusted = backup::gaps(namespace, "archive")
        .fetch_one(&mut *tx)
        .await?;
    assert_eq!(trusted.0 + 1, missing.0);
    tx.commit().await?;
    reopened
        .verify_backups(
            &crate::authorization::Principal::Local,
            cluster.id,
            cluster.revision,
        )
        .await?;
    let mut tx = physical::begin(&reopened).await?;
    assert_eq!(
        backup::gaps(namespace, "archive")
            .fetch_one(&mut *tx)
            .await?,
        missing
    );
    tx.commit().await?;
    for _ in 0..64 {
        if !reopened.backfill_backups().await? {
            break;
        }
    }
    let mut tx = physical::begin(&reopened).await?;
    assert!(
        backup::cursor(cluster.id)
            .fetch_optional(&mut *tx)
            .await?
            .is_none()
    );
    assert_eq!(backup::row(id).fetch_one(&mut *tx).await?.2, None);
    assert!(backup::cutoff(id).fetch_one(&mut *tx).await? > 1);
    assert_eq!(
        backup::gaps(namespace, "archive")
            .fetch_one(&mut *tx)
            .await?,
        missing
    );
    tx.commit().await?;
    Ok(())
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and MOKYU_TEST_FAULT_DIR"]
async fn native_journal_publishes_evidence_before_watermarks() -> Result<()> {
    Box::pin(native_publication_fixture(None)).await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and MOKYU_TEST_FAULT_DIR"]
async fn backup_rollbacks_release_an_original_without_evidence_space() -> Result<()> {
    Box::pin(native_publication_fixture(Some(EvidenceFault::Full))).await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and MOKYU_TEST_FAULT_DIR"]
async fn backup_rollbacks_restore_missing_publication_evidence() -> Result<()> {
    Box::pin(native_publication_fixture(Some(EvidenceFault::Missing))).await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and MOKYU_TEST_FAULT_DIR"]
async fn backup_rollbacks_release_an_original_with_a_corrupt_head() -> Result<()> {
    Box::pin(native_publication_fixture(Some(EvidenceFault::Head))).await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and MOKYU_TEST_FAULT_DIR"]
async fn backup_rollbacks_release_an_original_with_corrupt_history() -> Result<()> {
    Box::pin(native_publication_fixture(Some(EvidenceFault::History))).await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and MOKYU_TEST_FAULT_DIR"]
async fn backup_rollbacks_release_an_original_with_a_dangling_head() -> Result<()> {
    Box::pin(native_publication_fixture(Some(
        EvidenceFault::DanglingHead,
    )))
    .await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and MOKYU_TEST_FAULT_DIR"]
async fn backup_drains_replay_missing_witness_history() -> Result<()> {
    Box::pin(native_publication_fixture(Some(
        EvidenceFault::WitnessMissing,
    )))
    .await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and MOKYU_TEST_FAULT_DIR"]
async fn backup_drains_replace_a_witness_with_corrupt_evidence() -> Result<()> {
    Box::pin(native_publication_fixture(Some(
        EvidenceFault::WitnessCorrupt,
    )))
    .await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and MOKYU_TEST_WitnessTimeout_DIR"]
async fn backup_drains_retry_a_timed_out_evidence_publication() -> Result<()> {
    Box::pin(native_publication_fixture(Some(
        EvidenceFault::WitnessTimeout,
    )))
    .await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and MOKYU_TEST_WitnessFull_DIR"]
async fn backup_drains_replace_a_witness_without_evidence_space() -> Result<()> {
    Box::pin(native_publication_fixture(Some(EvidenceFault::WitnessFull))).await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and a fault directory"]
async fn slow_evidence_replay_admits_and_cancels_an_unrelated_drain() -> Result<()> {
    Box::pin(native_publication_fixture(Some(
        EvidenceFault::EvidenceScheduler,
    )))
    .await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and a fault directory"]
async fn slow_backup_moves_admit_an_unrelated_disk_drain() -> Result<()> {
    Box::pin(native_publication_fixture(Some(EvidenceFault::Scheduler))).await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and a fault directory"]
async fn a_backup_discard_waits_for_member_io_at_limit_one() -> Result<()> {
    Box::pin(native_publication_fixture(Some(
        EvidenceFault::SharedSlots(1),
    )))
    .await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and a fault directory"]
async fn a_backup_discard_uses_the_second_member_io_slot() -> Result<()> {
    Box::pin(native_publication_fixture(Some(
        EvidenceFault::SharedSlots(2),
    )))
    .await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and a fault directory"]
async fn concurrent_controls_fence_backup_rollback() -> Result<()> {
    Box::pin(native_publication_fixture(Some(EvidenceFault::Owners))).await
}

#[cfg(feature = "fault-injection")]
enum EvidenceFault {
    EvidenceScheduler,
    SharedSlots(usize),
    Missing,
    Full,
    Head,
    DanglingHead,
    History,
    WitnessMissing,
    WitnessCorrupt,
    WitnessTimeout,
    WitnessFull,
    Scheduler,
    Owners,
}

#[cfg(feature = "fault-injection")]
async fn native_publication_fixture(rollback_fault: Option<EvidenceFault>) -> Result<()> {
    use crate::{
        model::{
            StorageProfileStore,
            journal::{JournalStore, native::NativeJournal, publication},
            storage_recovery::Physical,
        },
        storage::{
            journal::remote::Remote,
            model::{Options, Store},
            native::control::Control,
        },
    };
    use object_store::{ObjectStoreExt, PutMode, PutOptions, path::Path};
    use std::{sync::Arc, time::Duration};
    let (backend, cluster, nodes, secrets) = live_fixture().await?;
    let record = native_record(&cluster, true)?;
    let namespace = record.id;
    let mut tx = physical::begin(backend.as_ref()).await?;
    super::super::queries::insert_storage_record(&record, None)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    let control = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let mut tx = physical::begin(backend.as_ref()).await?;
    q::test_raw_profile(namespace).execute(&mut *tx).await?;
    tx.commit().await?;
    let profile = StorageProfileStore::load(backend.as_ref(), namespace)
        .await
        .context("load native journal profile")?;
    let store = Store::build_control(
        &record,
        Options::from_profile(&profile)?,
        &secrets,
        control,
        None,
    )?;
    store
        .backend
        .put_opts(
            &Path::from("mokyu.json"),
            bytes::Bytes::from(serde_json::to_vec(&record.identity_marker)?).into(),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
        .await?;
    let token = Uuid::now_v7();
    let ledger = backend
        .claim(namespace, token)
        .await?
        .context("journal lease missing")?;
    let remote = Arc::new(
        Remote::connect(
            backend.as_ref(),
            backend.as_ref(),
            backend.as_ref(),
            &secrets,
            &ledger,
            token,
            store.native.clone(),
        )
        .await
        .context("connect native journal")?,
    );
    let mut tx = physical::begin(backend.as_ref()).await?;
    let ledger = super::super::queries::journal::ledger(namespace)
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    let plan = publication::allocate_native(
        &ledger,
        vec![],
        vec![Physical::State {
            sequence: 1,
            operation: Uuid::now_v7(),
            published: false,
        }],
        vec![],
        &remote.format(),
    )?;
    backend.allocate(namespace, token, &plan).await?;
    let file = backend
        .next_file(namespace)
        .await?
        .context("native journal allocation missing")?;
    let bytes = bytes::Bytes::from(
        backend
            .file_frames(file.id, 0..file.byte_count)
            .await?
            .concat(),
    );
    assert!(bytes.starts_with(b"MOKYU\x00\x00\x0a"));
    assert!(
        backend
            .acknowledge(namespace, token, &file, None, None)
            .await
            .is_err(),
        "generic acknowledgements must not skip native evidence"
    );
    let barrier = std::path::PathBuf::from(std::env::var("MOKYU_TEST_FAULT_DIR")?)
        .join("storage-evidence-published");
    if barrier.with_extension("hit").exists() {
        tokio::fs::remove_file(barrier.with_extension("hit")).await?;
    }
    tokio::fs::write(&barrier, []).await?;
    let pending = {
        let (db, remote, file, bytes, secrets) = (
            backend.clone(),
            remote.clone(),
            file.clone(),
            bytes.clone(),
            secrets.clone(),
        );
        tokio::spawn(async move {
            remote
                .publish_native(db.as_ref(), token, &file, bytes, &secrets.credential_key)
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while !barrier.with_extension("hit").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let history = backend.native_history(namespace, 0, 1).await?;
    assert_eq!(history.len(), 1);
    let proof = &history[0].0;
    assert!(proof.publication.prefix.is_empty());
    let root = proof
        .publication
        .root
        .as_ref()
        .context("native proof has no root mapping")?;
    root.validate(namespace, cluster.id)?;
    assert_eq!(root.receipts.len(), 2);
    assert_eq!(
        store.backend.head(&Path::from("mokyu.json")).await?.version,
        Some(root.intent.operation.to_string())
    );

    assert!(
        proof
            .publication
            .identity
            .as_ref()
            .and_then(|m| crate::storage::marker::journal(m).ok())
            .flatten()
            == Some(remote.journal.clone())
    );
    assert!(
        backend
            .native_acknowledge(namespace, token, &file, proof)
            .await
            .is_err()
    );
    assert!(store.backend.head(&Path::from(file.path()?)).await.is_err());
    let mut tx = physical::begin(backend.as_ref()).await?;
    assert_eq!(
        super::super::queries::journal::ledger(namespace)
            .fetch_one(&mut *tx)
            .await?
            .emitted_seq,
        0
    );
    tx.commit().await?;
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    tokio::fs::remove_file(&barrier).await?;
    tokio::time::timeout(Duration::from_secs(10), async {
        for attempt in 0..100 {
            match remote
                .publish_native(
                    backend.as_ref(),
                    token,
                    &file,
                    bytes.clone(),
                    &secrets.credential_key,
                )
                .await
            {
                Ok(true) => return Ok::<_, anyhow::Error>(()),
                Err(error) if attempt == 99 => return Err(error),
                Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
                _ => anyhow::bail!("native journal made no progress"),
            }
        }
        unreachable!()
    })
    .await??;
    let restored = store
        .backend
        .get(&Path::from(file.path()?))
        .await?
        .bytes()
        .await?;
    assert_eq!(restored, bytes);
    for node in &nodes {
        assert_eq!(
            backend
                .native_evidence(namespace, node.announcement()?.media.media_id)
                .await?,
            1
        );
    }
    assert!(
        remote
            .publish_native(
                backend.as_ref(),
                token,
                &file,
                bytes,
                &secrets.credential_key
            )
            .await?
    );
    assert_eq!(backend.native_history(namespace, 0, 2).await?.len(), 1);
    assert!(backend.next_file(namespace).await?.is_none());
    use crate::model::storage_cluster::{StorageClusters, Update};
    let updated = StorageClusters::update(
        backend.as_ref(),
        &crate::authorization::Principal::Local,
        cluster.id,
        Update {
            revision: cluster.revision,
            name: format!("{}-next", cluster.name),
            policy: cluster.policy.clone(),
        },
    )
    .await?;
    assert!(updated.manifest.revision > history[0].1.revision);
    for node in &nodes {
        for _ in 0..2 {
            node.apply(
                backend
                    .announce(
                        &node.state,
                        &secrets.credential_key,
                        node.run,
                        node.announcement()?,
                    )
                    .await?,
            )
            .await?;
        }
    }
    let fresh = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let target = fresh
        .publication_target(
            proof,
            &history[0].1,
            nodes[0].announcement()?.media.media_id,
        )
        .await?;
    store.native.as_ref().unwrap().pool.publish(&target).await?;
    let scanner = crate::storage::native::recovery::scan::Scanner::open(
        backend.clone(),
        fresh.clone(),
        cluster.id,
        None,
    )
    .await?;
    let media = nodes[0].announcement()?.media.media_id;
    let isolated = crate::storage::native::recovery::scan::Scanner::open(
        backend.clone(),
        fresh.clone(),
        cluster.id,
        Some("missing-backup-group".into()),
    )
    .await?;
    assert!(isolated.namespaces(media).await.is_err());
    let mut discovered = scanner.namespaces(media).await?;
    use futures_util::TryStreamExt;
    let entry = discovered
        .try_next()
        .await?
        .context("recovery namespace missing")?;
    assert_eq!(entry.proof.as_ref(), Some(proof));
    assert!(discovered.try_next().await?.is_none());
    drop(discovered);
    let catalog = Uuid::now_v7();
    assert_eq!(scanner.collect(catalog, namespace, &[media]).await?, *proof);
    assert_eq!(scanner.collect(catalog, namespace, &[media]).await?, *proof);
    let part = &proof.publication.parts[0];
    let mut decoded = crate::model::storage_recovery::verify::Decoders::default();
    scanner
        .decode(
            catalog,
            part,
            proof.publication.through,
            Some(&remote.format()),
            &mut decoded,
            &nodes[0].disk(),
        )
        .await?;
    assert!(decoded.complete());
    assert_eq!(
        backend
            .catalog_page(catalog, 5, None, None)
            .await?
            .entries
            .len(),
        1
    );
    let wrong_key = crate::content::codec::Key::new("aes-256-gcm", [91; 32])?;
    let wrong_format = crate::storage::journal::Format {
        key: &wrong_key,
        ..remote.format()
    };
    assert!(
        scanner
            .decode(
                catalog,
                part,
                proof.publication.through,
                Some(&wrong_format),
                &mut Default::default(),
                &nodes[0].disk()
            )
            .await
            .is_err(),
        "cached decoded rows must still require the correct key"
    );
    let mut connection =
        crate::storage::model::Connection::unprotect(&record, &secrets.credential_key)?;
    connection.identity_marker = proof.publication.identity.clone().unwrap();
    let source = crate::storage::journal::source::Source {
        connection,
        journal: remote.journal.clone(),
        material: remote.format().key.material,
    };
    let (recovered, cut) = scanner
        .replay(catalog, &source, proof, &nodes[0].disk(), None)
        .await?;
    assert!(recovered.buckets.is_empty());
    assert_eq!(cut.point.sequence, proof.publication.through);
    let mirrored = Uuid::now_v7();
    let both = nodes
        .iter()
        .map(|node| Ok(node.announcement()?.media.media_id))
        .collect::<Result<Vec<_>>>()?;
    scanner.collect(mirrored, namespace, &both).await?;
    let candidates = crate::model::storage_recovery::verify::fragments(
        backend.as_ref(),
        mirrored,
        part,
        &history[0].1,
    )
    .await?;
    if let Some(fault) = rollback_fault {
        return Box::pin(recovery_rollback(
            &backend,
            &secrets,
            &nodes,
            &store.native.as_ref().unwrap().pool,
            &history[0].1,
            proof,
            &candidates[0],
            fault,
        ))
        .await;
    }
    backup_move_after_evidence_reset(backend.as_ref(), proof, &candidates[0]).await?;
    let damaged = &candidates
        .iter()
        .find(|r| r.header.media == media)
        .context("test recovery fragment missing")?
        .header;
    nodes[0].corrupt(damaged, 0).await?;
    scanner
        .decode(
            mirrored,
            part,
            proof.publication.through,
            Some(&remote.format()),
            &mut Default::default(),
            &nodes[0].disk(),
        )
        .await?;
    assert_eq!(
        backend
            .catalog_page(mirrored, 5, None, None)
            .await?
            .entries
            .len(),
        1
    );
    nodes[0].fragment_byte(damaged, 0, b'M').await?;
    let mut candidate = proof.publication.clone();
    candidate.id = Uuid::now_v7();
    candidate.revision += 1;
    candidate.previous = Some(proof.link()?);
    candidate.manifest = updated.manifest.digest()?;
    let candidate = crate::model::storage_recovery::Proof::sign(
        candidate,
        &secrets.credential_key,
        &updated.manifest,
    )?;
    nodes[0].evidence_file(&candidate, false).await?;
    assert_eq!(
        scanner.collect(Uuid::now_v7(), namespace, &[media]).await?,
        *proof,
        "a file outside the committed head must not advance recovery"
    );
    let missing = crate::model::storage_recovery::Link {
        id: Uuid::now_v7(),
        digest: [7; 32],
    };
    nodes[0].recovery_head(namespace, &missing).await?;
    assert!(
        scanner
            .collect(Uuid::now_v7(), namespace, &[media])
            .await
            .is_err()
    );
    nodes[0].recovery_head(namespace, &proof.link()?).await?;
    nodes[0].evidence_file(proof, true).await?;
    let incomplete = Uuid::now_v7();
    assert!(
        scanner
            .collect(incomplete, namespace, &[media])
            .await
            .is_err()
    );
    nodes[0].evidence_file(proof, false).await?;
    nodes[0].evidence_file(&candidate, true).await?;
    assert_eq!(
        scanner.collect(incomplete, namespace, &[media]).await?,
        *proof
    );
    JournalStore::release(backend.as_ref(), namespace, token, None).await?;
    let mut native = store.native.as_ref().unwrap().as_ref().clone();
    native.authority = crate::storage::native::store::Authority::Control(fresh);
    native_snapshots(&backend, &native, &remote, &record, &secrets).await?;
    let checkpoint_catalog = Uuid::now_v7();
    let checkpoint = scanner
        .collect(checkpoint_catalog, namespace, &both)
        .await?;
    let mut source = source;
    source.connection.identity_marker = checkpoint.publication.identity.clone().unwrap();
    let (expected, expected_cut) = source.read(&native, None).await?;
    let (restored, restored_cut) = scanner
        .replay(
            checkpoint_catalog,
            &source,
            &checkpoint,
            &nodes[0].disk(),
            None,
        )
        .await?;
    assert_eq!(restored_cut, expected_cut);
    assert_eq!(restored.buckets.len(), expected.buckets.len());
    for reference in expected.materials.keys() {
        assert!(restored.known(*reference)?);
    }
    assert!(
        scanner
            .recover(
                checkpoint_catalog,
                &source,
                &checkpoint,
                &nodes[0].disk(),
                None
            )
            .await
            .err()
            .expect("recovery must not replace the deliberately deleted online snapshot entry")
            .to_string()
            .contains("physical recovery revision conflicts")
    );
    assert!(
        !backend
            .catalog_page(checkpoint_catalog, 3, None, None)
            .await?
            .entries
            .is_empty()
    );
    let old_root = checkpoint
        .publication
        .root
        .as_ref()
        .unwrap()
        .intent
        .operation;
    for node in &nodes {
        node.apply(
            backend
                .announce(
                    &node.state,
                    &secrets.credential_key,
                    node.run,
                    node.announcement()?,
                )
                .await?,
        )
        .await?;
    }
    let document = crate::storage::marker::Document::read(&native)
        .await?
        .context("missing native root")?;
    document.set_journal(&native, &source.journal).await?;
    let mut tx = physical::begin(backend.as_ref()).await?;
    super::super::queries::storage_journal::test_expire(old_root)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    assert!(
        backend.reclaim_page(old_root, false).await.is_err(),
        "the last published recovery root must survive marker replacement"
    );
    assert!(
        !backend
            .collect_candidates(namespace, 64)
            .await?
            .contains(&old_root)
    );
    Ok(())
}

#[cfg(feature = "fault-injection")]
async fn recovery_rollback(
    backend: &std::sync::Arc<Backend>,
    secrets: &std::sync::Arc<crate::config::Secrets>,
    primaries: &[crate::node::storage::TestNode],
    pool: &crate::storage::native::transport::Pool,
    manifest: &crate::model::storage_cluster::Manifest,
    proof: &crate::model::storage_recovery::Proof,
    receipt: &Receipt,
    fault: EvidenceFault,
) -> Result<()> {
    use super::super::queries::{storage_backup as b, storage_journal as j, storage_move as m};
    use crate::model::{
        journal::native::NativeJournal,
        storage_cluster::{Members, MoveInput, StorageClusters},
        storage_transfer::Action,
    };
    let p = &crate::authorization::Principal::Local;
    let key = &secrets.credential_key;
    let h = &receipt.header;
    let ns = proof.publication.namespace;
    let backups = [
        live_member(backend, key, Some("archive"), true).await?,
        live_member(backend, key, Some("archive"), true).await?,
    ];
    let a = backups[0].announcement()?.media.media_id;
    let b_disk = backups[1].announcement()?.media.media_id;
    let cluster = backend.placement_snapshot(h.cluster).await?.0;
    let cluster = backend
        .add_members(
            p,
            cluster.id,
            Members {
                revision: cluster.revision,
                media_ids: vec![a, b_disk],
            },
        )
        .await?;
    let sync = async || -> Result<()> {
        sync_handoff_members(backend, primaries, key).await?;
        sync_handoff_members(backend, &backups, key).await
    };
    sync().await?;
    let worker = || {
        std::sync::Arc::new(crate::storage::native::control::Control::new(
            backend.clone(),
            backend.clone(),
            secrets.clone(),
        ))
    };
    let primary = primaries
        .iter()
        .find(|n| n.announcement().unwrap().media.media_id == h.media)
        .unwrap();
    let read = backup_test_grant(
        primary,
        key,
        Action::Read {
            receipt: receipt.clone(),
            offset: 0,
            length: h.shard_bytes,
        },
    )?;
    let write = backup_test_grant(
        &backups[0],
        key,
        Action::Backup {
            header: h.clone(),
            verify_since: None,
        },
    )?;
    let ctl = worker();
    pool.publish(&ctl.publication_target(proof, manifest, a).await?)
        .await?;
    pool.write(write, pool.read(read, ctl.clone()).await?, ctl.as_ref())
        .await?;
    let slot = Uuid::now_v7();
    let mut tx = physical::begin(backend).await?;
    b::add(slot, h.operation, 0, 1).execute(&mut *tx).await?;
    b::assign(slot, "archive").execute(&mut *tx).await?;
    b::insert(slot, a, receipt).execute(&mut *tx).await?;
    b::checked(slot, h.sequence, h.shard, 1)
        .execute(&mut *tx)
        .await?;
    j::ensure_evidence(ns, a).execute(&mut *tx).await?;
    ensure!(
        j::receipt(ns, a, proof.publication.revision)
            .execute(&mut *tx)
            .await?
            .rows_affected()
            == 1
    );
    tx.commit().await?;
    let job = backend
        .start_move(
            p,
            cluster.id,
            MoveInput {
                revision: cluster.revision,
                source: a,
                target: Some(b_disk),
                bytes_per_second: None,
            },
        )
        .await?
        .id;
    sync().await?;
    let tick = async || -> Result<()> {
        let mut tx = physical::begin(backend).await?;
        m::checked(job, i64::MIN).execute(&mut *tx).await?;
        tx.commit().await?;
        ensure!(Box::pin(worker().maintain_member(backend.as_ref(), pool)).await?);
        Ok(())
    };
    let current = async || -> Result<(Uuid, String)> {
        let mut tx = physical::begin(backend).await?;
        let media = b::file(slot, h.sequence, h.shard)
            .fetch_one(&mut *tx)
            .await?
            .0;
        let state = m::job(job).fetch_one(&mut *tx).await?.5;
        tx.commit().await?;
        Ok((media, state))
    };
    for _ in 0..12 {
        if current().await?.0 == b_disk {
            break;
        }
        tick().await?;
    }
    ensure!(current().await?.0 == b_disk);
    ensure!(backend.native_evidence(ns, b_disk).await? == proof.publication.revision);
    if matches!(
        fault,
        EvidenceFault::WitnessMissing
            | EvidenceFault::WitnessCorrupt
            | EvidenceFault::WitnessTimeout
            | EvidenceFault::WitnessFull
    ) {
        for _ in 0..12 {
            if current().await?.1 == "completed" {
                break;
            }
            tick().await?;
        }
        ensure!(current().await?.1 == "completed");
        return Box::pin(recovery_witness_drain(
            backend,
            key,
            primaries,
            &backups,
            pool,
            proof,
            receipt,
            slot,
            worker(),
            fault,
        ))
        .await;
    }
    backend
        .move_state(
            p,
            h.cluster,
            job,
            backend.placement_snapshot(h.cluster).await?.0.revision,
            "cancel",
        )
        .await?;
    sync().await?;
    if matches!(
        fault,
        EvidenceFault::Scheduler
            | EvidenceFault::EvidenceScheduler
            | EvidenceFault::SharedSlots(_)
            | EvidenceFault::Owners
    ) {
        if matches!(fault, EvidenceFault::EvidenceScheduler) {
            backups[0].evidence_file(proof, true).await?;
            let mut tx = physical::begin(backend).await?;
            b::reset_evidence(ns, a).execute(&mut *tx).await?;
            tx.commit().await?;
        }
        tokio::fs::remove_file(backups[0].disk().root.join(h.area.path(h.fragment))).await?;
        return Box::pin(concurrent_backup_rollback(
            backend, secrets, primaries, &backups, receipt, slot, job, fault,
        ))
        .await;
    }
    let disk = backups[0].disk();
    let repairable = matches!(fault, EvidenceFault::Missing);
    match fault {
        EvidenceFault::Missing | EvidenceFault::Full => {
            backups[0].evidence_file(proof, true).await?
        }
        EvidenceFault::Head => {
            tokio::fs::write(
                disk.root
                    .join("recovery/heads")
                    .join(format!("{}.json", ns.simple())),
                b"{",
            )
            .await?;
        }
        EvidenceFault::WitnessCorrupt
        | EvidenceFault::WitnessMissing
        | EvidenceFault::WitnessFull
        | EvidenceFault::WitnessTimeout
        | EvidenceFault::Scheduler
        | EvidenceFault::EvidenceScheduler
        | EvidenceFault::SharedSlots(_)
        | EvidenceFault::Owners => unreachable!(),
        EvidenceFault::DanglingHead => {
            let mut link = proof.link()?;
            link.id = Uuid::now_v7();
            backups[0].recovery_head(ns, &link).await?;
        }
        EvidenceFault::History => {
            let path = disk
                .root
                .join("recovery/history")
                .join(ns.simple().to_string())
                .join(format!("{}.json", proof.publication.id.simple()));
            tokio::fs::write(path, b"{").await?;
        }
    }
    let _reservation = if matches!(fault, EvidenceFault::Full) {
        let budget = disk.data.as_ref().unwrap();
        let (limit, used, reserved) = budget.snapshot();
        Some(budget.reserve(limit - used - reserved)?)
    } else {
        None
    };
    // Leave the old cursor in place. The file check must detect the physical failure first.
    for _ in 0..16 {
        if current().await?.1 == "cancelled" {
            break;
        }
        tick()
            .await
            .context("cancelled recovery backup could not settle its publication evidence")?;
    }
    let expected = if repairable { a } else { b_disk };
    ensure!(current().await? == (expected, "cancelled".into()));
    ensure!(
        backend.native_evidence(ns, a).await?
            == if repairable {
                proof.publication.revision
            } else {
                0
            }
    );
    let mut tx = physical::begin(backend).await?;
    ensure!(!m::occupied(a, b_disk).fetch_one(&mut *tx).await?);
    tx.commit().await?;
    let disk = &backups[if repairable { 0 } else { 1 }];
    let grant = backup_test_grant(
        disk,
        key,
        Action::BackupCheck {
            receipt: receipt.clone(),
            verify_since: None,
            evidence: Some(proof.link()?),
        },
    )?;
    ensure!(
        pool.check_fragment(&grant, &FixedTestGrant)
            .await?
            .receipt
            .receipt
            == *receipt
    );
    Ok(())
}

#[cfg(feature = "fault-injection")]
async fn concurrent_backup_rollback(
    backend: &std::sync::Arc<Backend>,
    secrets: &std::sync::Arc<crate::config::Secrets>,
    primaries: &[crate::node::storage::TestNode],
    backups: &[crate::node::storage::TestNode],
    receipt: &Receipt,
    slot: Uuid,
    job: Uuid,
    fault: EvidenceFault,
) -> Result<()> {
    use super::super::queries::{storage_backup as b, storage_move as m};
    use crate::model::{
        cluster::NodeSessions,
        node::{HandoffAction, HandoffInput},
        storage_cluster::{Members, StorageClusters},
        storage_transfer::Action,
    };
    use crate::storage::native::{control::Control, transport::Pool};
    use std::{sync::Arc, time::Duration};
    let schedule = !matches!(fault, EvidenceFault::Owners);
    let replay = matches!(fault, EvidenceFault::EvidenceScheduler);
    let shared_limit = match fault {
        EvidenceFault::SharedSlots(n) => Some(n),
        _ => None,
    };
    let h = &receipt.header;
    let key = &secrets.credential_key;
    let p = &crate::authorization::Principal::Local;
    let control = || {
        Arc::new(Control::new(
            backend.clone(),
            backend.clone(),
            secrets.clone(),
        ))
    };
    let pool = Arc::new(Pool::new(Duration::from_secs(60)));
    let spare = if schedule {
        let node = live_member(backend, key, None, false).await?;
        let media = node.announcement()?.media.media_id;
        let revision = backend.placement_snapshot(h.cluster).await?.0.revision;
        backend
            .add_members(
                p,
                h.cluster,
                Members {
                    revision,
                    media_ids: vec![media],
                },
            )
            .await?;
        sync_handoff_members(backend, primaries, key).await?;
        sync_handoff_members(backend, backups, key).await?;
        sync_handoff_members(backend, std::slice::from_ref(&node), key).await?;
        Some(node)
    } else {
        None
    };
    let cleanup = if shared_limit.is_some() {
        let node = live_member(backend, key, Some("retired"), true).await?;
        let media = node.announcement()?.media.media_id;
        backend
            .add_members(
                p,
                h.cluster,
                Members {
                    revision: backend.placement_snapshot(h.cluster).await?.0.revision,
                    media_ids: vec![media],
                },
            )
            .await?;
        sync_handoff_members(backend, primaries, key).await?;
        sync_handoff_members(backend, backups, key).await?;
        sync_handoff_members(backend, std::slice::from_ref(&node), key).await?;
        if let Some(spare) = &spare {
            sync_handoff_members(backend, std::slice::from_ref(spare), key).await?;
        }
        let file = node.disk().root.join(h.area.path(h.fragment));
        tokio::fs::create_dir_all(file.parent().unwrap()).await?;
        tokio::fs::copy(backups[1].disk().root.join(h.area.path(h.fragment)), &file).await?;
        Some((node, media, file))
    } else {
        None
    };
    let mapped = async || -> Result<Uuid> {
        let mut tx = physical::begin(backend).await?;
        let id = b::file(slot, h.sequence, h.shard)
            .fetch_one(&mut *tx)
            .await?
            .0;
        tx.commit().await?;
        Ok(id)
    };
    let original = backups[0].announcement()?.media.media_id;
    let replacement = backups[1].announcement()?.media.media_id;
    // Keep the target readable while the first writer holds one disk I/O permit.
    backups[0].disk().io.add_permits(1);
    let barrier = tempfile::Builder::new()
        .prefix(if replay {
            "storage-evidence-synced"
        } else {
            "storage-fragment-content"
        })
        .rand_bytes(0)
        .tempfile_in(std::env::var("MOKYU_TEST_FAULT_DIR")?)?;
    let hit = barrier.path().with_extension("hit");
    let admission = crate::cluster::handoff::Admission::new(false);
    let mut jobs = tokio::task::JoinSet::new();
    {
        let (first, db, pool, admission) =
            (control(), backend.clone(), pool.clone(), admission.clone());
        jobs.spawn(async move {
            if schedule {
                let wake = tokio::sync::Notify::new();
                let slots = Arc::new(tokio::sync::Semaphore::new(shared_limit.unwrap_or(1)));
                let members = first.member_queue(db.clone(), pool.clone(), slots.clone(), &wake, || admission.enter());
                if shared_limit.is_some() {
                    tokio::select! {
                        result = members => result,
                        () = first.discard_queue(pool, slots, || admission.enter()) => anyhow::bail!("backup cleanup stopped"),
                    }
                } else {
                    members.await
                }
            } else {
                Box::pin(first.maintain_member(db.as_ref(), &pool))
                    .await
                    .map(|_| ())
            }
        });
    }
    tokio::time::timeout(Duration::from_secs(12), async {
        while !hit.is_file() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("the original disk did not start its rollback write")?;
    ensure!(mapped().await? == replacement);
    let wait_removed = async |media| -> Result<()> {
        tokio::time::timeout(Duration::from_secs(12), async {
            loop {
                let mut tx = physical::begin(backend).await?;
                let removed = b::discard_state(media, h.fragment)
                    .fetch_one(&mut *tx)
                    .await?
                    .1;
                tx.commit().await?;
                if removed {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .context("independent backup did not obtain a maintenance slot")?
    };
    if let Some((_, media, path)) = &cleanup {
        let mut tx = physical::begin(backend).await?;
        b::discard(*media, receipt, 1).execute(&mut *tx).await?;
        tx.commit().await?;
        if shared_limit == Some(1) {
            tokio::time::sleep(Duration::from_secs(6)).await;
            let mut tx = physical::begin(backend).await?;
            ensure!(
                path.is_file()
                    && b::discard_state(*media, h.fragment)
                        .fetch_one(&mut *tx)
                        .await?
                        == (None, false, 1),
                "backup cleanup exceeded the shared maintenance limit"
            );
            tx.commit().await?;
        } else {
            wait_removed(*media).await?;
            ensure!(!path.is_file() && mapped().await? == replacement);
        }
    }
    let successor = if let Some(spare) = &spare {
        let source = primaries[0].announcement()?.media.media_id;
        let handoff = backend
            .handoff(
                p,
                primaries[0].state.node_id,
                Some(HandoffInput {
                    revision: 0,
                    action: HandoffAction::Prepare,
                }),
            )
            .await?;
        let owner = handoff.operation.unwrap();
        let other = tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let mut tx = physical::begin(backend).await?;
                let found = m::handoff_jobs(owner).fetch_optional(&mut *tx).await?;
                if let Some(id) = found {
                    let row = m::job(id).fetch_one(&mut *tx).await?;
                    ensure!(row.3 == source && row.4 == spare.announcement()?.media.media_id);
                    tx.commit().await?;
                    return Ok::<_, anyhow::Error>(id);
                }
                tx.commit().await?;
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .context("a slow backup blocked admission of an unrelated drain")??;
        ensure!(admission.active() >= 1 && mapped().await? == replacement);
        if replay {
            backend
                .handoff(
                    p,
                    primaries[0].state.node_id,
                    Some(HandoffInput {
                        revision: handoff.revision,
                        action: HandoffAction::Cancel,
                    }),
                )
                .await?;
            tokio::time::timeout(Duration::from_secs(8), async {
                loop {
                    let mut tx = physical::begin(backend).await?;
                    let state = m::job(other).fetch_one(&mut *tx).await?.5;
                    tx.commit().await?;
                    if state == "cancelled" {
                        return Ok::<_, anyhow::Error>(());
                    }
                    tokio::time::sleep(Duration::from_millis(40)).await;
                }
            })
            .await
            .context("slow evidence blocked an unswitched cancellation")??;
            ensure!(mapped().await? == replacement);
        }
        None
    } else {
        let second = control();
        tokio::time::sleep(Duration::from_millis(2200)).await;
        Box::pin(second.maintain_member(backend.as_ref(), &pool)).await?;
        let mut tx = physical::begin(backend).await?;
        let (token, deadline) = m::copy_owner(job).fetch_one(&mut *tx).await?;
        let token = token.context("a live copy lost its owner")?;
        ensure!(
            m::backup_list(job, true)
                .fetch_optional(&mut *tx)
                .await?
                .is_some(),
            "a second control abandoned an active rollback"
        );
        tx.commit().await?;
        tokio::time::timeout(Duration::from_secs(28), async {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let mut tx = physical::begin(backend).await?;
                let (owner, until) = m::copy_owner(job).fetch_one(&mut *tx).await?;
                tx.commit().await?;
                ensure!(owner == Some(token), "the live rollback lost its lease");
                if until > deadline {
                    return Ok::<(), anyhow::Error>(());
                }
            }
        })
        .await
        .context("the control did not renew its in-flight copy")??;
        // Simulate a stopped owner's expired lease while its disk writer still holds the fragment.
        let mut tx = physical::begin(backend).await?;
        m::checked(job, 0).execute(&mut *tx).await?;
        tx.commit().await?;
        let result = Box::pin(second.maintain_member(backend.as_ref(), &pool)).await;
        ensure!(result.is_err() && mapped().await? == replacement);
        ensure!(!backend.renew_move_copy(job, token).await?);
        ensure!(
            backend
                .retain_rollback_backup(job, original, slot, receipt, Some(token))
                .await
                .is_err()
        );
        let mut tx = physical::begin(backend).await?;
        ensure!(
            m::backup_list(job, true)
                .fetch_optional(&mut *tx)
                .await?
                .is_some()
        );
        let successor = Uuid::now_v7();
        let until = chrono::Utc::now().timestamp_micros() + 60_000_000;
        ensure!(
            m::claim_copy(job, successor, until)
                .execute(&mut *tx)
                .await?
                .rows_affected()
                == 1
        );
        tx.commit().await?;
        backend.release_move_copy(job, token).await?;
        ensure!(backend.renew_move_copy(job, successor).await?);
        Some(successor)
    };
    if let Some((node, _, _)) = &cleanup {
        // The independent disk receives the new handoff layout while the move still holds its slot.
        sync_handoff_members(backend, std::slice::from_ref(node), key).await?;
    }
    drop(barrier);
    if let Some(successor) = successor {
        let _outcome = tokio::time::timeout(Duration::from_secs(8), jobs.join_next())
            .await?
            .context("the first control did not finish")??;
        ensure!(mapped().await? == replacement && backend.renew_move_copy(job, successor).await?);
        backend.release_move_copy(job, successor).await?;
    }
    tokio::time::timeout(Duration::from_secs(15), async {
        while mapped().await? != original {
            if let Some(spare) = &spare {
                // A new handoff publishes a manifest that live storage nodes receive on their reports.
                sync_handoff_members(backend, primaries, key).await?;
                sync_handoff_members(backend, backups, key).await?;
                sync_handoff_members(backend, std::slice::from_ref(spare), key).await?;
                if let Some((node, _, _)) = &cleanup {
                    sync_handoff_members(backend, std::slice::from_ref(node), key).await?;
                }
            } else {
                let _ = Box::pin(control().maintain_member(backend.as_ref(), &pool)).await?;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok::<(), anyhow::Error>(())
    })
    .await
    .context("rollback did not settle on the original disk")??;
    if let Some((_, media, path)) = &cleanup {
        wait_removed(*media).await?;
        ensure!(!path.is_file());
    }
    jobs.shutdown().await;
    let check = backup_test_grant(
        &backups[0],
        key,
        Action::BackupCheck {
            receipt: receipt.clone(),
            verify_since: None,
            evidence: None,
        },
    )?;
    ensure!(
        pool.check_fragment(&check, &FixedTestGrant)
            .await?
            .receipt
            .receipt
            == *receipt
    );
    Ok(())
}

#[cfg(feature = "fault-injection")]
async fn recovery_witness_drain(
    backend: &std::sync::Arc<Backend>,
    key: &crate::content::codec::Key,
    primaries: &[crate::node::storage::TestNode],
    disks: &[crate::node::storage::TestNode],
    pool: &crate::storage::native::transport::Pool,
    proof: &crate::model::storage_recovery::Proof,
    receipt: &Receipt,
    slot: Uuid,
    worker: std::sync::Arc<crate::storage::native::control::Control>,
    fault: EvidenceFault,
) -> Result<()> {
    use super::super::queries::{storage_backup as b, storage_move as m};
    use crate::model::{
        cluster::NodeSessions,
        journal::native::NativeJournal,
        node::{HandoffAction, HandoffInput},
        storage_cluster::{Members, StorageClusters},
        storage_transfer::Action,
    };
    let p = &crate::authorization::Principal::Local;
    let h = &receipt.header;
    let retained = disks[0].announcement()?.media.media_id;
    let current = disks[1].announcement()?.media.media_id;
    let original = disks[0].disk().root.join(h.area.path(h.fragment));
    let spare = if !matches!(fault, EvidenceFault::WitnessMissing) {
        let spare = live_member(backend, key, Some("archive"), true).await?;
        let revision = backend.placement_snapshot(h.cluster).await?.0.revision;
        backend
            .add_members(
                p,
                h.cluster,
                Members {
                    revision,
                    media_ids: vec![spare.announcement()?.media.media_id],
                },
            )
            .await?;
        Some(spare)
    } else {
        None
    };
    let disk = disks[1].disk();
    if matches!(fault, EvidenceFault::WitnessCorrupt) {
        let head = disk
            .root
            .join("recovery/heads")
            .join(format!("{}.json", h.namespace.simple()));
        tokio::fs::write(head, b"{").await?;
    } else {
        disks[1].evidence_file(proof, true).await?;
    }
    let handoff = backend
        .handoff(
            p,
            disks[0].state.node_id,
            Some(HandoffInput {
                revision: 0,
                action: HandoffAction::Prepare,
            }),
        )
        .await?;
    let sync = async || -> Result<()> {
        sync_handoff_members(backend, primaries, key).await?;
        sync_handoff_members(backend, disks, key).await?;
        if let Some(spare) = &spare {
            sync_handoff_members(backend, std::slice::from_ref(spare), key).await?;
        }
        Ok(())
    };
    sync().await?;
    let due = async || -> Result<()> {
        let mut tx = physical::begin(backend).await?;
        ensure!(
            b::claim_discard(retained, h.fragment, Uuid::now_v7(), 0)
                .execute(&mut *tx)
                .await?
                .rows_affected()
                == 1
        );
        tx.commit().await?;
        Ok(())
    };
    due().await?;
    ensure!(original.is_file());
    if matches!(fault, EvidenceFault::WitnessTimeout) {
        // Hold the write after fsync until the real gRPC deadline expires.
        let barrier = std::path::PathBuf::from(std::env::var("MOKYU_TEST_FAULT_DIR")?)
            .join("storage-evidence-synced");
        tokio::fs::write(&barrier, []).await?;
        let impatient =
            crate::storage::native::transport::Pool::new(std::time::Duration::from_secs(1));
        let result = Box::pin(worker.discard_backup(&impatient)).await;
        tokio::fs::remove_file(&barrier).await?;
        ensure!(result.is_err() && barrier.with_extension("hit").is_file() && original.is_file());
        let mut tx = physical::begin(backend).await?;
        ensure!(
            m::handoff_jobs(handoff.operation.unwrap())
                .fetch_optional(&mut *tx)
                .await?
                .is_none(),
            "a transient publication failure redirected the witness"
        );
        ensure!(
            b::file(slot, h.sequence, h.shard)
                .fetch_one(&mut *tx)
                .await?
                .0
                == current
        );
        tx.commit().await?;
        ensure!(
            !spare
                .as_ref()
                .unwrap()
                .disk()
                .root
                .join(h.area.path(h.fragment))
                .exists()
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while disk.pending.lock().unwrap().contains(&h.namespace) {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await?;
        due().await?;
    }
    let _reservation = if matches!(fault, EvidenceFault::WitnessFull) {
        let budget = disk.data.as_ref().unwrap();
        let (limit, used, reserved) = budget.snapshot();
        Some(budget.reserve(limit - used - reserved)?)
    } else {
        None
    };
    let result = Box::pin(worker.discard_backup(pool)).await;
    let witness = if matches!(
        fault,
        EvidenceFault::WitnessCorrupt | EvidenceFault::WitnessFull
    ) {
        let spare = spare.as_ref().unwrap();
        ensure!(result.is_err() && original.is_file());
        let mut tx = physical::begin(backend).await?;
        let job = m::handoff_jobs(handoff.operation.unwrap())
            .fetch_optional(&mut *tx)
            .await?
            .context("drain did not replace the unusable witness")?;
        let row = m::job(job).fetch_one(&mut *tx).await?;
        ensure!(row.3 == current && row.4 == spare.announcement()?.media.media_id);
        tx.commit().await?;
        // Only the old disk now has a readable backup body. Its discard stays fenced until the new receipt.
        let path = h.area.path(h.fragment);
        tokio::fs::remove_file(disks[1].disk().root.join(&path)).await?;
        for node in primaries {
            node.set_connected(false);
        }
        for _ in 0..16 {
            let mut tx = physical::begin(backend).await?;
            let done = m::job(job).fetch_one(&mut *tx).await?.5 == "completed";
            m::checked(job, i64::MIN).execute(&mut *tx).await?;
            tx.commit().await?;
            if done {
                break;
            }
            ensure!(original.is_file());
            ensure!(Box::pin(worker.maintain_member(backend.as_ref(), pool)).await?);
        }
        let mut tx = physical::begin(backend).await?;
        ensure!(m::job(job).fetch_one(&mut *tx).await?.5 == "completed");
        tx.commit().await?;
        due().await?;
        ensure!(Box::pin(worker.discard_backup(pool)).await?);
        spare
    } else {
        ensure!(result.context("missing witness history was not replayed before cleanup")?);
        &disks[1]
    };
    let media = witness.announcement()?.media.media_id;
    let mut tx = physical::begin(backend).await?;
    ensure!(
        b::file(slot, h.sequence, h.shard)
            .fetch_one(&mut *tx)
            .await?
            .0
            == media
    );
    tx.commit().await?;
    ensure!(!original.exists());
    ensure!(backend.native_evidence(h.namespace, media).await? == proof.publication.revision);
    let check = backup_test_grant(
        witness,
        key,
        Action::BackupCheck {
            receipt: receipt.clone(),
            verify_since: None,
            evidence: Some(proof.link()?),
        },
    )?;
    ensure!(
        pool.check_fragment(&check, &FixedTestGrant)
            .await?
            .receipt
            .receipt
            == *receipt
    );
    let node = &disks[0];
    backend.report_session(&node.state, key, node.run, &crate::model::node::NodeReport {
        boot_id: node.run.boot, sequence: 2, sampled_at: chrono::Utc::now(), metadata: None,
        status: serde_json::json!({"draining":true,"handoff_reconciled":true,"handoff_revision":handoff.revision,
            "storage_admission_closed":true,"storage_streams":0}),
    },0).await?;
    ensure!(backend.handoff(p, node.state.node_id, None).await?.state == "offline_ready");
    Ok(())
}

#[cfg(feature = "fault-injection")]
async fn backup_move_after_evidence_reset(
    backend: &Backend,
    proof: &crate::model::storage_recovery::Proof,
    receipt: &Receipt,
) -> Result<()> {
    use super::super::queries::{
        storage_backup as backups, storage_journal as journal, storage_move as moves,
    };
    use crate::model::{
        journal::native::NativeJournal,
        storage_cluster::{MemberMove, MoveStep, StorageClusters},
    };
    let namespace = proof.publication.namespace;
    let slot = Uuid::now_v7();
    let job = MemberMove {
        id: Uuid::now_v7(),
        cluster: proof.publication.cluster,
        group: Uuid::nil(),
        source: Uuid::now_v7(),
        target: Uuid::now_v7(),
        state: "moving".into(),
        bytes_per_second: 8192,
    };
    let mut tx = physical::begin(backend).await?;
    backups::add(slot, receipt.header.operation, 0, 1)
        .execute(&mut *tx)
        .await?;
    backups::assign(slot, "archive").execute(&mut *tx).await?;
    backups::insert(slot, job.source, receipt)
        .execute(&mut *tx)
        .await?;
    backups::checked(slot, receipt.header.sequence, receipt.header.shard, 1)
        .execute(&mut *tx)
        .await?;
    moves::add(&job, 1).execute(&mut *tx).await?;
    moves::backup_stage(job.id, slot, receipt)
        .execute(&mut *tx)
        .await?;
    journal::ensure_evidence(namespace, job.source)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;

    let next = async || {
        let mut tx = physical::begin(backend).await?;
        moves::checked(job.id, i64::MIN).execute(&mut *tx).await?;
        tx.commit().await?;
        backend
            .advance_move()
            .await?
            .context("missing backup move step")
    };
    backend
        .move_evidence(job.id, job.target, namespace, Some(proof), None)
        .await?;
    backend
        .move_evidence(job.id, job.target, namespace, None, None)
        .await?;
    assert_eq!(backend.native_evidence(namespace, job.source).await?, 0);
    assert!(
        matches!(next().await?, MoveStep::Evidence {job: id, media, namespace: ns, after: 0, through, ..}
        if id == job.id && media == job.target && ns == namespace && through == proof.publication.revision)
    );
    backend
        .move_evidence(job.id, job.target, namespace, Some(proof), None)
        .await?;
    assert!(
        matches!(next().await?, MoveStep::Backup {slot: id, receipt: planned, remove: false, ..}
        if id == slot && planned == *receipt)
    );

    let mut tx = physical::begin(backend).await?;
    moves::state(job.id, "cancelled").execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(())
}

#[cfg(feature = "fault-injection")]
async fn native_snapshots(
    backend: &std::sync::Arc<Backend>,
    native: &crate::storage::native::store::Store,
    remote: &crate::storage::journal::remote::Remote,
    record: &crate::storage::model::Record,
    secrets: &std::sync::Arc<crate::config::Secrets>,
) -> Result<()> {
    use crate::{
        model::journal::{
            native::{NativeJournal, SnapshotFile},
            snapshots::{Action, SnapshotStore},
        },
        storage::{
            external::objects::Condition,
            journal::{FrameType, remote::publish_snapshot, snapshot, source::Source},
        },
    };
    use object_store::{ObjectStore, ObjectStoreExt, path::Path};
    use std::{sync::Arc, time::Duration};
    let namespace = record.id;
    let bucket = Uuid::now_v7();
    let raw = Uuid::now_v7();
    let path = crate::storage::location::Layout::S3.object(raw);
    let mut options = object_store::PutOptions {
        mode: object_store::PutMode::Create,
        ..Default::default()
    };
    options
        .extensions
        .insert(crate::storage::native::store::Publication {
            owner: raw,
            area: Area::Blocks,
        });
    use futures_util::StreamExt;
    let intent = native
        .write(
            &path,
            4096,
            futures_util::stream::iter([Ok(bytes::Bytes::from(vec![7; 4096]))]).boxed(),
            options,
        )
        .await?;
    backend
        .publish_object(namespace, intent.payload, raw)
        .await?;
    let hold = crate::model::journal::record::Hold {
        unit: "raw",
        storage: namespace,
        address: raw,
        key: None,
    };
    let mut tx = physical::begin(backend.as_ref()).await?;
    super::super::storage_journal::track(&mut tx, &hold).await?;
    tx.commit().await?;
    let mut last_index = None;
    for round in 0..2 {
        backend
            .snapshot_request(
                &crate::authorization::Principal::Local,
                namespace,
                Action::New,
            )
            .await?;
        let token = Uuid::now_v7();
        assert!(backend.snapshot_claim(namespace, token).await?);
        let job = Arc::new(
            backend
                .snapshot_begin(namespace, token)
                .await?
                .context("snapshot cut not ready")?,
        );
        let format = crate::storage::journal::Format {
            encrypted: job.encrypt_frames,
            ..remote.format()
        };
        let capture = backend
            .native_snapshot_material(&job, token, &hold, None)
            .await?;
        assert!(capture.complete && capture.records.len() == 4);
        let rows: Vec<_> = (1..=256)
            .map(|seq| snapshot::Row::Delete {
                bucket,
                key: Uuid::new_v4().to_string(),
                generation: 1,
                seq,
            })
            .collect();
        let parts = snapshot::encode_pages(
            &format,
            job.id,
            0,
            &rows,
            4096,
            Some(bucket),
            Some(bucket),
            Some(&capture.records),
        )?;
        assert!(parts.len() > 1);
        backend
            .snapshot_page(&job, token, 0, 0, bucket, &parts, &[])
            .await?;
        let manifest = snapshot::Manifest {
            format_version: 1,
            id: job.id,
            parent: job.parent,
            sequence: job.sequence_no.try_into()?,
            tail: job.digest.as_deref().unwrap().try_into()?,
            pages: parts.iter().map(|(p, _)| p.clone()).collect(),
        };
        let manifest_path = SnapshotFile::Manifest.path(&job)?;
        let manifest_bytes = snapshot::native_envelope(
            &format,
            native
                .next_recovery_identity(&Path::from(manifest_path.clone()))
                .await?,
            job.id,
            FrameType::Manifest,
            &manifest_path,
            job.revision.try_into()?,
            &manifest,
        )?;
        let index = snapshot::Index {
            format_version: 1,
            snapshot: job.id,
            operation: job.id,
            revision: job.revision.try_into()?,
            sequence: job.sequence_no.try_into()?,
            manifest_digest: *blake3::hash(&manifest_bytes).as_bytes(),
            buckets: vec![],
            bucket_count: 0,
            excluded: vec![],
        };
        let index_identity = native
            .next_recovery_identity(&Path::from(snapshot::index_path()))
            .await?;
        if let Some(previous) = last_index {
            assert_eq!(index_identity.payload, previous);
            assert_eq!(index_identity.revision, 2);
        }
        last_index = Some(index_identity.payload);
        let index_bytes = snapshot::native_envelope(
            &format,
            index_identity,
            job.id,
            FrameType::Index,
            &snapshot::index_path(),
            job.revision.try_into()?,
            &index,
        )?;
        let checkpoint_path = SnapshotFile::Checkpoint.path(&job)?;
        let checkpoint_bytes = snapshot::native_envelope(
            &format,
            native
                .next_recovery_identity(&Path::from(checkpoint_path.clone()))
                .await?,
            job.id,
            FrameType::Index,
            &checkpoint_path,
            job.revision.try_into()?,
            &index,
        )?;
        backend
            .snapshot_seal(
                &job,
                token,
                &manifest_bytes,
                &index_bytes,
                Some(&checkpoint_bytes),
            )
            .await?;
        let saved = backend.snapshot_blobs(job.id).await?;
        assert_eq!(
            saved,
            (
                manifest_bytes.clone(),
                index_bytes.clone(),
                checkpoint_bytes.clone()
            )
        );
        let fake = format!("\"{}\"", Uuid::now_v7());
        assert!(
            backend
                .snapshot_receipt(&job, token, Some(0), &fake, None)
                .await
                .is_err()
        );
        for (page, bytes) in parts {
            let file = SnapshotFile::Page(page.number);
            let data = bytes::Bytes::from(bytes);
            let receipt = publish_snapshot(
                native,
                backend.as_ref(),
                &secrets.credential_key,
                &job,
                token,
                file,
                data.clone(),
                Condition::Absent,
            )
            .await?;
            let retry = publish_snapshot(
                native,
                backend.as_ref(),
                &secrets.credential_key,
                &job,
                token,
                file,
                data,
                Condition::Absent,
            )
            .await?;
            assert_eq!(receipt.etag, retry.etag);
        }
        publish_snapshot(
            native,
            backend.as_ref(),
            &secrets.credential_key,
            &job,
            token,
            SnapshotFile::Manifest,
            manifest_bytes.into(),
            Condition::Absent,
        )
        .await?;
        let condition = if let Some(parent) = job.parent {
            Condition::Match(backend.snapshot_parent_etag(parent).await?)
        } else {
            Condition::Absent
        };
        let index_bytes = bytes::Bytes::from(index_bytes);
        if round == 0 {
            let barrier = std::path::PathBuf::from(std::env::var("MOKYU_TEST_FAULT_DIR")?)
                .join("storage-evidence-published");
            let hit = barrier.with_extension("hit");
            if hit.exists() {
                tokio::fs::remove_file(&hit).await?;
            }
            tokio::fs::write(&barrier, b"hold").await?;
            let pending = {
                let backend = backend.clone();
                let native = native.clone();
                let credential = secrets.credential_key.clone();
                let job = job.clone();
                let data = index_bytes.clone();
                tokio::spawn(async move {
                    publish_snapshot(
                        &native,
                        backend.as_ref(),
                        &credential,
                        &job,
                        token,
                        SnapshotFile::Index,
                        data,
                        Condition::Absent,
                    )
                    .await
                })
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                while !hit.exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await?;
            assert!(
                backend
                    .snapshot_commit(&job, token, &fake, &fake, None, 0)
                    .await
                    .is_err()
            );
            assert!(backend.snapshot_status(namespace).await?.current.is_none());
            assert!(
                native
                    .head(&Path::from(snapshot::index_path()))
                    .await
                    .is_err()
            );
            pending.abort();
            assert!(pending.await.unwrap_err().is_cancelled());
            tokio::fs::remove_file(&barrier).await?;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let index_receipt = publish_snapshot(
            native,
            backend.as_ref(),
            &secrets.credential_key,
            &job,
            token,
            SnapshotFile::Index,
            index_bytes,
            condition,
        )
        .await?;
        assert!(
            backend
                .snapshot_commit(&job, token, &index_receipt.etag, &fake, None, 0)
                .await
                .is_err()
        );
        let checkpoint_receipt = publish_snapshot(
            native,
            backend.as_ref(),
            &secrets.credential_key,
            &job,
            token,
            SnapshotFile::Checkpoint,
            checkpoint_bytes.into(),
            Condition::Absent,
        )
        .await?;
        backend
            .snapshot_commit(
                &job,
                token,
                &index_receipt.etag,
                &checkpoint_receipt.etag,
                checkpoint_receipt.version.as_deref(),
                0,
            )
            .await?;
        assert_eq!(
            backend.snapshot_status(namespace).await?.current,
            Some(job.id)
        );
        backend.snapshot_release(namespace, token).await?;
        let source = Source {
            connection: crate::storage::model::Connection::unprotect(
                record,
                &secrets.credential_key,
            )?,
            journal: remote.journal.clone(),
            material: remote.key.material,
        };
        let (_, cut) = source.read(native, None).await?;
        assert_eq!(
            cut.checkpoint_revision,
            Some((remote.journal.writer_epoch, job.revision as u64))
        );
        if round == 1 {
            native_snapshot_gc(backend, native, namespace, secrets).await?;
            backend
                .remove_object(namespace, &snapshot::index_path(), None)
                .await?;
            let (_, recovered) = source.read(native, None).await?;
            assert_eq!(recovered.checkpoint_revision, cut.checkpoint_revision);
        }
    }
    Ok(())
}

#[cfg(feature = "fault-injection")]
async fn native_snapshot_gc(
    backend: &std::sync::Arc<Backend>,
    native: &crate::storage::native::store::Store,
    namespace: Uuid,
    secrets: &std::sync::Arc<crate::config::Secrets>,
) -> Result<()> {
    use crate::model::journal::{native::NativeJournal, snapshots::SnapshotStore};
    use object_store::{ObjectStoreExt, path::Path};
    use std::time::Duration;
    let mut token = Uuid::now_v7();
    assert!(backend.snapshot_claim(namespace, token).await?);
    let batch = backend.snapshot_gc(namespace, token, 0).await?;
    assert!(!batch.is_empty());
    for (index, file) in batch.into_iter().enumerate() {
        assert!(backend.snapshot_reclaimed(token, &file).await.is_err());
        let proof = backend
            .native_gc_prepare(token, &file, &secrets.credential_key)
            .await?;
        assert_eq!(proof.publication.retired.len(), 1);
        let operation = proof.publication.retired[0];
        assert!(backend.native_gc_acknowledge(token, &proof).await.is_err());
        assert!(
            native
                .head(&Path::from(file.file_path.clone()))
                .await
                .is_ok()
        );
        let retry = backend
            .native_gc_prepare(token, &file, &secrets.credential_key)
            .await?;
        assert_eq!(retry, proof);
        if index == 0 {
            backend.snapshot_release(namespace, token).await?;
            token = Uuid::now_v7();
            assert!(backend.snapshot_claim(namespace, token).await?);
            assert_eq!(
                backend.native_gc_pending(namespace, token).await?,
                Some(proof.clone())
            );
        }
        native
            .publish_evidence(backend.as_ref(), token, &proof)
            .await?;
        if index == 0 {
            let pin = Uuid::now_v7();
            let mut tx = physical::begin(backend.as_ref()).await?;
            super::super::queries::journal_restore::create(
                pin,
                namespace,
                b"pinned",
                &Default::default(),
            )
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            assert!(backend.native_gc_acknowledge(token, &proof).await.is_err());
            let mut tx = physical::begin(backend.as_ref()).await?;
            super::super::queries::journal_restore::cancel(pin, 1)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
        }
        backend.native_gc_acknowledge(token, &proof).await?;
        backend.native_gc_acknowledge(token, &proof).await?;
        assert!(backend.snapshot_reclaimed(token, &file).await.is_err());
        assert!(
            native
                .head(&Path::from(file.file_path.clone()))
                .await
                .is_err()
        );
        assert!(!native.reclaim_recovery(operation).await?);
        let mut tx = physical::begin(backend.as_ref()).await?;
        super::super::queries::storage_journal::test_expire(operation)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        if index == 0 {
            let pin = Uuid::now_v7();
            let mut tx = physical::begin(backend.as_ref()).await?;
            super::super::queries::journal_restore::create(
                pin,
                namespace,
                b"pinned",
                &Default::default(),
            )
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            assert!(!native.reclaim_recovery(operation).await?);
            let mut tx = physical::begin(backend.as_ref()).await?;
            super::super::queries::journal_restore::cancel(pin, 1)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            let barrier = tempfile::Builder::new()
                .prefix("storage-fragment-removed")
                .rand_bytes(0)
                .tempfile_in(std::env::var("MOKYU_TEST_FAULT_DIR")?)?;
            let hit = barrier.path().with_extension("hit");
            if hit.exists() {
                tokio::fs::remove_file(&hit).await?;
            }
            let pending = {
                let native = native.clone();
                tokio::spawn(async move { native.reclaim_recovery(operation).await })
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                while !hit.exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await?;
            // The original scheduling delay elapses while deletion has no reply.
            tokio::time::sleep(Duration::from_secs(6)).await;
            let competing = crate::storage::native::control::Control::new(
                backend.clone(),
                backend.clone(),
                secrets.clone(),
            );
            let pool = crate::storage::native::transport::Pool::new(Duration::from_secs(5));
            let retry = tokio::time::timeout(
                Duration::from_secs(2),
                competing.reclaim(
                    namespace,
                    operation,
                    crate::content::fragment::Area::Recovery,
                    &pool,
                ),
            )
            .await;
            pending.abort();
            let stopped = pending.await;
            drop(barrier);
            ensure!(
                stopped.is_err_and(|error| error.is_cancelled()),
                "first collection did not stop on cancellation"
            );
            ensure!(
                !retry.context("second control waited for a pending deletion")??,
                "second control repeated a pending deletion"
            );
        }
        assert!(native.reclaim_recovery(operation).await?);
        assert!(native.reclaim_recovery(operation).await?);
        backend.snapshot_reclaimed(token, &file).await?;
    }
    assert!(backend.native_gc_pending(namespace, token).await?.is_none());
    backend.snapshot_release(namespace, token).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database and MOKYU_TEST_PAYLOAD_CONFIG"]
async fn runtime_coverage_counts_enabled_reporters() -> Result<()> {
    use crate::{
        authorization::Principal,
        model::cluster::{NodeInventory, NodeSessions},
    };
    assert_eq!(
        std::env::var("MOKYU_TEST_ALLOW_STATE_CHANGES")?,
        "isolated-only"
    );
    let backend = physical::test_backend().await?;
    let key = crate::content::codec::Key::new("aes-256-gcm", [8; 32])?;
    for role in ["data", "worker", "node", "storage"] {
        backend
            .provision_node(&Principal::Local, role, role, &key)
            .await?;
    }
    backend.release("worker").await?;
    backend.aggregate_runtime(60, 86400).await?;
    let history = backend.cluster_runtime(&Default::default()).await?;
    assert_eq!(history.len(), 1);
    let point = &history[0];
    assert_eq!(
        (point.expected_nodes, point.reported_nodes, point.rate_nodes),
        (2, 0, 0)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn dashboard_reads_while_topology_is_locked() -> Result<()> {
    use crate::{
        authorization::Principal,
        model::{
            cluster::NodeSessions,
            storage_cluster::{MemberState, StorageClusters},
        },
    };
    let (backend, cluster, nodes, secrets) = live_fixture().await?;
    let lock = super::super::queries::storage_cluster::begin(&backend).await?;
    let read = async {
        let (health, space, overview) = tokio::try_join!(
            backend.health(&Principal::Local, cluster.id),
            backend.space(&Principal::Local, cluster.id),
            backend.overview()
        )?;
        ensure!(
            (health.online_members, health.total_members) == (2, 2)
                && health.online_primary == 2
                && space.groups == 1
                && overview.clusters.iter().any(|c| c.id == cluster.id),
            "dashboard read inconsistent topology"
        );
        Ok::<_, anyhow::Error>(())
    };
    tokio::time::timeout(std::time::Duration::from_secs(4), read).await??;
    lock.rollback().await?;
    backend
        .member_state(
            &Principal::Local,
            cluster.id,
            nodes[0].announcement()?.media.media_id,
            MemberState {
                revision: cluster.revision,
                state: "paused".into(),
            },
        )
        .await?;
    let health = backend.health(&Principal::Local, cluster.id).await?;
    assert_eq!((health.online_members, health.total_members), (2, 2));
    backend
        .close_session(&nodes[1].state, &secrets.credential_key, nodes[1].run)
        .await?;
    let health = backend.health(&Principal::Local, cluster.id).await?;
    assert_eq!((health.online_members, health.total_members), (1, 2));
    Ok(())
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and MOKYU_TEST_FAULT_DIR"]
async fn native_parallel_ranges_bound_prefetch_and_release_on_cancel() -> Result<()> {
    use crate::storage::native::{
        control::{Control, WriteRequest},
        reader,
        transport::Pool,
        writer,
    };
    use futures_util::{StreamExt, TryStreamExt};
    use std::{path::PathBuf, sync::Arc, time::Duration};
    let (backend, cluster, nodes, secrets) = live_fixture().await?;
    let (namespace, _) = native_backend(&backend, &cluster, true).await?;
    let control = Arc::new(Control::new(backend.clone(), backend, secrets));
    let pool = Arc::new(Pool::new(Duration::from_secs(30)));
    let owner = Uuid::now_v7();
    let path = format!("objects/{}", owner.simple());
    let body = bytes::Bytes::from(vec![47; reader::WINDOW as usize]);
    let object = control
        .reserve(WriteRequest {
            namespace,
            cluster: cluster.id,
            path: &path,
            owner,
            condition: Condition::Create,
            area: Area::Blocks,
            total: body.len() as u64,
            region: None,
        })
        .await?;
    writer::write(
        control.as_ref(),
        &pool,
        &object.payload.intent,
        futures_util::stream::iter([Ok(body.clone())]).boxed(),
        None,
    )
    .await?;
    control
        .publish(namespace, object.payload.intent.payload, owner)
        .await?;
    let plan = control
        .plan_read(
            namespace,
            &path,
            None,
            None,
            Some(0..body.len() as u64),
            None,
            chrono::Utc::now().timestamp_micros() + 60_000_000,
        )
        .await?;
    assert_eq!(plan.parts.len(), 16);
    let fault_dir = PathBuf::from(std::env::var("MOKYU_TEST_FAULT_DIR")?);
    let mut barriers = Vec::new();
    for part in plan.parts.iter().take(3) {
        let grant = &part.copies[0].authorization.grant;
        let crate::model::storage_transfer::Action::Read { offset, .. } = grant.action else {
            unreachable!()
        };
        let barrier = fault_dir.join(format!("storage-read-{}-{offset}", grant.media));
        tokio::fs::write(&barrier, []).await?;
        barriers.push(barrier);
    }
    assert_ne!(
        plan.parts[0].copies[0].authorization.grant.media,
        plan.parts[1].copies[0].authorization.grant.media
    );
    let mut read = reader::read(pool.clone(), control.clone(), plan.clone(), 2)?;
    let pending = tokio::spawn(async move { read.try_next().await });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !barriers[..2]
            .iter()
            .all(|path| path.with_extension("hit").exists())
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert!(nodes.iter().all(|node| node.available_reads() == 1));
    tokio::fs::remove_file(&barriers[1]).await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while nodes
            .iter()
            .filter(|node| node.available_reads() == 2)
            .count()
            != 1
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !barriers[2].with_extension("hit").exists(),
        "prefetch passed the blocked two-part window"
    );
    assert!(
        !pending.is_finished(),
        "out-of-order data was delivered before the first part"
    );
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(5), async {
        while nodes.iter().any(|node| node.available_reads() != 2) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    for barrier in barriers {
        if barrier.exists() {
            tokio::fs::remove_file(barrier).await?;
        }
    }
    let read = reader::read(pool, control, plan, 2)?
        .try_fold(Vec::new(), |mut data, part| async move {
            data.extend_from_slice(&part);
            Ok(data)
        })
        .await?;
    assert_eq!(read, body);
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn native_early_ack_replicas_resume_with_authorized_receipts() -> Result<()> {
    use crate::{
        authorization::Principal,
        model::{
            cluster::NodeSessions,
            session::Open,
            storage_cluster::{Acknowledgement, StorageClusters, Update},
        },
        storage::native::{
            control::{Control, WriteRequest},
            replication::{Operation, Reply, Request},
            transport::Pool,
            writer,
        },
    };
    use futures_util::{StreamExt, TryStreamExt};
    use std::{sync::Arc, time::Duration};
    let (backend, mut cluster, nodes, secrets) = live_fixture().await?;
    let key = &secrets.credential_key;
    let (namespace, _) = native_backend(&backend, &cluster, true).await?;
    let worker = backend
        .provision_node(
            &Principal::Local,
            &format!("fill-{}", Uuid::now_v7()),
            "worker",
            key,
        )
        .await?;
    let run = backend
        .open_session(
            &worker,
            key,
            Open {
                boot: Uuid::now_v7(),
                connection: Uuid::now_v7(),
                previous_epoch: 0,
            },
        )
        .await?
        .run;
    let pool = Pool::new(Duration::from_secs(30));
    for acknowledgement in [Acknowledgement::Data, Acknowledgement::DataAndParity] {
        let mut policy = cluster.policy.clone();
        policy.acknowledgement = acknowledgement;
        cluster = backend
            .update(
                &Principal::Local,
                cluster.id,
                Update {
                    revision: cluster.revision,
                    name: cluster.name.clone(),
                    policy,
                },
            )
            .await?;
        for node in &nodes {
            for _ in 0..2 {
                node.apply(
                    backend
                        .announce(&node.state, key, node.run, node.announcement()?)
                        .await?,
                )
                .await?;
            }
        }
        let control = Arc::new(Control::new(
            backend.clone(),
            backend.clone(),
            secrets.clone(),
        ));
        let recovery_owner = Uuid::now_v7();
        let recovery_identity = crate::model::storage_native::RecoveryIdentity {
            payload: Uuid::now_v7(),
            revision: 1,
        };
        let recovery_path = format!("metadata/changes/{}", recovery_owner.simple());
        let recovery_request = || WriteRequest {
            namespace,
            cluster: cluster.id,
            path: &recovery_path,
            owner: recovery_owner,
            condition: Condition::Create,
            area: Area::Recovery,
            total: 16,
            region: None,
        };
        let recovery = control
            .reserve_recovery(recovery_request(), recovery_identity)
            .await?;
        assert_eq!(recovery.payload.intent.payload, recovery_identity.payload);
        assert_eq!(
            control
                .reserve_recovery(recovery_request(), recovery_identity)
                .await?
                .payload
                .intent,
            recovery.payload.intent
        );
        assert!(
            control
                .reserve_recovery(
                    recovery_request(),
                    crate::model::storage_native::RecoveryIdentity {
                        payload: Uuid::now_v7(),
                        ..recovery_identity
                    }
                )
                .await
                .is_err()
        );
        assert_eq!(
            recovery.payload.intent.acknowledgement,
            Acknowledgement::All
        );
        let one = control
            .write_window(recovery.payload.intent.operation, 0, 1)
            .await?
            .into_iter()
            .find_map(|piece| piece.destination)
            .context("missing recovery target")?;
        let receipt = pool
            .write(
                one,
                futures_util::stream::iter([Ok(bytes::Bytes::from_static(b"recovery payload"))])
                    .boxed(),
                control.as_ref(),
            )
            .await?;
        control
            .accept(recovery.payload.intent.operation, &[receipt])
            .await?;
        assert!(
            control
                .publish(namespace, recovery.payload.intent.payload, recovery_owner)
                .await
                .is_err()
        );
        let owner = Uuid::now_v7();
        let path = format!("objects/{}", Uuid::now_v7().simple());
        let bytes = bytes::Bytes::from(vec![83; 2 * 1024 * 1024 + 17]);
        let object = control
            .reserve(WriteRequest {
                namespace,
                cluster: cluster.id,
                path: &path,
                owner,
                condition: Condition::Create,
                area: Area::Blocks,
                total: bytes.len() as u64,
                region: None,
            })
            .await?;
        let intent = &object.payload.intent;
        writer::write(
            control.as_ref(),
            &pool,
            intent,
            futures_util::stream::iter([Ok(bytes.clone())]).boxed(),
            None,
        )
        .await?;
        control.publish(namespace, intent.payload, owner).await?;
        let mappings = control.read_window(intent.operation, 0, 1).await?;
        assert_eq!(mappings.iter().filter(|p| p.receipt.is_some()).count(), 1);
        let mut tx = physical::begin(backend.as_ref()).await?;
        super::require_protection(&mut tx, intent.operation).await?;
        tx.commit().await?;
        let mut policy = cluster.policy.clone();
        policy.acknowledgement = Acknowledgement::All;
        cluster = backend
            .update(
                &Principal::Local,
                cluster.id,
                Update {
                    revision: cluster.revision,
                    name: cluster.name.clone(),
                    policy,
                },
            )
            .await?;
        for node in &nodes {
            for _ in 0..2 {
                node.apply(
                    backend
                        .announce(&node.state, key, node.run, node.announcement()?)
                        .await?,
                )
                .await?;
            }
        }
        let mut tx = physical::begin(backend.as_ref()).await?;
        let missing = super::require_protection(&mut tx, intent.operation)
            .await
            .unwrap_err();
        assert_eq!(
            crate::model::error(&missing),
            Some(crate::model::Error::StorageCopiesPending)
        );
        tx.rollback().await?;
        let task = crate::model::TaskControlStore::raw(backend.as_ref(), intent.operation)
            .await?
            .context("missing persistent replica task")?;
        assert_eq!(task["state"], "queued");
        let control = Arc::new(Control::new(
            backend.clone(),
            backend.clone(),
            secrets.clone(),
        ));
        let plan = control
            .next_fill(intent.operation)
            .await?
            .context("missing replica work after control restart")?;
        assert!(
            control
                .node_replicate(
                    &worker,
                    run,
                    Request {
                        work: Uuid::now_v7(),
                        action: Operation::Window
                    }
                )
                .await
                .is_err()
        );
        let mut tx = physical::begin(backend.as_ref()).await?;
        let (work, task) = q::test_work(
            &mut tx,
            &worker,
            run,
            &crate::model::node_work::Plan::Replicate(plan.clone()),
        )
        .await?;
        tx.commit().await?;
        let Reply::Window {
            sources, targets, ..
        } = control
            .node_replicate(
                &worker,
                run,
                Request {
                    work,
                    action: Operation::Window,
                },
            )
            .await?
        else {
            anyhow::bail!("replication window missing");
        };
        assert_eq!((sources.len(), targets.len()), (1, 1));
        let body = pool.read(sources[0].clone(), control.clone()).await?;
        let completed = pool
            .write(targets[0].clone(), body, control.as_ref())
            .await?;
        let mut forged = completed.clone();
        forged.receipt.tag[0] ^= 1;
        assert!(
            control
                .node_replicate(
                    &worker,
                    run,
                    Request {
                        work,
                        action: Operation::Accept {
                            receipts: vec![forged]
                        }
                    }
                )
                .await
                .is_err()
        );
        let mut tx = physical::begin(backend.as_ref()).await?;
        q::test_pause_task(task).execute(&mut *tx).await?;
        tx.commit().await?;
        assert!(
            control
                .node_replicate(
                    &worker,
                    run,
                    Request {
                        work,
                        action: Operation::Accept {
                            receipts: vec![completed.clone()]
                        }
                    }
                )
                .await
                .is_err()
        );
        assert!(control.next_fill(intent.operation).await?.is_some());
        let mut tx = physical::begin(backend.as_ref()).await?;
        let (work, _) = q::test_work(
            &mut tx,
            &worker,
            run,
            &crate::model::node_work::Plan::Replicate(plan.clone()),
        )
        .await?;
        tx.commit().await?;
        for _ in 0..2 {
            assert!(matches!(
                control
                    .node_replicate(
                        &worker,
                        run,
                        Request {
                            work,
                            action: Operation::Accept {
                                receipts: vec![completed.clone()]
                            }
                        }
                    )
                    .await?,
                Reply::Accepted
            ));
        }
        assert!(control.next_fill(intent.operation).await?.is_none());
        let mappings = control.read_window(intent.operation, 0, 1).await?;
        let mut tx = physical::begin(backend.as_ref()).await?;
        super::require_protection(&mut tx, intent.operation).await?;
        tx.commit().await?;
        for mapping in &mappings {
            assert!(mapping.receipt.is_some());
            let body = pool
                .read(
                    control.read(mapping, 0, bytes.len() as u64).await?,
                    control.clone(),
                )
                .await?
                .try_fold(Vec::new(), |mut body, part| async move {
                    body.extend_from_slice(&part);
                    Ok(body)
                })
                .await?;
            assert_eq!(body, bytes);
        }
        control.remove(namespace, &path).await?;
        assert!(control.next_fill(intent.operation).await?.is_none());
        assert!(
            control
                .node_replicate(
                    &worker,
                    run,
                    Request {
                        work,
                        action: Operation::Window
                    }
                )
                .await
                .is_err()
        );
    }
    drop(nodes);
    Ok(())
}

fn native_record(
    cluster: &crate::model::storage_cluster::Cluster,
    enabled: bool,
) -> Result<crate::storage::model::Record> {
    let namespace = Uuid::now_v7();
    Ok(crate::storage::model::Record {
        id: namespace,
        name: format!("native-{namespace}"),
        r#type: "mokyu".into(),
        cluster_id: Some(cluster.id),
        path: None,
        endpoint_url: None,
        remote_bucket_name: None,
        region: None,
        prefix: String::new(),
        access_key_encrypted: None,
        secret_key_encrypted: None,
        identity_marker: crate::storage::marker::create(cluster.manifest.deployment_id, namespace)?,
        enabled,
    })
}

async fn native_backend(
    backend: &Backend,
    cluster: &crate::model::storage_cluster::Cluster,
    enabled: bool,
) -> Result<(Uuid, crate::storage::model::Record)> {
    let record = native_record(cluster, enabled)?;
    let mut tx = physical::begin(backend).await?;
    super::super::queries::insert_storage_record(&record, None)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok((record.id, record))
}

#[tokio::test]
#[ignore = "requires MOKYU_TEST_PAYLOAD_CONFIG and an isolated database"]
async fn rebuild_snapshots_skip_disabled_backends() -> Result<()> {
    use super::super::queries::{journal_snapshots as snapshots, storage_runs as runs};
    use crate::{
        authorization::Principal,
        model::{
            journal::{JournalStore, snapshots::SnapshotStore},
            storage_cluster::{ClusterRuns, RunInput},
        },
        storage::marker::Journal,
    };
    let (backend, cluster) = super::super::storage_payload::tests::fixture().await?;
    let (disabled, first) = native_backend(&backend, &cluster, false).await?;
    let (enabled, second) = native_backend(&backend, &cluster, true).await?;
    let key = crate::content::codec::Key::new("aes-256-gcm", [7; 32])?;
    for record in [first, second] {
        let token = Uuid::new_v4();
        let descriptor = Journal::create(record.id, &key)?;
        assert!(backend.claim(record.id, token).await?.is_some());
        backend.descriptor(record.id, token, &descriptor).await?;
        let mut marked = record.identity_marker.clone();
        marked["metadata_journal"] = serde_json::to_value(descriptor)?;
        backend
            .installed(record.id, token, &record.identity_marker, &marked)
            .await?;
        JournalStore::release(&backend, record.id, token, None).await?;
    }
    let run = backend
        .start_run(
            &Principal::Local,
            cluster.id,
            RunInput {
                revision: cluster.revision,
                kind: "rebuild".into(),
                media_id: None,
                backup_group: None,
                bytes_per_second: None,
            },
        )
        .await?;
    let snapshot = Uuid::now_v7();
    let mut tx = physical::begin(&backend).await?;
    snapshots::request(snapshot, disabled, "new")
        .execute(&mut *tx)
        .await?;
    runs::save_snapshot(run.id, disabled, snapshot)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    assert!(backend.next_run().await?.is_none());
    assert!(backend.next_run().await?.is_none());
    let mut tx = physical::begin(&backend).await?;
    assert_eq!(
        runs::snapshot(run.id, enabled)
            .fetch_optional(&mut *tx)
            .await?,
        Some(false)
    );
    tx.commit().await?;
    let due = backend.snapshot_sources().await?;
    assert!(due.contains(&enabled) && !due.contains(&disabled));
    let token = Uuid::new_v4();
    assert!(!backend.snapshot_claim(disabled, token).await?);
    let mut tx = physical::begin(&backend).await?;
    q::test_enable(disabled).execute(&mut *tx).await?;
    tx.commit().await?;
    assert!(backend.snapshot_sources().await?.contains(&disabled));
    assert!(backend.snapshot_claim(disabled, token).await?);
    backend.snapshot_release(disabled, token).await?;
    backend
        .cancel_run(&Principal::Local, cluster.id, run.id, cluster.revision)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn native_repairs_replace_only_verified_generations() -> Result<()> {
    repair_generations(false).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn native_repairs_wait_for_recovery_handoff() -> Result<()> {
    repair_generations(true).await
}

async fn repair_generations(logged: bool) -> Result<()> {
    use crate::{
        authorization::Principal,
        model::storage_repair::Repairs,
        storage::native::{
            control::{Control, WriteRequest},
            replication::{Operation, Reply, Worker},
            transport::{Pool, Renewal},
            writer,
        },
    };
    use bytes::Bytes;
    use futures_util::{StreamExt, TryStreamExt};
    use std::{sync::Arc, time::Duration};
    let (backend, cluster, nodes, secrets) = live_fixture().await?;
    let (namespace, record) = native_backend(&backend, &cluster, true).await?;
    let control = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let pool = Pool::new(Duration::from_secs(30));
    let bytes = Bytes::from(vec![37; 2 * 1024 * 1024 + 31]);
    let owner = Uuid::now_v7();
    let object = control
        .reserve(WriteRequest {
            namespace,
            cluster: cluster.id,
            path: "objects/repair",
            owner,
            condition: Condition::Create,
            area: Area::Blocks,
            total: bytes.len() as u64,
            region: None,
        })
        .await?;
    let operation = object.payload.intent.operation;
    writer::write(
        control.as_ref(),
        &pool,
        &object.payload.intent,
        futures_util::stream::iter([Ok(bytes.clone())]).boxed(),
        None,
    )
    .await?;
    backend
        .publish_object(namespace, object.payload.intent.payload, owner)
        .await?;
    if logged {
        let mut tx = physical::begin(&backend).await?;
        super::super::queries::storage_journal::track(operation, namespace, "objects/repair")
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
    }
    let original = control.read_window(operation, 0, 1).await?;
    let first = original[0].receipt.as_ref().unwrap();
    assert!(
        backend
            .request_repair(&Principal::Local, Uuid::now_v7(), first.header.fragment)
            .await
            .is_err()
    );
    let id = backend
        .request_repair(&Principal::Local, cluster.id, first.header.fragment)
        .await?;
    let plan = backend
        .next_fill(id)
        .await?
        .context("missing repair plan")?;
    Arc::new(Worker::Local {
        control: control.clone(),
        plan: plan.clone(),
    })
    .execute(&pool, &plan)
    .await?;
    assert_eq!(backend.repair(id).await?.state, "healthy");
    assert!(backend.next_fill(id).await?.is_none());
    assert!(backend.repair(id).await?.candidate.is_none());

    for (index, source) in original.iter().enumerate() {
        let header = &source.header;
        let node = nodes
            .iter()
            .find(|node| node.announcement().unwrap().media.media_id == header.media)
            .unwrap();
        let old_read = control.read(source, 0, header.shard_bytes).await?;
        if index == 0 {
            node.corrupt(header, 1).await?;
        } else {
            node.remove_fragment(header).await?;
        }
        let id = backend
            .request_repair(&Principal::Local, cluster.id, header.fragment)
            .await?;
        assert_eq!(
            id,
            backend
                .request_repair(&Principal::Local, cluster.id, header.fragment)
                .await?
        );
        let plan = backend
            .next_fill(id)
            .await?
            .context("missing repair plan")?;
        if index == 1 {
            // A persisted candidate survives loss of the worker before accepting its receipt.
            let reply = control
                .replicate(&plan, Operation::Checked { damaged: true }, i64::MAX)
                .await?;
            let Reply::Window {
                sources, targets, ..
            } = reply
            else {
                anyhow::bail!("missing repair window")
            };
            let body = pool.read(sources[0].clone(), control.clone()).await?;
            let proof = pool
                .write(targets[0].clone(), body, control.as_ref())
                .await?;
            assert_eq!(backend.repair(id).await?.state, "writing");
            let mut changed = proof.clone();
            changed.receipt.tag[0] ^= 1;
            assert!(
                backend
                    .accept_repair(&secrets.credential_key, id, &changed)
                    .await
                    .is_err()
            );
            assert_eq!(
                backend.repair(id).await?.candidate.as_ref(),
                Some(&proof.receipt.receipt.header)
            );
        }
        let resumed = Arc::new(Control::new(
            backend.clone(),
            backend.clone(),
            secrets.clone(),
        ));
        Arc::new(Worker::Local {
            control: resumed.clone(),
            plan: plan.clone(),
        })
        .execute(&pool, &plan)
        .await?;
        let repair = backend.repair(id).await?;
        assert_eq!(repair.state, "installed");
        assert_eq!(repair.original.receipt(), source.receipt.as_ref());
        assert!(!repair.original_removed);
        assert!(backend.next_fill(id).await?.is_none());
        let mappings = resumed.read_window(operation, 0, 1).await?;
        assert_eq!(mappings.len(), 2);
        let current = mappings
            .iter()
            .find(|item| item.header.media == header.media)
            .unwrap();
        assert_ne!(current.header.fragment, header.fragment);
        assert_eq!(current.header.generation, header.generation + 1);
        assert!(
            current
                .receipt
                .as_ref()
                .unwrap()
                .newer_than(source.receipt.as_ref().unwrap())?
        );
        assert!(
            !source
                .receipt
                .as_ref()
                .unwrap()
                .newer_than(current.receipt.as_ref().unwrap())?
        );
        let mut competing = current.receipt.clone().unwrap();
        competing.header.fragment = Uuid::now_v7();
        competing.commitment = fragment::commitment(&competing.header, &competing.root)?;
        assert!(
            competing
                .newer_than(current.receipt.as_ref().unwrap())
                .is_err()
        );
        assert!(resumed.renew(&old_read.authorization).await.is_err());
        for mapping in &mappings {
            let destination = resumed.read(mapping, 11, bytes.len() as u64 - 22).await?;
            let actual = pool
                .read(destination, resumed.clone())
                .await?
                .try_fold(Vec::new(), |mut all, data| async move {
                    all.extend_from_slice(&data);
                    Ok(all)
                })
                .await?;
            assert_eq!(actual, bytes[11..bytes.len() - 11]);
        }
        if logged {
            assert!(backend.reclaim_page(operation, false).await.is_err());
        } else {
            assert!(
                backend
                    .reclaim_page(operation, false)
                    .await?
                    .unwrap_or_default()
                    .is_empty()
            );
        }
    }
    let mut tx = physical::begin(&backend).await?;
    super::super::queries::storage_repair::test_expire(operation)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    if logged {
        use crate::model::{
            StorageProfileStore,
            journal::{JournalStore, native::NativeJournal, publication},
        };
        use crate::storage::{
            journal::remote::Remote,
            model::{Options, Store},
        };
        use object_store::{ObjectStoreExt, PutMode, PutOptions, path::Path};
        assert!(backend.reclaim_page(operation, false).await.is_err());
        let mut tx = physical::begin(&backend).await?;
        q::test_raw_profile(namespace).execute(&mut *tx).await?;
        tx.commit().await?;
        let profile = StorageProfileStore::load(backend.as_ref(), namespace)
            .await
            .context("load repair journal profile")?;
        let store = Store::build_control(
            &record,
            Options::from_profile(&profile)?,
            &secrets,
            control.clone(),
            None,
        )?;
        store
            .backend
            .put_opts(
                &Path::from("mokyu.json"),
                Bytes::from(serde_json::to_vec(&record.identity_marker)?).into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await?;
        let token = Uuid::now_v7();
        let ledger = backend
            .claim(namespace, token)
            .await?
            .context("journal lease missing")?;
        let remote = Remote::connect(
            backend.as_ref(),
            backend.as_ref(),
            backend.as_ref(),
            &secrets,
            &ledger,
            token,
            store.native.clone(),
        )
        .await?;
        let mut tx = physical::begin(&backend).await?;
        let ledger = super::super::queries::journal::ledger(namespace)
            .fetch_one(&mut *tx)
            .await?;
        tx.commit().await?;
        let capture = backend
            .native_capture(namespace, token)
            .await?
            .context("repair was not queued for recovery")?;
        assert_eq!(capture.operation, operation);
        let plan = publication::allocate_native(
            &ledger,
            vec![],
            capture.records.clone(),
            vec![],
            &remote.format(),
        )?;
        backend
            .native_allocate(namespace, token, &capture, &plan)
            .await?;
        assert!(
            backend.reclaim_page(operation, false).await.is_err(),
            "allocation alone cannot release old fragments"
        );
        let file = backend
            .next_file(namespace)
            .await?
            .context("repair journal was not allocated")?;
        let bytes = Bytes::from(
            backend
                .file_frames(file.id, 0..file.byte_count)
                .await?
                .concat(),
        );
        remote
            .publish_native(
                backend.as_ref(),
                token,
                &file,
                bytes,
                &secrets.credential_key,
            )
            .await?;
    }
    let garbage = backend
        .reclaim_page(operation, false)
        .await?
        .unwrap_or_default();
    assert_eq!(garbage.len(), 2);
    for entry in &garbage {
        assert!(
            backend
                .resume_repair(
                    entry.header.fragment,
                    chrono::Utc::now().timestamp_micros() + 60_000_000
                )
                .await
                .is_err()
        );
    }
    assert_eq!(
        backend
            .reclaim_page(operation, false)
            .await?
            .unwrap_or_default()
            .len(),
        2
    );
    assert!(
        control
            .reclaim(namespace, operation, Area::Blocks, &pool)
            .await?
    );
    assert!(
        backend
            .reclaim_page(operation, false)
            .await?
            .unwrap_or_default()
            .is_empty()
    );
    assert_eq!(control.read_window(operation, 0, 1).await?.len(), 2);
    if logged {
        return Ok(());
    }
    backend
        .remove_object(namespace, "objects/repair", Some(operation))
        .await?;
    assert!(
        backend
            .request_repair(&Principal::Local, cluster.id, first.header.fragment)
            .await
            .is_err()
    );
    assert!(backend.reclaim_page(operation, false).await.is_err());
    let mut tx = physical::begin(&backend).await?;
    super::super::queries::storage_journal::test_expire(operation)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    let garbage = backend
        .reclaim_page(operation, false)
        .await?
        .unwrap_or_default();
    assert_eq!(garbage.len(), 2);
    assert!(
        control
            .reclaim(namespace, operation, Area::Blocks, &pool)
            .await?
    );
    assert!(
        backend
            .reclaim_page(operation, false)
            .await?
            .unwrap_or_default()
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn native_namespace_initialization_releases_locks_and_rechecks_publication() -> Result<()> {
    use crate::{
        model::StorageRecordStore,
        storage::{
            model::{Options, Store},
            native::control::{Control, WriteRequest},
        },
    };
    use std::{sync::Arc, time::Duration};
    let (backend, cluster, _nodes, secrets) = live_fixture().await?;
    let control = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let record = native_record(&cluster, false)?;
    let request = || WriteRequest {
        namespace: record.id,
        cluster: cluster.id,
        path: "mokyu.json",
        owner: Uuid::now_v7(),
        condition: Condition::Create,
        area: Area::Blocks,
        total: 128,
        region: None,
    };
    for invalid in [
        WriteRequest {
            path: "chunks/unregistered",
            ..request()
        },
        WriteRequest {
            condition: Condition::Overwrite,
            ..request()
        },
        WriteRequest {
            area: Area::Recovery,
            ..request()
        },
        WriteRequest {
            total: crate::storage::marker::MAX_BYTES as u64 + 1,
            ..request()
        },
    ] {
        assert!(control.reserve(invalid).await.is_err());
    }
    let mut missing = backend.creation().await?.writer;
    missing
        .prepare(&record, None, None, None, None, None)
        .await?;
    assert!(missing.finish().await.is_err());
    assert!(backend.named(&record.name).await?.is_none());
    let mut pending = backend.creation().await?.writer;
    let profile = pending
        .prepare(&record, None, None, None, None, None)
        .await?;
    let store = Store::build_control(
        &record,
        Options::from_profile(&profile)?,
        &secrets,
        control.clone(),
        None,
    )?;
    tokio::time::timeout(Duration::from_secs(10), store.initialize()).await??;
    assert!(backend.named(&record.name).await?.is_none());
    // A cancellation after marker publication leaves no partially committed backend.
    drop(pending);
    let mut resumed = backend.creation().await?.writer;
    resumed
        .prepare(&record, None, None, None, None, None)
        .await?;
    store.verify().await?;
    resumed.finish().await?;
    assert_eq!(
        backend.named(&record.name).await?.map(|row| row.id),
        Some(record.id)
    );

    let stale = backend.edit(&record.name).await?;
    tokio::time::timeout(Duration::from_secs(5), store.verify()).await??;
    tokio::time::timeout(
        Duration::from_secs(5),
        crate::model::StorageProfileStore::update(
            backend.as_ref(),
            record.name.clone(),
            stale.profile.clone(),
        ),
    )
    .await??;
    assert!(matches!(
        crate::model::error(
            &stale
                .update
                .finish(&record, None, &stale.profile)
                .await
                .unwrap_err()
        ),
        Some(crate::model::Error::StorageProfileConflict)
    ));

    let changed = native_record(&cluster, false)?;
    let mut pending = backend.creation().await?.writer;
    let profile = pending
        .prepare(&changed, None, None, None, None, None)
        .await?;
    let store = Store::build_control(
        &changed,
        Options::from_profile(&profile)?,
        &secrets,
        control.clone(),
        None,
    )?;
    store.initialize().await?;
    backend
        .remove_object(changed.id, "mokyu.json", None)
        .await?;
    assert!(pending.finish().await.is_err());
    assert!(backend.named(&changed.name).await?.is_none());
    store.initialize().await?;
    let mut first = backend.creation().await?.writer;
    let mut second = backend.creation().await?.writer;
    first
        .prepare(&changed, None, None, None, None, None)
        .await?;
    second
        .prepare(&changed, None, None, None, None, None)
        .await?;
    first.finish().await?;
    assert!(second.finish().await.is_err());
    assert_eq!(
        backend.named(&changed.name).await?.map(|row| row.id),
        Some(changed.id)
    );
    let mut tx = physical::begin(&backend).await?;
    q::test_enable(record.id).execute(&mut *tx).await?;
    let storages = super::super::queries::node_read_storages(&[record.id, changed.id])
        .fetch_all(&mut *tx)
        .await?;
    assert_eq!(storages.len(), 1);
    assert_eq!(storages[0].id, record.id);
    assert_eq!(storages[0].r#type, "mokyu");
    assert_eq!(storages[0].cluster_id, Some(cluster.id));
    tx.commit().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn storage_samples_preserve_freshness_across_replays() -> Result<()> {
    use crate::model::storage_cluster::{CapacitySample, StorageClusters};
    let (backend, cluster, nodes, secrets) = live_fixture().await?;
    let node = &nodes[0];
    let original = node.announcement()?;
    let media = original.media.media_id;
    let sampled = chrono::Utc::now().timestamp_micros();
    let sample = CapacitySample {
        media,
        observed_us: sampled,
        capacity: original.capacity,
        load: original.load.unwrap(),
        revision: Some(cluster.revision),
        pending: None,
        history_after: cluster.revision,
    };
    let key = &secrets.credential_key;
    backend
        .sample_capacity(&node.state, key, node.run, sample.clone())
        .await?;
    let mut old = sample.clone();
    old.capacity.available_bytes = 0;
    for delta in [0, 1] {
        old.observed_us = sampled - delta;
        backend
            .sample_capacity(&node.state, key, node.run, old.clone())
            .await?;
    }
    let (_, targets) = backend.placement_snapshot(cluster.id).await?;
    let target = targets.iter().find(|t| t.device.media_id == media).unwrap();
    assert_eq!(target.device.observed_at, sampled);
    assert_eq!(
        target.device.announcement.capacity.available_bytes,
        sample.capacity.available_bytes
    );
    let mut stale_run = node.run;
    stale_run.boot = Uuid::now_v7();
    assert!(
        backend
            .sample_capacity(&node.state, key, stale_run, sample.clone())
            .await
            .is_err()
    );
    let mut full = sample;
    full.observed_us = chrono::Utc::now().timestamp_micros();
    full.capacity.available_bytes = 0;
    full.pending = Some(cluster.revision);
    assert!(
        backend
            .sample_capacity(&node.state, key, node.run, full)
            .await?
    );
    let (_, targets) = backend.placement_snapshot(cluster.id).await?;
    assert_eq!(
        targets
            .iter()
            .find(|t| t.device.media_id == media)
            .unwrap()
            .device
            .announcement
            .capacity
            .writable(),
        0
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn native_capacity_reservations_survive_retries_and_reports() -> Result<()> {
    use crate::{
        model::storage_cluster::StorageClusters,
        storage::native::{
            control::{Control, WriteRequest},
            transport::Pool,
        },
    };
    use futures_util::StreamExt;
    use std::{sync::Arc, time::Duration};
    let (backend, cluster, nodes, secrets) = live_fixture().await?;
    let (namespace, _) = native_backend(&backend, &cluster, true).await?;
    let control = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let key = &secrets.credential_key;
    for node in &nodes {
        let mut report = node.announcement()?;
        report.capacity.limit = Some(report.capacity.used_bytes + 200_000);
        node.apply(backend.announce(&node.state, key, node.run, report).await?)
            .await?;
    }
    let owners = [Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7()];
    let paths = [
        "objects/reserve-a",
        "objects/reserve-b",
        "objects/reserve-c",
    ];
    let request = |index: usize| WriteRequest {
        namespace,
        cluster: cluster.id,
        path: paths[index],
        owner: owners[index],
        condition: Condition::Create,
        area: Area::Blocks,
        total: 65536,
        region: None,
    };
    let (a, b) = tokio::join!(control.reserve(request(0)), control.reserve(request(1)));
    assert_eq!(
        usize::from(a.is_ok()) + usize::from(b.is_ok()),
        1,
        "two independent transactions must not reserve the same remaining space"
    );
    let (index, object) = if let Ok(value) = a {
        (0, value)
    } else {
        (1, b?)
    };
    let intent = &object.payload.intent;
    let amount = super::super::storage_capacity::bytes(intent, 0, 0)?;
    assert!(amount > intent.total);
    assert_eq!(
        control.reserve(request(index)).await?.payload.intent,
        *intent
    );
    let fresh_control = Control::new(backend.clone(), backend.clone(), secrets.clone());
    assert!(fresh_control.reserve(request(2)).await.is_err());
    let mut tx = physical::begin(&backend).await?;
    let totals = super::super::queries::storage_capacity::totals(cluster.id)
        .fetch_all(&mut *tx)
        .await?;
    assert_eq!(totals.len(), 2);
    assert!(totals.iter().all(|(_, bytes)| *bytes as u64 == amount));
    assert_eq!(
        super::super::queries::storage_capacity::allocation(cluster.id)
            .fetch_one(&mut *tx)
            .await?
            .2,
        Some(intent.group)
    );
    tx.commit().await?;

    let pool = Pool::new(Duration::from_secs(30));
    let mut proofs = Vec::new();
    for piece in control.write_window(intent.operation, 0, 1).await? {
        proofs.push(
            pool.write(
                piece.destination.context("reserved target missing")?,
                futures_util::stream::iter([Ok(bytes::Bytes::from(vec![51; 65536]))]).boxed(),
                control.as_ref(),
            )
            .await?,
        );
    }
    control.accept(intent.operation, &proofs).await?;
    control.accept(intent.operation, &proofs).await?;
    assert!(
        fresh_control.reserve(request(2)).await.is_err(),
        "receipts do not replace a capacity report"
    );
    for node in &nodes {
        let report = node.announcement()?;
        let latest = report.capacity.accounting.unwrap();
        node.apply(
            backend
                .announce(&node.state, key, node.run, report.clone())
                .await?,
        )
        .await?;
        let mut stale = report;
        stale.capacity.accounting.as_mut().unwrap().revision = latest.revision - 1;
        assert!(
            backend
                .announce(&node.state, key, node.run, stale)
                .await
                .is_err()
        );
    }
    let again = fresh_control.reserve(request(2)).await?;
    let mut tx = physical::begin(&backend).await?;
    for media in &intent.members {
        assert!(
            super::super::queries::storage_capacity::reserved(intent.operation, *media)
                .fetch_optional(&mut *tx)
                .await?
                .is_none()
        );
    }
    tx.commit().await?;
    control.accept(intent.operation, &proofs).await?;
    assert_eq!(
        control.reserve(request(2)).await?.payload.intent,
        again.payload.intent
    );
    // A staged, unconfirmed candidate retains its reservation after logical deletion.
    control
        .write_window(again.payload.intent.operation, 0, 1)
        .await?;
    control.remove(namespace, paths[2]).await?;
    let mut tx = physical::begin(&backend).await?;
    for media in &again.payload.intent.members {
        assert!(
            super::super::queries::storage_capacity::reserved(
                again.payload.intent.operation,
                *media
            )
            .fetch_optional(&mut *tx)
            .await?
            .is_some()
        );
    }
    tx.commit().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MOKYU_TEST_PAYLOAD_CONFIG and an isolated database"]
async fn native_objects_publish_atomically_and_preserve_old_reads() -> Result<()> {
    let (backend, cluster, _nodes, _secrets) = live_fixture().await?;
    let (namespace, _) = native_backend(&backend, &cluster, false).await?;
    let group = &cluster.manifest.groups[0];
    let mut write = Write {
        recovery: None,
        region: None,
        path: "objects/test".into(),
        owner: Uuid::now_v7(),
        condition: Condition::Create,
        intent: Intent {
            operation: Uuid::now_v7(),
            namespace,
            payload: Uuid::now_v7(),
            revision: 1,
            cluster: cluster.id,
            layout_revision: cluster.manifest.revision as u64,
            takeover_epoch: cluster.manifest.takeover_epoch,
            group: group.id,
            layout: group.layout.clone(),
            members: group.members.clone(),
            area: Area::Blocks,
            total: 1024,
            acknowledgement: cluster.policy.acknowledgement,
        },
    };
    let until = chrono::Utc::now().timestamp_micros() + 80_000_000;
    let first = backend.reserve_object(&write, until).await?.payload;
    let retry = backend.reserve_object(&write, until).await?.payload;
    assert_eq!(first.intent, retry.intent);
    assert!(
        backend
            .read_object(namespace, &write.path, None, until)
            .await
            .is_err()
    );
    assert_eq!(
        backend
            .read_object(namespace, &write.path, Some(write.owner), until)
            .await?
            .payload
            .intent
            .operation,
        first.intent.operation
    );
    received(&backend, &first.intent, 0..1, 17).await?;
    assert!(
        backend
            .publish_object(namespace, first.intent.payload, write.owner)
            .await
            .is_err()
    );
    received(&backend, &first.intent, 1..2, 17).await?;
    let mut tx = physical::begin(&backend).await?;
    publish_in(&mut tx, namespace, first.intent.payload, write.owner).await?;
    tx.rollback().await?;
    assert!(
        backend
            .read_object(namespace, &write.path, None, until)
            .await
            .is_err()
    );
    backend
        .publish_object(namespace, first.intent.payload, write.owner)
        .await?;
    backend
        .publish_object(namespace, first.intent.payload, write.owner)
        .await?;
    assert_eq!(
        backend
            .read_object(namespace, &write.path, None, until)
            .await?
            .payload
            .intent
            .operation,
        first.intent.operation
    );
    write.owner = Uuid::now_v7();
    write.intent.operation = Uuid::now_v7();
    assert!(backend.reserve_object(&write, until).await.is_err());
    write.condition = Condition::Match(Uuid::now_v7());
    assert!(backend.reserve_object(&write, until).await.is_err());
    write.condition = Condition::Match(first.intent.operation);
    let second = backend.reserve_object(&write, until).await?.payload;
    assert_eq!(second.intent.revision, 2);
    assert_eq!(
        backend
            .read_object(namespace, &write.path, None, until)
            .await?
            .payload
            .intent
            .operation,
        first.intent.operation
    );
    received(&backend, &second.intent, 0..2, 18).await?;
    backend
        .publish_object(namespace, second.intent.payload, write.owner)
        .await?;
    assert!(
        backend
            .reclaim_page(first.intent.operation, false)
            .await
            .is_err()
    );
    assert_eq!(backend.get(first.intent.operation).await?.state, "retired");
    assert!(
        backend
            .remove_object(namespace, &write.path, Some(first.intent.operation))
            .await
            .is_err()
    );
    backend
        .remove_object(namespace, &write.path, Some(second.intent.operation))
        .await?;
    assert!(
        backend
            .read_object(namespace, &write.path, None, until)
            .await
            .is_err()
    );
    assert!(
        backend
            .reclaim_page(second.intent.operation, false)
            .await
            .is_err()
    );
    assert!(backend.list_objects(namespace, None).await?.is_empty());
    assert!(backend.collect_candidates(namespace, 64).await?.is_empty());
    let mut tx = physical::begin(&backend).await?;
    super::super::queries::storage_journal::test_expire(first.intent.operation)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    assert_eq!(
        backend.collect_candidates(namespace, 64).await?,
        [first.intent.operation]
    );
    assert!(
        backend
            .collect_candidates(Uuid::now_v7(), 64)
            .await?
            .is_empty()
    );
    listing_pages(&backend, &write.intent).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn native_gc_reclaims_only_unprotected_retired_files() -> Result<()> {
    use crate::storage::native::{
        control::{Control, WriteRequest},
        transport::Pool,
        writer,
    };
    use futures_util::StreamExt;
    use std::{sync::Arc, time::Duration};
    let (backend, cluster, nodes, secrets) = live_fixture().await?;
    let (namespace, _) = native_backend(&backend, &cluster, true).await?;
    let control = Arc::new(Control::new(backend.clone(), backend.clone(), secrets));
    let pool = Pool::new(Duration::from_secs(30));
    for accepted in [true, false] {
        let owner = Uuid::now_v7();
        let path = format!("objects/{}", owner.simple());
        let body = bytes::Bytes::from(vec![53; 128 * 1024]);
        let object = control
            .reserve(WriteRequest {
                namespace,
                cluster: cluster.id,
                path: &path,
                owner,
                condition: Condition::Create,
                area: Area::Blocks,
                total: body.len() as u64,
                region: None,
            })
            .await?;
        let operation = object.payload.intent.operation;
        let pieces = control.write_window(operation, 0, 1).await?;
        if accepted {
            writer::write(
                control.as_ref(),
                &pool,
                &object.payload.intent,
                futures_util::stream::iter([Ok(body.clone())]).boxed(),
                None,
            )
            .await?;
            control
                .publish(namespace, object.payload.intent.payload, owner)
                .await?;
        } else {
            for piece in &pieces {
                pool.write(
                    piece.destination.clone().unwrap(),
                    futures_util::stream::iter([Ok(body.clone())]).boxed(),
                    control.as_ref(),
                )
                .await?;
            }
        }
        let files: Vec<_> = pieces
            .iter()
            .map(|piece| {
                let header = &piece.mapping.header;
                let node = nodes
                    .iter()
                    .find(|node| node.announcement().unwrap().media.media_id == header.media)
                    .unwrap();
                node.disk().root.join(header.area.path(header.fragment))
            })
            .collect();
        assert!(files.iter().all(|path| path.exists()));
        assert_eq!(
            control
                .reclaim(namespace, operation, Area::Blocks, &pool)
                .await?,
            accepted
        );
        assert!(files.iter().all(|path| path.exists()));
        control.remove(namespace, &path).await?;
        assert!(control.collect_candidates(namespace, 64).await?.is_empty());
        assert!(
            !control
                .reclaim(namespace, operation, Area::Blocks, &pool)
                .await?
        );
        assert!(files.iter().all(|path| path.exists()));
        let mut tx = physical::begin(backend.as_ref()).await?;
        super::super::queries::storage_journal::test_expire(operation)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        assert_eq!(
            control.collect_candidates(namespace, 64).await?,
            [operation]
        );
        assert!(
            control
                .reclaim(Uuid::now_v7(), operation, Area::Blocks, &pool)
                .await
                .is_err()
        );
        let offline = nodes
            .iter()
            .find(|node| {
                node.announcement().unwrap().media.media_id == pieces[0].mapping.header.media
            })
            .unwrap();
        offline.set_connected(false);
        assert!(
            !control
                .reclaim(namespace, operation, Area::Blocks, &pool)
                .await?
        );
        assert!(files[0].exists());
        assert!(files.iter().skip(1).all(|path| !path.exists()));
        offline.set_connected(true);
        assert!(
            control
                .reclaim(namespace, operation, Area::Blocks, &pool)
                .await?
        );
        assert!(files.iter().all(|path| !path.exists()));
        assert!(
            control
                .reclaim(namespace, operation, Area::Blocks, &pool)
                .await?
        );
        assert!(control.collect_candidates(namespace, 64).await?.is_empty());
    }
    Ok(())
}

async fn listing_pages(backend: &Backend, layout: &Intent) -> Result<()> {
    let mut names: Vec<_> = (0..260)
        .rev()
        .map(|index| format!("objects/{index:04}"))
        .collect();
    names.extend(["objects/a", "objects/A", "objects/%c3%a9", "objects/z"].map(str::to_owned));
    for name in &names {
        let mut intent = layout.clone();
        intent.operation = Uuid::now_v7();
        intent.payload = Uuid::now_v7();
        intent.revision = 1;
        intent.total = 1;
        let write = Write {
            recovery: None,
            region: None,
            path: name.clone(),
            owner: Uuid::now_v7(),
            condition: Condition::Create,
            intent,
        };
        let object = backend
            .reserve_object(&write, chrono::Utc::now().timestamp_micros() + 80_000_000)
            .await?;
        received(backend, &object.payload.intent, 0..2, 1).await?;
        backend
            .publish_object(layout.namespace, object.payload.intent.payload, write.owner)
            .await?;
    }
    names.sort();
    let first = backend.list_objects(layout.namespace, None).await?;
    assert_eq!(first.len(), 256);
    assert_eq!(
        first.iter().map(|row| &row.path).collect::<Vec<_>>(),
        names[..256].iter().collect::<Vec<_>>()
    );
    let second = backend
        .list_objects(layout.namespace, Some(&first.last().unwrap().path))
        .await?;
    assert_eq!(
        second.iter().map(|row| &row.path).collect::<Vec<_>>(),
        names[256..].iter().collect::<Vec<_>>()
    );
    assert!(
        backend
            .list_objects(layout.namespace, Some(&second.last().unwrap().path))
            .await?
            .is_empty()
    );
    Ok(())
}

type LiveFixture = (
    std::sync::Arc<Backend>,
    crate::model::storage_cluster::Cluster,
    Vec<crate::node::storage::TestNode>,
    std::sync::Arc<crate::config::Secrets>,
);

async fn live_fixture() -> Result<LiveFixture> {
    live_layout(Default::default()).await
}

async fn live_layout(layout: crate::model::storage_cluster::Layout) -> Result<LiveFixture> {
    live_members(layout, &[]).await
}

async fn live_storage_member(
    backend: &Backend,
    key: &crate::content::codec::Key,
    storage_group: Option<&str>,
) -> Result<crate::node::storage::TestNode> {
    live_member(backend, key, storage_group, false).await
}

async fn live_member(
    backend: &Backend,
    key: &crate::content::codec::Key,
    storage_group: Option<&str>,
    backup: bool,
) -> Result<crate::node::storage::TestNode> {
    use crate::model::{cluster::NodeSessions, session::Open, storage_cluster::StorageClusters};
    use crate::node::storage::TestNode;
    let state = backend
        .provision_node(
            &crate::authorization::Principal::Local,
            &format!("native-{}", Uuid::now_v7()),
            "storage",
            key,
        )
        .await?;
    let run = backend
        .open_session(
            &state,
            key,
            Open {
                boot: Uuid::now_v7(),
                connection: Uuid::now_v7(),
                previous_epoch: 0,
            },
        )
        .await?
        .run;
    let mut node = TestNode::with_backup(state, run, backup).await?;
    if let Some(group) = storage_group {
        node.storage_group = group.into();
    }
    node.apply(
        backend
            .announce(&node.state, key, node.run, node.announcement()?)
            .await?,
    )
    .await?;
    Ok(node)
}

async fn live_members(
    layout: crate::model::storage_cluster::Layout,
    spare_groups: &[&str],
) -> Result<LiveFixture> {
    use crate::{
        authorization::Principal,
        model::storage_cluster::{Create, Members, StorageClusters},
    };
    use std::sync::Arc;
    assert_eq!(
        std::env::var("MOKYU_TEST_ALLOW_STATE_CHANGES")?,
        "isolated-only"
    );
    let config = std::env::var("MOKYU_TEST_PAYLOAD_CONFIG")?;
    let (_, secrets, _) = crate::config::Config::load(std::path::Path::new(&config))?;
    let secrets = Arc::new(secrets);
    let key = &secrets.credential_key;
    let backend = Arc::new(physical::test_backend().await?);
    let principal = Principal::Local;
    let mut nodes = Vec::new();
    let width = layout.width();
    for group in std::iter::repeat_n(None, width).chain(spare_groups.iter().copied().map(Some)) {
        nodes.push(live_storage_member(&backend, key, group).await?);
    }
    let mut cluster = backend
        .create(
            &principal,
            key,
            Create {
                name: format!("native-{}", Uuid::now_v7()),
                policy: crate::model::storage_cluster::Policy {
                    layout,
                    ..Default::default()
                },
            },
        )
        .await?;
    let media: Vec<_> = nodes
        .iter()
        .map(|node| node.announcement().map(|value| value.media.media_id))
        .collect::<Result<_>>()?;
    cluster = backend
        .add_members(
            &principal,
            cluster.id,
            Members {
                revision: cluster.revision,
                media_ids: media.clone(),
            },
        )
        .await?;
    cluster = backend
        .enable_groups(
            &principal,
            cluster.id,
            Members {
                revision: cluster.revision,
                media_ids: media[..width].to_vec(),
            },
        )
        .await?;
    for node in &nodes {
        node.apply(
            backend
                .announce(&node.state, key, node.run, node.announcement()?)
                .await?,
        )
        .await?;
        node.apply(
            backend
                .announce(&node.state, key, node.run, node.announcement()?)
                .await?,
        )
        .await?;
    }
    Ok((backend, cluster, nodes, secrets))
}

async fn sync_handoff_members(
    backend: &Backend,
    nodes: &[crate::node::storage::TestNode],
    key: &crate::content::codec::Key,
) -> Result<()> {
    use crate::model::storage_cluster::StorageClusters;
    for n in nodes {
        for _ in 0..2 {
            n.apply(
                backend
                    .announce(&n.state, key, n.run, n.announcement()?)
                    .await?,
            )
            .await?;
        }
    }
    Ok(())
}

async fn interrupted_primary_handoff() -> Result<(LiveFixture, Uuid, Uuid)> {
    let (fixture, namespace, retained) = interrupted_handoff_shards(false).await?;
    Ok((fixture, namespace, retained[0]))
}

async fn interrupted_handoff_shards(keep_two: bool) -> Result<(LiveFixture, Uuid, Vec<Uuid>)> {
    use super::super::queries::{storage_backup, storage_move as moves};
    use crate::{
        authorization::Principal,
        model::{
            cluster::NodeSessions,
            node::{HandoffAction, HandoffInput},
            storage_cluster::StorageClusters,
            storage_repair::Repairs,
        },
        storage::native::{
            control::{Control, WriteRequest},
            replication::{Operation, Reply},
            transport::Pool,
            writer,
        },
    };
    use bytes::Bytes;
    use futures_util::StreamExt;
    use std::{sync::Arc, time::Duration};
    let (backend, cluster, nodes, secrets) = live_members(
        Default::default(),
        &["spare-rack", "spare-rack", "independent-rack"],
    )
    .await?;
    let principal = Principal::Local;
    let key = &secrets.credential_key;
    let src = nodes[0].announcement()?.media.media_id;
    let spare = nodes[2].announcement()?.media.media_id;
    let node = nodes[0].state.node_id;
    let sync = || sync_handoff_members(&backend, &nodes, key);
    let control = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let pool = Arc::new(Pool::new(Duration::from_secs(30)));
    let (ns, _) = native_backend(&backend, &cluster, true).await?;
    let data = Bytes::from(vec![71; 256 * 1024]);
    let mut sources = Vec::new();
    let names = ["accepted", "unaccepted", "streaming", "second-accepted"];
    for &name in &names[..if keep_two { 4 } else { 3 }] {
        let owner = Uuid::now_v7();
        let o = control
            .reserve(WriteRequest {
                namespace: ns,
                cluster: cluster.id,
                path: name,
                owner,
                condition: Condition::Create,
                area: Area::Blocks,
                total: data.len() as u64,
                region: None,
            })
            .await?;
        let intent = &o.payload.intent;
        writer::write(
            control.as_ref(),
            &pool,
            intent,
            futures_util::stream::iter([Ok(data.clone())]).boxed(),
            None,
        )
        .await?;
        backend.publish_object(ns, intent.payload, owner).await?;
        sources.push(
            control
                .read_window(intent.operation, 0, 1)
                .await?
                .into_iter()
                .find(|m| m.header.media == src)
                .context("missing source mapping")?,
        );
    }
    let handoff = backend
        .handoff(
            &principal,
            node,
            Some(HandoffInput {
                revision: 0,
                action: HandoffAction::Prepare,
            }),
        )
        .await?;
    backend.advance_move().await?;
    let job = {
        let mut tx = physical::begin(&backend).await?;
        moves::handoff_jobs(handoff.operation.unwrap())
            .fetch_one(&mut *tx)
            .await?
    };
    assert!(backend.move_live(job, src, spare).await?);
    sync().await?;
    let mut targets = Vec::new();
    for mapping in &sources {
        let id = backend
            .request_repair(&principal, cluster.id, mapping.header.fragment)
            .await?;
        let plan = backend
            .next_fill(id)
            .await?
            .context("missing repair task")?;
        let Reply::Window {
            targets: mut dest, ..
        } = control
            .replicate(&plan, Operation::Checked { damaged: false }, i64::MAX)
            .await?
        else {
            anyhow::bail!("repair needs a destination")
        };
        targets.push(dest.pop().context("missing replacement grant")?);
    }
    let write = async |index: usize| -> Result<crate::model::storage_transfer::Completion> {
        pool.write(
            targets[index].clone(),
            futures_util::stream::iter([Ok(data.clone())]).boxed(),
            control.as_ref(),
        )
        .await
    };
    let first = write(0).await?;
    backend
        .accept_repair(key, sources[0].header.fragment, &first)
        .await?;
    if keep_two {
        backend
            .accept_repair(key, sources[3].header.fragment, &write(3).await?)
            .await?;
    }
    let late = write(1).await?;
    let grant = targets[2].clone();
    let active = grant
        .authorization
        .grant
        .action
        .write_header()
        .unwrap()
        .clone();
    let partial = nodes[2]
        .disk()
        .root
        .join(active.area.path(active.fragment))
        .with_extension("part");
    let io = pool.clone();
    let auth = control.clone();
    let upload = tokio::spawn(async move {
        let bytes = futures_util::stream::iter([Ok(Bytes::from(vec![71; 64 * 1024]))])
            .chain(futures_util::stream::pending())
            .boxed();
        io.write(grant, bytes, auth.as_ref()).await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !partial.is_file() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let cancelled = backend
        .handoff(
            &principal,
            node,
            Some(HandoffInput {
                revision: handoff.revision,
                action: HandoffAction::Cancel,
            }),
        )
        .await?;
    assert_eq!(cancelled.state, "resuming");
    assert!(!backend.move_live(job, src, spare).await?);
    assert!(
        backend
            .accept_repair(key, sources[1].header.fragment, &late)
            .await
            .is_err()
    );
    assert!(
        backend
            .prepare_repair(
                sources[1].header.fragment,
                Some(crate::model::storage_repair::Inspection::Checked(true))
            )
            .await
            .is_err()
    );
    sync().await?;
    assert!(
        tokio::time::timeout(Duration::from_secs(5), upload)
            .await??
            .is_err()
    );
    for _ in 0..2 {
        super::super::storage_payload::tests::next_move(&backend, job).await?;
    }
    for (i, old) in sources.iter().enumerate() {
        let copy = control
            .read_window(old.header.operation, 0, 1)
            .await?
            .into_iter()
            .find(|m| m.header.copy == old.header.copy)
            .unwrap();
        let accepted = i == 0 || i == 3;
        assert_eq!(copy.header.media, if accepted { spare } else { src });
        let read = control.read(&copy, 0, copy.header.shard_bytes).await?;
        let mut stream = pool.read(read, control.clone()).await?;
        let mut actual = Vec::new();
        while let Some(part) = stream.next().await {
            actual.extend_from_slice(&part?);
        }
        assert_eq!(actual.as_slice(), data.as_ref());
        if !accepted {
            let h = targets[i]
                .authorization
                .grant
                .action
                .write_header()
                .unwrap();
            let mut tx = physical::begin(&backend).await?;
            assert!(
                storage_backup::discard_exists(spare, h.fragment)
                    .fetch_one(&mut *tx)
                    .await?
            );
            assert_eq!(
                super::super::queries::storage_capacity::reserved(h.operation, spare)
                    .fetch_optional(&mut *tx)
                    .await?
                    .unwrap_or(0),
                0
            );
        }
    }
    backend.report_session(&nodes[0].state, key, nodes[0].run, &crate::model::node::NodeReport {
        boot_id: nodes[0].run.boot, sequence: 1, sampled_at: chrono::Utc::now(), metadata: None,
        status:serde_json::json!({"draining":true,"handoff_reconciled":true,"handoff_revision":cancelled.revision}),
    },0).await?;
    assert_eq!(
        backend.handoff(&principal, node, None).await?.state,
        "serving"
    );
    let control = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let owner = Uuid::now_v7();
    let next = control
        .reserve(WriteRequest {
            namespace: ns,
            cluster: cluster.id,
            path: "objects/after-cancel",
            owner,
            condition: Condition::Create,
            area: Area::Blocks,
            total: data.len() as u64,
            region: None,
        })
        .await?;
    assert!(next.payload.intent.members.contains(&src));
    assert!(!next.payload.intent.members.contains(&spare));
    writer::write(
        control.as_ref(),
        &pool,
        &next.payload.intent,
        futures_util::stream::iter([Ok(data)]).boxed(),
        None,
    )
    .await?;
    backend
        .publish_object(ns, next.payload.intent.payload, owner)
        .await?;

    // Finish physical cleanup so the old job no longer owns either disk.
    let mut retained = vec![sources[0].header.operation];
    if keep_two {
        retained.push(sources[3].header.operation);
    }
    for op in &retained {
        let mut tx = physical::begin(&backend).await?;
        super::super::queries::storage_repair::test_expire(*op)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        if !keep_two {
            Box::pin(collect_without_a_busy_control(&backend, job, *op)).await?;
        }
        control.reclaim(ns, *op, Area::Blocks, &pool).await?;
    }
    super::super::storage_payload::tests::next_move(&backend, job).await?;
    let mut tx = physical::begin(&backend).await?;
    assert_eq!(moves::job(job).fetch_one(&mut *tx).await?.5, "cancelled");
    tx.commit().await?;
    sync().await?;

    // Advance just the abandoned grants to their cleanup deadline and remove their files over TLS.
    let mut tx = physical::begin(&backend).await?;
    for target in &targets[1..3] {
        let header = target.authorization.grant.action.write_header().unwrap();
        storage_backup::claim_discard(spare, header.fragment, Uuid::now_v7(), 0)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    for _ in 0..2 {
        assert!(control.discard_backup(&pool).await?);
    }
    Ok(((backend, cluster, nodes, secrets), ns, retained))
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn cancelling_handoff_interrupts_inflight_primaries() -> Result<()> {
    use super::super::queries::storage_move as moves;
    use crate::{
        authorization::Principal,
        model::{
            cluster::NodeSessions,
            node::{HandoffAction, HandoffInput},
            storage_cluster::StorageClusters,
            storage_repair::Repairs,
        },
        storage::native::{
            control::Control,
            replication::{Operation, Reply},
            transport::Pool,
        },
    };
    use bytes::Bytes;
    use futures_util::StreamExt;
    use std::{sync::Arc, time::Duration};
    let ((backend, cluster, nodes, secrets), _, op) = interrupted_primary_handoff().await?;
    let key = &secrets.credential_key;
    let principal = Principal::Local;
    let spare = nodes[2].announcement()?.media.media_id;
    let sync = || sync_handoff_members(&backend, &nodes, key);
    let control = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let pool = Arc::new(Pool::new(Duration::from_secs(30)));
    let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
    let request = |source, target| crate::model::storage_cluster::MoveInput {
        revision,
        source,
        target: Some(target),
        bytes_per_second: None,
    };
    let peer = nodes[1].announcement()?.media.media_id;
    for other in &nodes[2..4] {
        let target = other.announcement()?.media.media_id;
        let collision = backend
            .start_move(&principal, cluster.id, request(peer, target))
            .await;
        assert!(
            collision.is_err(),
            "both live mirrors could move into one failure domain"
        );
    }
    let other_node = nodes[1].state.node_id;
    let draining = backend
        .handoff(
            &principal,
            other_node,
            Some(HandoffInput {
                revision: 0,
                action: HandoffAction::Prepare,
            }),
        )
        .await?;
    backend.advance_move().await?;
    let independent = nodes[4].announcement()?.media.media_id;
    let mut tx = physical::begin(&backend).await?;
    let job = moves::handoff_jobs(draining.operation.unwrap())
        .fetch_one(&mut *tx)
        .await?;
    drop(tx);
    assert!(backend.move_live(job, peer, independent).await?);
    sync().await?;
    let first_op = op;
    let stripe = control.read_window(first_op, 0, 1).await?;
    let origin = stripe
        .iter()
        .find(|m| m.header.media == peer)
        .context("missing second mirror")?;
    let sibling = stripe
        .iter()
        .find(|m| m.header.media == spare)
        .context("missing retained mirror")?;
    let id = backend
        .request_repair(&principal, cluster.id, origin.header.fragment)
        .await?;
    let plan = backend
        .next_fill(id)
        .await?
        .context("missing repair task")?;
    let Reply::Window { mut targets, .. } = control
        .replicate(&plan, Operation::Checked { damaged: false }, i64::MAX)
        .await?
    else {
        anyhow::bail!("missing independent repair target")
    };
    let proof = pool
        .write(
            targets.pop().unwrap(),
            futures_util::stream::iter([Ok(Bytes::from(vec![71; 256 * 1024]))]).boxed(),
            control.as_ref(),
        )
        .await?;

    // Model a peer location adopted after planning, while the candidate receipt is in flight.
    let old = sibling.receipt.as_ref().unwrap();
    let mut changed = old.clone();
    changed.header.media = independent;
    changed.commitment = fragment::commitment(&changed.header, &changed.root)?;
    let mut tx = physical::begin(&backend).await?;
    super::super::queries::storage_repair::replace(
        old.header.fragment,
        &changed,
        changed.header.encode()?.to_vec(),
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    assert!(backend.accept_repair(key, id, &proof).await.is_err());
    assert_eq!(backend.repair(id).await?.state, "writing");
    let mut tx = physical::begin(&backend).await?;
    super::super::queries::storage_repair::replace(
        changed.header.fragment,
        old,
        old.header.encode()?.to_vec(),
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    backend.accept_repair(key, id, &proof).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn retained_spare_can_be_repaired_and_drained() -> Result<()> {
    drain_retained_spare(false).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn retained_spare_can_bypass_a_paused_layout_disk() -> Result<()> {
    drain_retained_spare(true).await
}

async fn drain_retained_spare(pause_home: bool) -> Result<()> {
    use super::super::queries::storage_move as moves;
    use crate::{
        authorization::Principal,
        model::{
            cluster::NodeSessions,
            node::{HandoffAction, HandoffInput},
            storage_cluster::StorageClusters,
            storage_repair::Repairs,
        },
        storage::native::{
            control::Control,
            replication::{Operation, Reply},
            transport::Pool,
        },
    };
    use bytes::Bytes;
    use futures_util::StreamExt;
    use std::{sync::Arc, time::Duration};
    let ((backend, cluster, nodes, secrets), ns, op) = interrupted_primary_handoff().await?;
    let key = &secrets.credential_key;
    let principal = Principal::Local;
    let src = nodes[0].announcement()?.media.media_id;
    let spare = nodes[2].announcement()?.media.media_id;
    let sync = || sync_handoff_members(&backend, &nodes, key);
    let control = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let pool = Arc::new(Pool::new(Duration::from_secs(30)));
    use crate::model::storage_cluster::MemberState;
    use crate::storage::native::replication::Worker;
    let rev = backend.placement_snapshot(cluster.id).await?.0.revision;
    backend
        .member_state(
            &principal,
            cluster.id,
            spare,
            MemberState {
                revision: rev,
                state: "spare".into(),
            },
        )
        .await?;
    sync().await?;
    let parked = control
        .read_window(op, 0, 1)
        .await?
        .into_iter()
        .find(|m| m.header.media == spare)
        .context("missing retained shard")?;
    nodes[2].corrupt(&parked.header, 1).await?;
    let id = backend
        .request_repair(&principal, cluster.id, parked.header.fragment)
        .await?;
    let fix = backend
        .next_fill(id)
        .await?
        .context("missing scrub repair")?;
    Arc::new(Worker::Local {
        control: control.clone(),
        plan: fix.clone(),
    })
    .execute(&pool, &fix)
    .await
    .context("repairing a retained shard on a spare")?;
    let repaired = control
        .read_window(op, 0, 1)
        .await?
        .into_iter()
        .find(|m| m.header.media == spare)
        .context("repair moved the retained shard")?;
    assert_eq!(repaired.header.generation, parked.header.generation + 1);

    if pause_home {
        let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
        backend
            .member_state(
                &principal,
                cluster.id,
                src,
                MemberState {
                    revision,
                    state: "paused".into(),
                },
            )
            .await?;
        sync().await?;
    }
    let draining_node = nodes[2].state.node_id;
    let mut revision = 0;
    for cancel in [true, false] {
        let drain = backend
            .handoff(
                &principal,
                draining_node,
                Some(HandoffInput {
                    revision,
                    action: HandoffAction::Prepare,
                }),
            )
            .await?;
        backend.advance_move().await?;
        let mut tx = physical::begin(&backend).await?;
        let return_job = moves::handoff_jobs(drain.operation.unwrap())
            .fetch_optional(&mut *tx)
            .await?
            .context("draining a retained spare did not start a move")?;
        tx.commit().await?;
        let mut tx = physical::begin(&backend).await?;
        let destination = moves::job(return_job).fetch_one(&mut *tx).await?.4;
        tx.commit().await?;
        assert_eq!(destination == src, !pause_home);
        if pause_home {
            assert!(
                nodes[3..]
                    .iter()
                    .any(|n| n.announcement().unwrap().media.media_id == destination)
            );
        }
        assert!(backend.move_live(return_job, spare, destination).await?);
        sync().await?;
        super::super::storage_payload::tests::next_move(&backend, return_job).await?;
        let plan = backend
            .next_fill(repaired.header.fragment)
            .await?
            .context("missing return transfer")?;
        if cancel {
            let Reply::Window { mut targets, .. } = control
                .replicate(&plan, Operation::Checked { damaged: false }, i64::MAX)
                .await?
            else {
                anyhow::bail!("missing return destination");
            };
            let completion = pool
                .write(
                    targets.pop().unwrap(),
                    futures_util::stream::iter([Ok(Bytes::from(vec![71; 256 * 1024]))]).boxed(),
                    control.as_ref(),
                )
                .await?;
            let resume = backend
                .handoff(
                    &principal,
                    draining_node,
                    Some(HandoffInput {
                        revision: drain.revision,
                        action: HandoffAction::Cancel,
                    }),
                )
                .await?;
            assert!(
                backend
                    .accept_repair(key, repaired.header.fragment, &completion)
                    .await
                    .is_err()
            );
            sync().await?;
            for _ in 0..2 {
                super::super::storage_payload::tests::next_move(&backend, return_job).await?;
            }
            backend.report_session(&nodes[2].state,key,nodes[2].run,&crate::model::node::NodeReport {
                boot_id:nodes[2].run.boot,sequence:1,sampled_at:chrono::Utc::now(),metadata:None,
                status:serde_json::json!({"draining":true,"handoff_reconciled":true,"handoff_revision":resume.revision}),
            },0).await?;
            let serving = backend.handoff(&principal, draining_node, None).await?;
            assert_eq!(serving.state, "serving");
            revision = serving.revision;
            continue;
        }
        Arc::new(Worker::Local {
            control: control.clone(),
            plan: plan.clone(),
        })
        .execute(&pool, &plan)
        .await?;
        let returned = control
            .read_window(op, 0, 1)
            .await?
            .into_iter()
            .find(|m| m.header.media == destination)
            .context("the shard did not return to its current layout slot")?;
        assert_eq!(returned.header.generation, repaired.header.generation + 1);
        let dest = control
            .read(&returned, 0, returned.header.shard_bytes)
            .await?;
        let mut actual = Vec::new();
        let mut stream = pool.read(dest, control.clone()).await?;
        while let Some(part) = stream.next().await {
            actual.extend_from_slice(&part?);
        }
        assert_eq!(actual, vec![71; 256 * 1024]);
        super::super::storage_payload::tests::next_move(&backend, return_job).await?;
        sync().await?;
        let mut tx = physical::begin(&backend).await?;
        super::super::queries::storage_repair::test_expire(op)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        for _ in 0..4 {
            control.reclaim(ns, op, Area::Blocks, &pool).await?;
        }
        super::super::storage_payload::tests::next_move(&backend, return_job).await?;
        let mut tx = physical::begin(&backend).await?;
        assert_eq!(
            moves::job(return_job).fetch_one(&mut *tx).await?.5,
            "completed"
        );
        tx.commit().await?;
        let layout = backend.placement_snapshot(cluster.id).await?.0.manifest;
        assert!(layout.groups[0].members.contains(&src));
        assert!(!layout.groups[0].members.contains(&spare));
        let pending = backend
            .handoff(&principal, draining_node, None)
            .await?
            .storage
            .unwrap();
        assert!(
            pending.empty(),
            "pending shards {}, moves {}, reservations {}, evidence {}, removals {}",
            pending.fragments,
            pending.moves,
            pending.reservations,
            pending.recovery_heads,
            pending.pending_removals
        );
        backend.report_session(&nodes[2].state,key,nodes[2].run,&crate::model::node::NodeReport{
             boot_id:nodes[2].run.boot,sequence:2,sampled_at:chrono::Utc::now(),metadata:None,
             status:serde_json::json!({"draining":true,"handoff_reconciled":true,"handoff_revision":drain.revision,
                 "storage_admission_closed":true,"storage_streams":0}),
        },0).await?;
        assert_eq!(
            backend
                .handoff(&principal, draining_node, None)
                .await?
                .state,
            "offline_ready"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn a_reassigned_disk_drains_each_layout_slot() -> Result<()> {
    mixed_disk_move(None).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn manual_replacement_moves_each_layout_to_the_named_disk() -> Result<()> {
    mixed_disk_move(Some(false)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn cancelling_a_mixed_replacement_fences_uninstalled_shards() -> Result<()> {
    mixed_disk_move(Some(true)).await
}

async fn mixed_disk_move(manual_cancel: Option<bool>) -> Result<()> {
    use super::super::queries::storage_move as moves;
    use crate::{
        authorization::Principal,
        model::{
            cluster::NodeSessions,
            node::{HandoffAction, HandoffInput},
            storage_cluster::{MemberState, Members, StorageClusters},
        },
        storage::native::{
            control::{Control, WriteRequest},
            replication::Worker,
            transport::Pool,
            writer,
        },
    };
    use bytes::Bytes;
    use futures_util::StreamExt;
    use std::{sync::Arc, time::Duration};
    let ((backend, cluster, mut nodes, secrets), ns, old_op) =
        interrupted_primary_handoff().await?;
    let key = &secrets.credential_key;
    if manual_cancel.is_some() {
        let bad = live_storage_member(&backend, key, Some(&nodes[1].storage_group)).await?;
        let mut added = vec![bad];
        if manual_cancel == Some(true) {
            added.push(live_storage_member(&backend, key, Some("replacement-spare")).await?);
        }
        let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
        backend
            .add_members(
                &Principal::Local,
                cluster.id,
                Members {
                    revision,
                    media_ids: added
                        .iter()
                        .map(|n| n.announcement().map(|a| a.media.media_id))
                        .collect::<Result<Vec<_>>>()?,
                },
            )
            .await?;
        nodes.extend(added);
    }
    let media = nodes
        .iter()
        .map(|n| n.announcement().map(|a| a.media.media_id))
        .collect::<Result<Vec<_>>>()?;
    let sync = || sync_handoff_members(&backend, &nodes, key);
    let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
    let joined = backend
        .enable_groups(
            &Principal::Local,
            cluster.id,
            Members {
                revision,
                media_ids: vec![media[2], media[4]],
            },
        )
        .await?;
    sync().await?;
    let paused = backend
        .member_state(
            &Principal::Local,
            cluster.id,
            media[1],
            MemberState {
                revision: joined.revision,
                state: "paused".into(),
            },
        )
        .await?;
    sync().await?;
    let control = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let pool = Arc::new(Pool::new(Duration::from_secs(30)));
    let owner = Uuid::now_v7();
    let object = control
        .reserve(WriteRequest {
            namespace: ns,
            cluster: cluster.id,
            path: "new-group",
            owner,
            condition: Condition::Create,
            area: Area::Blocks,
            total: 8192,
            region: None,
        })
        .await?;
    let new = &object.payload.intent;
    assert_eq!(new.group, joined.manifest.groups[1].id);
    writer::write(
        control.as_ref(),
        &pool,
        new,
        futures_util::stream::iter([Ok(Bytes::from(vec![93; 8192]))]).boxed(),
        None,
    )
    .await?;
    backend.publish_object(ns, new.payload, owner).await?;
    backend
        .member_state(
            &Principal::Local,
            cluster.id,
            media[1],
            MemberState {
                revision: paused.revision,
                state: "available".into(),
            },
        )
        .await?;
    sync().await?;
    if let Some(cancel) = manual_cancel {
        use crate::model::storage_cluster::MoveInput;
        use crate::model::storage_repair::Repairs;
        use crate::storage::native::replication::{Operation, Reply};
        let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
        let paused = backend
            .member_state(
                &Principal::Local,
                cluster.id,
                media[2],
                MemberState {
                    revision,
                    state: "paused".into(),
                },
            )
            .await?;
        sync().await?;
        let input = |target| MoveInput {
            source: media[2],
            target: Some(target),
            revision: paused.revision,
            bytes_per_second: None,
        };
        let refused = backend
            .start_move(&Principal::Local, cluster.id, input(media[5]))
            .await;
        ensure!(
            refused.is_err(),
            "the physical peer in the foreign layout shares this target's failure domain"
        );
        assert_eq!(
            backend.placement_snapshot(cluster.id).await?.0.revision,
            paused.revision
        );
        let job = backend
            .start_move(&Principal::Local, cluster.id, input(media[3]))
            .await?;
        sync().await?;
        let layout = backend.placement_snapshot(cluster.id).await?.0.manifest;
        assert!(
            layout
                .transfer_for(media[0])
                .is_some_and(|r| r.target == media[3])
        );
        assert!(layout.transfer_for(media[1]).is_none());
        assert!(layout.transfer_for(media[4]).is_none());
        for (op, bytes) in [
            (old_op, vec![71; 256 * 1024]),
            (new.operation, vec![93; 8192]),
        ] {
            super::super::storage_payload::tests::next_move(&backend, job.id).await?;
            let piece = control
                .read_window(op, 0, 1)
                .await?
                .into_iter()
                .find(|m| m.header.media == media[2])
                .context("missing source")?;
            let plan = backend
                .next_fill(piece.header.fragment)
                .await?
                .context("missing fixed-target transfer")?;
            let reply = control
                .replicate(&plan, Operation::Window, i64::MAX)
                .await?;
            let Reply::Window { mut targets, .. } = reply else {
                anyhow::bail!(
                    "manual replacement did not authorize the named disk for this layout"
                );
            };
            let dest = targets.pop().context("missing authorized target")?;
            assert_eq!(dest.authorization.grant.media, media[3]);
            if cancel && op == new.operation {
                let proof = pool
                    .write(
                        dest,
                        futures_util::stream::iter([Ok(Bytes::from(bytes.clone()))]).boxed(),
                        control.as_ref(),
                    )
                    .await?;
                let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
                backend
                    .move_state(&Principal::Local, cluster.id, job.id, revision, "cancel")
                    .await?;
                assert!(
                    backend
                        .accept_repair(key, piece.header.fragment, &proof)
                        .await
                        .is_err()
                );
                super::super::storage_payload::tests::next_move(&backend, job.id).await?;
                assert!(
                    control
                        .read_window(op, 0, 1)
                        .await?
                        .iter()
                        .any(|m| m.header == piece.header)
                );
                assert!(
                    control
                        .read_window(old_op, 0, 1)
                        .await?
                        .iter()
                        .any(|m| m.header.media == media[3])
                );
                nodes[2].set_connected(false);
                super::super::storage_payload::tests::next_move(&backend, job.id).await?;
                {
                    let mut tx = physical::begin(&backend).await?;
                    assert!(
                        moves::retained_original(job.id, media[2], media[3])
                            .fetch_optional(&mut *tx)
                            .await?
                            .is_some()
                    );
                    assert!(
                        !moves::occupied(media[3], media[3])
                            .fetch_one(&mut *tx)
                            .await?,
                        "old-file retention on the disconnected source blocks the healthy disk"
                    );
                    assert!(
                        !moves::occupied(media[2], media[2])
                            .fetch_one(&mut *tx)
                            .await?,
                        "retired files prevented other readable shards from leaving the source"
                    );
                    assert!(
                        moves::retained_original(Uuid::now_v7(), media[2], media[3])
                            .fetch_optional(&mut *tx)
                            .await?
                            .is_none()
                    );
                    assert_eq!(moves::status(media[3]).fetch_one(&mut *tx).await?.1, 0);
                }
                // Cancellation published a new layout. Only the surviving disks report it.
                for node in nodes
                    .iter()
                    .filter(|node| node.state.node_id != nodes[2].state.node_id)
                {
                    sync_handoff_members(&backend, std::slice::from_ref(node), key).await?;
                }
                let handoff = backend
                    .handoff(
                        &Principal::Local,
                        nodes[3].state.node_id,
                        Some(HandoffInput {
                            revision: 0,
                            action: HandoffAction::Prepare,
                        }),
                    )
                    .await?;
                backend.advance_move().await?;
                let mut tx = physical::begin(&backend).await?;
                assert!(
                    moves::handoff_jobs(handoff.operation.unwrap())
                        .fetch_optional(&mut *tx)
                        .await?
                        .is_some()
                );
                drop(tx);
                assert!(
                    backend
                        .overview()
                        .await?
                        .member_moves
                        .iter()
                        .any(|j| j.id == job.id && j.state == "retained_cleanup")
                );
                let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
                for node in nodes
                    .iter()
                    .filter(|n| n.state.node_id != nodes[2].state.node_id)
                {
                    sync_handoff_members(&backend, std::slice::from_ref(node), key).await?;
                }
                let next = backend
                    .start_move(
                        &Principal::Local,
                        cluster.id,
                        MoveInput {
                            revision,
                            source: media[2],
                            target: Some(media[6]),
                            bytes_per_second: None,
                        },
                    )
                    .await?;
                for node in nodes
                    .iter()
                    .filter(|n| n.state.node_id != nodes[2].state.node_id)
                {
                    sync_handoff_members(&backend, std::slice::from_ref(node), key).await?;
                }
                let retry = control
                    .next_fill(piece.header.fragment)
                    .await?
                    .context("remaining shard lost its repair task")?;
                let Reply::Window { targets, .. } = control
                    .replicate(&retry, Operation::Window, i64::MAX)
                    .await?
                else {
                    anyhow::bail!("remaining shard was not granted a new destination");
                };
                assert_eq!(targets[0].authorization.grant.media, media[6]);
                super::super::storage_payload::tests::next_move(&backend, job.id).await?;
                Arc::new(Worker::Local {
                    control: control.clone(),
                    plan: retry.clone(),
                })
                .execute(&pool, &retry)
                .await?;
                assert!(
                    control
                        .read_window(op, 0, 1)
                        .await?
                        .iter()
                        .any(|m| m.header.media == media[6] && m.receipt.is_some())
                );
                assert!(backend.move_live(next.id, media[2], media[6]).await?);
                nodes[2].set_connected(true);
                sync().await?;
                let mut tx = physical::begin(&backend).await?;
                super::super::queries::storage_repair::test_expire(old_op)
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
                assert!(control.reclaim(ns, old_op, Area::Blocks, &pool).await?);
                super::super::storage_payload::tests::next_move(&backend, job.id).await?;
                let mut tx = physical::begin(&backend).await?;
                assert_eq!(moves::job(job.id).fetch_one(&mut *tx).await?.5, "cancelled");
                return Ok(());
            }
            Arc::new(Worker::Local {
                control: control.clone(),
                plan: plan.clone(),
            })
            .execute(&pool, &plan)
            .await?;

            let mapped = control
                .read_window(op, 0, 1)
                .await?
                .into_iter()
                .find(|m| m.header.media == media[3])
                .context("expected a published shard on the named disk")?;
            let mut stream = pool
                .read(
                    control.read(&mapped, 0, mapped.header.shard_bytes).await?,
                    control.clone(),
                )
                .await?;
            let mut actual = Vec::new();
            while let Some(chunk) = stream.next().await {
                actual.extend_from_slice(&chunk?);
            }
            assert_eq!(actual, bytes);
            if cancel {
                continue;
            }
            let mut tx = physical::begin(&backend).await?;
            super::super::queries::storage_repair::test_expire(op)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            control.reclaim(ns, op, Area::Blocks, &pool).await?;
        }
        super::super::storage_payload::tests::next_move(&backend, job.id).await?;
        sync().await?;
        super::super::storage_payload::tests::next_move(&backend, job.id).await?;
        let done = backend.placement_snapshot(cluster.id).await?.0;
        assert_eq!(
            done.manifest.groups[0].members,
            cluster.manifest.groups[0].members
        );
        assert_eq!(done.manifest.groups[1].members, vec![media[3], media[4]]);
        let mut tx = physical::begin(&backend).await?;
        assert_eq!(moves::job(job.id).fetch_one(&mut *tx).await?.5, "completed");
        assert_eq!(moves::status(media[2]).fetch_one(&mut *tx).await?.0, 0);
        return Ok(());
    }
    let node = nodes[2].state.node_id;
    let drain = backend
        .handoff(
            &Principal::Local,
            node,
            Some(HandoffInput {
                revision: 0,
                action: HandoffAction::Prepare,
            }),
        )
        .await?;
    for (op, group, dest, bytes) in [
        (
            old_op,
            cluster.manifest.groups[0].id,
            media[0],
            vec![71; 256 * 1024],
        ),
        (new.operation, new.group, media[3], vec![93; 8192]),
    ] {
        backend.advance_move().await?;
        let mut tx = physical::begin(&backend).await?;
        let job = moves::handoff_jobs(drain.operation.unwrap())
            .fetch_one(&mut *tx)
            .await?;
        let row = moves::job(job).fetch_one(&mut *tx).await?;
        tx.commit().await?;
        assert_eq!(
            row.2, group,
            "the drain must follow the fragment's original group"
        );
        assert_eq!(row.4, dest);
        sync().await?;
        if op == old_op {
            use crate::model::storage_repair::Repairs;
            use crate::storage::native::replication::{Operation, Reply};
            let other = control
                .read_window(new.operation, 0, 1)
                .await?
                .into_iter()
                .find(|m| m.header.media == media[2])
                .context("missing new-layout shard for inspection")?;
            let id = backend
                .request_repair(&Principal::Local, cluster.id, other.header.fragment)
                .await?;
            let inspection = backend
                .next_fill(id)
                .await?
                .context("missing requested inspection")?;
            assert!(
                matches!(
                    control
                        .replicate(&inspection, Operation::Window, i64::MAX)
                        .await?,
                    Reply::Check { .. }
                ),
                "a different layout's move skipped inspection of a healthy shard"
            );
            Arc::new(Worker::Local {
                control: control.clone(),
                plan: inspection.clone(),
            })
            .execute(&pool, &inspection)
            .await?;
            assert_eq!(backend.repair(id).await?.state, "healthy");
            assert!(
                control
                    .read_window(new.operation, 0, 1)
                    .await?
                    .into_iter()
                    .any(|m| m.header == other.header)
            );
        }
        let piece = control
            .read_window(op, 0, 1)
            .await?
            .into_iter()
            .find(|m| m.header.media == media[2])
            .context("missing live shard")?;
        super::super::storage_payload::tests::next_move(&backend, job).await?;
        let plan = backend
            .next_fill(piece.header.fragment)
            .await?
            .context("missing slot-specific transfer")?;
        Arc::new(Worker::Local {
            control: control.clone(),
            plan: plan.clone(),
        })
        .execute(&pool, &plan)
        .await?;
        let m = control
            .read_window(op, 0, 1)
            .await?
            .into_iter()
            .find(|m| m.header.media == dest)
            .context("missing installed shard")?;
        let mut body = pool
            .read(
                control.read(&m, 0, m.header.shard_bytes).await?,
                control.clone(),
            )
            .await?;
        let mut actual = Vec::new();
        while let Some(b) = body.next().await {
            actual.extend_from_slice(&b?);
        }
        assert_eq!(actual, bytes);
        super::super::storage_payload::tests::next_move(&backend, job).await?;
        sync().await?;
        let mut tx = physical::begin(&backend).await?;
        super::super::queries::storage_repair::test_expire(op)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        control.reclaim(ns, op, Area::Blocks, &pool).await?;
        let mut tx = physical::begin(&backend).await?;
        let state = moves::job(job).fetch_one(&mut *tx).await?.5;
        tx.commit().await?;
        if state == "cleaning" {
            super::super::storage_payload::tests::next_move(&backend, job).await?;
        }
    }
    let done = backend.placement_snapshot(cluster.id).await?.0;
    assert_eq!(
        done.manifest.groups[0].members,
        cluster.manifest.groups[0].members
    );
    assert_eq!(done.manifest.groups[1].members, vec![media[3], media[4]]);
    assert!(
        backend
            .handoff(&Principal::Local, node, None)
            .await?
            .storage
            .unwrap()
            .empty()
    );
    backend.report_session(&nodes[2].state,key,nodes[2].run,&crate::model::node::NodeReport {
        boot_id:nodes[2].run.boot,sequence:1,sampled_at:chrono::Utc::now(),metadata:None,
        status:serde_json::json!({"draining":true,"handoff_reconciled":true,"handoff_revision":drain.revision,"storage_admission_closed":true,"storage_streams":0}),
    },0).await?;
    assert_eq!(
        backend.handoff(&Principal::Local, node, None).await?.state,
        "offline_ready"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn retained_shards_use_their_actual_size() -> Result<()> {
    change_retained_destination(None).await
}
#[tokio::test]
#[ignore = "requires an isolated database"]
async fn retained_shards_leave_a_full_target() -> Result<()> {
    change_retained_destination(Some(false)).await
}
#[tokio::test]
#[ignore = "requires an isolated database"]
async fn retained_shards_leave_an_offline_target() -> Result<()> {
    change_retained_destination(Some(true)).await
}

async fn change_retained_destination(offline: Option<bool>) -> Result<()> {
    use super::super::queries::storage_move as moves;
    use crate::{
        authorization::Principal,
        model::{
            cluster::NodeSessions,
            node::{HandoffAction, HandoffInput},
            storage_cluster::StorageClusters,
            storage_repair::Repairs,
        },
        storage::native::{
            control::Control,
            replication::{Operation, Reply, Worker},
            transport::Pool,
        },
    };
    use bytes::Bytes;
    use futures_util::StreamExt;
    use std::{sync::Arc, time::Duration};
    let ((backend, cluster, nodes, secrets), ns, retained) =
        interrupted_handoff_shards(offline.is_some()).await?;
    let op = *retained.last().unwrap();
    let key = &secrets.credential_key;
    let control = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let pool = Arc::new(Pool::new(Duration::from_secs(30)));
    let home = &nodes[0];
    let source = &nodes[2];
    let from = source.announcement()?.media.media_id;
    let to = home.announcement()?.media.media_id;
    let mapped = control
        .read_window(op, 0, 1)
        .await?
        .into_iter()
        .find(|m| m.header.media == from)
        .context("missing retained fragment")?;
    let amount = mapped.header.file_bytes() + 65536;
    assert!(amount < u64::from(cluster.policy.layout.stripe_bytes));
    let capacity = async |limit: u64| -> Result<()> {
        let mut a = home.announcement()?;
        a.capacity.limit = Some(a.capacity.used_bytes + a.capacity.reserved_bytes + limit);
        home.apply(backend.announce(&home.state, key, home.run, a).await?)
            .await?;
        Ok(())
    };
    let drain = backend
        .handoff(
            &Principal::Local,
            source.state.node_id,
            Some(HandoffInput {
                revision: 0,
                action: HandoffAction::Prepare,
            }),
        )
        .await?;
    let current_job = async || -> Result<(Uuid, Uuid)> {
        let mut tx = physical::begin(&backend).await?;
        let job = moves::handoff_jobs(drain.operation.unwrap())
            .fetch_optional(&mut *tx)
            .await?
            .context("no retained transfer for this fragment's capacity")?;
        let dest = moves::job(job).fetch_one(&mut *tx).await?.4;
        tx.commit().await?;
        Ok((job, dest))
    };
    if offline.is_none() {
        let mut tx = physical::begin(&backend).await?;
        let other = super::super::queries::storage_capacity::totals(cluster.id)
            .fetch_all(&mut *tx)
            .await?
            .into_iter()
            .find(|(id, _)| *id == to)
            .map_or(0, |(_, bytes)| bytes);
        tx.commit().await?;
        capacity(amount + u64::try_from(other)?).await?;
    }
    backend.advance_move().await?;
    let (mut job, first) = current_job().await?;
    assert_eq!(first, to);
    if offline == Some(true) {
        sync_handoff_members(&backend, &nodes[1..], key).await?;
        let (active, targets) = backend.placement_snapshot(cluster.id).await?;
        let mut lagging = targets
            .into_iter()
            .find(|t| t.device.media_id == to)
            .unwrap();
        let deadline = crate::model::node_write::operation_time(active.manifest.record_id)?
            .timestamp_micros()
            + 60_000_000;
        // Even a fresh heartbeat cannot extend the grace period of an unpublished layout on this disk.
        lagging.device.observed_at = deadline - 1;
        lagging.expires = deadline + 1;
        assert!(super::super::storage_cluster::layout_in_transit(
            &lagging,
            &active.manifest,
            deadline - 1
        ));
        assert!(!super::super::storage_cluster::layout_in_transit(
            &lagging,
            &active.manifest,
            deadline
        ));
        for _ in 0..3 {
            super::super::storage_payload::tests::next_move(&backend, job).await?;
            assert!(
                backend.move_live(job, from, to).await?,
                "a live target was revoked while catching up on a signed layout"
            );
        }
    }
    sync_handoff_members(&backend, &nodes, key).await?;
    if retained.len() == 2 {
        let earlier = control
            .read_window(retained[0], 0, 1)
            .await?
            .into_iter()
            .find(|m| m.header.media == from)
            .context("missing first retained shard")?;
        super::super::storage_payload::tests::next_move(&backend, job).await?;
        let p = backend
            .next_fill(earlier.header.fragment)
            .await?
            .context("missing first transfer")?;
        Arc::new(Worker::Local {
            control: control.clone(),
            plan: p.clone(),
        })
        .execute(&pool, &p)
        .await?;
    }
    if offline.is_none() {
        let mut tx = physical::begin(&backend).await?;
        let other = super::super::queries::storage_capacity::totals(cluster.id)
            .fetch_all(&mut *tx)
            .await?
            .into_iter()
            .find(|(id, _)| *id == to)
            .map_or(0, |(_, bytes)| bytes);
        tx.commit().await?;
        capacity(amount + u64::try_from(other)?).await?;
    }
    super::super::storage_payload::tests::next_move(&backend, job).await?;
    let mut plan = backend
        .next_fill(mapped.header.fragment)
        .await?
        .context("missing retained copy")?;
    let Reply::Window { mut targets, .. } = control
        .replicate(&plan, Operation::Checked { damaged: false }, i64::MAX)
        .await?
    else {
        anyhow::bail!("missing retained target")
    };
    let candidate = targets
        .last()
        .unwrap()
        .authorization
        .grant
        .action
        .write_header()
        .unwrap()
        .fragment;
    let proof = pool
        .write(
            targets.pop().unwrap(),
            futures_util::stream::iter([Ok(Bytes::from(vec![71; 256 * 1024]))]).boxed(),
            control.as_ref(),
        )
        .await?;
    if offline == Some(false) {
        use super::super::queries::storage_backup as discard;
        use crate::model::storage_backup::Discard;
        let receipt = proof.receipt.receipt.clone();
        let item = Discard {
            media: to,
            receipt,
            token: Uuid::now_v7(),
            expires: i64::MAX,
        };
        let mut tx = physical::begin(&backend).await?;
        discard::discard(to, &item.receipt, 0)
            .execute(&mut *tx)
            .await?;
        discard::claim_discard(to, candidate, item.token, 0)
            .execute(&mut *tx)
            .await?;
        assert!(
            discard::withdrawn_candidate(&item)
                .fetch_optional(&mut *tx)
                .await?
                .is_none(),
            "a pending write still owns this candidate"
        );
        tx.rollback().await?;
    }
    let dest = if let Some(lost) = offline {
        if lost {
            backend.close_session(&home.state, key, home.run).await?;
        } else {
            capacity(0).await?;
        }
        super::super::storage_payload::tests::next_move(&backend, job).await?;
        assert!(
            !backend.move_live(job, from, to).await?,
            "an unavailable target still owns the retained transfer"
        );
        assert!(
            backend
                .accept_repair(key, mapped.header.fragment, &proof)
                .await
                .is_err()
        );
        let reachable = if lost { &nodes[1..] } else { &nodes[..] };
        sync_handoff_members(&backend, reachable, key).await?;
        if !lost {
            capacity(0).await?;
        }
        backend.advance_move().await?;
        let (next, other) = current_job().await?;
        assert_ne!(other, to);
        job = next;
        sync_handoff_members(&backend, reachable, key).await?;
        super::super::storage_payload::tests::next_move(&backend, job).await?;
        plan = backend
            .next_fill(mapped.header.fragment)
            .await?
            .context("missing replanned copy")?;
        Arc::new(Worker::Local {
            control: control.clone(),
            plan: plan.clone(),
        })
        .execute(&pool, &plan)
        .await?;
        if !lost {
            let header = &proof.receipt.receipt.header;
            let path = home.disk().root.join(header.area.path(header.fragment));
            let file = std::fs::OpenOptions::new().write(true).open(&path)?;
            file.set_len(37)?;
            file.sync_all()?;
            drop(file);
            let saved = std::fs::read(&path)?;
            let mut tx = physical::begin(&backend).await?;
            super::super::queries::storage_backup::claim_discard(
                to,
                header.fragment,
                Uuid::now_v7(),
                0,
            )
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            assert!(
                control
                    .discard_backup(&pool)
                    .await
                    .context("quarantining a withdrawn primary candidate")?
            );
            assert!(!path.exists());
            let quarantined = std::fs::read_dir(home.disk().root.join("quarantine"))?
                .map(|entry| entry.map(|e| e.path().join(path.file_name().unwrap())))
                .collect::<std::io::Result<Vec<_>>>()?;
            assert!(
                quarantined
                    .iter()
                    .any(|f| std::fs::read(f).is_ok_and(|bytes| bytes == saved))
            );
            let mut tx = physical::begin(&backend).await?;
            assert_eq!(moves::status(to).fetch_one(&mut *tx).await?.4, 0);
            tx.commit().await?;
        }
        other
    } else {
        let mut writing = home.announcement()?;
        writing.capacity.available_bytes = 0;
        writing.load.as_mut().unwrap().active.push(candidate);
        home.apply(
            backend
                .announce(&home.state, key, home.run, writing)
                .await?,
        )
        .await?;
        super::super::storage_payload::tests::next_move(&backend, job).await?;
        assert!(backend.move_live(job, from, to).await?);
        capacity(amount).await?;
        // The candidate already owns its budget even when there is no room for a second copy.
        super::super::storage_payload::tests::next_move(&backend, job).await?;
        assert!(backend.move_live(job, from, to).await?);
        backend
            .accept_repair(key, mapped.header.fragment, &proof)
            .await?;
        to
    };
    let m = control
        .read_window(op, 0, 1)
        .await?
        .into_iter()
        .find(|m| m.header.media == dest)
        .context("retained shard did not reach the selected target")?;
    let mut body = pool
        .read(
            control.read(&m, 0, m.header.shard_bytes).await?,
            control.clone(),
        )
        .await?;
    let mut actual = Vec::new();
    while let Some(chunk) = body.next().await {
        actual.extend_from_slice(&chunk?);
    }
    assert_eq!(actual, vec![71; 256 * 1024]);
    if retained.len() == 2 {
        assert!(
            control
                .read_window(retained[0], 0, 1)
                .await?
                .into_iter()
                .any(|m| m.header.media == to),
            "reselecting a destination changed a previously confirmed shard"
        );
    }
    super::super::storage_payload::tests::next_move(&backend, job).await?;
    let reachable = if offline == Some(true) {
        &nodes[1..]
    } else {
        &nodes[..]
    };
    sync_handoff_members(&backend, reachable, key).await?;
    for op in retained {
        let mut tx = physical::begin(&backend).await?;
        super::super::queries::storage_repair::test_expire(op)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        control.reclaim(ns, op, Area::Blocks, &pool).await?;
    }
    super::super::storage_payload::tests::next_move(&backend, job).await?;
    let mut tx = physical::begin(&backend).await?;
    assert_eq!(moves::job(job).fetch_one(&mut *tx).await?.5, "completed");
    tx.commit().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn replacing_unacknowledged_shards_releases_original_capacity() -> Result<()> {
    use super::super::queries::{
        storage_capacity as capacity, storage_move as moves, storage_repair as repairs,
    };
    use crate::{
        authorization::Principal,
        model::storage_cluster::{Acknowledgement, MoveInput, StorageClusters, Update},
        storage::native::{
            control::{Control, WriteRequest},
            replication::Worker,
            transport::Pool,
        },
    };
    use bytes::Bytes;
    use futures_util::{StreamExt, TryStreamExt};
    use std::{sync::Arc, time::Duration};
    let (backend, mut cluster, nodes, secrets) =
        live_members(Default::default(), &["spare"]).await?;
    let key = &secrets.credential_key;
    let mut policy = cluster.policy.clone();
    policy.acknowledgement = Acknowledgement::Data;
    cluster = backend
        .update(
            &Principal::Local,
            cluster.id,
            Update {
                revision: cluster.revision,
                name: cluster.name,
                policy,
            },
        )
        .await?;
    let sync = async || -> Result<()> {
        for n in &nodes {
            for _ in 0..2 {
                n.apply(
                    backend
                        .announce(&n.state, key, n.run, n.announcement()?)
                        .await?,
                )
                .await?;
            }
        }
        Ok(())
    };
    sync().await?;
    let control = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let pool = Pool::new(Duration::from_secs(15));
    let (ns, _) = native_backend(&backend, &cluster, true).await?;
    let owner = Uuid::now_v7();
    let bytes = Bytes::from_static(b"early acknowledgement");
    let object = control
        .reserve(WriteRequest {
            namespace: ns,
            cluster: cluster.id,
            path: "objects/early",
            owner,
            condition: Condition::Create,
            area: Area::Blocks,
            total: bytes.len() as u64,
            region: None,
        })
        .await?;
    let intent = &object.payload.intent;
    let op = intent.operation;
    let source = intent.members[1];
    let spare = nodes[2].announcement()?.media.media_id;
    let disk = nodes
        .iter()
        .find(|n| n.announcement().unwrap().media.media_id == source)
        .unwrap();
    let mut old = None;
    for piece in control.write_window(op, 0, 1).await? {
        let proof = pool
            .write(
                piece.destination.context("missing disk reservation")?,
                futures_util::stream::iter([Ok(bytes.clone())]).boxed(),
                control.as_ref(),
            )
            .await?;
        if piece.mapping.header.media == source {
            old = Some(piece.mapping.header);
        } else {
            control.accept(op, &[proof]).await?;
        }
    }
    let header = old.unwrap();
    disk.set_connected(false);
    control.publish(ns, intent.payload, owner).await?;
    let reserved = async || -> Result<Option<i64>> {
        let mut tx = physical::begin(&backend).await?;
        Ok(capacity::reserved(op, source)
            .fetch_optional(&mut *tx)
            .await?)
    };
    assert!(reserved().await?.is_some());
    let job = backend
        .start_move(
            &Principal::Local,
            cluster.id,
            MoveInput {
                revision: cluster.revision,
                source,
                target: Some(spare),
                bytes_per_second: None,
            },
        )
        .await?;
    sync().await?;
    let advance = async || super::super::storage_payload::tests::next_move(&backend, job.id).await;
    advance().await?;
    let plan = control
        .next_fill(header.fragment)
        .await?
        .context("missing planned-shard repair")?;
    Arc::new(Worker::Local {
        control: control.clone(),
        plan: plan.clone(),
    })
    .execute(&pool, &plan)
    .await?;
    assert!(reserved().await?.is_some());
    advance().await?;
    sync().await?;
    let mut tx = physical::begin(&backend).await?;
    repairs::test_expire(op).execute(&mut *tx).await?;
    tx.commit().await?;
    assert!(!control.reclaim(ns, op, Area::Blocks, &pool).await?);
    assert!(
        reserved().await?.is_some(),
        "an offline disk still owes its physical deletion"
    );
    disk.set_connected(true);
    assert!(control.reclaim(ns, op, Area::Blocks, &pool).await?);
    assert!(
        reserved().await?.is_none(),
        "cleaned source still owns an incomplete reservation"
    );
    backend.removed(op, &[header.fragment]).await?;
    backend.reserve_targets(op).await?;
    assert!(
        reserved().await?.is_none(),
        "retry must not reserve the old slot again"
    );
    // Reconcile a durable deletion even if its capacity update was missed. No second receipt arrives.
    let mut tx = physical::begin(&backend).await?;
    capacity::insert(op, source, cluster.id, header.file_bytes() as i64 + 65536)
        .execute(&mut *tx)
        .await?;
    physical::claim_collection(op, i64::MAX, 0)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    advance().await?;
    assert!(reserved().await?.is_none());
    let mut tx = physical::begin(&backend).await?;
    assert_eq!(moves::job(job.id).fetch_one(&mut *tx).await?.5, "completed");
    drop(tx);
    let restored = control
        .read_window(op, 0, 1)
        .await?
        .into_iter()
        .find(|m| m.header.media == spare)
        .unwrap();
    let dest = control.read(&restored, 0, bytes.len() as u64).await?;
    assert_eq!(
        pool.read(dest, control)
            .await?
            .map_ok(|part| part.to_vec())
            .try_concat()
            .await?,
        bytes.as_ref()
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn busy_witness_backlogs_leave_independent_discards_eligible() -> Result<()> {
    use super::super::{
        queries::{storage_backup as b, storage_move as m},
        storage_payload::tests::{backup_intent, backup_receipt},
    };
    use crate::model::{storage_backup::Backups, storage_cluster::MemberMove};
    let (backend, cluster, nodes, _secrets) =
        live_members(Default::default(), &["old", "witness"]).await?;
    let primary = nodes[0].announcement()?.media.media_id;
    let other = nodes[1].announcement()?.media.media_id;
    let old = nodes[2].announcement()?.media.media_id;
    let witness = nodes[3].announcement()?.media.media_id;
    let slot = Uuid::now_v7();
    let mut intent = backup_intent(&cluster, Uuid::now_v7());
    intent.total = 502 * intent.span();
    let job = MemberMove {
        id: Uuid::now_v7(),
        cluster: cluster.id,
        group: Uuid::nil(),
        source: old,
        target: witness,
        state: "completed".into(),
        bytes_per_second: 8192,
    };
    let receipt =
        |sequence| backup_receipt(intent.header(sequence, 0, 0, primary, Uuid::now_v7())?);
    let mut tx = physical::begin(&backend).await?;
    physical::insert(&intent).execute(&mut *tx).await?;
    physical::publish(intent.operation)
        .execute(&mut *tx)
        .await?;
    b::add(slot, intent.operation, 0, 1)
        .execute(&mut *tx)
        .await?;
    b::assign(slot, "archive").execute(&mut *tx).await?;
    m::add(&job, 1).execute(&mut *tx).await?;
    let mut first = None;
    for sequence in 0..500 {
        let r = receipt(sequence)?;
        b::insert(slot, witness, &r).execute(&mut *tx).await?;
        b::checked(slot, sequence, 0, 1).execute(&mut *tx).await?;
        m::backup_stage(job.id, slot, &r).execute(&mut *tx).await?;
        m::backup_confirm(job.id, slot, sequence, 0)
            .execute(&mut *tx)
            .await?;
        m::backup_removed(job.id, slot, sequence, 0)
            .execute(&mut *tx)
            .await?;
        b::discard(old, &r, 1).execute(&mut *tx).await?;
        first.get_or_insert(r);
    }
    // Both old disks start with a busy witness. The older eligible fragment
    // is on the second disk, behind one blocked record rather than five hundred.
    let other_job = MemberMove {
        id: Uuid::now_v7(),
        source: other,
        ..job.clone()
    };
    let shared = first.as_ref().unwrap();
    m::add(&other_job, 1).execute(&mut *tx).await?;
    b::discard(other, shared, 2).execute(&mut *tx).await?;
    m::backup_stage(other_job.id, slot, shared)
        .execute(&mut *tx)
        .await?;
    m::backup_confirm(other_job.id, slot, 0, 0)
        .execute(&mut *tx)
        .await?;
    m::backup_removed(other_job.id, slot, 0, 0)
        .execute(&mut *tx)
        .await?;
    let independent = receipt(500)?;
    let same_disk = receipt(501)?;
    b::discard(other, &independent, 3).execute(&mut *tx).await?;
    b::discard(old, &same_disk, 4).execute(&mut *tx).await?;
    tx.commit().await?;
    let config = std::env::var("MOKYU_TEST_PAYLOAD_CONFIG")?;
    let (_settings, _, budget) = crate::config::Config::load(std::path::Path::new(&config))?;
    let probe = if _settings.database.backend == crate::config::DatabaseType::Postgres {
        Some(
            backend
                .find_backup_discard(&[])
                .await?
                .context("witness candidate missing")?,
        )
    } else {
        None
    };
    for expected in [independent, same_disk] {
        let item = match probe {
            Some(key) => backend.take_backup_discard(key, &[witness]).await?,
            None => backend.claim_backup_discard(&[witness]).await?,
        }
        .context("independent cleanup missing")?;
        ensure!(
            item.receipt == expected,
            "busy witness backlog was claimed ahead of an independent cleanup"
        );
        backend.finish_backup_discard(&item).await?;
    }
    if budget.database_connections > 1 {
        // The idle scan can finish while an ordinary write holds SQLite's sole writer.
        let writer = physical::begin(&backend).await?;
        let start = std::time::Instant::now();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            backend.claim_backup_discard(&[witness]),
        )
        .await
        .context("idle discard scan waited for the write connection")??;
        ensure!(result.is_none());
        eprintln!(
            "500 busy witnesses scanned in {:?} with a write transaction open",
            start.elapsed()
        );
        writer.commit().await?;
    } else {
        ensure!(backend.claim_backup_discard(&[witness]).await?.is_none());
    }
    #[cfg(feature = "fault-injection")]
    if _settings.database.backend == crate::config::DatabaseType::Sqlite {
        use crate::storage::native::{control::Control, transport::Pool};
        use std::{sync::Arc, time::Duration};
        let control = Arc::new(Control::new(backend.clone(), backend.clone(), _secrets));
        let pool = Arc::new(Pool::new(Duration::from_secs(5)));
        let slots = Arc::new(tokio::sync::Semaphore::new(2));
        let _witness_io = slots.clone().acquire_owned().await?;
        let admission = crate::cluster::handoff::Admission::new(false);
        let barrier = tempfile::Builder::new()
            .prefix("backup-discard-scan")
            .rand_bytes(0)
            .tempfile_in(std::env::var("MOKYU_TEST_FAULT_DIR")?)?;
        let hit = barrier.path().with_extension("hit");
        let check = async {
            while !hit.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            ensure!(admission.active() == 1);
            let _member_io = slots
                .clone()
                .try_acquire_owned()
                .context("an idle queue scan held the remaining disk I/O permit")?;
            drop(barrier);
            while admission.active() != 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok::<(), anyhow::Error>(())
        };
        tokio::select! {
            result = tokio::time::timeout(Duration::from_secs(5), check) => result??,
            () = control.discard_queue(pool, slots.clone(), || admission.enter()) => anyhow::bail!("backup scheduler stopped")
        }
    }
    let first = first.unwrap();
    let mut tx = physical::begin(&backend).await?;
    ensure!(
        b::discard_state(old, first.header.fragment)
            .fetch_one(&mut *tx)
            .await?
            == (None, false, 1)
    );
    tx.commit().await?;
    for (from, to) in [(witness, primary), (primary, witness)] {
        let mut tx = physical::begin(&backend).await?;
        ensure!(
            m::backup_switch(slot, &first, from, to, 1)
                .execute(&mut *tx)
                .await?
                .rows_affected()
                == 1
        );
        tx.commit().await?;
        let item = backend.claim_backup_discard(&[witness]).await?;
        ensure!(
            item.is_some() == (to == primary),
            "discard eligibility did not follow the witness"
        );
        if let Some(item) = item {
            ensure!(item.media == old && item.receipt == first);
            ensure!(backend.discard_witness(&item, None).await? == Some((slot, to)));
            backend.defer_backup_discard(&item, Some(1)).await?;
        }
    }
    let ready = backend
        .claim_backup_discard(&[])
        .await?
        .context("released witness backlog missing")?;
    ensure!(backend.discard_witness(&ready, None).await? == Some((slot, witness)));
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_discards_progress_with_member_io_queued() -> Result<()> {
    use super::super::queries::storage_backup as b;
    use crate::storage::native::{control::Control, transport::Pool};
    use std::{cell::Cell, sync::Arc, time::Duration};

    let (backend, cluster, nodes, secrets) = live_fixture().await?;
    let media = nodes[0].announcement()?.media.media_id;
    let fragment = Uuid::now_v7();
    let intent = super::super::storage_payload::tests::backup_intent(&cluster, Uuid::now_v7());
    let receipt = super::super::storage_payload::tests::backup_receipt(
        intent.header(0, 0, 0, media, fragment)?,
    )?;
    let mut tx = physical::begin(&backend).await?;
    b::discard(media, &receipt, 1).execute(&mut *tx).await?;
    tx.commit().await?;

    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let first = slots.acquire().await?;
    let turns = Cell::new(0);
    // Each member operation has a successor in line before it releases the disk.
    let members = async {
        let mut held = first;
        loop {
            let mut next = std::pin::pin!(slots.acquire());
            ensure!(futures_util::poll!(&mut next).is_pending());
            tokio::time::sleep(Duration::from_millis(20)).await;
            drop(held);
            held = next.await?;
            turns.set(turns.get() + 1);
        }
    };
    let control = Arc::new(Control::new(backend.clone(), backend.clone(), secrets));
    let pool = Arc::new(Pool::new(Duration::from_secs(4)));
    let admission = crate::cluster::handoff::Admission::new(false);
    let check = async {
        loop {
            let mut tx = physical::begin(&backend).await?;
            let (_, removed, _) = b::discard_state(media, fragment)
                .fetch_one(&mut *tx)
                .await?;
            tx.commit().await?;
            if removed && turns.get() >= 3 {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    };
    tokio::select! {
        result = members => result,
        () = control.discard_queue(pool, slots.clone(), || admission.enter()) => anyhow::bail!("backup scheduler stopped"),
        result = tokio::time::timeout(Duration::from_secs(8), check) => result.context("ready discard starved while member I/O kept progressing")?,
    }
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn locked_discard_history_leaves_disk_work_available() -> Result<()> {
    use super::super::queries::storage_backup as b;
    use crate::{
        model::storage_backup::Backups,
        storage::native::{control::Control, transport::Pool},
    };
    use std::{sync::Arc, time::Duration};

    let (backend, cluster, nodes, secrets) = live_fixture().await?;
    let media = nodes[0].announcement()?.media.media_id;
    let intent = super::super::storage_payload::tests::backup_intent(&cluster, Uuid::now_v7());
    let receipt = |id| {
        super::super::storage_payload::tests::backup_receipt(intent.header(0, 0, 0, media, id)?)
    };
    let locked: Vec<_> = (0..16).map(|_| Uuid::now_v7()).collect();
    let other = Uuid::now_v7();
    let ready = Uuid::now_v7();
    let mut tx = physical::begin(&backend).await?;
    for id in locked.iter().copied().chain([other]) {
        let stamp = if id == other { 2 } else { 1 };
        let token = Uuid::now_v7();
        b::discard(media, &receipt(id)?, stamp)
            .execute(&mut *tx)
            .await?;
        b::claim_discard(media, id, token, stamp)
            .execute(&mut *tx)
            .await?;
        b::finish_discard(media, id, token)
            .execute(&mut *tx)
            .await?;
    }
    b::discard(media, &receipt(ready)?, 3)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;

    let mut history = physical::begin(&backend).await?;
    for &id in &locked {
        ensure!(
            b::discard_state(media, id)
                .fetch_one(&mut *history)
                .await?
                .1
        );
    }
    let mut history = Some(history);
    let config = std::env::var("MOKYU_TEST_PAYLOAD_CONFIG")?;
    let (settings, _, _) = crate::config::Config::load(std::path::Path::new(&config))?;
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let admission = crate::cluster::handoff::Admission::new(false);
    let control = Arc::new(Control::new(backend.clone(), backend.clone(), secrets));
    let pool = Arc::new(Pool::new(Duration::from_secs(4)));
    let check = async {
        if settings.database.backend == crate::config::DatabaseType::Sqlite {
            // A SQLite writer prevents pruning, but the scanner must leave the disk permit free.
            while admission.active() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            ensure!(
                slots.available_permits() == 1,
                "history pruning occupied the disk permit"
            );
            history.take().unwrap().commit().await?;
        }
        loop {
            let mut tx = physical::begin(&backend).await?;
            let done = b::discard_state(media, ready).fetch_one(&mut *tx).await?.1;
            let expired = b::discard_exists(media, other).fetch_one(&mut *tx).await?;
            tx.commit().await?;
            if done && !expired {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        if let Some(mut history) = history {
            ensure!(
                b::discard_exists(media, locked[0])
                    .fetch_one(&mut *history)
                    .await?
            );
            history.commit().await?;
        }
        Ok::<(), anyhow::Error>(())
    };
    tokio::select! {
        () = control.discard_queue(pool, slots.clone(), || admission.enter()) => anyhow::bail!("backup scheduler stopped"),
        result = tokio::time::timeout(Duration::from_secs(8), check) => result.context("locked history blocked an independent discard")??,
    }
    // Once the row locks are released, the next idle scan can prune the skipped rows.
    ensure!(backend.find_backup_discard(&[]).await?.is_none());
    let mut tx = physical::begin(&backend).await?;
    ensure!(
        !b::discard_exists(media, locked[0])
            .fetch_one(&mut *tx)
            .await?
    );
    tx.commit().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn competing_discard_claims_use_the_granted_disk_turn() -> Result<()> {
    contested_discard_turn(false).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn released_disks_rejoin_the_next_discard_turn() -> Result<()> {
    contested_discard_turn(true).await
}

async fn contested_discard_turn(releasing_discard: bool) -> Result<()> {
    use super::super::queries::storage_backup as b;
    use crate::{
        model::storage_backup::Backups,
        storage::native::{control::Control, transport::Pool},
    };
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    let (backend, cluster, nodes, secrets) = live_fixture().await?;
    let intent = super::super::storage_payload::tests::backup_intent(&cluster, Uuid::now_v7());
    let first = (nodes[0].announcement()?.media.media_id, Uuid::now_v7());
    let second = (nodes[1].announcement()?.media.media_id, Uuid::now_v7());
    let offline = Uuid::now_v7();
    let mut tx = physical::begin(&backend).await?;
    let backlog = |ready| (0..70).map(move |_| ((offline, Uuid::now_v7()), ready));
    let running = releasing_discard.then(|| ((second.0, Uuid::now_v7()), 0));
    for ((media, fragment), ready) in running
        .into_iter()
        .chain(backlog(1))
        .chain([(first, 2)])
        .chain(backlog(3))
        .chain([(second, 4)])
    {
        let receipt = super::super::storage_payload::tests::backup_receipt(
            intent.header(0, 0, 0, media, fragment)?,
        )?;
        b::discard(media, &receipt, ready).execute(&mut *tx).await?;
    }
    tx.commit().await?;

    let config = std::env::var("MOKYU_TEST_PAYLOAD_CONFIG")?;
    let (settings, _, _) = crate::config::Config::load(std::path::Path::new(&config))?;
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let (occupied, expected_calls, expected_active) = if releasing_discard {
        let disk = nodes[1].disk().io.clone();
        let permits = u32::try_from(disk.available_permits())?;
        ensure!(permits > 0);
        (disk.acquire_many_owned(permits).await?, 3, 1)
    } else {
        (slots.clone().acquire_owned().await?, 1, 0)
    };
    let admissions = AtomicUsize::new(0);
    let admission = crate::cluster::handoff::Admission::new(false);
    let control = Arc::new(Control::new(backend.clone(), backend.clone(), secrets));
    let pool = Arc::new(Pool::new(Duration::from_secs(4)));
    let scheduler = control.discard_queue(pool, slots.clone(), || {
        admissions.fetch_add(1, Ordering::Release);
        admission.enter()
    });
    let check = async {
        // The next probe has finished and is queued for the shared I/O permit.
        while admissions.load(Ordering::Acquire) < expected_calls
            || admission.active() != expected_active
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let peer = backend
            .claim_backup_discard(&[])
            .await?
            .context("peer missed the head")?;
        ensure!((peer.media, peer.receipt.header.fragment) == first);
        let mut member = std::pin::pin!(slots.acquire());
        ensure!(futures_util::poll!(&mut member).is_pending());
        drop(occupied);
        let disk = member.await?;
        let mut tx = physical::begin(&backend).await?;
        let (token, removed, _) = b::discard_state(first.0, first.1)
            .fetch_one(&mut *tx)
            .await?;
        ensure!(token == Some(peer.token) && !removed);
        let done = b::discard_state(second.0, second.1)
            .fetch_one(&mut *tx)
            .await?
            .1;
        tx.commit().await?;
        if settings.database.backend == crate::config::DatabaseType::Postgres {
            ensure!(
                done,
                "a competing control's claim wasted the granted disk turn"
            );
        }
        drop(disk);
        loop {
            let mut tx = physical::begin(&backend).await?;
            let done = b::discard_state(second.0, second.1)
                .fetch_one(&mut *tx)
                .await?
                .1;
            tx.commit().await?;
            if done {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    };
    tokio::select! {
        () = scheduler => anyhow::bail!("backup scheduler stopped"),
        result = tokio::time::timeout(Duration::from_secs(8), check) => result.context("queued disk work did not finish")?,
    }
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn online_discards_pass_offline_backlogs() -> Result<()> {
    use super::super::queries::storage_backup as b;
    use crate::model::{cluster::NodeSessions, session::Open, storage_backup::Backups};
    let (backend, cluster, nodes, secrets) = live_fixture().await?;
    let key = &secrets.credential_key;
    let offline = nodes[0].announcement()?.media.media_id;
    let online = nodes[1].announcement()?.media.media_id;
    backend
        .close_session(&nodes[0].state, key, nodes[0].run)
        .await?;
    let intent = super::super::storage_payload::tests::backup_intent(&cluster, Uuid::now_v7());
    let mut tx = physical::begin(&backend).await?;
    let mut first = None;
    for _ in 0..500 {
        let r = super::super::storage_payload::tests::backup_receipt(intent.header(
            0,
            0,
            0,
            offline,
            Uuid::now_v7(),
        )?)?;
        b::discard(offline, &r, 1).execute(&mut *tx).await?;
        first.get_or_insert(r);
    }
    let r = super::super::storage_payload::tests::backup_receipt(intent.header(
        0,
        0,
        0,
        offline,
        Uuid::now_v7(),
    )?)?;
    b::discard(online, &r, 2).execute(&mut *tx).await?;
    tx.commit().await?;
    let candidate = backend
        .find_backup_discard(&[])
        .await?
        .context("online candidate missing")?;
    let selected = backend
        .claim_backup_discard(&[])
        .await?
        .context("online cleanup missing")?;
    assert_eq!(selected.media, online);
    assert_eq!(selected.receipt, r);
    ensure!(backend.take_backup_discard(candidate, &[]).await?.is_none());
    backend.finish_backup_discard(&selected).await?;
    assert!(backend.claim_backup_discard(&[]).await?.is_none());
    let mut tx = physical::begin(&backend).await?;
    assert!(
        b::discard_exists(offline, first.unwrap().header.fragment)
            .fetch_one(&mut *tx)
            .await?
    );
    tx.commit().await?;
    backend
        .open_session(
            &nodes[0].state,
            key,
            Open {
                boot: Uuid::now_v7(),
                connection: Uuid::now_v7(),
                previous_epoch: 0,
            },
        )
        .await?;
    assert_eq!(
        backend
            .claim_backup_discard(&[])
            .await?
            .context("reconnected backlog missing")?
            .media,
        offline
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn prepared_windows_preserve_erasure_protection() -> Result<()> {
    use crate::storage::native::{
        control::{Control, WriteRequest},
        reader,
        transport::Pool,
        writer,
    };
    use bytes::Bytes;
    use futures_util::{StreamExt, TryStreamExt};
    use std::{collections::HashSet, sync::Arc, time::Duration};
    let layout = crate::model::storage_cluster::Layout {
        data_shards: 4,
        parity_shards: 2,
        extra_copies: 0,
        ..Default::default()
    };
    let (backend, cluster, _nodes, secrets) = live_layout(layout).await?;
    let (namespace, _) = native_backend(&backend, &cluster, true).await?;
    let control = Arc::new(Control::new(backend.clone(), backend, secrets));
    let pool = Arc::new(Pool::new(Duration::from_secs(30)));
    let owner = Uuid::now_v7();
    let path = format!("objects/{}", owner.simple());
    let body = Bytes::from(
        (0..4 * 1024 * 1024 + 193)
            .map(|i| (i % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let object = control
        .reserve(WriteRequest {
            namespace,
            cluster: cluster.id,
            path: &path,
            owner,
            condition: Condition::Create,
            area: Area::Blocks,
            total: body.len() as u64,
            region: None,
        })
        .await?;
    let intent = &object.payload.intent;
    let until = chrono::Utc::now().timestamp_micros() + 60_000_000;
    let first = control
        .write_window_until(intent.operation, 0, 4, until)
        .await?;
    assert_eq!(first.len(), 6);
    assert_eq!(
        first
            .iter()
            .map(|p| p.mapping.header.media)
            .collect::<HashSet<_>>()
            .len(),
        6
    );
    writer::write_prepared(
        control.as_ref(),
        &pool,
        intent,
        futures_util::stream::iter([Ok(body.clone())]).boxed(),
        None,
        first,
    )
    .await?;
    assert!(
        control
            .write_window_until(intent.operation, 1, 4, until)
            .await
            .is_err()
    );
    control.publish(namespace, intent.payload, owner).await?;
    let mappings = control.read_window(intent.operation, 0, 1).await?;
    assert_eq!(mappings.iter().filter(|m| m.receipt.is_some()).count(), 6);
    let plan = control
        .plan_read(
            namespace,
            &path,
            None,
            None,
            Some(0..body.len() as u64),
            None,
            until,
        )
        .await?;
    let bytes = reader::read(pool, control, plan, 4)?
        .try_fold(Vec::new(), |mut all, chunk| async move {
            all.extend_from_slice(&chunk);
            Ok(all)
        })
        .await?;
    assert_eq!(bytes.as_slice(), body.as_ref());
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn native_control_plans_and_verifies_real_storage_receipts() -> Result<()> {
    use crate::{
        model::{
            cluster::NodeSessions, session::Open, storage_cluster::StorageClusters,
            storage_transfer::Completion,
        },
        storage::native::{
            control::{Control, WriteRequest},
            transport::Pool,
        },
    };
    use bytes::Bytes;
    use futures_util::{StreamExt, TryStreamExt};
    use std::{sync::Arc, time::Duration};
    let (backend, cluster, nodes, secrets) = live_fixture().await?;
    let key = &secrets.credential_key;
    let (namespace, record) = native_backend(&backend, &cluster, true).await?;
    let control = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let owner = Uuid::now_v7();
    let bytes = Bytes::from(vec![37; 2 * 1024 * 1024 + 31]);
    let location = Uuid::now_v7();
    let path = crate::storage::location::Layout::S3
        .object(location)
        .to_string();
    let request = || WriteRequest {
        namespace,
        cluster: cluster.id,
        path: &path,
        owner,
        condition: Condition::Create,
        area: Area::Blocks,
        total: bytes.len() as u64,
        region: Some("test"),
    };
    let object = control.reserve(request()).await?;
    assert_eq!(
        control.reserve(request()).await?.payload.intent,
        object.payload.intent
    );
    let operation = object.payload.intent.operation;
    let plan = control.write_window(operation, 0, 1).await?;
    let retried = control.write_window(operation, 0, 1).await?;
    assert_eq!(plan.len(), 2);
    assert_eq!(
        plan.iter()
            .map(|piece| piece.mapping.header.clone())
            .collect::<Vec<_>>(),
        retried
            .iter()
            .map(|piece| piece.mapping.header.clone())
            .collect::<Vec<_>>()
    );
    let pool = Arc::new(Pool::new(Duration::from_secs(60)));
    let mut completed = Vec::new();
    for piece in plan {
        let destination = piece.destination.context("test storage unavailable")?;
        completed.push(
            pool.write(
                destination,
                futures_util::stream::iter([Ok(bytes.clone())]).boxed(),
                control.as_ref(),
            )
            .await?,
        );
    }
    let mut forged = completed.clone();
    forged[1].receipt.tag[0] ^= 1;
    assert!(control.accept(operation, &forged).await.is_err());
    assert!(
        backend
            .write_window(
                operation,
                0,
                1,
                chrono::Utc::now().timestamp_micros() + 30_000_000
            )
            .await?
            .iter()
            .all(|mapping| mapping.receipt.is_none())
    );
    control.accept(operation, &completed).await?;
    control.accept(operation, &completed).await?;
    assert!(control.open(namespace, &path, None).await.is_err());
    backend
        .publish_object(namespace, object.payload.intent.payload, owner)
        .await?;
    assert_eq!(
        control.open(namespace, &path, None).await?.payload.intent,
        object.payload.intent
    );
    let mappings = control.read_window(operation, 0, 1).await?;
    for mapping in &mappings {
        let destination = control.read(mapping, 11, bytes.len() as u64 - 22).await?;
        let read = pool
            .read(destination, control.clone())
            .await?
            .try_fold(Vec::new(), |mut output, bytes| async move {
                output.extend_from_slice(&bytes);
                Ok(output)
            })
            .await?;
        assert_eq!(read, bytes[11..bytes.len() - 11]);
    }
    let plan = control
        .plan_read(
            namespace,
            &path,
            Some(operation),
            None,
            Some(11..bytes.len() as u64 - 11),
            Some("test"),
            chrono::Utc::now().timestamp_micros() + 70_000_000,
        )
        .await?;
    assert_eq!(plan.parts.len(), 5);
    assert_ne!(
        plan.parts[0].copies[0].authorization.grant.media,
        plan.parts[1].copies[0].authorization.grant.media
    );
    let read =
        crate::storage::native::reader::read(pool.clone(), control.clone(), plan.clone(), 2)?
            .try_fold(Vec::new(), |mut output, bytes| async move {
                output.extend_from_slice(&bytes);
                Ok(output)
            })
            .await?;
    assert_eq!(read, bytes[11..bytes.len() - 11]);
    let bad = &mappings[0].header;
    nodes
        .iter()
        .find(|node| node.announcement().unwrap().media.media_id == bad.media)
        .unwrap()
        .corrupt(bad, (3 * fragment::UNIT) as u64)
        .await?;
    let read = crate::storage::native::reader::read(pool.clone(), control.clone(), plan, 2)?
        .try_fold(Vec::new(), |mut output, bytes| async move {
            output.extend_from_slice(&bytes);
            Ok(output)
        })
        .await?;
    assert_eq!(
        read,
        bytes[11..bytes.len() - 11],
        "a corrupt copy must resume without duplicating delivered bytes"
    );
    let path = "objects/stream-test";
    let owner = Uuid::now_v7();
    let stream = control
        .reserve(WriteRequest {
            path,
            owner,
            ..request()
        })
        .await?;
    let (prefix, suffix) = (bytes.slice(..19), bytes.slice(19..));
    crate::storage::native::writer::write(
        control.as_ref(),
        &pool,
        &stream.payload.intent,
        futures_util::stream::iter([Ok(prefix.clone()), Ok(suffix.clone())]).boxed(),
        None,
    )
    .await?;
    backend
        .publish_object(namespace, stream.payload.intent.payload, owner)
        .await?;
    let pieces = control
        .read_window(stream.payload.intent.operation, 0, 1)
        .await?;
    assert_eq!(
        pieces
            .iter()
            .filter(|piece| piece.receipt.is_some())
            .count(),
        2
    );
    assert_eq!(
        pieces[0].receipt.as_ref().unwrap().header.digest,
        pieces[1].receipt.as_ref().unwrap().header.digest
    );
    let short_owner = Uuid::now_v7();
    let short = control
        .reserve(WriteRequest {
            path: "objects/short",
            owner: short_owner,
            ..request()
        })
        .await?;
    assert!(
        crate::storage::native::writer::write(
            control.as_ref(),
            &pool,
            &short.payload.intent,
            futures_util::stream::iter([Ok(prefix)]).boxed(),
            None,
        )
        .await
        .is_err()
    );
    assert!(
        backend
            .publish_object(namespace, short.payload.intent.payload, short_owner)
            .await
            .is_err()
    );
    for excess in [false, true] {
        let owner = Uuid::now_v7();
        let path = format!("objects/invalid-end-{excess}");
        let object = control
            .reserve(WriteRequest {
                path: &path,
                owner,
                ..request()
            })
            .await?;
        let tail = if excess {
            Ok(Bytes::from_static(b"x"))
        } else {
            Err(anyhow::anyhow!("final digest mismatch"))
        };
        assert!(
            crate::storage::native::writer::write(
                control.as_ref(),
                &pool,
                &object.payload.intent,
                futures_util::stream::iter([Ok(bytes.clone()), tail]).boxed(),
                None,
            )
            .await
            .is_err()
        );
        assert!(
            backend
                .publish_object(namespace, object.payload.intent.payload, owner)
                .await
                .is_err(),
            "failed input validation must not leave a publishable candidate"
        );
    }
    marker_publication(
        control.clone(),
        pool.clone(),
        namespace,
        cluster.id,
        &record.identity_marker,
    )
    .await?;
    use crate::content::raw_pages::Size;
    for page_size in [Size::KiB256, Size::MiB1] {
        read_access(
            &backend,
            &control,
            key,
            namespace,
            location,
            page_size,
            bytes.len() as i64,
        )
        .await?;
    }
    work_access(&backend, &control, &pool, key, namespace)
        .await
        .context("native work authority")?;
    object_store(
        &backend,
        control.clone(),
        pool.clone(),
        namespace,
        cluster.id,
    )
    .await?;
    chunk_publication(
        &backend,
        control.clone(),
        pool.clone(),
        namespace,
        cluster.id,
    )
    .await?;
    raw_publication(
        &backend,
        control.clone(),
        pool.clone(),
        namespace,
        cluster.id,
    )
    .await?;
    pack_streams(
        &backend,
        control.clone(),
        pool.clone(),
        namespace,
        cluster.id,
    )
    .await
    .context("native pack writers")?;
    raw_writers(backend.clone(), control.clone(), secrets.clone(), &record)
        .await
        .context("native raw writers")?;
    let first = &nodes[0];
    backend.close_session(&first.state, key, first.run).await?;
    backend
        .open_session(
            &first.state,
            key,
            Open {
                boot: Uuid::now_v7(),
                connection: Uuid::now_v7(),
                previous_epoch: 0,
            },
        )
        .await?;
    assert!(control.accept(operation, &completed).await.is_err());
    let resumed = Control::new(backend.clone(), backend.clone(), secrets.clone());
    assert_eq!(
        resumed.reserve(request()).await?.payload.intent,
        object.payload.intent,
        "retry must retain its fixed placement when fresh allocation is unavailable"
    );
    assert!(
        resumed
            .reserve(WriteRequest {
                total: 1,
                ..request()
            })
            .await
            .is_err()
    );
    Ok(())
}

async fn pack_streams(
    backend: &Backend,
    control: std::sync::Arc<crate::storage::native::control::Control>,
    pool: std::sync::Arc<crate::storage::native::transport::Pool>,
    namespace: Uuid,
    cluster: Uuid,
) -> Result<()> {
    use crate::storage::{
        CacheFile, CachePolicy, Fifo,
        file_cache::Files,
        local::{Disk, Usage},
        native::store::{Authority, Store},
        pack_writer::Writer,
    };
    use bytes::Bytes;
    use futures_util::TryStreamExt;
    use object_store::{ObjectStore, ObjectStoreExt, path::Path};
    use std::sync::Arc;
    use tokio::sync::{Mutex, Semaphore};
    let root = std::env::temp_dir().join(format!("mokyu-native-packs-{}", Uuid::now_v7()));
    let limit = 48 * 1024 * 1024;
    let disk = Arc::new(Disk {
        root: root.clone(),
        data: None,
        limits: [None, Some(limit), None],
        floor: 0,
        spaces: Default::default(),
        upload_limit: None,
        usage: std::sync::Mutex::new(Usage::default()),
        io: Arc::new(Semaphore::new(1)),
        pending: Default::default(),
    });
    disk.initialize().await?;
    let fifo = Mutex::new(Fifo::default());
    let writes = Mutex::new(());
    let files = || Files {
        disk: &disk,
        root: &root,
        fifo: &fifo,
        cache_writes: &writes,
    };
    let policy = CachePolicy {
        enabled: true,
        cold: false,
        capacity: Some(limit),
        max_entries: 32,
        upload_cache: false,
        upload_capacity: None,
    };
    let store = Arc::new(Store {
        authority: Authority::Control(control.clone()),
        pool,
        namespace,
        cluster,
        prefix: Path::from("nested"),
        region: None,
    });
    let size = crate::content::pack::SINGLE_PUT + 19;
    for stream in [false, true] {
        let owner = Uuid::now_v7();
        let path = crate::storage::location::Layout::S3.pack(owner);
        let mut writer = if stream {
            Writer::stream(store.clone(), path.clone(), size as u64, None)
        } else {
            Writer::spool(store.clone(), path.clone(), size, files(), policy, None).await?
        };
        let mut expected = blake3::Hasher::new();
        let mut offset = 0;
        while offset < size {
            let bytes = Bytes::from(vec![(offset / 131071) as u8; (size - offset).min(131071)]);
            expected.update(&bytes);
            offset += bytes.len();
            writer.put(bytes).await?;
        }
        assert!(store.head(&path).await.is_err());
        writer.finish().await?;
        assert!(
            store.head(&path).await.is_err(),
            "stored bytes must not publish a carrier"
        );
        let object = control
            .open(namespace, &format!("nested/{path}"), Some(owner))
            .await?;
        backend
            .publish_object(namespace, object.payload.intent.payload, owner)
            .await?;
        let actual = store
            .get(&path)
            .await?
            .into_stream()
            .try_fold(blake3::Hasher::new(), |mut hash, bytes| async move {
                hash.update(&bytes);
                Ok(hash)
            })
            .await?;
        assert_eq!(actual.finalize(), expected.finalize());
    }
    let owner = Uuid::now_v7();
    let path = crate::storage::location::Layout::S3.pack(owner);
    let mut writer = Writer::spool(
        store.clone(),
        path.clone(),
        8192,
        files(),
        CachePolicy {
            capacity: Some(4096),
            ..policy
        },
        None,
    )
    .await?;
    writer.put(Bytes::from(vec![7; 4096])).await?;
    assert!(writer.put(Bytes::from_static(b"x")).await.is_err());
    assert!(
        control
            .open(namespace, &format!("nested/{path}"), Some(owner))
            .await
            .is_err()
    );
    drop(writer);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while disk.used()[1] != 0 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert!(
        !CacheFile::PendingRaw
            .path(&root, owner)
            .with_extension("part")
            .exists()
    );
    let owner = Uuid::now_v7();
    let path = crate::storage::location::Layout::S3.pack(owner);
    let mut writer = Writer::stream(store.clone(), path.clone(), 256 * 1024, None);
    writer.put(Bytes::from(vec![8; 128 * 1024])).await?;
    assert!(writer.finish().await.is_err());
    let candidate = control
        .open(namespace, &format!("nested/{path}"), Some(owner))
        .await?;
    assert!(
        backend
            .publish_object(namespace, candidate.payload.intent.payload, owner)
            .await
            .is_err()
    );
    tokio::fs::remove_dir_all(root).await?;
    Ok(())
}

async fn raw_writers(
    backend: std::sync::Arc<Backend>,
    control: std::sync::Arc<crate::storage::native::control::Control>,
    secrets: std::sync::Arc<crate::config::Secrets>,
    record: &crate::storage::model::Record,
) -> Result<()> {
    use crate::{
        authorization::{Permit, Principal},
        model::{
            AdministrationStore, StreamStore,
            administration::ProjectInput,
            raw::{PageWrite, RawStore},
        },
        storage::Storage,
    };
    use md5::{Digest, Md5};
    use object_store::ObjectStoreExt;
    use std::sync::Arc;
    let path = std::env::var("MOKYU_TEST_PAYLOAD_CONFIG")?;
    let (mut config, _, _) = crate::config::Config::load(std::path::Path::new(&path))?;
    config.instance.data_path =
        std::env::temp_dir().join(format!("mokyu-native-raw-{}", Uuid::now_v7()));
    config.instance.cache_size = Some("64MiB".into());
    config.instance.min_free_space = "1B".into();
    tokio::fs::create_dir_all(&config.instance.data_path).await?;
    let storage = Arc::new(
        Storage::new(
            &config,
            secrets,
            control,
            &config.budget()?,
            backend.clone(),
            None,
            None,
            None,
            backend.clone(),
            backend.clone(),
            backend.clone(),
            backend.clone(),
            Arc::default(),
            Arc::default(),
            Arc::default(),
            false,
            false,
        )
        .await?,
    );
    // Exercise the writer before the public backend capability gate is enabled.
    let mut enabled = record.clone();
    enabled.enabled = true;
    let mut tx = physical::begin(&backend).await?;
    super::super::queries::update_storage_record(&enabled, None)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    storage.refresh_store(record.id).await?;
    let project = backend
        .save_project(
            &Principal::Local,
            None,
            ProjectInput {
                name: format!("native-writers-{}", Uuid::now_v7()),
                description: String::new(),
                allow_bucket_create: true,
            },
        )
        .await?;
    let mut tx = physical::begin(&backend).await?;
    super::super::queries::update_storage_record(record, None)
        .execute(&mut *tx)
        .await?;
    let bucket = q::test_bucket(&mut tx, project.id, record.id).await?;
    tx.commit().await?;
    for declared in [true, false] {
        let stream = StreamStore::create(
            backend.as_ref(),
            crate::model::StreamCreate {
                authority: Permit::system(),
                bucket,
                key: format!("raw-{declared}"),
                purpose: crate::model::StreamPurpose::Internal,
                metadata: serde_json::json!({}),
                public: false,
                completion: None,
                owner: None,
            },
        )
        .await?;
        let (source, location) =
            RawStore::begin(backend.as_ref(), stream, record.id, 1, "durable").await?;
        let bytes = vec![if declared { 53 } else { 61 }; 2 * 1024 * 1024 + 31];
        let digest = Md5::digest(&bytes);
        let mut pages = PageWrite::new(source);
        let mut writer = storage
            .raw_writer(
                record.id,
                source,
                location,
                declared.then_some(bytes.len() as i64),
                false,
            )
            .await?;
        for part in bytes.chunks(65521) {
            writer.write(part).await?;
            pages.feed(backend.as_ref(), part).await?;
        }
        pages
            .finish(backend.as_ref(), bytes.len() as i64, &digest)
            .await?;
        let written = writer
            .finish(stream, bytes.len() as u64, &digest, None)
            .await?;
        let crate::storage::raw_upload::Written::Final(_, fill) = written else {
            anyhow::bail!("native raw write returned before durable storage");
        };
        RawStore::finish(
            backend.as_ref(),
            stream,
            source,
            bytes.len() as i64,
            &digest,
        )
        .await?;
        if let Some(fill) = fill {
            let _ = fill.send(());
        }
        let source = RawStore::current(backend.as_ref(), source)
            .await?
            .context("raw writer source is missing")?;
        let mut reader = storage.raw_reader(&source, false).await?;
        let mut output = vec![0; 65536];
        let mut received = Vec::new();
        loop {
            let count = reader.file.read(&mut output).await?;
            if count == 0 {
                break;
            }
            received.extend_from_slice(&output[..count]);
        }
        assert_eq!(received, bytes);
        drop(reader);
        storage.remove_raw(&source).await?;
        assert!(
            storage
                .store_backend(record.id)?
                .backend
                .head(&crate::storage::raw::remote_path(location))
                .await
                .is_err()
        );
    }
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while storage.disk.used()[1] != 0 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await?;
    tokio::fs::remove_dir_all(&config.instance.data_path).await?;
    Ok(())
}

async fn object_store(
    backend: &Backend,
    control: std::sync::Arc<crate::storage::native::control::Control>,
    pool: std::sync::Arc<crate::storage::native::transport::Pool>,
    namespace: Uuid,
    cluster: Uuid,
) -> Result<()> {
    use futures_util::TryStreamExt;
    use object_store::{GetOptions, ObjectStore, ObjectStoreExt, PutMode, path::Path};
    let store = crate::storage::native::store::Store {
        authority: crate::storage::native::store::Authority::Control(control.clone()),
        pool,
        namespace,
        cluster,
        prefix: Path::from("nested"),
        region: None,
    };
    let owner = Uuid::now_v7();
    let path = crate::storage::location::Layout::S3.object(owner);
    let bytes = bytes::Bytes::from(vec![43; 9 * 1024 * 1024 + 13]);
    let written = store
        .put_opts(&path, bytes.clone().into(), PutMode::Create.into())
        .await?;
    assert!(matches!(
        store.head(&path).await,
        Err(object_store::Error::NotFound { .. })
    ));
    let object = control
        .open(namespace, &format!("nested/{path}"), Some(owner))
        .await?;
    backend
        .publish_object(namespace, object.payload.intent.payload, owner)
        .await?;
    let result = store
        .get_opts(
            &path,
            GetOptions {
                if_match: written.e_tag.clone(),
                range: Some((11..133333).into()),
                ..Default::default()
            },
        )
        .await?;
    assert_eq!(result.meta.location, path);
    assert_eq!(result.meta.size, bytes.len() as u64);
    assert_eq!(result.bytes().await?, bytes.slice(11..133333));
    assert_eq!(
        store.get(&path).await?.bytes().await?,
        bytes,
        "reads must continue across planning windows"
    );
    assert!(matches!(
        store
            .get_opts(
                &path,
                GetOptions {
                    if_match: Some("incorrect".into()),
                    ..Default::default()
                }
            )
            .await,
        Err(object_store::Error::Precondition { .. })
    ));
    let page = store
        .list(Some(&Path::from("objects")))
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].location, path);
    let pinned = store.get(&path).await?;
    let old = control
        .plan_read(
            namespace,
            &format!("nested/{path}"),
            None,
            None,
            None,
            None,
            i64::MAX,
        )
        .await?;
    let replacement_owner = Uuid::now_v7();
    let replacement = bytes::Bytes::from(vec![67; bytes.len()]);
    let mut options: object_store::PutOptions = PutMode::Update(object_store::UpdateVersion {
        e_tag: written.e_tag,
        version: written.version.clone(),
    })
    .into();
    options
        .extensions
        .insert(crate::storage::native::store::Publication {
            owner: replacement_owner,
            area: Area::Blocks,
        });
    store
        .put_opts(&path, replacement.clone().into(), options)
        .await?;
    let next = control
        .open(
            namespace,
            &format!("nested/{path}"),
            Some(replacement_owner),
        )
        .await?;
    backend
        .publish_object(namespace, next.payload.intent.payload, replacement_owner)
        .await?;
    assert_eq!(
        pinned.bytes().await?,
        bytes,
        "a replaced object must finish its original read across windows"
    );
    assert!(
        store
            .get_opts(
                &path,
                GetOptions {
                    version: written.version,
                    ..Default::default()
                }
            )
            .await
            .is_err()
    );
    assert!(
        control
            .plan_read(
                namespace,
                "another/path",
                Some(old.object.version),
                Some(&old.lease),
                None,
                None,
                i64::MAX
            )
            .await
            .is_err()
    );
    assert!(
        control
            .plan_read(
                Uuid::now_v7(),
                &format!("nested/{path}"),
                Some(old.object.version),
                Some(&old.lease),
                None,
                None,
                i64::MAX
            )
            .await
            .is_err()
    );
    let mut invalid = old.lease.clone();
    invalid.modified += 1;
    assert!(
        control
            .plan_read(
                namespace,
                &format!("nested/{path}"),
                Some(old.object.version),
                Some(&invalid),
                None,
                None,
                i64::MAX
            )
            .await
            .is_err()
    );
    let pinned = store.get(&path).await?;
    store.delete(&path).await?;
    assert!(matches!(
        store.head(&path).await,
        Err(object_store::Error::NotFound { .. })
    ));
    assert_eq!(
        pinned.bytes().await?,
        replacement,
        "deleting the current name must not truncate an active read"
    );
    let mut tx = physical::begin(backend).await?;
    q::test_expire_protection(old.object.version)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    assert!(
        control
            .plan_read(
                namespace,
                &format!("nested/{path}"),
                Some(old.object.version),
                Some(&old.lease),
                None,
                None,
                i64::MAX
            )
            .await
            .is_err(),
        "a stale lease must not revive an unprotected retired object"
    );
    Ok(())
}

async fn chunk_publication(
    backend: &Backend,
    control: std::sync::Arc<crate::storage::native::control::Control>,
    pool: std::sync::Arc<crate::storage::native::transport::Pool>,
    namespace: Uuid,
    cluster: Uuid,
) -> Result<()> {
    use crate::{
        authorization::{Permit, Principal},
        model::{
            AdministrationStore, ChunkStore, StreamStore, administration::ProjectInput,
            chunk::ChunkCreate,
        },
        storage::native::control::WriteRequest,
    };
    use bytes::Bytes;
    use futures_util::StreamExt;
    let project = backend
        .save_project(
            &Principal::Local,
            None,
            ProjectInput {
                name: format!("native-chunks-{}", Uuid::now_v7()),
                description: String::new(),
                allow_bucket_create: true,
            },
        )
        .await?;
    let mut tx = physical::begin(backend).await?;
    let bucket = q::test_bucket(&mut tx, project.id, namespace).await?;
    tx.commit().await?;
    let stream = StreamStore::create(
        backend,
        crate::model::StreamCreate {
            authority: Permit::system(),
            bucket,
            key: "chunks".into(),
            purpose: crate::model::StreamPurpose::Internal,
            metadata: serde_json::json!({}),
            public: false,
            completion: None,
            owner: None,
        },
    )
    .await?;
    let mut rows = Vec::new();
    let mut frames = Vec::new();
    for index in 0..2 {
        let raw = vec![index + 61; 128 * 1024];
        let (mut chunk, reused) = backend
            .allocate(ChunkCreate {
                storage: namespace,
                stream,
                hash: *blake3::hash(&raw).as_bytes(),
                raw_size: raw.len() as i32,
                algorithm: "none".into(),
                key: None,
            })
            .await?;
        assert!(!reused);
        chunk.stored_size = Some(chunk.raw_size);
        let encoded = Bytes::from(crate::content::codec::seal(
            &chunk,
            raw.clone(),
            &std::collections::BTreeMap::new(),
        )?);
        backend.start_upload(stream, &chunk).await?;
        let path = crate::storage::location::Layout::S3
            .chunk(chunk.address())
            .to_string();
        let object = control
            .reserve(WriteRequest {
                namespace,
                cluster,
                path: &path,
                owner: chunk.address(),
                condition: Condition::Create,
                area: Area::Blocks,
                total: encoded.len() as u64,
                region: None,
            })
            .await?;
        let operation = object.payload.intent.operation;
        let plan = control.write_window(operation, 0, 1).await?;
        for (copy, piece) in plan.into_iter().enumerate() {
            let receipt = pool
                .write(
                    piece.destination.context("chunk storage unavailable")?,
                    futures_util::stream::iter([Ok(encoded.clone())]).boxed(),
                    control.as_ref(),
                )
                .await?;
            control.accept(operation, &[receipt]).await?;
            if copy == 0 {
                assert!(
                    backend
                        .complete(stream, i64::from(index) * i64::from(chunk.raw_size), &chunk)
                        .await
                        .is_err(),
                    "a missing required mirror must keep the business chunk unpublished"
                );
                assert!(backend.ready_chunk(chunk.id).await?.is_none());
                assert!(control.open(namespace, &path, None).await.is_err());
            }
        }
        if index == 1 {
            assert!(
                backend.complete(stream, 0, &chunk).await.is_err(),
                "a conflicting extent must roll back physical publication"
            );
            assert!(control.open(namespace, &path, None).await.is_err());
        }
        backend
            .complete(stream, i64::from(index) * i64::from(chunk.raw_size), &chunk)
            .await?;
        assert!(backend.ready_chunk(chunk.id).await?.is_some());
        assert_eq!(
            control
                .open(namespace, &path, None)
                .await?
                .payload
                .intent
                .operation,
            operation
        );
        rows.push(crate::model::Mapping {
            chunk,
            offset_bytes: i64::from(index) * 128 * 1024,
            pack_id: None,
        });
        frames.push(encoded);
    }
    rewrite_publication(
        backend,
        &control,
        &pool,
        namespace,
        cluster,
        &mut rows[0],
        &mut frames[0],
    )
    .await?;
    pack_publication(backend, &control, &pool, namespace, cluster, &rows, &frames).await?;
    Ok(())
}

async fn finish_task(backend: &Backend, task: crate::model::task::Execution) -> Result<()> {
    crate::model::TaskControlStore::complete(backend, task).await?;
    crate::model::TaskExecutionStore::finish(
        backend,
        crate::model::task::TaskFinish {
            execution: task,
            error: None,
        },
    )
    .await
}

async fn rewrite_publication(
    backend: &Backend,
    control: &crate::storage::native::control::Control,
    pool: &crate::storage::native::transport::Pool,
    namespace: Uuid,
    cluster: Uuid,
    row: &mut crate::model::Mapping,
    encoded: &mut bytes::Bytes,
) -> Result<()> {
    use crate::{
        model::{PackingStore, PhysicalSource, PhysicalStore},
        storage::native::control::WriteRequest,
    };
    use futures_util::StreamExt;
    let mut tx = physical::begin(backend).await?;
    let task = q::test_execution(&mut tx, "rewrite").await?;
    tx.commit().await?;
    backend
        .pin_pack_inputs(task, std::slice::from_ref(row))
        .await?;
    let mut target = row.chunk.clone();
    target.location_id = Uuid::now_v7();
    target.encoding_id = backend.prepare_encoding(&target, task).await?;
    if let crate::model::Id::Uuid(id) = target.encoding_id {
        target.location_id = id;
    }
    backend.encoding_metadata(&target).await?;
    let raw = crate::content::codec::open(
        &row.chunk,
        encoded.to_vec(),
        &std::collections::BTreeMap::new(),
    )?;
    let bytes = bytes::Bytes::from(crate::content::codec::seal(
        &target,
        raw,
        &std::collections::BTreeMap::new(),
    )?);
    let path = crate::storage::location::Layout::S3
        .chunk(target.address())
        .to_string();
    let object = control
        .reserve(WriteRequest {
            namespace,
            cluster,
            path: &path,
            owner: target.address(),
            condition: Condition::Create,
            area: Area::Blocks,
            total: bytes.len() as u64,
            region: None,
        })
        .await?;
    for (copy, piece) in control
        .write_window(object.payload.intent.operation, 0, 1)
        .await?
        .into_iter()
        .enumerate()
    {
        let receipt = pool
            .write(
                piece
                    .destination
                    .context("rewrite destination unavailable")?,
                futures_util::stream::iter([Ok(bytes.clone())]).boxed(),
                control,
            )
            .await?;
        control
            .accept(object.payload.intent.operation, &[receipt])
            .await?;
        if copy == 0 {
            assert!(
                backend
                    .commit_rewrite_chunk(task.id, task.token, &row.chunk, &target)
                    .await
                    .is_err()
            );
            assert!(control.open(namespace, &path, None).await.is_err());
            assert!(
                matches!(backend.source(row.chunk.id, false).await?, PhysicalSource::Chunk(value) if value.address() == row.chunk.address())
            );
        }
    }
    backend
        .commit_rewrite_chunk(task.id, task.token, &row.chunk, &target)
        .await?;
    assert!(control.open(namespace, &path, None).await.is_ok());
    let PhysicalSource::Chunk(current) = backend.source(row.chunk.id, false).await? else {
        anyhow::bail!("rewrite did not publish a chunk");
    };
    assert_eq!(current.address(), target.address());
    row.chunk = current;
    *encoded = bytes;
    finish_task(backend, task).await
}

async fn pack_publication(
    backend: &Backend,
    control: &crate::storage::native::control::Control,
    pool: &crate::storage::native::transport::Pool,
    namespace: Uuid,
    cluster: Uuid,
    rows: &[crate::model::Mapping],
    frames: &[bytes::Bytes],
) -> Result<()> {
    use crate::{
        content::{codec, pack},
        model::{PackingStore, PhysicalSource, PhysicalStore, packing::PackOutput},
        storage::native::control::WriteRequest,
    };
    use futures_util::StreamExt;
    let mut tx = physical::begin(backend).await?;
    let task = q::test_execution(&mut tx, "pack").await?;
    tx.commit().await?;
    backend.pin_pack_inputs(task, rows).await?;
    let raw = rows.iter().map(|row| i64::from(row.chunk.raw_size)).sum();
    let mut packed = backend
        .prepare_pack(namespace, "none", None, raw, rows.len() as i32, task)
        .await?;
    let entries = pack::frame::index(rows.iter().map(|row| &row.chunk))?;
    let mut bytes = pack::frame::HEADER.to_vec();
    for frame in frames {
        bytes.extend_from_slice(&frame[codec::FILE_HEADER.len()..]);
    }
    packed.stored_size = Some(bytes.len() as i64);
    packed.digest = Some(blake3::hash(&bytes).as_bytes().to_vec());
    backend.pack_metadata(&packed).await?;
    backend
        .insert_pack_members(packed.id, rows, &entries)
        .await?;
    let bytes = bytes::Bytes::from(bytes);
    let path = crate::storage::location::Layout::S3
        .pack(packed.address())
        .to_string();
    let object = control
        .reserve(WriteRequest {
            namespace,
            cluster,
            path: &path,
            owner: packed.address(),
            condition: Condition::Create,
            area: Area::Blocks,
            total: bytes.len() as u64,
            region: None,
        })
        .await?;
    let outputs = [PackOutput {
        entries: Vec::new(),
        chunks: rows.iter().map(|row| row.chunk.id).collect(),
        pack: Some(packed.clone()),
        independent: None,
    }];
    for (copy, piece) in control
        .write_window(object.payload.intent.operation, 0, 1)
        .await?
        .into_iter()
        .enumerate()
    {
        let receipt = pool
            .write(
                piece.destination.context("pack destination unavailable")?,
                futures_util::stream::iter([Ok(bytes.clone())]).boxed(),
                control,
            )
            .await?;
        control
            .accept(object.payload.intent.operation, &[receipt])
            .await?;
        if copy == 0 {
            assert!(
                backend
                    .commit_pack_outputs(task, rows, &outputs, false, &pack::Config::default())
                    .await
                    .is_err()
            );
            assert!(control.open(namespace, &path, None).await.is_err());
            assert!(matches!(
                backend.source(rows[0].chunk.id, false).await?,
                PhysicalSource::Chunk(_)
            ));
        }
    }
    backend
        .commit_pack_outputs(task, rows, &outputs, false, &pack::Config::default())
        .await?;
    assert!(control.open(namespace, &path, None).await.is_ok());
    for row in rows {
        assert!(
            matches!(backend.source(row.chunk.id, false).await?, PhysicalSource::Pack(value) if value.id == packed.id)
        );
    }
    finish_task(backend, task).await
}

async fn marker_publication(
    control: std::sync::Arc<crate::storage::native::control::Control>,
    pool: std::sync::Arc<crate::storage::native::transport::Pool>,
    namespace: Uuid,
    cluster: Uuid,
    value: &serde_json::Value,
) -> Result<()> {
    use object_store::{ObjectStore, PutMode, path::Path};
    let store = crate::storage::native::store::Store {
        authority: crate::storage::native::store::Authority::Control(control),
        pool,
        namespace,
        cluster,
        prefix: Path::default(),
        region: None,
    };
    assert!(
        crate::storage::marker::Document::read(&store)
            .await?
            .is_none()
    );
    let body = bytes::Bytes::from(serde_json::to_vec(value)?);
    store
        .put_opts(
            &Path::from("mokyu.json"),
            body.clone().into(),
            PutMode::Create.into(),
        )
        .await?;
    crate::storage::marker::verify_store(&store, value).await?;
    assert!(
        store
            .put_opts(
                &Path::from("mokyu.json"),
                body.into(),
                PutMode::Overwrite.into()
            )
            .await
            .is_err()
    );
    let doc = crate::storage::marker::Document::read(&store)
        .await?
        .context("published native marker is missing")?;
    let (e_tag, version) = doc.revision();
    let revision = object_store::UpdateVersion { e_tag, version };
    let mut updated = value.clone();
    updated["created_by"] = "native-test".into();
    store
        .put_opts(
            &Path::from("mokyu.json"),
            bytes::Bytes::from(serde_json::to_vec(&updated)?).into(),
            PutMode::Update(revision.clone()).into(),
        )
        .await?;
    assert!(
        store
            .put_opts(
                &Path::from("mokyu.json"),
                bytes::Bytes::from(serde_json::to_vec(value)?).into(),
                PutMode::Update(revision).into()
            )
            .await
            .is_err()
    );
    crate::storage::marker::verify_store(&store, &updated).await?;
    Ok(())
}

async fn raw_publication(
    backend: &Backend,
    control: std::sync::Arc<crate::storage::native::control::Control>,
    pool: std::sync::Arc<crate::storage::native::transport::Pool>,
    namespace: Uuid,
    cluster: Uuid,
) -> Result<()> {
    use crate::{
        authorization::{Permit, Principal},
        model::{
            AdministrationStore, StreamStore,
            administration::ProjectInput,
            raw::{PageWrite, RawStore},
        },
        storage::native::control::WriteRequest,
    };
    use futures_util::StreamExt;
    use md5::{Digest, Md5};
    let project = backend
        .save_project(
            &Principal::Local,
            None,
            ProjectInput {
                name: format!("native-raw-{}", Uuid::now_v7()),
                description: String::new(),
                allow_bucket_create: true,
            },
        )
        .await?;
    let mut tx = physical::begin(backend).await?;
    q::test_raw_profile(namespace).execute(&mut *tx).await?;
    let bucket = q::test_bucket(&mut tx, project.id, namespace).await?;
    tx.commit().await?;
    let stream = StreamStore::create(
        backend,
        crate::model::StreamCreate {
            authority: Permit::system(),
            bucket,
            key: "raw".into(),
            purpose: crate::model::StreamPurpose::Internal,
            metadata: serde_json::json!({}),
            public: false,
            completion: None,
            owner: None,
        },
    )
    .await?;
    let (source, location) = RawStore::begin(backend, stream, namespace, 1, "durable").await?;
    let bytes = bytes::Bytes::from(vec![71; 1024 * 1024 + 17]);
    let digest = Md5::digest(&bytes);
    let mut pages = PageWrite::new(source);
    pages.feed(backend, &bytes).await?;
    pages.finish(backend, bytes.len() as i64, &digest).await?;
    let path = crate::storage::location::Layout::S3
        .object(location)
        .to_string();
    let object = control
        .reserve(WriteRequest {
            namespace,
            cluster,
            path: &path,
            owner: location,
            condition: Condition::Create,
            area: Area::Blocks,
            total: bytes.len() as u64,
            region: None,
        })
        .await?;
    for (index, piece) in control
        .write_window(object.payload.intent.operation, 0, 1)
        .await?
        .into_iter()
        .enumerate()
    {
        let receipt = pool
            .write(
                piece.destination.context("raw storage unavailable")?,
                futures_util::stream::iter([Ok(bytes.clone())]).boxed(),
                control.as_ref(),
            )
            .await?;
        control
            .accept(object.payload.intent.operation, &[receipt])
            .await?;
        if index == 0 {
            assert!(
                RawStore::finish(backend, stream, source, bytes.len() as i64, &digest)
                    .await
                    .is_err()
            );
            assert!(control.open(namespace, &path, None).await.is_err());
        }
    }
    RawStore::finish(backend, stream, source, bytes.len() as i64, &digest).await?;
    assert_eq!(
        RawStore::current(backend, source)
            .await?
            .context("raw source is missing")?
            .medium,
        "shared"
    );
    assert_eq!(
        control
            .open(namespace, &path, None)
            .await?
            .payload
            .intent
            .operation,
        object.payload.intent.operation
    );
    Ok(())
}

async fn work_access(
    backend: &Backend,
    control: &crate::storage::native::control::Control,
    pool: &crate::storage::native::transport::Pool,
    key: &crate::content::codec::Key,
    namespace: Uuid,
) -> Result<()> {
    use crate::{
        authorization::Principal,
        model::{
            AdministrationStore,
            cluster::NodeSessions,
            node_work::{Deletion, Physical, Plan, RawHash, UploadFile},
            session::{Open, Run},
        },
    };
    use access::{Maintenance, MaintenanceAction};
    use futures_util::StreamExt;
    let node = backend
        .provision_node(
            &Principal::Local,
            &format!("worker-{}", Uuid::now_v7()),
            "worker",
            key,
        )
        .await?;
    let run = backend
        .open_session(
            &node,
            key,
            Open {
                boot: Uuid::now_v7(),
                connection: Uuid::now_v7(),
                previous_epoch: 0,
            },
        )
        .await?
        .run;
    let bytes = bytes::Bytes::from_static(b"native work");
    let source = crate::model::raw::RawSource {
        page_size: Default::default(),
        id: crate::model::Id::Integer(1),
        location_id: Uuid::now_v7(),
        address: None,
        home_storage_id: None,
        storage_id: namespace,
        size: bytes.len() as i64,
        digest: Some(vec![0; 16]),
        state: "ready".into(),
        medium: "shared".into(),
        pending_upload: false,
        revision: 1,
        quarantine_code: None,
    };
    let mut tx = physical::begin(backend).await?;
    let plan = Plan::UploadRaw {
        storage: namespace,
        items: vec![UploadFile {
            multipart: None,
            original_node: None,
            task: Uuid::now_v7(),
            source: source.clone(),
            hashing: false,
        }],
    };
    let (operation, _) = q::test_work(&mut tx, &node, run, &plan).await?;
    tx.commit().await?;
    let path = crate::storage::location::Layout::S3
        .object(source.address())
        .to_string();
    let mut input = access::Upload {
        operation,
        work: true,
        batch: None,
        storage: namespace,
        path: path.clone(),
        size: bytes.len() as u64,
    };
    let (intent, _) = control.node_upload(&node, run, &input, None).await?;
    input.size += 1;
    assert!(control.node_upload(&node, run, &input, None).await.is_err());
    input.size -= 1;
    input.work = false;
    assert!(control.node_upload(&node, run, &input, None).await.is_err());
    input.work = true;
    assert!(
        control
            .node_upload(
                &node,
                Run {
                    fence: Uuid::now_v7(),
                    ..run
                },
                &input,
                None
            )
            .await
            .is_err()
    );
    let foreign = access::Upload {
        path: format!("{path}-foreign"),
        ..input.clone()
    };
    assert!(
        control
            .node_upload(&node, run, &foreign, None)
            .await
            .is_err()
    );
    for piece in control
        .node_write_window(&node, run, &input, intent.operation, 0, 1, 0)
        .await?
    {
        let receipt = pool
            .write(
                piece.destination.context("work destination unavailable")?,
                futures_util::stream::iter([Ok(bytes.clone())]).boxed(),
                control,
            )
            .await?;
        control
            .node_accept(&node, run, &input, intent.operation, &[receipt])
            .await?;
    }
    control
        .publish(namespace, intent.payload, source.address())
        .await?;
    let mut read = access::Read {
        windows: Vec::new(),
        upload: None,
        work: Some(operation),
        storage: namespace,
        path: path.clone(),
        range: Some(0..bytes.len() as u64),
    };
    assert!(
        backend
            .authorize_read(&node, key, run, &read)
            .await
            .is_err()
    );
    let mut tx = physical::begin(backend).await?;
    let hash = Plan::HashRaw {
        storage: namespace,
        items: vec![RawHash {
            source: source.clone(),
            hash: None,
        }],
    };
    let (reading, task) = q::test_work(&mut tx, &node, run, &hash).await?;
    tx.commit().await?;
    read.work = Some(reading);
    let plan = control
        .node_read(
            &node,
            run,
            &access::ReadRequest {
                first: None,
                access: read.clone(),
                version: None,
                lease: None,
                region: None,
            },
        )
        .await?;
    let grant = &plan.parts[0].copies[0].authorization;
    control.renew_read(&node, run, &read, grant).await?;
    let request = Maintenance {
        operation: reading,
        storage: namespace,
        action: MaintenanceAction::Delete { path: path.clone() },
    };
    assert!(backend.maintain(&node, key, run, &request).await.is_err());
    let request = Maintenance {
        action: MaintenanceAction::List { after: None },
        ..request
    };
    assert!(backend.maintain(&node, key, run, &request).await.is_err());
    let mut tx = physical::begin(backend).await?;
    q::test_pause_task(task).execute(&mut *tx).await?;
    tx.commit().await?;
    assert!(
        backend
            .authorize_read(&node, key, run, &read)
            .await
            .is_err()
    );
    assert!(control.renew_read(&node, run, &read, grant).await.is_err());
    let scan = Plan::SweepScan {
        storage: namespace,
        after: None,
        limit: 2,
        bytes: None,
    };
    let mut tx = physical::begin(backend).await?;
    let (scanning, _) = q::test_work(&mut tx, &node, run, &scan).await?;
    tx.commit().await?;
    let mut request = Maintenance {
        operation: scanning,
        storage: namespace,
        action: MaintenanceAction::List { after: None },
    };
    let page = backend.maintain(&node, key, run, &request).await?;
    assert_eq!(page.len(), 2);
    assert!(page.windows(2).all(|pair| pair[0].path < pair[1].path));
    let after = page.last().unwrap().path.clone();
    request.action = MaintenanceAction::List {
        after: Some(after.clone()),
    };
    let page = backend.maintain(&node, key, run, &request).await?;
    assert!(page.iter().all(|item| item.path > after));
    request.storage = Uuid::now_v7();
    assert!(backend.maintain(&node, key, run, &request).await.is_err());
    let collect = Plan::Collect {
        storage: namespace,
        delete_before: chrono::Utc::now(),
        retention: 0,
        metadata_count: 0,
        items: vec![Deletion {
            source: Physical::Raw { upload: None },
            identity: source.id,
            location: source.address(),
            inspect_age: true,
        }],
    };
    let mut tx = physical::begin(backend).await?;
    let (deleting, _) = q::test_work(&mut tx, &node, run, &collect).await?;
    tx.commit().await?;
    let mut request = Maintenance {
        operation: deleting,
        storage: namespace,
        action: MaintenanceAction::Delete {
            path: "mokyu.json".into(),
        },
    };
    let physical = control
        .open(namespace, &path, None)
        .await?
        .payload
        .intent
        .operation;
    let collect_request = Maintenance {
        action: MaintenanceAction::Collect { payload: physical },
        ..request.clone()
    };
    assert!(
        backend
            .maintain(&node, key, run, &collect_request)
            .await
            .is_err()
    );
    assert!(backend.maintain(&node, key, run, &request).await.is_err());
    request.action = MaintenanceAction::Delete { path: path.clone() };
    backend.maintain(&node, key, run, &request).await?;
    assert!(control.open(namespace, &path, None).await.is_err());
    backend.maintain(&node, key, run, &request).await?;
    let plan = Plan::Collect {
        storage: namespace,
        delete_before: chrono::Utc::now(),
        retention: 0,
        metadata_count: 0,
        items: vec![Deletion {
            source: Physical::Native {
                operation: physical,
            },
            identity: physical.into(),
            location: physical,
            inspect_age: false,
        }],
    };
    let mut tx = super::super::queries::storage_payload::begin(backend).await?;
    let (collecting, collection_task) = q::test_work(&mut tx, &node, run, &plan).await?;
    tx.commit().await?;
    let mut collect_request = Maintenance {
        operation: collecting,
        ..collect_request
    };
    assert!(
        backend
            .maintain(&node, key, run, &collect_request)
            .await?
            .is_empty()
    );
    collect_request.action = MaintenanceAction::Collect {
        payload: Uuid::now_v7(),
    };
    assert!(
        backend
            .maintain(&node, key, run, &collect_request)
            .await
            .is_err()
    );
    collect_request.action = MaintenanceAction::Collect { payload: physical };
    let mut tx = super::super::queries::storage_payload::begin(backend).await?;
    q::test_pause_task(collection_task)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    assert!(
        backend
            .maintain(&node, key, run, &collect_request)
            .await
            .is_err()
    );
    backend.close_session(&node, key, run).await?;
    assert!(backend.maintain(&node, key, run, &request).await.is_err());
    Ok(())
}

async fn read_access(
    backend: &Backend,
    control: &crate::storage::native::control::Control,
    key: &crate::content::codec::Key,
    namespace: Uuid,
    location: Uuid,
    page_size: crate::content::raw_pages::Size,
    size: i64,
) -> Result<()> {
    use super::super::queries::{self, read_grants};
    use crate::{
        authorization::{Permit, Principal},
        model::{
            AdministrationStore, StreamStore,
            administration::ProjectInput,
            cluster::NodeSessions,
            node_read as read,
            session::{Open, Run},
        },
    };
    let node = backend
        .provision_node(
            &Principal::Local,
            &format!("reader-{}", Uuid::now_v7()),
            "data",
            key,
        )
        .await?;
    let run = backend
        .open_session(
            &node,
            key,
            Open {
                boot: Uuid::now_v7(),
                connection: Uuid::now_v7(),
                previous_epoch: 0,
            },
        )
        .await?
        .run;
    let project = backend
        .save_project(
            &Principal::Local,
            None,
            ProjectInput {
                name: format!("native-{}", Uuid::now_v7()),
                description: String::new(),
                allow_bucket_create: true,
            },
        )
        .await?;
    let mut tx = physical::begin(backend).await?;
    let bucket = q::test_bucket(&mut tx, project.id, namespace).await?;
    tx.commit().await?;
    let stream = StreamStore::create(
        backend,
        crate::model::StreamCreate {
            authority: Permit::system(),
            bucket,
            key: "window".into(),
            purpose: crate::model::StreamPurpose::Internal,
            metadata: serde_json::json!({}),
            public: false,
            completion: None,
            owner: None,
        },
    )
    .await?;
    let page = page_size as i64;
    let mapping = read::Mapping {
        stream,
        revision: 1,
        start: 0,
        end: 1,
        segments: vec![read::Segment {
            page_revision: None,
            offset: 0,
            length: 1,
            source_offset: page + 31,
            source: read::Source::Raw {
                owner: None,
                source: crate::model::raw::RawSource {
                    page_size,
                    id: stream,
                    location_id: location,
                    address: None,
                    home_storage_id: None,
                    storage_id: namespace,
                    size,
                    digest: Some(vec![0; 16]),
                    state: "ready".into(),
                    medium: "shared".into(),
                    pending_upload: false,
                    revision: 1,
                    quarantine_code: None,
                },
            },
        }],
    };
    let input = read::Query {
        part_number: None,
        restore_version: false,
        version_id: None,
        run,
        operation: Uuid::now_v7(),
        route: crate::model::ReadRoute::Bucket {
            name: "unused".into(),
            key: "window".into(),
            alias: None,
        },
        access: None,
        head: false,
        web: false,
        mapping: true,
        protection: true,
        policy: false,
        headers: Default::default(),
        overrides: Default::default(),
        cached: Vec::new(),
        max_items: read::MAX_ITEMS,
        lanes: 1,
        permits: Default::default(),
        max_bytes: read::TARGET_BYTES,
        body: None,
    };
    let mut tx = physical::begin(backend).await?;
    let stored = queries::replication_import::stream(stream)
        .fetch_one(&mut *tx)
        .await?;
    let lease = read_grants::create(&mut tx, &node, &input, &stored, 0, 1, &[0; 32]).await?;
    let window = read_grants::insert_window(&mut tx, lease, &mapping).await?;
    tx.commit().await?;
    let mut request = access::Read {
        windows: vec![window],
        upload: None,
        work: None,
        storage: namespace,
        path: crate::storage::location::Layout::S3
            .object(location)
            .to_string(),
        range: Some(page as u64..2 * page as u64),
    };
    assert!(
        backend.authorize_read(&node, key, run, &request).await?
            > chrono::Utc::now().timestamp_micros()
    );
    let planned = control
        .node_read(
            &node,
            run,
            &access::ReadRequest {
                first: None,
                access: request.clone(),
                version: None,
                lease: None,
                region: None,
            },
        )
        .await?;
    planned.validate()?;
    assert_eq!(planned.range, request.range);
    assert_eq!(
        planned.parts.len() as u64,
        (page as u64).div_ceil(crate::storage::native::reader::PART)
    );
    let signed = &planned.parts[0].copies[0].authorization;
    control.renew_read(&node, run, &request, signed).await?;
    request.range = Some(0..1);
    assert!(
        backend
            .authorize_read(&node, key, run, &request)
            .await
            .is_err()
    );
    assert!(
        control
            .renew_read(&node, run, &request, signed)
            .await
            .is_err()
    );
    request.range = None;
    backend.authorize_read(&node, key, run, &request).await?;
    let expected = request.path.clone();
    request.path = "mokyu.json".into();
    let marker = control
        .node_read(
            &node,
            run,
            &access::ReadRequest {
                first: None,
                access: request.clone(),
                version: None,
                lease: None,
                region: None,
            },
        )
        .await?;
    assert!(
        marker.object.size > 0 && marker.object.size <= crate::storage::marker::MAX_BYTES as u64
    );
    request.path = expected.clone();
    request.path.push_str("-foreign");
    assert!(
        backend
            .authorize_read(&node, key, run, &request)
            .await
            .is_err()
    );
    request.path = expected;
    assert!(
        backend
            .authorize_read(
                &node,
                key,
                Run {
                    boot: Uuid::now_v7(),
                    ..run
                },
                &request
            )
            .await
            .is_err()
    );
    let stranger = backend
        .provision_node(
            &Principal::Local,
            &format!("stranger-{}", Uuid::now_v7()),
            "data",
            key,
        )
        .await?;
    let other = backend
        .open_session(
            &stranger,
            key,
            Open {
                boot: Uuid::now_v7(),
                connection: Uuid::now_v7(),
                previous_epoch: 0,
            },
        )
        .await?
        .run;
    assert!(
        backend
            .authorize_read(&stranger, key, other, &request)
            .await
            .is_err()
    );
    let mut tx = physical::begin(backend).await?;
    q::test_expire(lease).execute(&mut *tx).await?;
    tx.commit().await?;
    assert!(
        backend
            .authorize_read(&node, key, run, &request)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn failed_moves_admit_new_node_drains() -> Result<()> {
    use super::super::{
        queries::storage_move as moves,
        storage_payload::tests::{failing_backup, next_move},
    };
    use crate::{
        authorization::Principal,
        model::{
            cluster::NodeSessions,
            node::{HandoffAction, HandoffInput},
            storage_cluster::StorageClusters,
        },
    };
    let (backend, cluster, nodes, _) = live_members(Default::default(), &["spare"]).await?;
    let (blocked, _) = failing_backup(&backend, &cluster).await?;
    let handoff = backend
        .handoff(
            &Principal::Local,
            nodes[0].state.node_id,
            Some(HandoffInput {
                revision: 0,
                action: HandoffAction::Prepare,
            }),
        )
        .await?;
    for _ in 0..2 {
        let error = next_move(&backend, blocked.id)
            .await
            .err()
            .context("offline backup target accepted")?;
        ensure!(
            format!("{error:#}").contains("full or unavailable"),
            "{error:#}"
        );
    }
    let mut tx = physical::begin(&backend).await?;
    let job = moves::handoff_jobs(handoff.operation.unwrap())
        .fetch_optional(&mut *tx)
        .await?
        .context("unrelated node drain was never admitted")?;
    drop(tx);
    next_move(&backend, job).await?;
    let mut tx = physical::begin(&backend).await?;
    assert_eq!(moves::job(job).fetch_one(&mut *tx).await?.5, "cleaning");
    assert_eq!(
        moves::job(blocked.id).fetch_one(&mut *tx).await?.5,
        "moving"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn failed_in_place_repairs_switch_to_the_replacement_disk() -> Result<()> {
    use super::super::queries::storage_move as moves;
    use crate::{
        authorization::Principal,
        model::{
            storage_cluster::{MoveInput, StorageClusters},
            storage_repair::Repairs,
        },
        storage::native::{
            control::{Control, WriteRequest},
            replication::{Operation, Reply, Worker},
            transport::Pool,
            writer,
        },
    };
    use bytes::Bytes;
    use futures_util::{StreamExt, TryStreamExt};
    use std::{sync::Arc, time::Duration};
    let (backend, cluster, nodes, secrets) = live_members(Default::default(), &["spare"]).await?;
    let control = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let pool = Pool::new(Duration::from_secs(15));
    let (ns, _) = native_backend(&backend, &cluster, true).await?;
    let owner = Uuid::now_v7();
    let bytes = Bytes::from_static(b"published mirror with an interrupted local repair");
    let obj = control
        .reserve(WriteRequest {
            namespace: ns,
            cluster: cluster.id,
            path: "scrubbed",
            owner,
            condition: Condition::Create,
            area: Area::Blocks,
            total: bytes.len() as u64,
            region: None,
        })
        .await?;
    let intent = &obj.payload.intent;
    writer::write(
        control.as_ref(),
        &pool,
        intent,
        futures_util::stream::iter([Ok(bytes.clone())]).boxed(),
        None,
    )
    .await?;
    control.publish(ns, intent.payload, owner).await?;
    let source = nodes[0].announcement()?.media.media_id;
    let target = nodes[2].announcement()?.media.media_id;
    let original = control
        .read_window(intent.operation, 0, 1)
        .await?
        .into_iter()
        .find(|m| m.header.media == source)
        .context("original shard absent")?;
    let id = backend
        .request_repair(&Principal::Local, cluster.id, original.header.fragment)
        .await?;
    let plan = control.next_fill(id).await?.context("missing repair")?;
    let Reply::Window { mut targets, .. } = control
        .replicate(&plan, Operation::Checked { damaged: true }, i64::MAX)
        .await?
    else {
        anyhow::bail!("no in-place repair window")
    };
    let dest = targets.pop().context("missing in-place grant")?;
    assert_eq!(dest.authorization.grant.media, source);
    let grant = dest.authorization.clone();
    let late = pool
        .write(
            dest,
            futures_util::stream::iter([Ok(bytes.clone())]).boxed(),
            control.as_ref(),
        )
        .await?;
    let job = backend
        .start_move(
            &Principal::Local,
            cluster.id,
            MoveInput {
                revision: cluster.revision,
                source,
                target: Some(target),
                bytes_per_second: None,
            },
        )
        .await?;
    let key = &secrets.credential_key;
    sync_handoff_members(&backend, &nodes, key).await?;
    assert!(
        backend.accept_repair(key, id, &late).await.is_err(),
        "late in-place receipt was installed"
    );
    nodes[0].set_connected(false);
    super::super::storage_payload::tests::next_move(&backend, job.id).await?;
    assert!(
        control
            .replicate(&plan, Operation::Renew { grant }, i64::MAX)
            .await
            .is_err()
    );
    Arc::new(Worker::Local {
        control: control.clone(),
        plan: plan.clone(),
    })
    .execute(&pool, &plan)
    .await?;
    let current = backend.repair(id).await?;
    assert_eq!(current.state, "installed");
    assert_eq!(current.original.receipt(), original.receipt.as_ref());
    let installed = current.candidate.unwrap();
    assert_eq!(installed.media, target);
    assert_ne!(installed.fragment, late.receipt.receipt.header.fragment);
    let m = control
        .read_window(intent.operation, 0, 1)
        .await?
        .into_iter()
        .find(|m| m.header == installed)
        .unwrap();
    let dest = control.read(&m, 0, bytes.len() as u64).await?;
    assert_eq!(
        pool.read(dest, control.clone())
            .await?
            .map_ok(|b| b.to_vec())
            .try_concat()
            .await?,
        bytes
    );
    assert!(backend.accept_repair(key, id, &late).await.is_err());
    let mut tx = physical::begin(&backend).await?;
    assert!(moves::status(source).fetch_one(&mut *tx).await?.4 > 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn unwritten_parity_is_rebuilt_from_confirmed_data() -> Result<()> {
    use crate::{
        authorization::Principal,
        model::{
            storage_cluster::{Acknowledgement, Layout, MoveInput, StorageClusters, Update},
            storage_repair::Repairs,
        },
        storage::native::{
            control::{Control, WriteRequest},
            replication::Worker,
            transport::Pool,
            writer,
        },
    };
    use bytes::Bytes;
    use futures_util::{StreamExt, TryStreamExt};
    use std::{sync::Arc, time::Duration};
    let layout = Layout {
        data_shards: 4,
        parity_shards: 2,
        extra_copies: 0,
        stripe_bytes: 65536,
    };
    let (backend, mut cluster, nodes, secrets) = live_members(layout.clone(), &["spare"]).await?;
    let mut policy = cluster.policy.clone();
    policy.acknowledgement = Acknowledgement::Data;
    cluster = backend
        .update(
            &Principal::Local,
            cluster.id,
            Update {
                revision: cluster.revision,
                name: cluster.name,
                policy,
            },
        )
        .await?;
    sync_handoff_members(&backend, &nodes, &secrets.credential_key).await?;
    let control = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let pool = Arc::new(Pool::new(Duration::from_secs(15)));
    let (ns, _) = native_backend(&backend, &cluster, true).await?;
    let stripe = layout.stripe_bytes as usize;
    let mut cases = Vec::new();
    for len in [2 * stripe + 31, 7 * stripe + 29] {
        let bytes = Bytes::from(
            (0..len)
                .map(|n| ((n / stripe * 29 + n % 251) % 251) as u8)
                .collect::<Vec<_>>(),
        );
        let owner = Uuid::now_v7();
        let obj = control
            .reserve(WriteRequest {
                namespace: ns,
                cluster: cluster.id,
                path: &format!("early/{len}"),
                owner,
                condition: Condition::Create,
                area: Area::Blocks,
                total: len as u64,
                region: None,
            })
            .await?;
        let intent = &obj.payload.intent;
        writer::write(
            control.as_ref(),
            &pool,
            intent,
            futures_util::stream::iter([Ok(bytes.clone())]).boxed(),
            None,
        )
        .await?;
        control.publish(ns, intent.payload, owner).await?;
        let mappings = control.read_window(intent.operation, 0, 1).await?;
        assert_eq!(mappings.iter().filter(|m| m.receipt.is_some()).count(), 4);
        let h = mappings
            .into_iter()
            .find(|m| m.header.shard == 4 && m.receipt.is_none())
            .unwrap()
            .header;
        let mut parity = Vec::new();
        for row in bytes.chunks(4 * stripe) {
            let mut shards = vec![vec![0; stripe]; 6];
            for (i, data) in row.chunks(stripe).enumerate() {
                shards[i][..data.len()].copy_from_slice(data);
            }
            crate::content::erasure::codec(&layout)?.encode(&mut shards)?;
            parity.extend_from_slice(&shards[4]);
        }
        cases.push((h, parity, bytes));
    }
    let source = cases[0].0.media;
    let target = nodes[6].announcement()?.media.media_id;
    nodes
        .iter()
        .find(|n| n.announcement().unwrap().media.media_id == source)
        .unwrap()
        .set_connected(false);
    let job = backend
        .start_move(
            &Principal::Local,
            cluster.id,
            MoveInput {
                revision: cluster.revision,
                source,
                target: Some(target),
                // A transport frame at this rate is smaller than a Merkle leaf.
                bytes_per_second: Some(32 * 1024),
            },
        )
        .await?;
    sync_handoff_members(&backend, &nodes, &secrets.credential_key).await?;
    for (header, expected, bytes) in cases {
        assert_eq!(header.media, source);
        super::super::storage_payload::tests::next_move(&backend, job.id).await?;
        let plan = control
            .next_fill(header.fragment)
            .await?
            .context("missing unconfirmed parity repair")?;
        let worker = Arc::new(Worker::Local {
            control: control.clone(),
            plan: plan.clone(),
        });
        let input = control
            .read_window(header.operation, 0, 1)
            .await?
            .into_iter()
            .find(|m| m.header.shard == 2)
            .unwrap();
        let disk = nodes
            .iter()
            .find(|n| n.announcement().unwrap().media.media_id == input.header.media)
            .unwrap();
        disk.set_connected(false);
        assert!(
            worker.clone().execute(&pool, &plan).await.is_err(),
            "three distinct sources reconstructed a 4+2 stripe"
        );
        assert!(backend.repair(header.fragment).await?.candidate.is_none());
        disk.set_connected(true);
        worker.execute(&pool, &plan).await?;
        let repaired = control
            .read_window(header.operation, 0, 1)
            .await?
            .into_iter()
            .find(|m| m.header.media == target)
            .context("parity did not move")?;
        assert_eq!(repaired.header.digest, *blake3::hash(&expected).as_bytes());
        let dest = control
            .read(&repaired, 0, repaired.header.shard_bytes)
            .await?;
        assert_eq!(
            pool.read(dest, control.clone())
                .await?
                .map_ok(|b| b.to_vec())
                .try_concat()
                .await?,
            expected
        );
        disk.set_connected(false);
        let read = control
            .plan_read(
                ns,
                &format!("early/{}", bytes.len()),
                None,
                None,
                Some(0..bytes.len() as u64),
                None,
                chrono::Utc::now().timestamp_micros() + 60_000_000,
            )
            .await?;
        assert_eq!(
            crate::storage::native::reader::read(pool.clone(), control.clone(), read, 4)?
                .map_ok(|part| part.to_vec())
                .try_concat()
                .await?,
            bytes
        );
        disk.set_connected(true);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn cancelling_a_second_move_leaves_retained_destination_data() -> Result<()> {
    use super::super::{queries::storage_move as moves, storage_payload::tests::next_move};
    use crate::{
        authorization::Principal,
        model::storage_cluster::{MoveInput, StorageClusters},
        storage::native::{control::Control, replication::Worker, transport::Pool},
    };
    use std::{sync::Arc, time::Duration};
    let ((backend, cluster, nodes, secrets), _, op) = interrupted_primary_handoff().await?;
    let source = nodes[0].announcement()?.media.media_id;
    let target = nodes[2].announcement()?.media.media_id;
    let ctl = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let already = ctl
        .read_window(op, 0, 1)
        .await?
        .into_iter()
        .find(|m| m.header.media == target)
        .context("missing data from the previous handoff")?;
    let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
    let job = backend
        .start_move(
            &Principal::Local,
            cluster.id,
            MoveInput {
                revision,
                source,
                target: Some(target),
                bytes_per_second: None,
            },
        )
        .await?;
    let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
    let cancelled = backend
        .move_state(&Principal::Local, cluster.id, job.id, revision, "cancel")
        .await?;
    ensure!(
        cancelled.state != "reverting",
        "unstarted replacement claimed a previous handoff's files"
    );
    assert!(
        ctl.read_window(op, 0, 1)
            .await?
            .iter()
            .any(|m| m.header == already.header)
    );
    next_move(&backend, job.id).await?;
    sync_handoff_members(&backend, &nodes, &secrets.credential_key).await?;
    let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
    let second = backend
        .start_move(
            &Principal::Local,
            cluster.id,
            MoveInput {
                revision,
                source,
                target: Some(target),
                bytes_per_second: None,
            },
        )
        .await?;
    sync_handoff_members(&backend, &nodes, &secrets.credential_key).await?;
    let mut tx = physical::begin(&backend).await?;
    let mapped = super::super::storage_payload::mapping(
        moves::first_live(source).fetch_one(&mut *tx).await?,
    )?;
    drop(tx);
    let id = ctl
        .request_repair(&Principal::Local, cluster.id, mapped.header.fragment)
        .await?;
    let plan = ctl
        .next_fill(id)
        .await?
        .context("missing repair for second move")?;
    let pool = Pool::new(Duration::from_secs(15));
    Arc::new(Worker::Local {
        control: ctl.clone(),
        plan: plan.clone(),
    })
    .execute(&pool, &plan)
    .await?;
    let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
    let cancelled = backend
        .move_state(&Principal::Local, cluster.id, second.id, revision, "cancel")
        .await?;
    assert_eq!(cancelled.state, "cleaning");
    assert!(
        ctl.read_window(op, 0, 1)
            .await?
            .iter()
            .any(|m| m.header == already.header)
    );
    assert!(
        ctl.read_window(mapped.header.operation, 0, 1)
            .await?
            .iter()
            .any(|m| m.header.copy == mapped.header.copy && m.header.media == target)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn replacements_preserve_preexisting_recovery_history() -> Result<()> {
    use super::super::queries::{storage_journal as journal, storage_move as moves};
    use crate::{
        authorization::Principal,
        model::storage_cluster::{MoveInput, StorageClusters},
    };
    let (backend, cluster, nodes, _) = live_members(Default::default(), &["spare"]).await?;
    let source = nodes[0].announcement()?.media.media_id;
    let target = nodes[2].announcement()?.media.media_id;
    let ns = Uuid::now_v7();
    let mut tx = physical::begin(&backend).await?;
    assert!(!moves::retains_data(target).fetch_one(&mut *tx).await?);
    journal::ensure_evidence(ns, target)
        .execute(&mut *tx)
        .await?;
    journal::receipt(ns, target, 1).execute(&mut *tx).await?;
    assert!(moves::retains_data(target).fetch_one(&mut *tx).await?);
    tx.commit().await?;
    let job = backend
        .start_move(
            &Principal::Local,
            cluster.id,
            MoveInput {
                revision: cluster.revision,
                source,
                target: Some(target),
                bytes_per_second: None,
            },
        )
        .await?;
    let current = backend.placement_snapshot(cluster.id).await?.0;
    let transfer = current.manifest.transfer_for(source).unwrap();
    assert!(transfer.retained_target && !transfer.reversible());
    assert!(!current.manifest.permits_transfer(job.group, target, source));
    backend
        .move_state(
            &Principal::Local,
            cluster.id,
            job.id,
            current.revision,
            "cancel",
        )
        .await?;
    super::super::storage_payload::tests::next_move(&backend, job.id).await?;
    let mut tx = physical::begin(&backend).await?;
    assert_eq!(journal::evidence(ns, target).fetch_one(&mut *tx).await?, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn cancelled_primary_moves_withdraw_writes_to_an_offline_target() -> Result<()> {
    primary_move_cleanup(true).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn installed_primary_disks_can_move_before_the_old_disk_returns() -> Result<()> {
    primary_move_cleanup(false).await
}

async fn primary_move_cleanup(cancel: bool) -> Result<()> {
    use super::super::{queries::storage_move as moves, storage_payload::tests::next_move};
    use crate::{
        authorization::Principal,
        model::{
            storage_cluster::{MoveInput, StorageClusters},
            storage_repair::Repairs,
        },
        storage::native::{
            control::{Control, WriteRequest},
            replication::{Operation, Reply, Worker},
            transport::Pool,
            writer,
        },
    };
    use bytes::Bytes;
    use futures_util::{StreamExt, TryStreamExt};
    use std::{sync::Arc, time::Duration};
    let (backend, cluster, nodes, secrets) =
        live_members(Default::default(), &["first-spare", "next-spare"]).await?;
    let key = &secrets.credential_key;
    let ctl = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let pool = Pool::new(Duration::from_secs(15));
    let (ns, _) = native_backend(&backend, &cluster, true).await?;
    let content = Bytes::from_static(b"two replacements, one readable object");
    let owner = Uuid::now_v7();
    let object = ctl
        .reserve(WriteRequest {
            namespace: ns,
            cluster: cluster.id,
            path: "handover",
            owner,
            condition: Condition::Create,
            area: Area::Blocks,
            total: content.len() as u64,
            region: None,
        })
        .await?;
    let intent = &object.payload.intent;
    writer::write(
        ctl.as_ref(),
        &pool,
        intent,
        futures_util::stream::iter([Ok(content.clone())]).boxed(),
        None,
    )
    .await?;
    ctl.publish(ns, intent.payload, owner).await?;
    let source = nodes[0].announcement()?.media.media_id;
    let target = nodes[2].announcement()?.media.media_id;
    let spare = nodes[3].announcement()?.media.media_id;
    let start = async |from, to| {
        let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
        backend
            .start_move(
                &Principal::Local,
                cluster.id,
                MoveInput {
                    revision,
                    source: from,
                    target: Some(to),
                    bytes_per_second: None,
                },
            )
            .await
    };
    let job = start(source, target).await?;
    sync_handoff_members(&backend, &nodes, key).await?;
    let piece = ctl
        .read_window(intent.operation, 0, 1)
        .await?
        .into_iter()
        .find(|m| m.header.media == source)
        .context("source missing")?;
    next_move(&backend, job.id).await?;
    let id = piece.header.fragment;
    let plan = ctl.next_fill(id).await?.context("no forward repair")?;
    let Reply::Window { mut targets, .. } =
        ctl.replicate(&plan, Operation::Window, i64::MAX).await?
    else {
        anyhow::bail!("no replacement window")
    };
    let dest = targets.pop().context("no replacement target")?;
    let grant = dest.authorization.clone();
    let completion = pool
        .write(
            dest,
            futures_util::stream::iter([Ok(content.clone())]).boxed(),
            ctl.as_ref(),
        )
        .await?;
    let expected = if cancel {
        nodes[2].set_connected(false);
        let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
        backend
            .move_state(&Principal::Local, cluster.id, job.id, revision, "cancel")
            .await?;
        ensure!(
            backend.accept_repair(key, id, &completion).await.is_err(),
            "cancelled forward receipt was installed"
        );
        ensure!(
            ctl.replicate(&plan, Operation::Renew { grant }, i64::MAX)
                .await
                .is_err(),
            "cancelled forward grant was renewed"
        );
        for _ in 0..4 {
            next_move(&backend, job.id).await?;
            let mut tx = physical::begin(&backend).await?;
            if moves::job(job.id).fetch_one(&mut *tx).await?.5 == "cancelled" {
                break;
            }
        }
        let mut tx = physical::begin(&backend).await?;
        assert_eq!(moves::job(job.id).fetch_one(&mut *tx).await?.5, "cancelled");
        assert!(!moves::occupied(source, spare).fetch_one(&mut *tx).await?);
        assert!(!moves::occupied(target, spare).fetch_one(&mut *tx).await?);
        assert_eq!(moves::status(target).fetch_one(&mut *tx).await?.4, 1);
        drop(tx);
        sync_handoff_members(&backend, &nodes[..2], key).await?;
        source
    } else {
        backend.accept_repair(key, id, &completion).await?;
        nodes[0].set_connected(false);
        next_move(&backend, job.id).await?;
        let mut tx = physical::begin(&backend).await?;
        assert_eq!(moves::job(job.id).fetch_one(&mut *tx).await?.5, "cleaning");
        ensure!(
            !moves::occupied(target, spare).fetch_one(&mut *tx).await?,
            "activated target is still held by the old disk"
        );
        assert!(moves::occupied(source, spare).fetch_one(&mut *tx).await?);
        assert_eq!(moves::status(target).fetch_one(&mut *tx).await?.1, 0);
        assert!(moves::status(source).fetch_one(&mut *tx).await?.1 > 0);
        drop(tx);
        sync_handoff_members(&backend, &nodes[1..], key).await?;
        let next = start(target, spare).await?;
        sync_handoff_members(&backend, &nodes[1..], key).await?;
        nodes[2].set_connected(false);
        next_move(&backend, next.id).await?;
        let plan = ctl
            .next_fill(completion.receipt.receipt.header.fragment)
            .await?
            .context("no second move")?;
        Arc::new(Worker::Local {
            control: ctl.clone(),
            plan: plan.clone(),
        })
        .execute(&pool, &plan)
        .await?;
        next_move(&backend, next.id).await?;
        sync_handoff_members(&backend, &nodes[3..], key).await?;
        spare
    };
    let mapped = ctl
        .read_window(intent.operation, 0, 1)
        .await?
        .into_iter()
        .find(|m| m.header.media == expected)
        .context("expected live generation was lost")?;
    let from = ctl.read(&mapped, 0, mapped.header.shard_bytes).await?;
    assert_eq!(
        pool.read(from, ctl)
            .await?
            .map_ok(|part| part.to_vec())
            .try_concat()
            .await?,
        content
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn storage_drain_admission_visits_nodes_beyond_the_first_page() -> Result<()> {
    use super::super::queries::{node_handoff, storage_cluster as clusters, storage_move as moves};
    use crate::{
        authorization::Principal,
        model::{
            cluster::NodeSessions,
            node::{HandoffAction, HandoffInput},
            storage_cluster::{Create, MemberMove, StorageClusters},
        },
    };
    let (backend, _, nodes, secrets) = live_members(Default::default(), &["spare"]).await?;
    let blocked = backend
        .create(
            &Principal::Local,
            &secrets.credential_key,
            Create {
                name: format!("blocked-{}", Uuid::now_v7()),
                policy: Default::default(),
            },
        )
        .await?;
    let first = Uuid::now_v7().as_u128() & 0x0000_ffff_ffff_ffff_ffff_ffff_ffff_ff00;
    let node_ids: Vec<_> = (0..256u128).map(|i| Uuid::from_u128(first + i)).collect();
    assert!(node_ids[255] < nodes[0].state.node_id);
    let mut tx = physical::begin(&backend).await?;
    let mut registered =
        sqlx::QueryBuilder::new("INSERT INTO nodes(id,name,role,credential_generation) ");
    registered.push_values(&node_ids, |mut row, id| {
        row.push_bind(*id)
            .push_bind(format!("blocked-{id}"))
            .push("'storage'")
            .push("1");
    });
    registered.build().execute(&mut *tx).await?;
    let mut announcement = nodes[0].announcement()?;
    for node in node_ids {
        let media = Uuid::now_v7();
        announcement.media.media_id = media;
        clusters::announce(node, &announcement, 1)
            .execute(&mut *tx)
            .await?;
        clusters::assign(media, blocked.id)
            .execute(&mut *tx)
            .await?;
        node_handoff::insert(node, Uuid::now_v7(), "preparing")
            .execute(&mut *tx)
            .await?;
        moves::add(
            &MemberMove {
                id: Uuid::now_v7(),
                cluster: blocked.id,
                group: Uuid::nil(),
                source: media,
                target: Uuid::now_v7(),
                state: "paused".into(),
                bytes_per_second: 8192,
            },
            1,
        )
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    let admitted = backend
        .handoff(
            &Principal::Local,
            nodes[0].state.node_id,
            Some(HandoffInput {
                revision: 0,
                action: HandoffAction::Prepare,
            }),
        )
        .await?
        .operation
        .unwrap();
    for _ in 0..3 {
        backend.advance_move().await?;
        let mut tx = physical::begin(&backend).await?;
        if moves::handoff_jobs(admitted)
            .fetch_optional(&mut *tx)
            .await?
            .is_some()
        {
            return Ok(());
        }
    }
    anyhow::bail!("the first 256 blocked drains hid the eligible node")
}

async fn replacement_objects(
    paths: &[&str],
    extra_copies: u16,
) -> Result<(
    LiveFixture,
    std::sync::Arc<crate::storage::native::control::Control>,
    crate::storage::native::transport::Pool,
    Vec<crate::model::storage_payload::Mapping>,
)> {
    replacement_layout_objects(
        paths,
        None,
        crate::model::storage_cluster::Layout {
            extra_copies,
            ..Default::default()
        },
    )
    .await
}

async fn replacement_layout_objects(
    paths: &[&str],
    content: Option<&[u8]>,
    layout: crate::model::storage_cluster::Layout,
) -> Result<(
    LiveFixture,
    std::sync::Arc<crate::storage::native::control::Control>,
    crate::storage::native::transport::Pool,
    Vec<crate::model::storage_payload::Mapping>,
)> {
    use crate::storage::native::{
        control::{Control, WriteRequest},
        transport::Pool,
        writer,
    };
    use futures_util::StreamExt;
    let width = layout.width();
    let fixture = live_members(layout, &["first-spare", "second-spare"]).await?;
    let (backend, cluster, nodes, secrets) = &fixture;
    let control = std::sync::Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let pool = Pool::new(std::time::Duration::from_secs(15));
    let (ns, _) = native_backend(backend, cluster, true).await?;
    let mut pieces = Vec::new();
    for path in paths {
        let bytes = content.unwrap_or_else(|| path.as_bytes());
        let owner = Uuid::now_v7();
        let object = control
            .reserve(WriteRequest {
                namespace: ns,
                cluster: cluster.id,
                path,
                owner,
                condition: Condition::Create,
                area: Area::Blocks,
                total: bytes.len() as u64,
                region: None,
            })
            .await?;
        let intent = &object.payload.intent;
        writer::write(
            control.as_ref(),
            &pool,
            intent,
            futures_util::stream::iter([Ok(bytes::Bytes::copy_from_slice(bytes))]).boxed(),
            None,
        )
        .await?;
        control.publish(ns, intent.payload, owner).await?;
        let rows = control.read_window(intent.operation, 0, 1).await?;
        assert_eq!(rows.len(), width);
        let source = nodes[0].announcement()?.media.media_id;
        pieces.push(
            rows.into_iter()
                .find(|m| m.header.media == source)
                .context("missing primary shard")?,
        );
    }
    Ok((fixture, control, pool, pieces))
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn rollback_reads_the_retained_single_copy() -> Result<()> {
    use super::super::storage_payload::tests::next_move;
    use crate::{
        authorization::Principal,
        model::storage_cluster::{MoveInput, StorageClusters},
        storage::native::replication::{Operation, Reply, Worker},
    };
    use futures_util::TryStreamExt;
    use std::sync::Arc;
    let ((backend, cluster, nodes, secrets), ctl, pool, pieces) =
        replacement_objects(&["original", "untouched"], 0).await?;
    let key = &secrets.credential_key;
    let first = &pieces[0].header;
    let source = first.media;
    let target = nodes[1].announcement()?.media.media_id;
    let job = backend
        .start_move(
            &Principal::Local,
            cluster.id,
            MoveInput {
                revision: cluster.revision,
                source,
                target: Some(target),
                bytes_per_second: None,
            },
        )
        .await?;
    sync_handoff_members(&backend, &nodes, key).await?;
    next_move(&backend, job.id).await?;
    let p = ctl
        .next_fill(first.fragment)
        .await?
        .context("no forward transfer")?;
    Arc::new(Worker::Local {
        control: ctl.clone(),
        plan: p.clone(),
    })
    .execute(&pool, &p)
    .await?;
    let installed = ctl.read_window(first.operation, 0, 1).await?.pop().unwrap();
    assert_eq!(installed.header.media, target);
    let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
    backend
        .move_state(&Principal::Local, cluster.id, job.id, revision, "cancel")
        .await?;
    nodes[1].set_connected(false);
    sync_handoff_members(&backend, &nodes[..1], key).await?;
    next_move(&backend, job.id).await?;
    let p = ctl
        .next_fill(installed.header.fragment)
        .await?
        .context("no reverse transfer")?;
    let Reply::Window { sources, .. } = ctl.replicate(&p, Operation::Window, i64::MAX).await?
    else {
        anyhow::bail!("missing rollback window")
    };
    ensure!(sources.iter().any(|d| matches!(&d.authorization.grant.action, crate::model::storage_transfer::Action::Read { receipt, .. } if receipt.header == *first)), "rollback omitted the original disk's retained receipt");
    let path = nodes[0].disk().root.join(first.area.path(first.fragment));
    let bytes = std::fs::read(&path)?;
    std::fs::write(&path, &bytes[..37])?;
    let worker = || {
        Arc::new(Worker::Local {
            control: ctl.clone(),
            plan: p.clone(),
        })
    };
    assert!(worker().execute(&pool, &p).await.is_err());
    assert_eq!(
        ctl.read_window(first.operation, 0, 1).await?[0].header,
        installed.header
    );
    std::fs::write(&path, bytes)?;
    worker().execute(&pool, &p).await?;
    let restored = ctl.read_window(first.operation, 0, 1).await?.pop().unwrap();
    assert_eq!(restored.header.media, source);
    assert_eq!(restored.header.generation, installed.header.generation + 1);
    assert_ne!(restored.header.fragment, first.fragment);
    let dest = ctl.read(&restored, 0, restored.header.shard_bytes).await?;
    assert_eq!(
        pool.read(dest, ctl)
            .await?
            .map_ok(|b| b.to_vec())
            .try_concat()
            .await?,
        b"original"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn primary_drains_replace_a_full_target() -> Result<()> {
    change_primary_target(PrimaryDrainCase::Full).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn primary_drains_replace_an_offline_target() -> Result<()> {
    change_primary_target(PrimaryDrainCase::Offline).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn partial_primary_drains_recover_before_reselecting() -> Result<()> {
    change_primary_target(PrimaryDrainCase::Partial).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn named_primary_replacements_keep_their_target() -> Result<()> {
    change_primary_target(PrimaryDrainCase::Manual).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn cancelling_a_drain_interrupts_its_rollback_write() -> Result<()> {
    change_primary_target(PrimaryDrainCase::CancelRollback).await
}

enum PrimaryDrainCase {
    Full,
    Offline,
    Partial,
    CancelRollback,
    Manual,
}

async fn change_primary_target(case: PrimaryDrainCase) -> Result<()> {
    let partial = matches!(
        case,
        PrimaryDrainCase::Partial | PrimaryDrainCase::CancelRollback
    );
    let offline = partial || matches!(case, PrimaryDrainCase::Offline);
    let manual = matches!(case, PrimaryDrainCase::Manual);
    use super::super::{queries::storage_move as moves, storage_payload::tests::next_move};
    use crate::{
        authorization::Principal,
        model::{
            cluster::NodeSessions,
            node::{HandoffAction, HandoffInput},
            storage_cluster::{MoveInput, StorageClusters},
            storage_repair::Repairs,
        },
        storage::native::replication::{Operation, Reply, Worker},
    };
    use futures_util::{StreamExt, TryStreamExt};
    use std::sync::Arc;
    let names: &[&str] = if partial {
        &["first file", "second file"]
    } else {
        &["first file"]
    };
    let ((backend, cluster, nodes, secrets), ctl, pool, pieces) =
        replacement_objects(names, 0).await?;
    let key = &secrets.credential_key;
    let from = pieces[0].header.media;
    let (job, handoff, target) = if manual {
        let target = nodes[1].announcement()?.media.media_id;
        (
            backend
                .start_move(
                    &Principal::Local,
                    cluster.id,
                    MoveInput {
                        revision: cluster.revision,
                        source: from,
                        target: Some(target),
                        bytes_per_second: None,
                    },
                )
                .await?
                .id,
            None,
            target,
        )
    } else {
        let drain = backend
            .handoff(
                &Principal::Local,
                nodes[0].state.node_id,
                Some(HandoffInput {
                    revision: 0,
                    action: HandoffAction::Prepare,
                }),
            )
            .await?;
        let handoff = drain.operation.unwrap();
        backend.advance_move().await?;
        let mut tx = physical::begin(&backend).await?;
        let id = moves::handoff_jobs(handoff).fetch_one(&mut *tx).await?;
        let target = moves::job(id).fetch_one(&mut *tx).await?.4;
        tx.commit().await?;
        (id, Some(handoff), target)
    };
    let lost = nodes
        .iter()
        .position(|n| n.announcement().unwrap().media.media_id == target)
        .unwrap();
    let spare = nodes[3 - lost].announcement()?.media.media_id;
    let sync = async |failed: bool| -> Result<()> {
        for (i, n) in nodes.iter().enumerate() {
            if failed && offline && i == lost {
                continue;
            }
            sync_handoff_members(&backend, std::slice::from_ref(n), key).await?;
            if failed && !offline && i == lost {
                let mut a = n.announcement()?;
                a.capacity.available_bytes = 0;
                n.apply(backend.announce(&n.state, key, n.run, a).await?)
                    .await?;
            }
        }
        Ok(())
    };
    let copy = async |id| -> Result<()> {
        let p = ctl.next_fill(id).await?.context("no transfer to execute")?;
        Arc::new(Worker::Local {
            control: ctl.clone(),
            plan: p.clone(),
        })
        .execute(&pool, &p)
        .await
    };
    sync(false).await?;
    if partial {
        next_move(&backend, job).await?;
        copy(pieces[0].header.fragment).await?;
    }
    next_move(&backend, job).await?;
    let index = usize::from(partial);
    let h = &pieces[index].header;
    let p = ctl
        .next_fill(h.fragment)
        .await?
        .context("no pending transfer")?;
    let Reply::Window { mut targets, .. } = ctl.replicate(&p, Operation::Window, i64::MAX).await?
    else {
        anyhow::bail!("missing write window")
    };
    let proof = pool
        .write(
            targets.pop().unwrap(),
            futures_util::stream::iter([Ok(bytes::Bytes::copy_from_slice(
                names[index].as_bytes(),
            ))])
            .boxed(),
            ctl.as_ref(),
        )
        .await?;
    if offline {
        nodes[lost].set_connected(false);
        backend
            .close_session(&nodes[lost].state, key, nodes[lost].run)
            .await?;
    }
    sync(true).await?;
    next_move(&backend, job).await?;
    if manual {
        assert!(backend.move_live(job, from, target).await?);
        sync(false).await?;
        backend.accept_repair(key, h.fragment, &proof).await?;
        assert_eq!(
            ctl.read_window(h.operation, 0, 1).await?[0].header.media,
            target
        );
        return Ok(());
    }
    ensure!(
        !backend.move_live(job, from, target).await?,
        "unavailable automatic target still owns the slot"
    );
    assert!(
        backend
            .accept_repair(key, h.fragment, &proof)
            .await
            .is_err()
    );
    sync(true).await?;
    if partial {
        next_move(&backend, job).await?; // withdraw the uninstalled forward write
        next_move(&backend, job).await?;
        let installed = ctl
            .read_window(pieces[0].header.operation, 0, 1)
            .await?
            .pop()
            .unwrap();
        assert_eq!(installed.header.media, target);
        if matches!(case, PrimaryDrainCase::CancelRollback) {
            let id = installed.header.fragment;
            let p = ctl.next_fill(id).await?.context("missing rollback write")?;
            let Reply::Window { mut targets, .. } =
                ctl.replicate(&p, Operation::Window, i64::MAX).await?
            else {
                anyhow::bail!("missing reverse target")
            };
            let dest = targets.pop().context("missing reverse target")?;
            let grant = dest.authorization.clone();
            let proof = pool
                .write(
                    dest,
                    futures_util::stream::iter([Ok(bytes::Bytes::copy_from_slice(
                        names[0].as_bytes(),
                    ))])
                    .boxed(),
                    ctl.as_ref(),
                )
                .await?;
            let current = backend
                .handoff(&Principal::Local, nodes[0].state.node_id, None)
                .await?;
            backend
                .handoff(
                    &Principal::Local,
                    nodes[0].state.node_id,
                    Some(HandoffInput {
                        revision: current.revision,
                        action: HandoffAction::Cancel,
                    }),
                )
                .await?;
            assert!(backend.accept_repair(key, id, &proof).await.is_err());
            assert!(
                ctl.replicate(&p, Operation::Renew { grant }, i64::MAX)
                    .await
                    .is_err()
            );
            next_move(&backend, job).await?;
            assert!(backend.repair(id).await?.candidate.is_none());
            assert_eq!(
                ctl.read_window(installed.header.operation, 0, 1).await?[0].header,
                installed.header
            );
            return Ok(());
        }
        copy(installed.header.fragment).await?;
    }
    let mut successor = None;
    for _ in 0..8 {
        backend.advance_move().await?;
        let mut tx = physical::begin(&backend).await?;
        successor = moves::handoff_jobs(handoff.unwrap())
            .fetch_optional(&mut *tx)
            .await?
            .filter(|id| *id != job);
        let state = moves::job(job).fetch_one(&mut *tx).await?.5;
        tx.commit().await?;
        if successor.is_some() {
            break;
        }
        if !matches!(state.as_str(), "cancelled" | "completed") {
            next_move(&backend, job).await?;
        }
        sync(true).await?;
    }
    let next = successor.context("automatic drain never acquired another spare")?;
    assert!(backend.move_live(next, from, spare).await?);
    sync(true).await?;
    for _ in &pieces {
        next_move(&backend, next).await?;
        let mut tx = physical::begin(&backend).await?;
        let id = moves::transfer_task(from)
            .fetch_optional(&mut *tx)
            .await?
            .context("no shard queued for the new disk")?;
        tx.commit().await?;
        copy(id).await?;
    }
    next_move(&backend, next).await?;
    sync(true).await?;
    let current = backend.placement_snapshot(cluster.id).await?.0;
    assert_eq!(current.manifest.groups[0].members, vec![spare]);
    for (m, text) in pieces.iter().zip(names) {
        let live = ctl
            .read_window(m.header.operation, 0, 1)
            .await?
            .pop()
            .unwrap();
        assert_eq!(live.header.media, spare);
        let dest = ctl.read(&live, 0, live.header.shard_bytes).await?;
        assert_eq!(
            pool.read(dest, ctl.clone())
                .await?
                .map_ok(|b| b.to_vec())
                .try_concat()
                .await?,
            text.as_bytes()
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn damaged_retired_primaries_release_the_old_disk() -> Result<()> {
    use super::super::{
        queries::{storage_move as moves, storage_repair},
        storage_payload::tests::next_move,
    };
    use crate::{
        authorization::Principal,
        model::storage_cluster::{MoveInput, StorageClusters},
        storage::native::replication::Worker,
    };
    use futures_util::TryStreamExt;
    let ((backend, cluster, nodes, secrets), ctl, pool, pieces) =
        replacement_objects(&["healthy replacement"], 0).await?;
    let key = &secrets.credential_key;
    let h = &pieces[0].header;
    let target = nodes[1].announcement()?.media.media_id;
    let job = backend
        .start_move(
            &Principal::Local,
            cluster.id,
            MoveInput {
                revision: cluster.revision,
                source: h.media,
                target: Some(target),
                bytes_per_second: None,
            },
        )
        .await?;
    sync_handoff_members(&backend, &nodes, key).await?;
    next_move(&backend, job.id).await?;
    let p = ctl
        .next_fill(h.fragment)
        .await?
        .context("no primary replacement")?;
    std::sync::Arc::new(Worker::Local {
        control: ctl.clone(),
        plan: p.clone(),
    })
    .execute(&pool, &p)
    .await?;
    next_move(&backend, job.id).await?;
    sync_handoff_members(&backend, &nodes, key).await?;
    let root = &nodes[0].disk().root;
    let path = root.join(h.area.path(h.fragment));
    let bytes = std::fs::read(&path)?[..37].to_vec();
    std::fs::write(&path, &bytes)?;
    ctl.reclaim(h.namespace, h.operation, h.area, &pool).await?;
    assert_eq!(std::fs::read(&path)?, bytes);
    let mut tx = physical::begin(&backend).await?;
    storage_repair::test_expire(h.operation)
        .execute(&mut *tx)
        .await?;
    q::test_expire_protection(h.operation)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    ensure!(
        ctl.reclaim(h.namespace, h.operation, h.area, &pool).await?,
        "damaged retired primary still blocks collection"
    );
    assert!(!path.exists());
    let mut files = std::fs::read_dir(root.join("quarantine"))?;
    assert_eq!(
        std::fs::read(
            files
                .next()
                .context("missing quarantine incident")??
                .path()
                .join(path.file_name().unwrap())
        )?,
        bytes
    );
    for _ in 0..3 {
        next_move(&backend, job.id).await?;
        let mut tx = physical::begin(&backend).await?;
        if moves::job(job.id).fetch_one(&mut *tx).await?.5 == "completed" {
            break;
        }
    }
    let mut tx = physical::begin(&backend).await?;
    assert_eq!(moves::job(job.id).fetch_one(&mut *tx).await?.5, "completed");
    assert_eq!(moves::status(h.media).fetch_one(&mut *tx).await?.1, 0);
    tx.commit().await?;
    let m = ctl.read_window(h.operation, 0, 1).await?.pop().unwrap();
    assert_eq!(m.header.media, target);
    let dest = ctl.read(&m, 0, m.header.shard_bytes).await?;
    assert_eq!(
        pool.read(dest, ctl)
            .await?
            .map_ok(|b| b.to_vec())
            .try_concat()
            .await?,
        b"healthy replacement"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn offline_last_receipts_preserve_the_source() -> Result<()> {
    finish_failed_drain(FailedDrain::Last).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn full_primary_targets_can_finish_their_last_shard() -> Result<()> {
    finish_failed_drain(FailedDrain::Full).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn drains_redirect_with_both_disks_offline() -> Result<()> {
    finish_failed_drain(FailedDrain::Both).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn drains_redirect_when_rollback_loses_its_target() -> Result<()> {
    finish_failed_drain(FailedDrain::LoseRollback).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn interrupted_rollbacks_count_retired_target_files() -> Result<()> {
    finish_failed_drain(FailedDrain::CancelReturned).await
}

#[derive(PartialEq)]
enum FailedDrain {
    Last,
    Full,
    Both,
    LoseRollback,
    CancelReturned,
}

async fn finish_failed_drain(case: FailedDrain) -> Result<()> {
    use super::super::{
        queries::{storage_move as moves, storage_repair},
        storage_payload::tests::next_move,
    };
    use crate::{
        authorization::Principal,
        model::{
            cluster::NodeSessions,
            node::{HandoffAction, HandoffInput, NodeReport},
            storage_cluster::StorageClusters,
        },
        storage::native::replication::Worker,
    };
    use futures_util::TryStreamExt;
    let mirror = matches!(case, FailedDrain::Both | FailedDrain::LoseRollback);
    let names: &[&str] = if matches!(case, FailedDrain::Last | FailedDrain::Full) {
        &["last acknowledged shard"]
    } else {
        &["first acknowledged shard", "still on source"]
    };
    let ((backend, cluster, nodes, secrets), ctl, pool, pieces) =
        replacement_objects(names, u16::from(mirror)).await?;
    let key = &secrets.credential_key;
    let source = pieces[0].header.media;
    let mut media = Vec::new();
    for n in &nodes {
        media.push(n.announcement()?.media.media_id);
    }
    let drain = backend
        .handoff(
            &Principal::Local,
            nodes[0].state.node_id,
            Some(HandoffInput {
                revision: 0,
                action: HandoffAction::Prepare,
            }),
        )
        .await?;
    let owner = drain.operation.unwrap();
    backend.advance_move().await?;
    let mut tx = physical::begin(&backend).await?;
    let job = moves::handoff_jobs(owner).fetch_one(&mut *tx).await?;
    let dest = moves::job(job).fetch_one(&mut *tx).await?.4;
    tx.commit().await?;
    let di = media.iter().position(|id| *id == dest).unwrap();
    let spare = *media
        .iter()
        .skip(usize::from(mirror) + 1)
        .find(|id| **id != dest)
        .unwrap();
    let full = matches!(case, FailedDrain::Full | FailedDrain::CancelReturned);
    let sync = async |lost_source: bool, failed: bool| -> Result<()> {
        for (i, n) in nodes.iter().enumerate() {
            if (i == 0 && lost_source) || (i == di && failed && !full) {
                continue;
            }
            sync_handoff_members(&backend, std::slice::from_ref(n), key).await?;
            if i == di && failed && full {
                let mut a = n.announcement()?;
                a.capacity.available_bytes = 0;
                n.apply(backend.announce(&n.state, key, n.run, a).await?)
                    .await?;
            }
        }
        Ok(())
    };
    let expire = async |op| -> Result<()> {
        let mut tx = physical::begin(&backend).await?;
        storage_repair::test_expire(op).execute(&mut *tx).await?;
        q::test_expire_protection(op).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    };
    let copy = async |id| -> Result<()> {
        let plan = ctl
            .next_fill(id)
            .await?
            .context("missing scheduled shard")?;
        std::sync::Arc::new(Worker::Local {
            control: ctl.clone(),
            plan: plan.clone(),
        })
        .execute(&pool, &plan)
        .await
    };
    let h = &pieces[0].header;
    sync(false, false).await?;
    next_move(&backend, job).await?;
    copy(h.fragment).await?;
    let installed = ctl
        .read_window(h.operation, 0, 1)
        .await?
        .into_iter()
        .find(|m| m.header.media == dest)
        .context("first target never received the shard")?;
    if !full {
        nodes[di].set_connected(false);
        backend
            .close_session(&nodes[di].state, key, nodes[di].run)
            .await?;
    }
    let mut lost_source = case == FailedDrain::Both;
    if lost_source {
        nodes[0].set_connected(false);
        backend
            .close_session(&nodes[0].state, key, nodes[0].run)
            .await?;
    }
    sync(lost_source, true).await?;
    if case == FailedDrain::Last {
        expire(h.operation).await?;
        ctl.reclaim(h.namespace, h.operation, h.area, &pool).await?;
        ensure!(
            nodes[0].disk().root.join(h.area.path(h.fragment)).is_file(),
            "source was collected before the slot switched"
        );
    }
    next_move(&backend, job).await?;
    let current = backend.placement_snapshot(cluster.id).await?.0;
    if case == FailedDrain::Full {
        assert!(current.manifest.groups[0].members.contains(&dest));
        return Ok(());
    }
    ensure!(
        current.manifest.groups[0].members.contains(&source),
        "the lost target was activated"
    );
    sync(lost_source, true).await?;
    if case == FailedDrain::LoseRollback {
        nodes[0].set_connected(false);
        backend
            .close_session(&nodes[0].state, key, nodes[0].run)
            .await?;
        lost_source = true;
        next_move(&backend, job).await?;
    }
    if !lost_source {
        next_move(&backend, job).await?;
        copy(installed.header.fragment)
            .await
            .context("restoring the source's retained shard")?;
        if case == FailedDrain::CancelReturned {
            backend
                .handoff(
                    &Principal::Local,
                    nodes[0].state.node_id,
                    Some(HandoffInput {
                        revision: drain.revision,
                        action: HandoffAction::Cancel,
                    }),
                )
                .await?;
            next_move(&backend, job).await?;
            sync(false, true).await?;
            let node = &nodes[di];
            let pending = backend
                .handoff(
                    &Principal::Local,
                    node.state.node_id,
                    Some(HandoffInput {
                        revision: 0,
                        action: HandoffAction::Prepare,
                    }),
                )
                .await?;
            ensure!(
                pending.storage.as_ref().unwrap().pending_removals > 0,
                "retired returning shard was missing from the disk's blockers"
            );
            let report = async |sequence| -> Result<()> {
                backend.report_session(&node.state,key,node.run,&NodeReport{boot_id:node.run.boot,sequence,sampled_at:chrono::Utc::now(),metadata:None,status:serde_json::json!({"draining":true,"handoff_reconciled":true,"handoff_revision":pending.revision,"storage_admission_closed":true,"storage_streams":0})},0).await?;
                Ok(())
            };
            report(1).await?;
            assert_eq!(
                backend
                    .handoff(&Principal::Local, node.state.node_id, None)
                    .await?
                    .state,
                "preparing"
            );
            expire(h.operation).await?;
            ctl.reclaim(h.namespace, h.operation, h.area, &pool).await?;
            assert!(
                !node
                    .disk()
                    .root
                    .join(h.area.path(installed.header.fragment))
                    .exists()
            );
            report(2).await?;
            assert_eq!(
                backend
                    .handoff(&Principal::Local, node.state.node_id, None)
                    .await?
                    .state,
                "offline_ready"
            );
            return Ok(());
        }
    }
    let mut successor = None;
    for _ in 0..10 {
        sync(lost_source, true).await?;
        backend.advance_move().await?;
        let mut tx = physical::begin(&backend).await?;
        successor = moves::handoff_jobs(owner)
            .fetch_all(&mut *tx)
            .await?
            .into_iter()
            .find(|id| *id != job);
        let state = moves::job(job).fetch_one(&mut *tx).await?.5;
        tx.commit().await?;
        if successor.is_some() {
            break;
        }
        if !matches!(state.as_str(), "cancelled" | "completed") {
            next_move(&backend, job).await?;
        }
    }
    let next = successor.context("no alternate disk was scheduled")?;
    assert!(backend.move_live(next, source, spare).await?);
    sync(lost_source, true).await?;
    for m in &pieces {
        next_move(&backend, next).await?;
        let previous = ctl
            .read_window(m.header.operation, 0, 1)
            .await?
            .into_iter()
            .find(|x| x.header.copy == m.header.copy)
            .unwrap();
        copy(previous.header.fragment)
            .await
            .context("copying the slot to the alternate disk")?;
    }
    next_move(&backend, next).await?;
    sync(lost_source, true).await?;
    assert!(
        backend
            .placement_snapshot(cluster.id)
            .await?
            .0
            .manifest
            .groups[0]
            .members
            .contains(&spare)
    );
    for (m, expected) in pieces.iter().zip(names) {
        let final_piece = ctl
            .read_window(m.header.operation, 0, 1)
            .await?
            .into_iter()
            .find(|x| x.header.media == spare)
            .context("new slot lacks a confirmed shard")?;
        let d = ctl
            .read(&final_piece, 0, final_piece.header.shard_bytes)
            .await?;
        assert_eq!(
            pool.read(d, ctl.clone())
                .await?
                .map_ok(|b| b.to_vec())
                .try_concat()
                .await?,
            expected.as_bytes()
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn idle_controls_can_collect_an_old_primary_immediately() -> Result<()> {
    use super::super::{queries::storage_repair, storage_payload::tests::next_move};
    let (fixture, ctl, pool, rows) =
        Box::pin(replacement_objects(&["ready to collect"], 0)).await?;
    let (backend, _, _, _) = &fixture;
    let h = &rows[0].header;
    let job = Box::pin(begin_test_replacement(&fixture, 0, 1)).await?;
    Box::pin(run_test_fill(&ctl, &pool, h.fragment)).await?;
    Box::pin(next_move(backend, job)).await?;
    let mut tx = physical::begin(backend).await?;
    storage_repair::test_expire(h.operation)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Box::pin(collect_without_a_busy_control(backend, job, h.operation)).await?;
    ensure!(ctl.reclaim(h.namespace, h.operation, h.area, &pool).await?);
    Ok(())
}

async fn collect_without_a_busy_control(
    backend: &Backend,
    job: Uuid,
    operation: Uuid,
) -> Result<()> {
    use super::super::queries::storage_move as moves;
    use crate::model::storage_cluster::{MoveStep, StorageClusters};
    let mut tx = physical::begin(backend).await?;
    moves::checked(job, 0).execute(&mut *tx).await?;
    tx.commit().await?;
    ensure!(matches!(
        backend.next_move_step(false).await?,
        Some(MoveStep::Advanced)
    ));
    ensure!(backend.next_move_step(false).await?.is_none());
    ensure!(backend.poll_move(true, &[operation]).await?.is_none());
    // A second scheduler has a slot now. No lease is expired or clock advanced between polls.
    ensure!(
        matches!(backend.next_move_step(true).await?, Some(MoveStep::Collect { operation: op, .. }) if op == operation),
        "busy control withheld collection from an idle control"
    );
    ensure!(backend.next_move_step(true).await?.is_none());
    Ok(())
}

async fn run_test_fill(
    ctl: &std::sync::Arc<crate::storage::native::control::Control>,
    pool: &crate::storage::native::transport::Pool,
    id: Uuid,
) -> Result<()> {
    let plan = ctl
        .next_fill(id)
        .await?
        .context("missing scheduled shard")?;
    std::sync::Arc::new(crate::storage::native::replication::Worker::Local {
        control: ctl.clone(),
        plan: plan.clone(),
    })
    .execute(pool, &plan)
    .await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn damaged_replacements_keep_and_restore_the_retired_shard() -> Result<()> {
    use super::super::{queries::storage_repair, storage_payload::tests::next_move};
    use crate::{
        authorization::Principal,
        model::{
            storage_cluster::{MoveInput, StorageClusters},
            storage_repair::{Inspection, Repairs},
        },
    };
    use futures_util::TryStreamExt;
    let ((backend, cluster, nodes, secrets), ctl, pool, pieces) =
        replacement_objects(&["single durable copy"], 0).await?;
    let h = &pieces[0].header;
    let target = nodes[1].announcement()?.media.media_id;
    let job = backend
        .start_move(
            &Principal::Local,
            cluster.id,
            MoveInput {
                source: h.media,
                target: Some(target),
                revision: cluster.revision,
                bytes_per_second: None,
            },
        )
        .await?;
    let sync = || sync_handoff_members(&backend, &nodes, &secrets.credential_key);
    sync().await?;
    next_move(&backend, job.id).await?;
    run_test_fill(&ctl, &pool, h.fragment).await?;
    next_move(&backend, job.id).await?;
    sync().await?;
    let moved = ctl
        .read_window(h.operation, 0, 1)
        .await?
        .pop()
        .unwrap()
        .header;
    assert_eq!(moved.media, target);
    std::fs::write(
        nodes[1].disk().root.join(moved.area.path(moved.fragment)),
        b"truncated",
    )?;
    backend
        .request_repair(&Principal::Local, cluster.id, moved.fragment)
        .await?;
    backend
        .prepare_repair(moved.fragment, Some(Inspection::Checked(true)))
        .await?;
    assert!(ctl.read_window(h.operation, 0, 1).await?.is_empty());
    let mut tx = physical::begin(&backend).await?;
    storage_repair::test_expire(h.operation)
        .execute(&mut *tx)
        .await?;
    q::test_expire_protection(h.operation)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    ctl.reclaim(h.namespace, h.operation, h.area, &pool).await?;
    let original_file = nodes[0].disk().root.join(h.area.path(h.fragment));
    ensure!(
        original_file.is_file(),
        "GC deleted the last readable generation during an in-place repair"
    );
    run_test_fill(&ctl, &pool, moved.fragment).await?;
    let restored = ctl.read_window(h.operation, 0, 1).await?.pop().unwrap();
    assert_eq!(restored.header.generation, moved.generation + 1);
    let read = ctl.read(&restored, 0, restored.header.shard_bytes).await?;
    assert_eq!(
        pool.read(read, ctl.clone())
            .await?
            .map_ok(|b| b.to_vec())
            .try_concat()
            .await?,
        b"single durable copy"
    );
    let mut tx = physical::begin(&backend).await?;
    storage_repair::test_expire(h.operation)
        .execute(&mut *tx)
        .await?;
    q::test_expire_protection(h.operation)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    ctl.reclaim(h.namespace, h.operation, h.area, &pool).await?;
    if original_file.is_file() {
        // A status check between GC pages must leave the next retained receipt available for repair.
        assert!(!backend.repair(h.fragment).await?.collecting);
        ctl.reclaim(h.namespace, h.operation, h.area, &pool).await?;
    }
    assert!(!original_file.exists());
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn repairs_use_earlier_readable_generations() -> Result<()> {
    use super::super::storage_payload::tests::next_move;
    use crate::{
        authorization::Principal,
        model::{
            cluster::NodeSessions,
            storage_cluster::{Members, MoveInput, StorageClusters},
            storage_transfer::Action,
        },
        storage::native::{
            control::Control,
            replication::{Operation, Reply, Worker},
        },
    };
    use futures_util::TryStreamExt;
    use std::sync::Arc;
    let ((backend, cluster, mut nodes, secrets), ctl, pool, pieces) =
        replacement_objects(&["first generation"], 0).await?;
    let key = &secrets.credential_key;
    let extra = live_storage_member(&backend, key, Some("third-spare")).await?;
    backend
        .add_members(
            &Principal::Local,
            cluster.id,
            Members {
                revision: cluster.revision,
                media_ids: vec![extra.announcement()?.media.media_id],
            },
        )
        .await?;
    nodes.push(extra);
    let original = pieces[0].header.clone();
    let mut current = original.clone();
    for i in 1..=3 {
        if i == 3 {
            for n in &nodes[1..=2] {
                n.set_connected(false);
                backend.close_session(&n.state, key, n.run).await?;
            }
        }
        for (j, n) in nodes.iter().enumerate() {
            if i < 3 || j == 0 || j == 3 {
                sync_handoff_members(&backend, std::slice::from_ref(n), key).await?;
            }
        }
        let target = nodes[i].announcement()?.media.media_id;
        let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
        let job = backend
            .start_move(
                &Principal::Local,
                cluster.id,
                MoveInput {
                    source: current.media,
                    target: Some(target),
                    revision,
                    bytes_per_second: None,
                },
            )
            .await?;
        for (j, n) in nodes.iter().enumerate() {
            if i < 3 || j == 0 || j == 3 {
                sync_handoff_members(&backend, std::slice::from_ref(n), key).await?;
            }
        }
        next_move(&backend, job.id).await?;
        if i == 3 {
            let control = Arc::new(Control::new(
                backend.clone(),
                backend.clone(),
                secrets.clone(),
            ));
            let p = control
                .next_fill(current.fragment)
                .await?
                .context("missing third move")?;
            let Reply::Window { sources, .. } = control
                .replicate(&p, Operation::Window, i64::MAX)
                .await
                .context("no readable earlier generation was offered")?
            else {
                anyhow::bail!("no third replacement window")
            };
            let kept=sources.iter().find(|d|matches!(&d.authorization.grant.action,Action::Read{receipt,..} if receipt.header==original)).context("missing earlier generation on the original disk")?;
            control.renew(&kept.authorization).await?;
            Arc::new(Worker::Local {
                control: control.clone(),
                plan: p.clone(),
            })
            .execute(&pool, &p)
            .await?;
        } else {
            run_test_fill(&ctl, &pool, current.fragment).await?;
        }
        let next = ctl
            .read_window(original.operation, 0, 1)
            .await?
            .pop()
            .unwrap()
            .header;
        assert_eq!(
            (next.media, next.generation),
            (target, current.generation + 1)
        );
        current = next;
        next_move(&backend, job.id).await?;
    }
    sync_handoff_members(&backend, &nodes[3..], key).await?;
    let row = ctl
        .read_window(original.operation, 0, 1)
        .await?
        .pop()
        .unwrap();
    let d = ctl.read(&row, 0, row.header.shard_bytes).await?;
    assert_eq!(
        pool.read(d, ctl)
            .await?
            .map_ok(|b| b.to_vec())
            .try_concat()
            .await?,
        b"first generation"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn drain_targets_check_stripes_already_on_another_disk() -> Result<()> {
    use super::super::{
        queries::{storage_move as moves, storage_repair},
        storage_payload::tests::next_move,
    };
    use crate::{
        authorization::Principal,
        model::{
            cluster::NodeSessions,
            node::{HandoffAction, HandoffInput, NodeReport},
            storage_cluster::{Members, MoveInput, StorageClusters},
            storage_repair::Repairs,
        },
        storage::native::{control::Control, transport::Pool},
    };
    use std::sync::Arc;
    let ((backend, cluster, mut nodes, secrets), ns, op) = interrupted_primary_handoff().await?;
    let key = &secrets.credential_key;
    let ctl = Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let pool = Pool::new(std::time::Duration::from_secs(15));
    let principal = Principal::Local;
    let source = nodes[1].announcement()?.media.media_id;
    let node = nodes[1].state.node_id;
    let owner = backend
        .handoff(
            &principal,
            node,
            Some(HandoffInput {
                revision: 0,
                action: HandoffAction::Prepare,
            }),
        )
        .await?;
    backend.advance_move().await?;
    let job = {
        let mut tx = physical::begin(&backend).await?;
        moves::handoff_jobs(owner.operation.unwrap())
            .fetch_one(&mut *tx)
            .await?
    };
    let first_target = nodes[4].announcement()?.media.media_id;
    assert!(backend.move_live(job, source, first_target).await?);
    sync_handoff_members(&backend, &nodes, key).await?;
    let piece = ctl
        .read_window(op, 0, 1)
        .await?
        .into_iter()
        .find(|m| m.header.media == source)
        .unwrap();
    backend
        .request_repair(&principal, cluster.id, piece.header.fragment)
        .await?;
    run_test_fill(&ctl, &pool, piece.header.fragment).await?;
    let cancelled = backend
        .handoff(
            &principal,
            node,
            Some(HandoffInput {
                revision: owner.revision,
                action: HandoffAction::Cancel,
            }),
        )
        .await?;
    sync_handoff_members(&backend, &nodes, key).await?;
    let mut tx = physical::begin(&backend).await?;
    storage_repair::test_expire(op).execute(&mut *tx).await?;
    q::test_expire_protection(op).execute(&mut *tx).await?;
    tx.commit().await?;
    ctl.reclaim(ns, op, Area::Blocks, &pool).await?;
    next_move(&backend, job).await?;
    backend.report_session(&nodes[1].state,key,nodes[1].run,&NodeReport{
        boot_id:nodes[1].run.boot,sequence:1,sampled_at:chrono::Utc::now(),metadata:None,
        status:serde_json::json!({"draining":true,"handoff_reconciled":true,"handoff_revision":cancelled.revision})
    },0).await?;
    let serving = backend.handoff(&principal, node, None).await?;
    assert_eq!(serving.state, "serving");
    let good = live_storage_member(&backend, key, Some("third-independent-rack")).await?;
    let good_media = good.announcement()?.media.media_id;
    let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
    let added = backend
        .add_members(
            &principal,
            cluster.id,
            Members {
                revision,
                media_ids: vec![good_media],
            },
        )
        .await?;
    nodes.push(good);
    sync_handoff_members(&backend, &nodes, key).await?;
    let bad = nodes[3].announcement()?.media.media_id;
    assert_eq!(nodes[2].storage_group, nodes[3].storage_group);
    assert!(
        ctl.read_window(op, 0, 1)
            .await?
            .iter()
            .all(|m| m.header.media != source)
    );
    let named = backend
        .start_move(
            &principal,
            cluster.id,
            MoveInput {
                revision: added.revision,
                source,
                target: Some(bad),
                bytes_per_second: None,
            },
        )
        .await;
    ensure!(
        named.is_err(),
        "accepted a disk in the failure domain of a stranded stripe's peer"
    );
    for i in [2, 4, 5] {
        let n = &nodes[i];
        let mut a = n.announcement()?;
        a.capacity.available_bytes = if i == 5 { 2 * 1024 * 1024 } else { 0 };
        n.apply(backend.announce(&n.state, key, n.run, a).await?)
            .await?;
    }
    let again = backend
        .handoff(
            &principal,
            node,
            Some(HandoffInput {
                revision: serving.revision,
                action: HandoffAction::Prepare,
            }),
        )
        .await?;
    backend.advance_move().await?;
    let next = {
        let mut tx = physical::begin(&backend).await?;
        moves::handoff_jobs(again.operation.unwrap())
            .fetch_one(&mut *tx)
            .await?
    };
    ensure!(
        backend.move_live(next, source, good_media).await?,
        "automatic selection picked a conflicting disk"
    );
    sync_handoff_members(&backend, &nodes, key).await?;
    next_move(&backend, next).await?;
    let old = ctl
        .read_window(op, 0, 1)
        .await?
        .into_iter()
        .find(|m| m.header.media == first_target)
        .unwrap();
    run_test_fill(&ctl, &pool, old.header.fragment).await?;
    assert!(
        ctl.read_window(op, 0, 1)
            .await?
            .iter()
            .any(|m| m.header.media == good_media)
    );
    Ok(())
}

async fn begin_test_replacement(
    fixture: &LiveFixture,
    source: usize,
    target: usize,
) -> Result<Uuid> {
    use crate::{
        authorization::Principal,
        model::storage_cluster::{MoveInput, StorageClusters},
    };
    let (backend, cluster, nodes, secrets) = fixture;
    let key = &secrets.credential_key;
    let to = &nodes[target];
    let from = &nodes[source];
    for node in [from, to] {
        sync_handoff_members(backend, std::slice::from_ref(node), key).await?;
    }
    let job = backend
        .start_move(
            &Principal::Local,
            cluster.id,
            MoveInput {
                source: from.announcement()?.media.media_id,
                target: Some(to.announcement()?.media.media_id),
                revision: backend.placement_snapshot(cluster.id).await?.0.revision,
                bytes_per_second: None,
            },
        )
        .await?;
    for node in [from, to] {
        sync_handoff_members(backend, std::slice::from_ref(node), key).await?;
    }
    super::super::storage_payload::tests::next_move(backend, job.id).await?;
    Ok(job.id)
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn full_disks_keep_confirmed_damage() -> Result<()> {
    retained_shard_after_failure(true).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn failed_deletions_release_retained_shards() -> Result<()> {
    retained_shard_after_failure(false).await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and a fault directory"]
async fn retirement_records_a_missing_source_after_losing_its_lease() -> Result<()> {
    use super::super::{queries::storage_repair, storage_payload::tests::next_move};
    use crate::model::{cluster::NodeSessions, storage_repair::Repairs};
    let (fixture, ctl, pool, pieces) = replacement_objects(&["interrupted removal"], 0).await?;
    let (backend, _, nodes, secrets) = &fixture;
    let h = &pieces[0].header;
    let job = begin_test_replacement(&fixture, 0, 1).await?;
    run_test_fill(&ctl, &pool, h.fragment).await?;
    next_move(backend, job).await?;
    sync_handoff_members(backend, nodes, &secrets.credential_key).await?;
    let mut tx = physical::begin(backend).await?;
    storage_repair::test_expire(h.operation)
        .execute(&mut *tx)
        .await?;
    q::test_expire_protection(h.operation)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;

    let barrier = tempfile::Builder::new()
        .prefix("storage-fragment-removed")
        .rand_bytes(0)
        .tempfile_in(std::env::var("MOKYU_TEST_FAULT_DIR")?)?;
    let hit = barrier.path().with_extension("hit");
    let pending = ctl.reclaim(h.namespace, h.operation, h.area, &pool);
    let takeover = async {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !hit.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await?;
        ensure!(!nodes[0].disk().root.join(h.area.path(h.fragment)).exists());
        let mut tx = physical::begin(backend).await?;
        physical::start_collection(h.operation, Uuid::now_v7(), -1_000_000)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok::<(), anyhow::Error>(())
    };
    let (removed, ()) = tokio::time::timeout(std::time::Duration::from_secs(18), async {
        tokio::try_join!(pending, takeover)
    })
    .await??;
    ensure!(!removed && !backend.repair(h.fragment).await?.original_removed);
    drop(barrier);
    nodes[1].set_connected(false);
    backend
        .close_session(&nodes[1].state, &secrets.credential_key, nodes[1].run)
        .await?;
    ensure!(
        ctl.reclaim(h.namespace, h.operation, h.area, &pool).await?,
        "an absent source still required a live witness"
    );
    ensure!(backend.repair(h.fragment).await?.original_removed);
    Ok(())
}

async fn retained_shard_after_failure(full: bool) -> Result<()> {
    use super::super::{queries::storage_repair, storage_payload::tests::next_move};
    use crate::{
        authorization::Principal,
        model::{storage_cluster::StorageClusters, storage_repair::Repairs},
    };
    use futures_util::TryStreamExt;
    let (fixture, ctl, pool, pieces) = replacement_objects(&["recoverable"], 0).await?;
    let (backend, cluster, nodes, secrets) = &fixture;
    let h = &pieces[0].header;
    let job = begin_test_replacement(&fixture, 0, 1).await?;
    run_test_fill(&ctl, &pool, h.fragment).await?;
    next_move(backend, job).await?;
    sync_handoff_members(backend, nodes, &secrets.credential_key).await?;
    let moved = ctl
        .read_window(h.operation, 0, 1)
        .await?
        .pop()
        .unwrap()
        .header;
    let old_file = nodes[0].disk().root.join(h.area.path(h.fragment));
    let expire_readers = async || -> Result<()> {
        let mut tx = physical::begin(backend).await?;
        storage_repair::test_expire(h.operation)
            .execute(&mut *tx)
            .await?;
        q::test_expire_protection(h.operation)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    };
    if full {
        let mut report = nodes[1].announcement()?;
        report.capacity.available_bytes = 0;
        nodes[1]
            .apply(
                backend
                    .announce(
                        &nodes[1].state,
                        &secrets.credential_key,
                        nodes[1].run,
                        report,
                    )
                    .await?,
            )
            .await?;
    } else {
        expire_readers().await?;
        nodes[0].set_connected(false);
        assert!(!ctl.reclaim(h.namespace, h.operation, h.area, &pool).await?);
        let old = backend.repair(h.fragment).await?;
        assert!(old.collecting && !old.original_removed && old_file.is_file());
        nodes[0].set_connected(true);
    }
    std::fs::remove_file(nodes[1].disk().root.join(moved.area.path(moved.fragment)))?;
    backend
        .request_repair(&Principal::Local, cluster.id, moved.fragment)
        .await?;
    // Either allocation or the outstanding delete grant prevents an immediate repair.
    ensure!(
        run_test_fill(&ctl, &pool, moved.fragment).await.is_err(),
        "repair unexpectedly finished"
    );
    if full {
        ensure!(
            ctl.read_window(h.operation, 0, 1).await?.is_empty(),
            "full disk lost its confirmed integrity failure"
        );
        expire_readers().await?;
        ctl.reclaim(h.namespace, h.operation, h.area, &pool).await?;
        ensure!(
            old_file.is_file(),
            "collection removed the last readable generation"
        );
        sync_handoff_members(backend, &nodes[1..2], &secrets.credential_key).await?;
    } else {
        let old = backend.repair(h.fragment).await?;
        assert!(old.collecting && !old.original_removed && old_file.is_file());
        // No successful deletion was acknowledged. Until its signed lease expires this file must stay ineligible.
        ensure!(
            backend
                .resume_repair(
                    h.fragment,
                    chrono::Utc::now().timestamp_micros() + 30_000_000
                )
                .await
                .is_err(),
            "delete and read leases overlapped"
        );
        let remaining = (old.protected_until - chrono::Utc::now().timestamp_micros()).max(0) as u64;
        ensure!(remaining <= 61_000_000, "unexpected delete lease duration");
        tokio::time::sleep(std::time::Duration::from_micros(remaining + 10_000)).await;
        sync_handoff_members(backend, nodes, &secrets.credential_key).await?;
    }
    run_test_fill(&ctl, &pool, moved.fragment)
        .await
        .context("failed to recover the retained shard after the obstruction cleared")?;
    let restored = ctl.read_window(h.operation, 0, 1).await?.pop().unwrap();
    assert_eq!(restored.header.generation, moved.generation + 1);
    let read = ctl.read(&restored, 0, restored.header.shard_bytes).await?;
    assert_eq!(
        pool.read(read, ctl)
            .await?
            .map_ok(|b| b.to_vec())
            .try_concat()
            .await?,
        b"recoverable"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn repair_pages_reach_older_files_on_the_same_disk() -> Result<()> {
    use super::super::storage_payload::tests::next_move;
    use crate::{
        authorization::Principal,
        model::{
            cluster::NodeSessions,
            storage_cluster::{Members, StorageClusters},
            storage_repair::Repairs,
        },
    };
    use futures_util::TryStreamExt;
    let (mut fixture, ctl, pool, pieces) =
        replacement_objects(&["intact first generation", "second file"], 0).await?;
    let first = &pieces[0].header;
    let job = begin_test_replacement(&fixture, 0, 1).await?;
    run_test_fill(&ctl, &pool, first.fragment).await?;
    let (backend, cluster, nodes, secrets) = &mut fixture;
    let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
    backend
        .move_state(&Principal::Local, cluster.id, job, revision, "cancel")
        .await?;
    let key = &secrets.credential_key;
    sync_handoff_members(backend, nodes, key).await?;
    next_move(backend, job).await?;
    let latest = async |op| -> Result<Header> {
        Ok(ctl
            .read_window(op, 0, 1)
            .await?
            .pop()
            .context("missing published shard")?
            .header)
    };
    run_test_fill(&ctl, &pool, latest(first.operation).await?.fragment).await?;
    next_move(backend, job).await?;
    let returned = latest(first.operation).await?;
    assert_eq!(
        (returned.media, returned.generation),
        (first.media, first.generation + 2)
    );

    // Keep 33 real retired generations. Only the first file on the original medium will survive.
    let mut new_media = Vec::new();
    for i in 3..=32 {
        let spare = live_storage_member(backend, key, Some(&format!("spare-{i}"))).await?;
        new_media.push(spare.announcement()?.media.media_id);
        nodes.push(spare);
    }
    let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
    backend
        .add_members(
            &Principal::Local,
            cluster.id,
            Members {
                revision,
                media_ids: new_media,
            },
        )
        .await?;
    let mut current = returned.clone();
    let mut second = pieces[1].header.clone();
    for target in 2..=32 {
        if target % 8 == 0 {
            for node in &fixture.2 {
                let key = &fixture.3.credential_key;
                let session = fixture.0.sync_node(&node.state, key, node.run).await?;
                fixture
                    .0
                    .pulse_session(
                        &node.state,
                        key,
                        node.run,
                        session.epoch,
                        target as i64,
                        false,
                        Default::default(),
                    )
                    .await?;
            }
        }
        catch_up_repair_member(&fixture, target).await?;
        let job =
            begin_test_replacement(&fixture, if target == 2 { 0 } else { target - 1 }, target)
                .await?;
        run_test_fill(&ctl, &pool, current.fragment)
            .await
            .with_context(|| format!("moving first shard to disk {target}"))?;
        next_move(&fixture.0, job).await?;
        run_test_fill(&ctl, &pool, second.fragment)
            .await
            .with_context(|| format!("moving second shard to disk {target}"))?;
        next_move(&fixture.0, job).await?;
        current = latest(first.operation).await?;
        second = latest(second.operation).await?;
    }
    let (backend, cluster, nodes, secrets) = &fixture;
    let key = &secrets.credential_key;
    let last = nodes.last().unwrap();
    for node in &nodes[1..nodes.len() - 1] {
        node.set_connected(false);
        backend.close_session(&node.state, key, node.run).await?;
    }
    for i in [0, nodes.len() - 1] {
        nodes[i].set_connected(true);
        catch_up_repair_member(&fixture, i).await?;
    }
    assert_eq!(current.generation, first.generation + 33);
    std::fs::write(
        nodes[0]
            .disk()
            .root
            .join(returned.area.path(returned.fragment)),
        b"corrupt",
    )?;
    std::fs::remove_file(last.disk().root.join(current.area.path(current.fragment)))?;
    backend
        .request_repair(&Principal::Local, cluster.id, current.fragment)
        .await?;
    run_test_fill(&ctl, &pool, current.fragment)
        .await
        .context("repair missed an earlier readable file on the same disk")?;
    let mapping = ctl.read_window(first.operation, 0, 1).await?.pop().unwrap();
    assert_eq!(mapping.header.generation, current.generation + 1);
    let read = ctl.read(&mapping, 0, mapping.header.shard_bytes).await?;
    assert_eq!(
        pool.read(read, ctl)
            .await?
            .map_ok(|b| b.to_vec())
            .try_concat()
            .await?,
        b"intact first generation"
    );
    Ok(())
}

async fn catch_up_repair_member(fixture: &LiveFixture, index: usize) -> Result<()> {
    use crate::model::storage_cluster::StorageClusters;
    let (backend, _, nodes, secrets) = fixture;
    let node = &nodes[index];
    loop {
        let report = node.announcement()?;
        let through = report.history_after;
        let applied = report.manifest.as_ref().map(|m| m.revision);
        let reply = backend
            .announce(&node.state, &secrets.credential_key, node.run, report)
            .await?;
        let expected = reply
            .manifest
            .as_ref()
            .context("absent cluster manifest")?
            .revision;
        node.apply(reply).await?;
        if applied == Some(expected) {
            return Ok(());
        }
        let updated = node.announcement()?;
        ensure!(
            updated.history_after > through
                || updated
                    .manifest
                    .as_ref()
                    .is_some_and(|m| m.revision == expected),
            "member stopped advancing its layout history"
        );
    }
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn a_retired_mirror_can_repair_an_initial_shard() -> Result<()> {
    use super::super::storage_payload::tests::next_move;
    use crate::{
        authorization::Principal,
        model::{cluster::NodeSessions, storage_repair::Repairs},
        storage::native::replication::{Operation, Reply},
    };
    use futures_util::TryStreamExt;
    let (fixture, ctl, pool, pieces) =
        replacement_objects(&["unchanged mirror contents"], 1).await?;
    let (backend, cluster, nodes, secrets) = &fixture;
    let a = &pieces[0].header;
    let mirror = ctl
        .read_window(a.operation, 0, 1)
        .await?
        .into_iter()
        .find(|m| m.header.media != a.media)
        .context("mirror missing")?
        .header;
    let move_one = begin_test_replacement(&fixture, 0, 2).await?;
    run_test_fill(&ctl, &pool, a.fragment).await?;
    next_move(backend, move_one).await?;
    let moved = ctl
        .read_window(a.operation, 0, 1)
        .await?
        .into_iter()
        .find(|m| m.header.copy == a.copy)
        .unwrap()
        .header;
    let move_two = begin_test_replacement(&fixture, 2, 3).await?;
    run_test_fill(&ctl, &pool, moved.fragment).await?;
    next_move(backend, move_two).await?;
    sync_handoff_members(backend, nodes, &secrets.credential_key).await?;
    nodes[3].set_connected(false);
    backend
        .close_session(&nodes[3].state, &secrets.credential_key, nodes[3].run)
        .await?;
    std::fs::remove_file(nodes[1].disk().root.join(mirror.area.path(mirror.fragment)))?;
    backend
        .request_repair(&Principal::Local, cluster.id, mirror.fragment)
        .await?;
    let plan = ctl
        .next_fill(mirror.fragment)
        .await?
        .context("repair missing")?;
    let Reply::Window { sources, .. } = ctl
        .replicate(&plan, Operation::Checked { damaged: true }, i64::MAX)
        .await
        .context("missing retained read sources from the other mirror")?
    else {
        anyhow::bail!("expected a repair window")
    };
    assert_eq!(mirror.generation, 0);
    assert_eq!(moved.generation, 1);
    for header in [a, &moved] {
        let source = sources
            .iter()
            .find(|s| {
                s.authorization
                    .grant
                    .action
                    .read_range()
                    .is_some_and(|(r, _, _)| &r.header == header)
            })
            .context("missing verified mirror generation")?;
        ctl.renew(&source.authorization).await?;
    }
    nodes[0].set_connected(false);
    backend
        .close_session(&nodes[0].state, &secrets.credential_key, nodes[0].run)
        .await?;
    let file = nodes[2].disk().root.join(moved.area.path(moved.fragment));
    let good = std::fs::read(&file)?;
    std::fs::write(&file, b"bad mirror")?;
    assert!(run_test_fill(&ctl, &pool, mirror.fragment).await.is_err());
    assert_eq!(backend.repair(mirror.fragment).await?.state, "writing");
    std::fs::write(file, good)?;
    run_test_fill(&ctl, &pool, mirror.fragment).await?;
    let restored = ctl
        .read_window(a.operation, 0, 1)
        .await?
        .into_iter()
        .find(|m| m.header.media == mirror.media)
        .context("restored mirror missing")?;
    assert_eq!(restored.header.generation, mirror.generation + 1);
    let read = ctl.read(&restored, 0, restored.header.shard_bytes).await?;
    assert_eq!(
        pool.read(read, ctl)
            .await?
            .map_ok(|b| b.to_vec())
            .try_concat()
            .await?,
        b"unchanged mirror contents"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn cluster_health_follows_the_readable_shards() -> Result<()> {
    use super::super::storage_payload::tests::next_move;
    use crate::{
        authorization::Principal,
        model::{storage_cluster::StorageClusters, storage_repair::Repairs},
        storage::native::replication::Operation,
    };
    use futures_util::TryStreamExt;
    let (fixture, ctl, pool, pieces) = replacement_objects(&["still readable"], 0).await?;
    let (backend, cluster, nodes, secrets) = &fixture;
    let key = &secrets.credential_key;
    let h = &pieces[0].header;
    let samples = crate::model::storage_cluster::ProtectionSamples::default();
    let sample = || backend.sample_health(&Principal::Local, cluster.id, Some(&samples));
    let (first, second) = tokio::try_join!(sample(), sample())?;
    assert_eq!(first.checked_at, second.checked_at);
    assert_eq!(first.tracked, 1);
    let check = async |expected: bool| -> Result<()> {
        let health = backend.health(&Principal::Local, cluster.id).await?;
        let rows = ctl.read_window(h.operation, 0, 1).await?;
        assert_eq!(rows.len(), usize::from(expected));
        if let Some(row) = rows.first() {
            let read = ctl.read(row, 0, row.header.shard_bytes).await?;
            assert_eq!(
                pool.read(read, ctl.clone())
                    .await?
                    .map_ok(|b| b.to_vec())
                    .try_concat()
                    .await?,
                b"still readable"
            );
        }
        ensure!(
            health.tracked == 1
                && health.readable == i64::from(expected)
                && health.fully_protected == i64::from(expected)
                && health.complete_copies == Some(i64::from(expected))
                && (health.state != "incomplete") == expected,
            "cluster health disagrees with the current readable mapping"
        );
        assert_eq!(
            health.pending_bytes,
            if expected { 0 } else { h.total as i64 }
        );
        Ok(())
    };
    sync_handoff_members(backend, nodes, key).await?;
    check(true).await?;
    backend
        .request_repair(&Principal::Local, cluster.id, h.fragment)
        .await?;
    check(true)
        .await
        .context("queued verification hid a readable shard")?;
    run_test_fill(&ctl, &pool, h.fragment).await?;
    let job = begin_test_replacement(&fixture, 0, 1).await?;
    let plan = ctl.next_fill(h.fragment).await?.unwrap();
    ctl.replicate(&plan, Operation::Window, i64::MAX).await?;
    assert_eq!(backend.repair(h.fragment).await?.state, "writing");
    check(true)
        .await
        .context("cross-disk copying hid a readable source")?;
    run_test_fill(&ctl, &pool, h.fragment).await?;
    next_move(backend, job).await?;
    sync_handoff_members(backend, nodes, key).await?;
    let moved = ctl
        .read_window(h.operation, 0, 1)
        .await?
        .pop()
        .unwrap()
        .header;
    std::fs::remove_file(nodes[1].disk().root.join(moved.area.path(moved.fragment)))?;
    let mut report = nodes[1].announcement()?;
    report.capacity.available_bytes = 0;
    nodes[1]
        .apply(
            backend
                .announce(&nodes[1].state, key, nodes[1].run, report)
                .await?,
        )
        .await?;
    backend
        .request_repair(&Principal::Local, cluster.id, moved.fragment)
        .await?;
    assert!(run_test_fill(&ctl, &pool, moved.fragment).await.is_err());
    assert_eq!(backend.repair(moved.fragment).await?.state, "queued");
    check(false).await?;
    sync_handoff_members(backend, nodes, key).await?;
    backend.prepare_repair(moved.fragment, None).await?;
    assert_eq!(backend.repair(moved.fragment).await?.state, "writing");
    check(false).await?;
    run_test_fill(&ctl, &pool, moved.fragment).await?;
    check(true).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn ordinary_reads_protect_the_last_retired_shard() -> Result<()> {
    retired_primary_read(PrimaryRead::Corrupt).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn persistent_primary_io_errors_are_reported() -> Result<()> {
    retired_primary_read(PrimaryRead::Persistent).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn primary_retirement_keeps_earlier_ec_witnesses_live() -> Result<()> {
    Box::pin(slow_retirement_witnesses(WitnessDisk::Healthy)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn primary_retirement_keeps_the_original_after_a_witness_disappears() -> Result<()> {
    Box::pin(slow_retirement_witnesses(WitnessDisk::Missing)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn primary_retirement_rechecks_the_body_of_an_earlier_witness() -> Result<()> {
    Box::pin(slow_retirement_witnesses(WitnessDisk::Corrupt)).await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WitnessDisk {
    Healthy,
    Missing,
    Corrupt,
}

async fn slow_retirement_witnesses(first_disk: WitnessDisk) -> Result<()> {
    let lose_first = first_disk != WitnessDisk::Healthy;
    use crate::model::{
        cluster::NodeSessions, storage_cluster::Layout, storage_payload::StoragePayloads,
    };
    let layout = Layout {
        data_shards: 2,
        parity_shards: 1,
        extra_copies: 0,
        stripe_bytes: 65536,
    };
    let bytes = vec![42; 2 * 8 * crate::content::fragment::UNIT + 17];
    let (fixture, ctl, pool, pieces) = Box::pin(replacement_layout_objects(
        &["witness"],
        Some(&bytes),
        layout,
    ))
    .await?;
    let (backend, _, nodes, secrets) = &fixture;
    let key = &secrets.credential_key;
    let h = &pieces[0].header;
    let original = nodes[0].disk().root.join(h.area.path(h.fragment));
    begin_test_replacement(&fixture, 0, 3).await?;
    sync_handoff_members(backend, nodes, key).await?;
    Box::pin(run_test_fill(&ctl, &pool, h.fragment)).await?;
    nodes[3].set_connected(false);
    backend
        .close_session(&nodes[3].state, key, nodes[3].run)
        .await?;
    let expire_reads = async || -> Result<()> {
        let mut tx = physical::begin(backend).await?;
        super::super::queries::storage_repair::test_expire(h.operation)
            .execute(&mut *tx)
            .await?;
        q::test_expire_protection(h.operation)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    };
    expire_reads().await?;
    if !lose_first {
        use crate::model::storage_payload::CollectionPage;
        let operation = h.operation;
        let CollectionPage::Ready(_, old) = backend
            .claim_collection_page(operation, Uuid::now_v7())
            .await?
        else {
            anyhow::bail!("expected a collection lease");
        };
        assert!(matches!(
            backend
                .claim_collection_page(operation, Uuid::now_v7())
                .await?,
            CollectionPage::Pending
        ));
        let mut tx = physical::begin(backend).await?;
        physical::start_collection(operation, old.token, -1_000_000)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        let CollectionPage::Ready(_, new) = backend
            .claim_collection_page(operation, Uuid::now_v7())
            .await?
        else {
            anyhow::bail!("an expired collection lease blocked takeover");
        };
        assert_ne!(new.token, old.token);
        assert!(!backend.renew_collection(&old).await?);
        backend.release_collection(&old).await?;
        assert!(backend.renew_collection(&new).await?);
        backend.release_collection(&new).await?;
    }
    let rows = backend
        .reclaim_page(h.operation, false)
        .await?
        .context("missing retirement page")?;
    let row = rows
        .iter()
        .find(|r| r.header == *h)
        .context("missing physical retirement")?;
    let Some([first, last]) = row.witnesses.as_deref() else {
        anyhow::bail!("expected two EC witnesses")
    };
    ensure!(
        first.header.shard != h.shard
            && last.header.shard != h.shard
            && first.header.shard != last.header.shard
    );
    let file = |r: &Receipt| {
        let h = &r.header;
        nodes
            .iter()
            .find(|n| n.announcement().unwrap().media.media_id == h.media)
            .unwrap()
            .disk()
            .root
            .join(h.area.path(h.fragment))
    };
    let first_path = file(first);
    let last_path = file(last);
    let delay = last_path.with_added_extension("test-verify-delay");
    ensure!(last.header.leaves() >= 8);
    std::fs::write(&delay, (96_000 / last.header.leaves() + 1).to_string())?;
    let retained = std::fs::read(&first_path)?;
    let collector = crate::storage::native::control::Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    );
    let check = collector.reclaim(h.namespace, h.operation, h.area, &pool);
    let disturb = async {
        if lose_first {
            tokio::time::sleep(std::time::Duration::from_secs(12)).await;
            if first_disk == WitnessDisk::Missing {
                std::fs::remove_file(&first_path)?;
            } else {
                let mut corrupt = retained.clone();
                corrupt[fragment::HEADER_SIZE + fragment::UNIT / 2] ^= 1;
                std::fs::write(&first_path, corrupt)?;
            }
        } else {
            // Both the move scheduler's original delay and the first I/O lease elapse during this check.
            for seconds in [7, 28] {
                tokio::time::sleep(std::time::Duration::from_secs(seconds)).await;
                let probe = first_path.with_added_extension("test-eio-once");
                std::fs::write(&probe, b"")?;
                let start = tokio::time::Instant::now();
                let contender = tokio::time::timeout(
                    std::time::Duration::from_secs(3),
                    ctl.reclaim(h.namespace, h.operation, h.area, &pool),
                )
                .await;
                ensure!(
                    probe.exists(),
                    "the second control reopened the live witness"
                );
                ensure!(!contender.context("second control waited on witness I/O")??);
                std::fs::remove_file(probe)?;
                eprintln!(
                    "competing collection returned in {:?} without opening the witness",
                    start.elapsed()
                );
            }
        }
        Ok::<(), anyhow::Error>(())
    };
    let live: Vec<_> = nodes
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != 3)
        .map(|(_, n)| n)
        .collect();
    let (collected, ()) = tokio::select! {
        result = async { tokio::try_join!(check, disturb) } => result?,
        pulse = pulse_storage_members(backend, key, &live) => { pulse?; anyhow::bail!("storage heartbeat stopped"); }
    };
    ensure!(
        collected != lose_first && original.exists() == lose_first,
        "retirement ignored its current EC witnesses: collected={collected}, original exists={}, lost={lose_first}",
        original.exists()
    );
    std::fs::remove_file(delay)?;
    if lose_first {
        std::fs::write(first_path, retained)?;
        if ctl.next_fill(first.header.fragment).await?.is_some() {
            Box::pin(run_test_fill(&ctl, &pool, first.header.fragment)).await?;
        }
        // Repair may have read the retained primary. Its read lease must expire before removal.
        expire_reads().await?;
        // The first cursor page can contain only the repaired witness's own retired file.
        for _ in 0..3 {
            collector
                .reclaim(h.namespace, h.operation, h.area, &pool)
                .await?;
            if !original.exists() {
                break;
            }
        }
        ensure!(
            !original.exists(),
            "the recovered witnesses did not release the old primary"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn primary_retirement_verifies_an_unread_replacement() -> Result<()> {
    retired_primary_read(PrimaryRead::DuringCollection).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn a_primary_read_reopens_after_one_io_error() -> Result<()> {
    retired_primary_read(PrimaryRead::Transient).await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PrimaryRead {
    Corrupt,
    Persistent,
    DuringCollection,
    Transient,
}

async fn retired_primary_read(failure: PrimaryRead) -> Result<()> {
    use super::super::{queries::storage_repair, storage_payload::tests::next_move};
    use crate::{model::storage_repair::Repairs, storage::native::reader};
    use futures_util::TryStreamExt;
    let name = "ordinary read";
    let (fixture, ctl, pool, pieces) = replacement_objects(&[name], 0).await?;
    let (backend, _, nodes, secrets) = &fixture;
    let h = &pieces[0].header;
    let pool = std::sync::Arc::new(pool);
    let job = begin_test_replacement(&fixture, 0, 1).await?;
    run_test_fill(&ctl, &pool, h.fragment).await?;
    next_move(backend, job).await?;
    sync_handoff_members(backend, nodes, &secrets.credential_key).await?;
    let moved = ctl
        .read_window(h.operation, 0, 1)
        .await?
        .pop()
        .unwrap()
        .header;
    let read = async || -> Result<Vec<u8>> {
        let plan = ctl
            .plan_read(
                h.namespace,
                name,
                Some(h.operation),
                None,
                Some(0..h.length),
                None,
                chrono::Utc::now().timestamp_micros() + 70_000_000,
            )
            .await?;
        reader::read(pool.clone(), ctl.clone(), plan, 1)?
            .map_ok(|b| b.to_vec())
            .try_concat()
            .await
    };
    if failure == PrimaryRead::Corrupt {
        nodes[1].set_connected(false);
        assert!(read().await.is_err());
        nodes[1].set_connected(true);
        assert_eq!(read().await?, name.as_bytes());
    }
    let file = nodes[1].disk().root.join(moved.area.path(moved.fragment));
    match failure {
        PrimaryRead::Corrupt => nodes[1].corrupt(&moved, 0).await?,
        PrimaryRead::Transient => std::fs::write(file.with_extension("test-eio-once"), b"")?,
        _ => std::fs::write(file.with_extension("test-eio"), b"")?,
    }
    if failure == PrimaryRead::Transient {
        assert_eq!(read().await?, name.as_bytes());
        ensure!(!file.with_extension("test-eio-once").exists());
        ensure!(backend.repair(moved.fragment).await.is_err());
    } else if failure != PrimaryRead::DuringCollection {
        assert!(read().await.is_err());
        ensure!(
            backend
                .repair(moved.fragment)
                .await
                .is_ok_and(|r| r.damaged),
            "ordinary read did not record verified damage"
        );
    }
    let mut tx = physical::begin(backend).await?;
    storage_repair::test_expire(h.operation)
        .execute(&mut *tx)
        .await?;
    q::test_expire_protection(h.operation)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    let collected = ctl.reclaim(h.namespace, h.operation, h.area, &pool).await?;
    let old = nodes[0].disk().root.join(h.area.path(h.fragment));
    if failure == PrimaryRead::Transient {
        ensure!(
            collected && !old.exists(),
            "healthy successor did not release the retired primary"
        );
        return Ok(());
    }
    ensure!(
        !collected && old.is_file(),
        "collection lost the last readable primary"
    );
    ensure!(
        backend
            .repair(moved.fragment)
            .await
            .is_ok_and(|r| r.damaged),
        "failed primary verification did not schedule repair"
    );
    run_test_fill(&ctl, &pool, moved.fragment).await?;
    assert_eq!(read().await?, name.as_bytes());
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn a_mirror_read_records_the_missing_primary() -> Result<()> {
    use crate::{model::storage_repair::Repairs, storage::native::reader};
    use futures_util::TryStreamExt;
    let name = "read the other mirror";
    let ((backend, _, nodes, _), ctl, pool, pieces) = replacement_objects(&[name], 1).await?;
    let h = &pieces[0].header;
    let mut plan = ctl
        .plan_read(
            h.namespace,
            name,
            Some(h.operation),
            None,
            Some(0..h.length),
            None,
            chrono::Utc::now().timestamp_micros() + 70_000_000,
        )
        .await?;
    plan.parts[0]
        .copies
        .sort_by_key(|t| t.authorization.grant.media != h.media);
    nodes[0].remove_fragment(h).await?;
    let pool = std::sync::Arc::new(pool);
    let bytes = reader::read(pool.clone(), ctl.clone(), plan, 2)?
        .map_ok(|b| b.to_vec())
        .try_concat()
        .await?;
    assert_eq!(bytes, name.as_bytes());
    ensure!(
        backend.repair(h.fragment).await.is_ok_and(|r| r.damaged),
        "successful mirror read lost the missing-file report"
    );
    assert_eq!(ctl.read_window(h.operation, 0, 1).await?.len(), 1);
    run_test_fill(&ctl, &pool, h.fragment).await?;
    assert_eq!(ctl.read_window(h.operation, 0, 1).await?.len(), 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn repairs_combine_current_data_with_retired_parity() -> Result<()> {
    use super::super::storage_payload::tests::next_move;
    use crate::{
        authorization::Principal,
        model::{storage_cluster::Layout, storage_repair::Repairs},
    };
    use futures_util::TryStreamExt;
    let name = "recover from the retired parity";
    let layout = Layout {
        data_shards: 4,
        parity_shards: 2,
        extra_copies: 0,
        stripe_bytes: 65536,
    };
    let (fixture, ctl, pool, pieces) = replacement_layout_objects(&[name], None, layout).await?;
    let (backend, cluster, nodes, secrets) = &fixture;
    let op = pieces[0].header.operation;
    let mappings = ctl.read_window(op, 0, 1).await?;
    let at = |shard: u16| {
        mappings
            .iter()
            .find(|m| m.header.shard == shard)
            .unwrap()
            .header
            .clone()
    };
    let index = |media| {
        nodes
            .iter()
            .position(|n| n.announcement().unwrap().media.media_id == media)
            .unwrap()
    };
    let parity = at(4);
    let old_disk = index(parity.media);
    let job = begin_test_replacement(&fixture, old_disk, 6).await?;
    run_test_fill(&ctl, &pool, parity.fragment).await?;
    next_move(backend, job).await?;
    sync_handoff_members(backend, nodes, &secrets.credential_key).await?;
    nodes[6].set_connected(false);
    nodes[index(at(5).media)].set_connected(false);
    let data = at(0);
    nodes[index(data.media)].corrupt(&data, 0).await?;
    backend
        .request_repair(&Principal::Local, cluster.id, data.fragment)
        .await?;
    let path = nodes[old_disk]
        .disk()
        .root
        .join(parity.area.path(parity.fragment));
    // Preserve the original byte for parity, which need not be nonzero.
    let original = tokio::fs::read(&path).await?;
    nodes[old_disk].remove_fragment(&parity).await?;
    ensure!(
        run_test_fill(&ctl, &pool, data.fragment).await.is_err(),
        "repair published with too few independent shards"
    );
    tokio::fs::write(path, original).await?;
    run_test_fill(&ctl, &pool, data.fragment)
        .await
        .context("repair could not use the retained parity shard")?;
    let fixed = ctl
        .read_window(op, 0, 1)
        .await?
        .into_iter()
        .find(|m| m.header.shard == 0)
        .unwrap();
    assert_eq!(fixed.header.generation, data.generation + 1);
    let grant = ctl.read(&fixed, 0, name.len() as u64).await?;
    assert_eq!(
        pool.read(grant, ctl)
            .await?
            .map_ok(|b| b.to_vec())
            .try_concat()
            .await?,
        name.as_bytes()
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_replacement_reconstructs_from_four_primary_shards() -> Result<()> {
    Box::pin(coded_backup(BackupTransfer::Move)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_moves_use_a_healthy_matching_shard_before_repair_candidates() -> Result<()> {
    Box::pin(coded_backup(BackupTransfer::HealthyPrimary)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_moves_use_healthy_ec_peers_before_repair_candidates() -> Result<()> {
    Box::pin(coded_backup(BackupTransfer::HealthyPeers)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_moves_verify_slow_destination_files_before_switching() -> Result<()> {
    Box::pin(coded_backup(BackupTransfer::SlowBackupCheck)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn periodic_backup_checks_renew_through_slow_disk_reads() -> Result<()> {
    Box::pin(coded_backup(BackupTransfer::Recheck)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_cleanup_renews_the_witness_and_discard_lease() -> Result<()> {
    Box::pin(coded_backup(BackupTransfer::DiscardWitness)).await
}

#[tokio::test]
#[ignore = "requires an isolated database, fault-injection and MOKYU_TEST_FAULT_DIR"]
async fn backup_cleanup_renews_while_another_claim_waits() -> Result<()> {
    ensure!(cfg!(feature = "fault-injection"));
    Box::pin(coded_backup(BackupTransfer::DiscardRenewal)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn slow_backup_witnesses_admit_cleanup_on_independent_disks() -> Result<()> {
    Box::pin(coded_backup(BackupTransfer::DiscardQueue)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_fill_reconstructs_from_four_primary_shards() -> Result<()> {
    Box::pin(coded_backup(BackupTransfer::Fill)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn paced_backup_moves_renew_unused_primary_reads() -> Result<()> {
    Box::pin(coded_backup(BackupTransfer::Paced)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_rollbacks_advance_past_unrecoverable_stripes() -> Result<()> {
    Box::pin(coded_backup(BackupTransfer::Rollback)).await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and a fault directory"]
async fn backup_reconstruction_replaces_a_peer_that_loses_its_final_frame() -> Result<()> {
    Box::pin(coded_backup(BackupTransfer::LostFinalFrame)).await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and a fault directory"]
async fn backup_reconstruction_replaces_a_stalled_peer() -> Result<()> {
    Box::pin(coded_backup(BackupTransfer::StalledPeer)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_reconstruction_waits_for_an_in_place_peer() -> Result<()> {
    Box::pin(coded_backup(BackupTransfer::RepairingPeer)).await
}

async fn pending_primary_repair(
    backend: &Backend,
    ctl: &std::sync::Arc<crate::storage::native::control::Control>,
    pool: &crate::storage::native::transport::Pool,
    row: &crate::model::storage_payload::Mapping,
) -> Result<(Uuid, crate::model::storage_transfer::Completion)> {
    use crate::{
        authorization::Principal,
        model::storage_repair::Repairs,
        storage::native::replication::{Operation, Reply},
    };
    use futures_util::{StreamExt, TryStreamExt};
    let h = &row.header;
    let read = ctl.read(row, 0, h.shard_bytes).await?;
    let bytes = pool
        .read(read, ctl.clone())
        .await?
        .map_ok(|b| b.to_vec())
        .try_concat()
        .await?;
    let id = backend
        .request_repair(&Principal::Local, h.cluster, h.fragment)
        .await?;
    let plan = ctl.next_fill(id).await?.context("missing repair plan")?;
    let Reply::Window { mut targets, .. } = ctl
        .replicate(&plan, Operation::Checked { damaged: true }, i64::MAX)
        .await?
    else {
        anyhow::bail!("missing repair window")
    };
    let dest = targets.pop().context("missing repair grant")?;
    ensure!(dest.authorization.grant.media == h.media);
    let proof = pool
        .write(
            dest,
            futures_util::stream::iter([Ok(bytes::Bytes::from(bytes))]).boxed(),
            ctl.as_ref(),
        )
        .await?;
    ensure!(
        !ctl.read_window(h.operation, h.sequence, 1)
            .await?
            .iter()
            .any(|m| m.header.fragment == h.fragment)
    );
    Ok((id, proof))
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn primary_repairs_recover_a_lost_candidate_receipt() -> Result<()> {
    Box::pin(recover_complete_candidate(CandidateFile::Final)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn primary_repairs_seal_a_complete_candidate_after_restart() -> Result<()> {
    Box::pin(recover_complete_candidate(CandidateFile::Part)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn primary_repairs_find_a_complete_part_beside_a_damaged_file() -> Result<()> {
    Box::pin(recover_complete_candidate(CandidateFile::Replacing)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn primary_repairs_reopen_a_temporarily_unreadable_candidate() -> Result<()> {
    Box::pin(recover_complete_candidate(CandidateFile::Transient)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn primary_repairs_rewrite_an_unreadable_candidate() -> Result<()> {
    Box::pin(recover_complete_candidate(CandidateFile::Unreadable)).await
}

#[derive(PartialEq, Eq)]
enum CandidateFile {
    Final,
    Part,
    Replacing,
    Transient,
    Unreadable,
}

async fn recover_complete_candidate(candidate: CandidateFile) -> Result<()> {
    use crate::model::storage_repair::Repairs;
    use futures_util::TryStreamExt;
    let (fixture, ctl, pool, rows) =
        Box::pin(replacement_objects(&["candidate survived"], 1)).await?;
    let (backend, _, nodes, secrets) = &fixture;
    let h = &rows[0].header;
    let originals = ctl.read_window(h.operation, h.sequence, 1).await?;
    let (id, lost) = Box::pin(pending_primary_repair(backend, &ctl, &pool, &rows[0])).await?;
    let expected = lost.receipt.receipt;
    let node = nodes
        .iter()
        .find(|n| n.announcement().unwrap().media.media_id == expected.header.media)
        .unwrap();
    let file = node.disk().root.join(h.area.path(expected.header.fragment));
    let part = file.with_extension("part");
    if matches!(candidate, CandidateFile::Part | CandidateFile::Replacing) {
        std::fs::rename(&file, &part)?;
    }
    if candidate == CandidateFile::Replacing {
        use crate::model::storage_transfer::{Action, FragmentState};
        std::fs::write(&file, b"damaged")?;
        let probe = backup_test_grant(
            node,
            &secrets.credential_key,
            Action::Stat {
                header: expected.header.clone(),
                verify: true,
            },
        )?;
        ensure!(
            matches!(pool.probe_candidate(&probe, ctl.as_ref()).await?, FragmentState::Pending { complete: Some(r), .. } if r == expected)
        );
        ensure!(std::fs::read(&file)? == b"damaged" && part.exists());
    }
    if candidate == CandidateFile::Transient {
        std::fs::write(file.with_added_extension("test-eio-once"), [])?;
    }
    if candidate == CandidateFile::Unreadable {
        std::fs::write(&file, b"unreadable candidate")?;
        std::fs::write(file.with_added_extension("test-eio"), [])?;
    }
    for m in originals
        .iter()
        .filter(|_| candidate != CandidateFile::Unreadable)
    {
        let n = nodes
            .iter()
            .find(|n| n.announcement().unwrap().media.media_id == m.header.media)
            .unwrap();
        n.remove_fragment(&m.header).await?;
        backend.observe_damage(m.receipt.as_ref().unwrap()).await?;
    }
    ensure!(
        ctl.read_window(h.operation, h.sequence, 1)
            .await?
            .is_empty()
            == (candidate != CandidateFile::Unreadable)
    );
    Box::pin(run_test_fill(&ctl, &pool, id)).await?;
    if candidate == CandidateFile::Unreadable {
        std::fs::remove_file(file.with_added_extension("test-eio"))?;
    }
    ensure!(
        file.exists() && !part.exists() && !file.with_added_extension("test-eio-once").exists()
    );
    let repaired = ctl
        .read_window(h.operation, h.sequence, 1)
        .await?
        .into_iter()
        .find(|m| m.receipt.as_ref() == Some(&expected))
        .context("durable candidate was not installed")?;
    let read = ctl.read(&repaired, 0, h.shard_bytes).await?;
    ensure!(
        pool.read(read, ctl)
            .await?
            .map_ok(|b| b.to_vec())
            .try_concat()
            .await?
            == b"candidate survived"
    );
    Ok(())
}

enum BackupTransfer {
    Recheck,
    DiscardWitness,
    DiscardRenewal,
    DiscardQueue,
    SlowBackupCheck,
    HealthyPrimary,
    HealthyPeers,
    RepairingPeer,
    StalledPeer,
    LostFinalFrame,
    Rollback,
    Move,
    Fill,
    Paced,
}

async fn coded_backup(transfer: BackupTransfer) -> Result<()> {
    use super::super::{queries::storage_backup as b, storage_payload::tests::next_move};
    use crate::{
        authorization::Principal,
        model::{
            cluster::NodeSessions,
            storage_cluster::{Layout, Members, MoveInput, MoveStep, StorageClusters, Update},
            storage_native::Fill,
            storage_transfer::Action,
        },
        storage::native::replication::Worker,
    };
    use futures_util::TryStreamExt;
    use std::sync::Arc;
    let layout = Layout {
        data_shards: 4,
        parity_shards: 2,
        extra_copies: 0,
        stripe_bytes: 65536,
    };
    let repairing = matches!(transfer, BackupTransfer::RepairingPeer);
    let rollback = repairing || matches!(transfer, BackupTransfer::Rollback);
    let moving = !matches!(transfer, BackupTransfer::Fill);
    let paced = matches!(transfer, BackupTransfer::Paced);
    let queue = matches!(transfer, BackupTransfer::DiscardQueue);
    let renew_claim = matches!(transfer, BackupTransfer::DiscardRenewal);
    let maintenance = matches!(
        transfer,
        BackupTransfer::Recheck
            | BackupTransfer::DiscardWitness
            | BackupTransfer::DiscardQueue
            | BackupTransfer::DiscardRenewal
    );
    let stripes = if maintenance || paced || matches!(transfer, BackupTransfer::SlowBackupCheck) {
        8
    } else {
        1
    };
    let bytes: Vec<u8> = (0..(stripes * 4 * 65536 + 73))
        .map(|i| ((i / 65536 + i % 251) % 255) as u8)
        .collect();
    let ((backend, cluster, nodes, secrets), ctl, pool, pieces) = Box::pin(
        replacement_layout_objects(&["backup"], Some(&bytes), layout),
    )
    .await?;
    let key = &secrets.credential_key;
    let principal = &Principal::Local;
    let mut backups = vec![
        live_member(&backend, key, Some("archive"), true).await?,
        live_member(&backend, key, Some("archive"), true).await?,
    ];
    if queue {
        backups.push(live_member(&backend, key, Some("separate"), true).await?);
        backups.push(live_member(&backend, key, Some("archive"), true).await?);
    }
    let ids = [
        backups[0].announcement()?.media.media_id,
        backups[1].announcement()?.media.media_id,
    ];
    let mut cluster = backend
        .add_members(
            principal,
            cluster.id,
            Members {
                revision: cluster.revision,
                media_ids: backups
                    .iter()
                    .map(|n| Ok(n.announcement()?.media.media_id))
                    .collect::<Result<Vec<_>>>()?,
            },
        )
        .await?;
    if !moving {
        let mut policy = cluster.policy.clone();
        policy.backup_copies = 1;
        cluster = backend
            .update(
                principal,
                cluster.id,
                Update {
                    revision: cluster.revision,
                    name: cluster.name,
                    policy,
                },
            )
            .await?;
    }
    sync_handoff_members(&backend, &nodes, key).await?;
    sync_handoff_members(&backend, &backups, key).await?;
    let rows = ctl.read_window(pieces[0].header.operation, 0, 1).await?;
    let at = |shard: u16| rows.iter().find(|r| r.header.shard == shard).unwrap();
    let primary = |shard| {
        nodes
            .iter()
            .find(|n| n.announcement().unwrap().media.media_id == at(shard).header.media)
            .unwrap()
    };
    let r = at(0).receipt.as_ref().unwrap();
    let h = &r.header;
    let read = ctl.read(at(0), 0, h.shard_bytes).await?;
    let expected = pool
        .read(read, ctl.clone())
        .await?
        .map_ok(|b| b.to_vec())
        .try_concat()
        .await?;
    ensure!(expected.len() > crate::content::fragment::UNIT);
    let slot = Uuid::now_v7();
    let mut tx = physical::begin(&backend).await?;
    b::add(slot, h.operation, 0, 1).execute(&mut *tx).await?;
    b::assign(slot, "archive").execute(&mut *tx).await?;
    b::insert(slot, ids[0], r).execute(&mut *tx).await?;
    if moving {
        b::checked(slot, 0, 0, 1).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    let step = if moving {
        let install = async |shard: u16| -> Result<()> {
            let header = &at(shard).header;
            let write = backup_test_grant(
                &backups[0],
                key,
                Action::Backup {
                    header: header.clone(),
                    verify_since: None,
                },
            )?;
            let read = ctl.read(at(shard), 0, header.shard_bytes).await?;
            pool.write(write, pool.read(read, ctl.clone()).await?, ctl.as_ref())
                .await?;
            Ok(())
        };
        install(0).await?;
        if rollback {
            install(3).await?;
            let mut tx = physical::begin(&backend).await?;
            b::insert(slot, ids[0], at(3).receipt.as_ref().unwrap())
                .execute(&mut *tx)
                .await?;
            b::checked(slot, 0, 3, 1).execute(&mut *tx).await?;
            tx.commit().await?;
        }
        let job = backend
            .start_move(
                principal,
                cluster.id,
                MoveInput {
                    revision: cluster.revision,
                    source: ids[0],
                    target: Some(ids[1]),
                    bytes_per_second: paced.then_some(8192),
                },
            )
            .await?;
        sync_handoff_members(&backend, &nodes, key).await?;
        sync_handoff_members(&backend, &backups, key).await?;
        if !rollback && !maintenance {
            backups[0].set_connected(false);
            backend
                .close_session(&backups[0].state, key, backups[0].run)
                .await?;
        }
        let MoveStep::Backup {
            job,
            slot: selected,
            receipt,
            remove: false,
        } = next_move(&backend, job.id).await?
        else {
            anyhow::bail!("missing backup move")
        };
        ensure!(selected == slot && receipt == *r);
        Some(job)
    } else {
        None
    };
    // A newly scheduled task sees the membership confirmed after the backup disks joined.
    let ctl = Arc::new(crate::storage::native::control::Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let pool = Arc::new(if matches!(transfer, BackupTransfer::SlowBackupCheck) {
        crate::storage::native::transport::Pool::new(std::time::Duration::from_millis(1200))
    } else if matches!(transfer, BackupTransfer::StalledPeer) {
        crate::storage::native::transport::Pool::new(std::time::Duration::from_secs(2))
    } else {
        pool
    });
    let run = async || -> Result<()> {
        if let Some(job) = &step {
            let proof = Box::pin(ctl.move_backup(&pool, job, slot, r, None))
                .await?
                .context("backup move was released")?;
            backend
                .moved_backup(key, job.id, slot, r, Some(&proof), None)
                .await
        } else {
            let plan = Fill {
                storage: h.namespace,
                operation: h.operation,
                sequence: 0,
                shard: 0,
                backup: Some(slot),
                repair: None,
            };
            Box::pin(
                Arc::new(Worker::Local {
                    control: ctl.clone(),
                    plan: plan.clone(),
                })
                .execute(&pool, &plan),
            )
            .await
        }
    };
    if rollback {
        return Box::pin(async {
            use super::super::queries::storage_move as m;
            let job = step.as_ref().unwrap();
            run().await?;
            let MoveStep::Backup {
                job: next,
                receipt: other,
                remove: false,
                ..
            } = next_move(&backend, job.id).await?
            else {
                anyhow::bail!("second shard was not staged")
            };
            ensure!(other.header.shard == 3);
            let proof = Box::pin(ctl.move_backup(&pool, &next, slot, &other, None))
                .await?
                .context("second shard was not copied")?;
            backend
                .moved_backup(key, job.id, slot, &other, Some(&proof), None)
                .await?;
            backend
                .move_state(
                    principal,
                    cluster.id,
                    job.id,
                    backend.placement_snapshot(cluster.id).await?.0.revision,
                    "cancel",
                )
                .await?;
            sync_handoff_members(&backend, &nodes, key).await?;
            sync_handoff_members(&backend, &backups, key).await?;
            for disk in &backups {
                std::fs::remove_file(disk.disk().root.join(h.area.path(h.fragment)))?;
            }
            let pending = if repairing {
                Some(Box::pin(pending_primary_repair(&backend, &ctl, &pool, at(2))).await?)
            } else {
                primary(2).set_connected(false);
                None
            };
            primary(0).remove_fragment(h).await?;
            primary(1).remove_fragment(&at(1).header).await?;
            let tick = async || -> Result<bool> {
                let mut tx = physical::begin(&backend).await?;
                m::checked(job.id, 0).execute(&mut *tx).await?;
                tx.commit().await?;
                Box::pin(ctl.maintain_member(backend.as_ref(), &pool)).await
            };
            ensure!(
                tick().await.is_err(),
                "temporarily unavailable peer was counted as a permanently lost shard"
            );
            let mut tx = physical::begin(&backend).await?;
            ensure!(
                m::backup_list(job.id, true)
                    .fetch_one(&mut *tx)
                    .await?
                    .1
                    .header
                    .shard
                    == 0
            );
            tx.commit().await?;
            if let Some((id, proof)) = pending {
                use crate::model::storage_repair::Repairs;
                backend.accept_repair(key, id, &proof).await?;
            } else {
                primary(2).set_connected(true);
                primary(2).fragment_byte(&at(2).header, 0, 0xff).await?;
            }
            tick()
                .await
                .context("rollback did not advance after resolving the final peer")?;
            let mut tx = physical::begin(&backend).await?;
            ensure!(
                m::backup_list(job.id, true)
                    .fetch_one(&mut *tx)
                    .await?
                    .1
                    .header
                    .shard
                    == 3
            );
            tx.commit().await?;
            for _ in 0..8 {
                let mut tx = physical::begin(&backend).await?;
                let done = m::job(job.id).fetch_one(&mut *tx).await?.5 == "cancelled";
                tx.commit().await?;
                if done {
                    break;
                }
                ensure!(tick().await?);
            }
            let mut tx = physical::begin(&backend).await?;
            ensure!(
                m::job(job.id).fetch_one(&mut *tx).await?.5 == "cancelled"
                    && !m::occupied(ids[0], ids[1]).fetch_one(&mut *tx).await?
            );
            ensure!(
                b::file(slot, 0, 0).fetch_one(&mut *tx).await?.0 == ids[usize::from(!repairing)]
                    && b::file(slot, 0, 3).fetch_one(&mut *tx).await?.0 == ids[0]
            );
            tx.commit().await?;
            let check = backup_test_grant(
                &backups[0],
                key,
                Action::BackupCheck {
                    receipt: other.clone(),
                    verify_since: None,
                    evidence: None,
                },
            )?;
            ensure!(
                pool.check_fragment(&check, &FixedTestGrant)
                    .await?
                    .receipt
                    .receipt
                    == other
            );
            Ok(())
        })
        .await;
    }
    if maintenance {
        use crate::model::storage_backup::Backups;
        run().await?;
        let file = backups[1].disk().root.join(h.area.path(h.fragment));
        let original = backups[0].disk().root.join(h.area.path(h.fragment));
        let stamp = chrono::Utc::now().timestamp_micros();
        let recheck = matches!(transfer, BackupTransfer::Recheck);
        if recheck {
            let mut tx = physical::begin(&backend).await?;
            b::reset(slot, stamp).execute(&mut *tx).await?;
            tx.commit().await?;
            ensure!(backend.backup_file(slot, 0, 0).await?.recheck);
        } else {
            for _ in 0..12 {
                let mut tx = physical::begin(&backend).await?;
                let queued = b::discard_exists(ids[0], h.fragment)
                    .fetch_one(&mut *tx)
                    .await?;
                tx.commit().await?;
                if queued {
                    break;
                }
                if let MoveStep::Backup {
                    job,
                    slot,
                    receipt,
                    remove: true,
                } = next_move(&backend, step.as_ref().unwrap().id).await?
                {
                    backend
                        .moved_backup(key, job.id, slot, &receipt, None, None)
                        .await?;
                }
            }
            sync_handoff_members(&backend, &nodes, key).await?;
            sync_handoff_members(&backend, &backups, key).await?;
            let mut tx = physical::begin(&backend).await?;
            ensure!(
                b::claim_discard(ids[0], h.fragment, Uuid::now_v7(), 0)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected()
                    == 1
            );
            tx.commit().await?;
            ensure!(original.is_file());
        }
        ensure!(h.leaves() >= 8);
        let delay = file.with_added_extension("test-verify-delay");
        std::fs::write(
            &delay,
            ((if queue {
                0
            } else if recheck || renew_claim {
                36_000
            } else {
                66_000
            }) / h.leaves()
                + 1)
            .to_string(),
        )?;
        let verify = async {
            if recheck {
                let plan = Fill {
                    storage: h.namespace,
                    operation: h.operation,
                    sequence: 0,
                    shard: 0,
                    backup: Some(slot),
                    repair: None,
                };
                Box::pin(
                    Arc::new(Worker::Local {
                        control: ctl.clone(),
                        plan: plan.clone(),
                    })
                    .execute(&pool, &plan),
                )
                .await?;
                ensure!(
                    backend.backup_file(slot, 0, 0).await?.verified,
                    "verified backup did not clear its recheck"
                );
            } else if renew_claim {
                Box::pin(overlap_discard_renewal(
                    &backend, &ctl, &pool, ids[0], h, &original,
                ))
                .await?;
            } else if queue {
                let fast_media = backups[2].announcement()?.media.media_id;
                let fast = backups[2].disk().root.join(h.area.path(h.fragment));
                std::fs::create_dir_all(fast.parent().unwrap())?;
                std::fs::copy(&original, &fast)?;
                let shared_media = backups[3].announcement()?.media.media_id;
                let shared = backups[3].disk().root.join(h.area.path(h.fragment));
                std::fs::create_dir_all(shared.parent().unwrap())?;
                std::fs::copy(&original, &shared)?;
                let mut waiting = r.clone();
                waiting.header.fragment = Uuid::now_v7();
                let mut tx = physical::begin(&backend).await?;
                // Both old disks now rely on the same verified replacement.
                use super::super::queries::storage_move as m;
                let previous = crate::model::storage_cluster::MemberMove {
                    id: Uuid::now_v7(),
                    source: shared_media,
                    target: ids[0],
                    state: "completed".into(),
                    ..step.as_ref().unwrap().clone()
                };
                m::add(&previous, 1).execute(&mut *tx).await?;
                m::backup_stage(previous.id, slot, r)
                    .execute(&mut *tx)
                    .await?;
                m::backup_confirm(previous.id, slot, h.sequence, h.shard)
                    .execute(&mut *tx)
                    .await?;
                m::backup_removed(previous.id, slot, h.sequence, h.shard)
                    .execute(&mut *tx)
                    .await?;
                b::discard(shared_media, r, 1).execute(&mut *tx).await?;
                b::discard(ids[0], &waiting, 1).execute(&mut *tx).await?;
                b::discard(fast_media, r, 2).execute(&mut *tx).await?;
                tx.commit().await?;

                // Hold the witness disk until the independent old disk completes cleanup.
                let io = backups[1].disk().io.clone();
                let count = u32::try_from(io.available_permits())?;
                ensure!(count > 0);
                let hold = io.acquire_many_owned(count).await?;
                let admission = crate::cluster::handoff::Admission::new(false);
                let observe = async {
                    let wait_for = async |media, id| -> Result<()> {
                        loop {
                            let mut tx = physical::begin(&backend).await?;
                            let done = b::discard_state(media, id).fetch_one(&mut *tx).await?.1;
                            tx.commit().await?;
                            if done {
                                return Ok(());
                            }
                            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                        }
                    };
                    tokio::time::timeout(
                        std::time::Duration::from_secs(10),
                        wait_for(fast_media, h.fragment),
                    )
                    .await
                    .context("an independent backup waited for the slow witness")??;
                    ensure!(!fast.exists() && original.exists() && shared.exists());
                    let mut tx = physical::begin(&backend).await?;
                    let (token, removed, _) = b::discard_state(ids[0], waiting.header.fragment)
                        .fetch_one(&mut *tx)
                        .await?;
                    ensure!(
                        token.is_none() && !removed,
                        "a busy disk received a second cleanup"
                    );
                    tx.commit().await?;
                    drop(hold);
                    tokio::time::timeout(
                        std::time::Duration::from_secs(15),
                        wait_for(ids[0], h.fragment),
                    )
                    .await??;
                    tokio::time::timeout(
                        std::time::Duration::from_secs(10),
                        wait_for(shared_media, h.fragment),
                    )
                    .await
                    .context(
                        "old backup kept its unused claim after the witness became available",
                    )??;
                    ensure!(!original.exists() && !shared.exists() && file.is_file());
                    Ok::<(), anyhow::Error>(())
                };
                tokio::select! {
                    () = ctl.discard_queue(pool.clone(), Arc::new(tokio::sync::Semaphore::new(4)), || admission.enter()) => anyhow::bail!("backup scheduler stopped"),
                    result = observe => result?,
                }
            } else {
                let collector = crate::storage::native::control::Control::new(
                    backend.clone(),
                    backend.clone(),
                    secrets.clone(),
                );
                ensure!(
                    Box::pin(collector.discard_backup(&pool)).await? && !original.exists(),
                    "old backup survived a verified cleanup"
                );
            }
            Ok::<(), anyhow::Error>(())
        };
        let live: Vec<_> = nodes.iter().chain(&backups).collect();
        tokio::select! { done = verify => done?, error = pulse_storage_members(&backend, key, &live) => error? }
        std::fs::remove_file(delay)?;
    } else if matches!(transfer, BackupTransfer::SlowBackupCheck) {
        let file = backups[1].disk().root.join(h.area.path(h.fragment));
        std::fs::create_dir_all(file.parent().unwrap())?;
        let delay = file.with_added_extension("test-verify-delay");
        let disk_io = backups[1].disk().io.clone();
        let permits = u32::try_from(disk_io.available_permits())?;
        ensure!(permits > 0);
        std::fs::write(&delay, b"2000")?;
        ensure!(
            run().await.is_err(),
            "stalled backup verification switched the mapping"
        );
        let mut tx = physical::begin(&backend).await?;
        ensure!(b::file(slot, 0, 0).fetch_one(&mut *tx).await?.0 == ids[0] && file.is_file());
        tx.commit().await?;
        // The cancelled verifier releases its disk permit when the in-flight read returns.
        drop(
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                disk_io.acquire_many(permits),
            )
            .await??,
        );
        std::fs::write(delay, b"300")?;
        run()
            .await
            .context("progressing backup verification failed to install the durable fragment")?;
    } else if matches!(
        transfer,
        BackupTransfer::HealthyPrimary | BackupTransfer::HealthyPeers
    ) {
        use crate::model::storage_payload::StoragePayloads;
        let (_, candidate) = Box::pin(pending_primary_repair(&backend, &ctl, &pool, at(2))).await?;
        let header = candidate.receipt.receipt.header;
        let window = backend
            .backup_read_window(
                h.operation,
                0,
                chrono::Utc::now().timestamp_micros() + 60_000_000,
            )
            .await?;
        ensure!(
            window
                .repair_candidates
                .iter()
                .any(|c| c.fragment == header.fragment)
        );
        let unread = primary(2)
            .disk()
            .root
            .join(header.area.path(header.fragment))
            .with_added_extension("test-eio-once");
        std::fs::write(&unread, [])?;
        if matches!(transfer, BackupTransfer::HealthyPeers) {
            primary(0).remove_fragment(h).await?;
        }
        run().await?;
        ensure!(
            unread.is_file(),
            "a healthy source was delayed by an unrelated candidate read"
        );
    } else if matches!(transfer, BackupTransfer::StalledPeer) {
        primary(0).set_connected(false);
        let name = format!("storage-read-{}-0", at(1).header.media);
        let held = tempfile::Builder::new()
            .prefix(&name)
            .rand_bytes(0)
            .tempfile_in(std::env::var("MOKYU_TEST_FAULT_DIR")?)?;
        tokio::time::timeout(std::time::Duration::from_secs(10), run())
            .await?
            .context("stalled EC peer blocked four healthy shards")?;
        ensure!(held.path().with_extension("hit").is_file());
    } else if matches!(transfer, BackupTransfer::LostFinalFrame) {
        primary(0).set_connected(false);
        let name = format!("storage-read-complete-{}", at(1).header.media);
        let held = tempfile::Builder::new()
            .prefix(&name)
            .rand_bytes(0)
            .tempfile_in(std::env::var("MOKYU_TEST_FAULT_DIR")?)?;
        let lose_final_frame = async {
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while !held.path().with_extension("hit").is_file() {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await?;
            primary(1).set_connected(false);
            drop(held);
            Ok::<(), anyhow::Error>(())
        };
        let (copied, disconnected) = tokio::join!(run(), lose_final_frame);
        disconnected?;
        copied.context("the remaining four shards could not replace the final-frame failure")?;
    } else if paced {
        // Shard one fails in unit nine. The spare's initial 60-second grant has expired
        // after eight paced output units, while both the move and the storage sessions are live.
        primary(0).set_connected(false);
        primary(1)
            .fragment_byte(&at(1).header, 8 * 65536, 0xff)
            .await?;
        let active = async {
            tokio::time::sleep(std::time::Duration::from_secs(35)).await;
            for node in nodes.iter().chain(&backups[1..]) {
                let session = backend.sync_node(&node.state, key, node.run).await?;
                backend
                    .pulse_session(
                        &node.state,
                        key,
                        node.run,
                        session.epoch,
                        1,
                        false,
                        Default::default(),
                    )
                    .await?;
            }
            Ok::<(), anyhow::Error>(())
        };
        let (result, heartbeat) = tokio::join!(run(), active);
        heartbeat?;
        result.context("paced backup did not switch to a fresh primary read after expiry")?;
    } else {
        for i in 0..3 {
            primary(i).set_connected(false);
        }
        ensure!(run().await.is_err(), "three shards published a 4+2 backup");
        let mut tx = physical::begin(&backend).await?;
        let old = b::file(slot, 0, 0).fetch_one(&mut *tx).await?;
        ensure!(old.0 == ids[0] && old.2.is_some() == moving);
        tx.commit().await?;
        primary(2).set_connected(true);
        run()
            .await
            .context("four distinct primary shards did not restore the missing backup")?;
    }
    let target = usize::from(moving);
    let mut tx = physical::begin(&backend).await?;
    let installed = b::file(slot, 0, 0).fetch_one(&mut *tx).await?;
    ensure!(installed.0 == ids[target] && installed.2.is_some());
    tx.commit().await?;
    let read = backup_test_grant(
        &backups[target],
        key,
        Action::BackupRead {
            receipt: r.clone(),
            offset: 0,
            length: h.shard_bytes,
        },
    )?;
    let actual = pool
        .read(read, ctl)
        .await?
        .map_ok(|b| b.to_vec())
        .try_concat()
        .await?;
    ensure!(actual == expected);
    Ok(())
}

async fn pulse_storage_members(
    backend: &Backend,
    key: &crate::content::codec::Key,
    nodes: &[&crate::node::storage::TestNode],
) -> Result<()> {
    use crate::model::{cluster::NodeSessions, storage_cluster::StorageClusters};
    for n in 1.. {
        tokio::time::sleep(std::time::Duration::from_secs(9)).await;
        for node in nodes {
            let session = backend.sync_node(&node.state, key, node.run).await?;
            backend
                .pulse_session(
                    &node.state,
                    key,
                    node.run,
                    session.epoch,
                    n,
                    false,
                    Default::default(),
                )
                .await?;
            node.apply(
                backend
                    .announce(&node.state, key, node.run, node.announcement()?)
                    .await?,
            )
            .await?;
        }
    }
    Ok(())
}

async fn overlap_discard_renewal(
    backend: &Backend,
    control: &std::sync::Arc<crate::storage::native::control::Control>,
    pool: &std::sync::Arc<crate::storage::native::transport::Pool>,
    media: Uuid,
    header: &Header,
    original: &std::path::Path,
) -> Result<()> {
    use super::super::queries::storage_backup;
    use std::{
        sync::atomic::{AtomicBool, Ordering},
        time::Duration,
    };
    let gate = std::path::PathBuf::from(std::env::var("MOKYU_TEST_FAULT_DIR")?)
        .join(format!("backup-discard-renewal-{media}"));
    let hit = gate.with_extension("hit");
    tokio::fs::write(&gate, []).await?;
    let admission = crate::cluster::handoff::Admission::new(false);
    let next_claim = AtomicBool::new(false);
    let scheduler = control.discard_queue(
        pool.clone(),
        std::sync::Arc::new(tokio::sync::Semaphore::new(4)),
        || {
            if hit.is_file() {
                next_claim.store(true, Ordering::Release);
            }
            admission.enter()
        },
    );
    let check = async {
        tokio::time::timeout(Duration::from_secs(45), async {
            while !next_claim.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .context("no new claim during the renewal transaction")?;
        let minimum = chrono::Utc::now().timestamp_micros() + 80_000_000;
        tokio::fs::remove_file(gate).await?;
        tokio::time::timeout(Duration::from_secs(6), async {
            loop {
                let mut tx = physical::begin(backend).await?;
                let (_, removed, ready) = storage_backup::discard_state(media, header.fragment)
                    .fetch_one(&mut *tx)
                    .await?;
                tx.commit().await?;
                if removed || ready >= minimum {
                    return Ok::<(), anyhow::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .context("a new claim stopped the in-flight lease renewal")??;
        tokio::time::timeout(Duration::from_secs(25), async {
            while original.is_file() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .context("the renewed cleanup did not finish")?;
        Ok(())
    };
    tokio::select! {
        () = scheduler => anyhow::bail!("backup scheduler stopped"),
        result = check => result,
    }
}

struct FixedTestGrant;

#[async_trait::async_trait]
impl crate::storage::native::transport::Renewal for FixedTestGrant {
    async fn renew(
        &self,
        _: &crate::model::storage_transfer::SignedGrant,
    ) -> Result<crate::model::storage_transfer::SignedGrant> {
        anyhow::bail!("one-shot test grant expired")
    }
}

fn backup_test_grant(
    node: &crate::node::storage::TestNode,
    key: &crate::content::codec::Key,
    action: crate::model::storage_transfer::Action,
) -> Result<crate::model::storage_transfer::Destination> {
    use crate::model::storage_transfer::{Destination, Grant, SignedGrant};
    let report = node.announcement()?;
    let manifest = report.manifest.context("missing backup manifest")?;
    let now = chrono::Utc::now().timestamp();
    Ok(Destination {
        url: node.url.clone(),
        authorization: SignedGrant::sign(
            Grant {
                id: Uuid::now_v7(),
                deployment: manifest.deployment_id,
                node: node.state.node_id,
                media: report.media.media_id,
                boot: node.run.boot,
                fence: node.run.fence,
                cluster: manifest.cluster_id,
                takeover_epoch: manifest.takeover_epoch,
                manifest_revision: manifest.revision as u64,
                issued: now,
                expires: now + 60,
                action,
            },
            key,
            &manifest,
        )?,
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Rollback {
    RepairingPrimary,
    StalledBody,
    StalledEnd,
    Timeout,
    LostReceipt,
    Offline,
    Full,
    ReadOnly,
    Missing,
    Intact,
    Drain,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BackupSource {
    Online,
    Offline,
    Cancel,
    FullMissing,
    FullRetained,
    DelayedRemoval,
    QueuedDrain,
    Reprepare,
    ManualCleanup,
    DiskReadError,
    OneReadError,
    ManualRollback(Rollback),
    LayoutSync,
    TransientCheck,
    Unwritten,
    PartialWrite,
    CompletePart,
    UnreadablePart,
    Return,
    Restart { automatic: bool, queued: bool },
}

struct RollbackFixture<'a> {
    backend: &'a Backend,
    pool: &'a crate::storage::native::transport::Pool,
    key: &'a crate::content::codec::Key,
    worker: &'a std::sync::Arc<crate::storage::native::control::Control>,
    primaries: &'a [crate::node::storage::TestNode],
    disks: &'a [crate::node::storage::TestNode],
}

impl RollbackFixture<'_> {
    async fn unacknowledged_write(
        &self,
        mode: Rollback,
        job: Uuid,
        slot: Uuid,
        installed: &Receipt,
        target: Uuid,
    ) -> Result<()> {
        use super::super::queries::{storage_backup as b, storage_move as m};
        use crate::model::cluster::NodeSessions;
        use std::time::Duration;
        let disk = self.disks[0].disk();
        let point = if mode == Rollback::LostReceipt {
            "storage-backup-before-receipt"
        } else {
            for node in self.primaries {
                node.set_connected(false);
                self.backend
                    .close_session(&node.state, self.key, node.run)
                    .await?;
            }
            "storage-fragment-synced"
        };
        let held = tempfile::Builder::new()
            .prefix(point)
            .rand_bytes(0)
            .tempfile_in(std::env::var("MOKYU_TEST_FAULT_DIR")?)?;
        let short = crate::storage::native::transport::Pool::new(Duration::from_secs(2));
        let mut tx = physical::begin(self.backend).await?;
        m::checked(job, 0).execute(&mut *tx).await?;
        tx.commit().await?;
        let (outcome, space) = tokio::join!(
            Box::pin(self.worker.maintain_member(self.backend, &short)),
            async {
                if mode != Rollback::LostReceipt {
                    return Ok::<_, anyhow::Error>(None);
                }
                tokio::time::timeout(Duration::from_secs(8), async {
                    while !held.path().with_extension("hit").is_file() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await?;
                let budget = disk.data.as_ref().unwrap();
                let (limit, used, reserved) = budget.snapshot();
                Ok(Some(budget.reserve(limit - used - reserved)?))
            }
        );
        let _space = space?;
        let reached_disk = held.path().with_extension("hit").is_file();
        drop(held);
        ensure!(
            reached_disk
                && outcome.as_ref().is_err_and(|e| e
                    .downcast_ref::<tonic::Status>()
                    .is_some_and(|s| s.code() == tonic::Code::DeadlineExceeded)),
            "an unacknowledged write settled the backup rollback: {outcome:?}"
        );
        let mut tx = physical::begin(self.backend).await?;
        ensure!(
            b::file(slot, 0, 0).fetch_one(&mut *tx).await?.0 == target
                && m::backup_list(job, true)
                    .fetch_optional(&mut *tx)
                    .await?
                    .is_some()
        );
        tx.commit().await?;
        tokio::time::timeout(Duration::from_secs(8), async {
            while disk
                .pending
                .lock()
                .unwrap()
                .contains(&installed.header.fragment)
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;
        Ok(())
    }

    async fn cancel(
        &self,
        mode: Rollback,
        cluster: Uuid,
        job: Uuid,
        switched: Uuid,
        pending: (Uuid, Receipt, crate::model::storage_transfer::Completion),
        unrelated: Uuid,
        expected: &str,
    ) -> Result<()> {
        use super::super::{
            queries::{storage_backup as b, storage_move as m},
            storage_payload::tests::next_move,
        };
        use crate::model::{
            cluster::NodeSessions,
            storage_cluster::{MoveInput, MoveStep, StorageClusters},
            storage_transfer::Action,
        };
        let Self {
            backend,
            pool,
            key,
            worker,
            primaries,
            disks,
        } = *self;
        let p = &crate::authorization::Principal::Local;
        let original = disks[0].announcement()?.media.media_id;
        let target = disks[1].announcement()?.media.media_id;
        let alternate = disks[2].announcement()?.media.media_id;
        let (staged, receipt, forward) = pending;
        // Keep a second intact file eligible for rollback when the first cannot be written.
        if matches!(mode, Rollback::Full | Rollback::ReadOnly) {
            backend
                .moved_backup(key, job, staged, &receipt, Some(&forward), None)
                .await?;
        }
        backend
            .move_state(
                p,
                cluster,
                job,
                backend.placement_snapshot(cluster).await?.0.revision,
                "cancel",
            )
            .await?;
        ensure!(
            backend
                .moved_backup(key, job, staged, &receipt, Some(&forward), None)
                .await
                .is_err()
        );
        // All disks still hold the previous layout. A live original must get its normal rollback.
        let MoveStep::Backup {
            job: reverse,
            slot,
            receipt: installed,
            remove: false,
        } = next_move(backend, job).await?
        else {
            anyhow::bail!("a live original was denied rollback during layout convergence")
        };
        ensure!(reverse.target == original && slot == switched);
        sync_handoff_members(backend, primaries, key).await?;
        sync_handoff_members(backend, disks, key).await?;
        let stale = pool
            .check_fragment(
                &backup_test_grant(
                    &disks[0],
                    key,
                    Action::BackupCheck {
                        receipt: installed.clone(),
                        verify_since: None,
                        evidence: None,
                    },
                )?,
                &FixedTestGrant,
            )
            .await?;
        let disk = disks[0].disk();
        let path = disk
            .root
            .join(installed.header.area.path(installed.header.fragment));
        if matches!(
            mode,
            Rollback::Full
                | Rollback::ReadOnly
                | Rollback::Missing
                | Rollback::Timeout
                | Rollback::LostReceipt
                | Rollback::StalledBody
                | Rollback::StalledEnd
                | Rollback::RepairingPrimary
        ) {
            std::fs::remove_file(&path)?;
        }
        let _reservation = if matches!(mode, Rollback::Full | Rollback::Intact) {
            let budget = disk.data.as_ref().unwrap();
            let (limit, used, reserved) = budget.snapshot();
            Some(budget.reserve(limit - used - reserved)?)
        } else {
            None
        };
        if mode == Rollback::ReadOnly {
            std::fs::write(path.with_extension("test-readonly"), [])?;
        }
        if mode == Rollback::RepairingPrimary {
            use crate::model::storage_repair::Repairs;
            let h = &installed.header;
            let rows = worker.read_window(h.operation, h.sequence, 1).await?;
            let current = rows
                .iter()
                .find(|m| m.header.fragment == h.fragment)
                .context("missing matching primary")?;
            let (id, proof) =
                Box::pin(pending_primary_repair(backend, worker, pool, current)).await?;
            for peer in rows.iter().filter(|m| m.header.fragment != h.fragment) {
                let node = primaries
                    .iter()
                    .find(|n| n.announcement().unwrap().media.media_id == peer.header.media)
                    .unwrap();
                node.remove_fragment(&peer.header).await?;
            }
            std::fs::remove_file(disks[1].disk().root.join(h.area.path(h.fragment)))?;
            ensure!(
                Box::pin(worker.move_backup(pool, &reverse, slot, &installed, None))
                    .await
                    .is_err(),
                "rollback skipped the primary being repaired"
            );
            let mut tx = physical::begin(backend).await?;
            ensure!(m::backup_list(job, true).fetch_one(&mut *tx).await?.0 == slot);
            ensure!(b::file(slot, 0, 0).fetch_one(&mut *tx).await?.0 == target);
            tx.commit().await?;
            backend.accept_repair(key, id, &proof).await?;
        }
        if matches!(mode, Rollback::StalledBody | Rollback::StalledEnd) {
            let point = if mode == Rollback::StalledBody {
                format!("storage-read-{target}-0")
            } else {
                format!("storage-read-complete-{target}")
            };
            let held = tempfile::Builder::new()
                .prefix(&point)
                .rand_bytes(0)
                .tempfile_in(std::env::var("MOKYU_TEST_FAULT_DIR")?)?;
            let short =
                crate::storage::native::transport::Pool::new(std::time::Duration::from_secs(2));
            let proof = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                Box::pin(worker.move_backup(&short, &reverse, slot, &installed, None)),
            )
            .await?
            .context("stalled backup source blocked a healthy primary")?
            .context("stalled source settled rollback")?;
            ensure!(
                held.path().with_extension("hit").is_file() && proof.receipt.receipt == installed
            );
        }
        if matches!(mode, Rollback::Timeout | Rollback::LostReceipt) {
            Box::pin(self.unacknowledged_write(mode, job, slot, &installed, target)).await?;
        }
        if mode == Rollback::Offline {
            disks[0].set_connected(false);
            backend
                .close_session(&disks[0].state, key, disks[0].run)
                .await?;
        } else {
            let restored = Box::pin(worker.move_backup(pool, &reverse, slot, &installed, None))
                .await
                .context("rollback remained pinned to the original disk")?;
            if let Some(proof) = restored {
                ensure!(!matches!(mode, Rollback::Full | Rollback::ReadOnly));
                backend
                    .moved_backup(key, job, slot, &installed, Some(&proof), None)
                    .await?;
            } else {
                ensure!(matches!(mode, Rollback::Full | Rollback::ReadOnly) && !path.exists());
            }
        }
        for _ in 0..12 {
            let mut tx = physical::begin(backend).await?;
            let done = m::job(job).fetch_one(&mut *tx).await?.5 == "cancelled";
            if !done && mode == Rollback::Offline {
                m::checked(job, 0).execute(&mut *tx).await?;
            }
            tx.commit().await?;
            if done {
                break;
            }
            let step = if mode == Rollback::Offline {
                backend
                    .next_move_step(false)
                    .await?
                    .context("offline rollback waited for a copy slot")?
            } else {
                next_move(backend, job).await?
            };
            match step {
                MoveStep::Advanced => (),
                MoveStep::Backup {
                    job: step,
                    slot: next,
                    receipt: r,
                    remove,
                } if mode != Rollback::Offline => {
                    if remove {
                        backend.moved_backup(key, job, next, &r, None, None).await?;
                    } else {
                        ensure!(
                            next == staged,
                            "rollback did not advance past the unwritable file"
                        );
                        let proof = Box::pin(worker.move_backup(pool, &step, next, &r, None))
                            .await?
                            .context("intact second file was not restored")?;
                        backend
                            .moved_backup(key, job, next, &r, Some(&proof), None)
                            .await?;
                    }
                }
                _ => anyhow::bail!("manual rollback kept waiting on the original disk"),
            }
        }
        ensure!(
            backend
                .moved_backup(key, job, slot, &installed, Some(&stale), None)
                .await
                .is_err()
        );
        let mut tx = physical::begin(backend).await?;
        ensure!(
            m::job(job).fetch_one(&mut *tx).await?.5 == "cancelled"
                && !m::occupied(original, target).fetch_one(&mut *tx).await?
        );
        let restored = matches!(
            mode,
            Rollback::Missing
                | Rollback::Intact
                | Rollback::Drain
                | Rollback::Timeout
                | Rollback::LostReceipt
                | Rollback::StalledBody
                | Rollback::StalledEnd
                | Rollback::RepairingPrimary
        );
        ensure!(
            b::file(slot, 0, 0).fetch_one(&mut *tx).await?.0
                == if restored { original } else { target }
        );
        ensure!(b::file(staged, 0, 0).fetch_one(&mut *tx).await?.0 == original);
        ensure!(
            b::file(unrelated, 0, 0).fetch_one(&mut *tx).await?.0
                == if mode == Rollback::Drain {
                    self.disks[3].announcement()?.media.media_id
                } else {
                    target
                }
        );
        tx.commit().await?;
        if mode == Rollback::Drain {
            return Box::pin(self.drain(slot, staged, &installed, &receipt, expected)).await;
        }
        let check = backup_test_grant(
            &disks[if restored { 0 } else { 1 }],
            key,
            Action::BackupCheck {
                receipt: installed.clone(),
                verify_since: None,
                evidence: None,
            },
        )?;
        ensure!(
            pool.check_fragment(&check, &FixedTestGrant)
                .await?
                .receipt
                .receipt
                == installed
        );
        backend
            .start_move(
                p,
                cluster,
                MoveInput {
                    source: target,
                    target: Some(alternate),
                    revision: backend.placement_snapshot(cluster).await?.0.revision,
                    bytes_per_second: None,
                },
            )
            .await?;
        Ok(())
    }

    async fn drain(
        &self,
        slot: Uuid,
        staged: Uuid,
        installed: &Receipt,
        receipt: &Receipt,
        expected: &str,
    ) -> Result<()> {
        use super::super::{
            queries::{storage_backup as b, storage_move as m},
            storage_payload::tests::next_move,
        };
        use crate::model::{
            cluster::NodeSessions,
            node::{HandoffAction, HandoffInput},
            storage_cluster::{MoveStep, StorageClusters},
            storage_transfer::Action,
        };
        use futures_util::TryStreamExt;
        let Self {
            backend,
            pool,
            key,
            worker,
            primaries,
            disks,
        } = *self;
        let p = &crate::authorization::Principal::Local;
        let original = disks[0].announcement()?.media.media_id;
        let target = disks[1].announcement()?.media.media_id;
        let alternate = disks[2].announcement()?.media.media_id;
        let retained = disks[1]
            .disk()
            .root
            .join(installed.header.area.path(installed.header.fragment));
        let due = async |r: &Receipt| -> Result<()> {
            let mut tx = physical::begin(backend).await?;
            ensure!(
                b::claim_discard(target, r.header.fragment, Uuid::now_v7(), 0)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected()
                    == 1
            );
            tx.commit().await?;
            Ok(())
        };
        // The other staged file can be reclaimed while its current disk is still healthy.
        due(receipt).await?;
        ensure!(Box::pin(worker.discard_backup(pool)).await?);
        disks[0].set_connected(false);
        backend
            .close_session(&disks[0].state, key, disks[0].run)
            .await?;
        let h = &installed.header;
        let primary = primaries
            .iter()
            .find(|n| n.announcement().unwrap().media.media_id == h.media)
            .unwrap();
        std::fs::remove_file(primary.disk().root.join(h.area.path(h.fragment)))?;
        let node = &disks[1];
        let handoff = backend
            .handoff(
                p,
                node.state.node_id,
                Some(HandoffInput {
                    revision: 0,
                    action: HandoffAction::Prepare,
                }),
            )
            .await?;
        let operation = handoff.operation.unwrap();
        let online = async || -> Result<()> {
            sync_handoff_members(backend, primaries, key).await?;
            sync_handoff_members(backend, &disks[1..], key).await
        };
        online().await?;
        due(installed).await?;
        ensure!(Box::pin(worker.discard_backup(pool)).await.is_err() && retained.is_file());
        backend.advance_move().await?;
        let mut tx = physical::begin(backend).await?;
        let rescue = m::handoff_jobs(operation)
            .fetch_optional(&mut *tx)
            .await?
            .context("retained rollback copy could not start a same-group replacement")?;
        let row = m::job(rescue).fetch_one(&mut *tx).await?;
        ensure!(row.3 == original && row.4 == alternate);
        tx.commit().await?;
        for _ in 0..16 {
            online().await?;
            let mut tx = physical::begin(backend).await?;
            let done = m::job(rescue).fetch_one(&mut *tx).await?.5 == "completed";
            tx.commit().await?;
            if done {
                break;
            }
            if let MoveStep::Backup {
                job: step,
                slot: moved,
                receipt: r,
                remove,
            } = next_move(backend, rescue).await?
            {
                ensure!(moved == slot && r == *installed && retained.is_file());
                let proof = if remove {
                    None
                } else {
                    Box::pin(worker.move_backup(pool, &step, moved, &r, None)).await?
                };
                backend
                    .moved_backup(key, rescue, moved, &r, proof.as_ref(), None)
                    .await?;
            }
        }
        let mut tx = physical::begin(backend).await?;
        ensure!(m::job(rescue).fetch_one(&mut *tx).await?.5 == "completed");
        ensure!(b::file(slot, 0, 0).fetch_one(&mut *tx).await?.0 == alternate);
        ensure!(b::file(staged, 0, 0).fetch_one(&mut *tx).await?.0 == original);
        tx.commit().await?;
        due(installed).await?;
        ensure!(Box::pin(worker.discard_backup(pool)).await? && !retained.exists());
        let read = backup_test_grant(
            &disks[2],
            key,
            Action::BackupRead {
                receipt: installed.clone(),
                offset: 0,
                length: h.shard_bytes,
            },
        )?;
        let bytes = pool
            .read(read, worker.clone())
            .await?
            .map_ok(|b| b.to_vec())
            .try_concat()
            .await?;
        ensure!(bytes == expected.as_bytes());
        backend.report_session(&node.state, key, node.run, &crate::model::node::NodeReport {
            boot_id: node.run.boot, sequence: 2, sampled_at: chrono::Utc::now(), metadata: None,
            status: serde_json::json!({"draining":true,"handoff_reconciled":true,"handoff_revision":handoff.revision,
                "storage_admission_closed":true,"storage_streams":0}),
        }, 0).await?;
        ensure!(backend.handoff(p, node.state.node_id, None).await?.state == "offline_ready");
        Ok(())
    }
}

async fn backup_drain_target(offline: bool, manual: bool, source: BackupSource) -> Result<()> {
    use super::super::{
        queries::{storage_backup as b, storage_move as m},
        storage_payload::tests::next_move,
    };
    use crate::{
        authorization::Principal,
        model::{
            cluster::NodeSessions,
            node::{HandoffAction, HandoffInput},
            storage_cluster::{Members, MoveInput, MoveStep, StorageClusters},
            storage_transfer::Action,
        },
    };
    use futures_util::{StreamExt, TryStreamExt};
    let names = ["first backup", "next backup", "other file on destination"];
    let ((backend, cluster, primaries, secrets), ctl, pool, pieces) =
        Box::pin(replacement_objects(
            &names,
            u16::from(source == BackupSource::ManualRollback(Rollback::RepairingPrimary)),
        ))
        .await?;
    let key = &secrets.credential_key;
    let mut disks = Vec::new();
    let mut ids = Vec::new();
    for group in ["archive", "archive", "archive", "different"] {
        let n = live_member(&backend, key, Some(group), true).await?;
        ids.push(n.announcement()?.media.media_id);
        disks.push(n);
    }
    let p = &Principal::Local;
    let cluster = backend
        .add_members(
            p,
            cluster.id,
            Members {
                revision: cluster.revision,
                media_ids: ids.clone(),
            },
        )
        .await?;
    sync_handoff_members(&backend, &primaries, key).await?;
    sync_handoff_members(&backend, &disks, key).await?;
    let add_file = async |index: usize, disk: usize| -> Result<Uuid> {
        let name = names[index];
        let r = pieces[index].receipt.as_ref().unwrap();
        let slot = Uuid::now_v7();
        let target = backup_test_grant(
            &disks[disk],
            key,
            Action::Backup {
                header: r.header.clone(),
                verify_since: None,
            },
        )?;
        pool.write(
            target,
            futures_util::stream::iter([Ok(bytes::Bytes::copy_from_slice(name.as_bytes()))])
                .boxed(),
            ctl.as_ref(),
        )
        .await?;
        let mut tx = physical::begin(&backend).await?;
        b::add(slot, r.header.operation, 0, 1)
            .execute(&mut *tx)
            .await?;
        b::assign(slot, "archive").execute(&mut *tx).await?;
        b::insert(slot, ids[disk], r).execute(&mut *tx).await?;
        b::checked(slot, 0, 0, 1).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(slot)
    };
    let slots = [add_file(0, 0).await?, add_file(1, 0).await?];
    let (job, owner) = if manual {
        let j = backend
            .start_move(
                p,
                cluster.id,
                MoveInput {
                    source: ids[0],
                    target: Some(ids[1]),
                    revision: cluster.revision,
                    bytes_per_second: None,
                },
            )
            .await?;
        (j.id, None)
    } else {
        let h = backend
            .handoff(
                p,
                disks[0].state.node_id,
                Some(HandoffInput {
                    revision: 0,
                    action: HandoffAction::Prepare,
                }),
            )
            .await?
            .operation
            .unwrap();
        backend.advance_move().await?;
        let mut tx = physical::begin(&backend).await?;
        let j = m::handoff_jobs(h).fetch_one(&mut *tx).await?;
        tx.commit().await?;
        (j, Some(h))
    };
    let mut tx = physical::begin(&backend).await?;
    let target = m::job(job).fetch_one(&mut *tx).await?.4;
    tx.commit().await?;
    let lost = ids.iter().position(|&v| v == target).unwrap();
    assert!(lost == 1 || lost == 2);
    let alternate = ids[3 - lost];
    let draining_rollback = source == BackupSource::ManualRollback(Rollback::Drain);
    let unrelated = add_file(2, if draining_rollback { 3 } else { lost }).await?;
    let sync = async |failed: bool| -> Result<()> {
        sync_handoff_members(&backend, &primaries, key).await?;
        for (i, n) in disks.iter().enumerate() {
            if failed
                && (i == lost && offline
                    || i == 0 && matches!(source, BackupSource::Offline | BackupSource::Cancel))
            {
                continue;
            }
            sync_handoff_members(&backend, std::slice::from_ref(n), key).await?;
            if failed
                && (i == lost
                    || i == 0
                        && matches!(
                            source,
                            BackupSource::FullMissing | BackupSource::FullRetained
                        ))
            {
                let mut r = n.announcement()?;
                r.capacity.available_bytes = 0;
                n.apply(backend.announce(&n.state, key, n.run, r).await?)
                    .await?;
            }
        }
        Ok(())
    };
    let transfer = async |from: Uuid, to: Uuid, r: &Receipt| -> Result<_> {
        let node = |id| &disks[ids.iter().position(|&m| m == id).unwrap()];
        let check = backup_test_grant(
            node(to),
            key,
            Action::BackupCheck {
                receipt: r.clone(),
                verify_since: None,
                evidence: None,
            },
        )?;
        if let Ok(proof) = pool.check_fragment(&check, &FixedTestGrant).await {
            return Ok(proof);
        }
        let source = backup_test_grant(
            node(from),
            key,
            Action::BackupRead {
                receipt: r.clone(),
                offset: 0,
                length: r.header.shard_bytes,
            },
        )?;
        let target = backup_test_grant(
            node(to),
            key,
            Action::Backup {
                header: r.header.clone(),
                verify_since: None,
            },
        )?;
        pool.write(target, pool.read(source, ctl.clone()).await?, ctl.as_ref())
            .await?;
        pool.check_fragment(&check, &FixedTestGrant).await
    };
    sync(false).await?;
    if source == BackupSource::Unwritten {
        let mut tx = physical::begin(&backend).await?;
        m::checked(job, 0).execute(&mut *tx).await?;
        tx.commit().await?;
        ensure!(matches!(
            backend.next_move_step(false).await?,
            Some(MoveStep::Advanced)
        ));
        let mut tx = physical::begin(&backend).await?;
        ensure!(
            m::backup_list(job, false)
                .fetch_optional(&mut *tx)
                .await?
                .is_some()
        );
        m::checked(job, 0).execute(&mut *tx).await?;
        tx.commit().await?;
        ensure!(
            matches!(
                backend.next_move_step(false).await?,
                None | Some(MoveStep::Advanced)
            ),
            "a staged copy bypassed the slot limit"
        );
        ensure!(
            backend.next_move_step(false).await?.is_none(),
            "a deferred file retried immediately"
        );
    }
    let mut switched = None;
    let mut late = None;
    for i in 0..2 {
        let MoveStep::Backup {
            job: step,
            slot,
            receipt,
            remove: false,
        } = next_move(&backend, job).await?
        else {
            anyhow::bail!("missing staged backup")
        };
        if matches!(
            source,
            BackupSource::Unwritten
                | BackupSource::PartialWrite
                | BackupSource::CompletePart
                | BackupSource::UnreadablePart
        ) {
            let relative = receipt.header.area.path(receipt.header.fragment);
            let partial = disks[lost]
                .disk()
                .root
                .join(&relative)
                .with_extension("part");
            let sealed = matches!(
                source,
                BackupSource::CompletePart | BackupSource::UnreadablePart
            );
            if source != BackupSource::Unwritten {
                std::fs::create_dir_all(partial.parent().unwrap())?;
                if sealed {
                    std::fs::copy(disks[0].disk().root.join(&relative), &partial)?;
                } else {
                    std::fs::write(&partial, &receipt.header.encode()?[..80])?;
                }
            }
            let revision = backend
                .handoff(p, disks[0].state.node_id, None)
                .await?
                .revision;
            backend
                .handoff(
                    p,
                    disks[0].state.node_id,
                    Some(HandoffInput {
                        revision,
                        action: HandoffAction::Cancel,
                    }),
                )
                .await?;
            next_move(&backend, job).await?;
            disks[0].set_connected(false);
            if !sealed {
                backend
                    .close_session(&disks[0].state, key, disks[0].run)
                    .await?;
            }
            sync_handoff_members(&backend, std::slice::from_ref(&disks[lost]), key).await?;
            let mut tx = physical::begin(&backend).await?;
            ensure!(
                b::claim_discard(target, receipt.header.fragment, Uuid::now_v7(), 0)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected()
                    == 1
            );
            tx.commit().await?;
            let worker = crate::storage::native::control::Control::new(
                backend.clone(),
                backend.clone(),
                secrets.clone(),
            );
            if sealed {
                let encoded = std::fs::read(&partial)?;
                if source == BackupSource::UnreadablePart {
                    let mut unreadable = encoded.clone();
                    *unreadable.last_mut().unwrap() ^= 1;
                    std::fs::write(&partial, unreadable)?;
                }
                ensure!(
                    worker.discard_backup(&pool).await.is_err() && partial.is_file(),
                    "a complete unpublished backup was mistaken for an empty target"
                );
                if source == BackupSource::UnreadablePart {
                    std::fs::write(&partial, &encoded)?;
                    let stat = backup_test_grant(
                        &disks[lost],
                        key,
                        Action::BackupStat {
                            header: receipt.header.clone(),
                        },
                    )?;
                    ensure!(
                        matches!(pool.state(&stat).await?, crate::model::storage_transfer::FragmentState::Pending { complete: Some(r), .. } if r == receipt)
                    );
                }
                disks[0].set_connected(true);
                let mut tx = physical::begin(&backend).await?;
                b::claim_discard(target, receipt.header.fragment, Uuid::now_v7(), 0)
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
            }
            worker
                .discard_backup(&pool)
                .await
                .context("unwritten destination could not clear its discard")?;
            let mut tx = physical::begin(&backend).await?;
            ensure!(
                m::status(target).fetch_one(&mut *tx).await?.4 == 0,
                "unwritten file still blocks the destination"
            );
            ensure!(b::file(slot, 0, 0).fetch_one(&mut *tx).await?.0 == ids[0]);
            ensure!(!partial.exists());
            return Ok(());
        }
        let proof = transfer(step.source, step.target, &receipt).await?;
        if i == 0 {
            backend
                .moved_backup(key, job, slot, &receipt, Some(&proof), None)
                .await?;
            switched = Some(slot);
        } else {
            late = Some((slot, receipt, proof));
        }
    }
    if let BackupSource::ManualRollback(mode) = source {
        let worker = std::sync::Arc::new(crate::storage::native::control::Control::new(
            backend.clone(),
            backend.clone(),
            secrets.clone(),
        ));
        let fixture = RollbackFixture {
            backend: &backend,
            pool: &pool,
            key,
            worker: &worker,
            primaries: &primaries,
            disks: &disks,
        };
        let switched = switched.unwrap();
        let expected = names[slots.iter().position(|&id| id == switched).unwrap()];
        return Box::pin(fixture.cancel(
            mode,
            cluster.id,
            job,
            switched,
            late.unwrap(),
            unrelated,
            expected,
        ))
        .await;
    }
    if matches!(
        source,
        BackupSource::QueuedDrain
            | BackupSource::Reprepare
            | BackupSource::ManualCleanup
            | BackupSource::DiskReadError
            | BackupSource::OneReadError
            | BackupSource::LayoutSync
            | BackupSource::TransientCheck
    ) {
        let (slot, receipt, proof) = late.unwrap();
        backend
            .moved_backup(key, job, slot, &receipt, Some(&proof), None)
            .await?;
        let node = &disks[0];
        let reprepare = matches!(
            source,
            BackupSource::Reprepare | BackupSource::ManualCleanup
        );
        if reprepare {
            disks[lost].set_connected(false);
            backend
                .close_session(&disks[lost].state, key, disks[lost].run)
                .await?;
            let handoff = backend.handoff(p, node.state.node_id, None).await?;
            let resume = backend
                .handoff(
                    p,
                    node.state.node_id,
                    Some(HandoffInput {
                        revision: handoff.revision,
                        action: HandoffAction::Cancel,
                    }),
                )
                .await?;
            next_move(&backend, job).await?;
            let mut tx = physical::begin(&backend).await?;
            ensure!(m::job(job).fetch_one(&mut *tx).await?.5 == "undo_cleanup");
            ensure!(m::status(ids[0]).fetch_one(&mut *tx).await?.4 == 0);
            tx.commit().await?;
            backend.report_session(&node.state, key, node.run, &crate::model::node::NodeReport {
                boot_id: node.run.boot, sequence: 1, sampled_at: chrono::Utc::now(), metadata: None,
                status: serde_json::json!({"draining":true,"handoff_reconciled":true,"handoff_revision":resume.revision}),
            }, 0).await?;
            let serving = backend.handoff(p, node.state.node_id, None).await?;
            ensure!(serving.state == "serving");
            let drain = backend
                .handoff(
                    p,
                    node.state.node_id,
                    Some(HandoffInput {
                        revision: serving.revision,
                        action: HandoffAction::Prepare,
                    }),
                )
                .await?;
            ensure!(drain.operation.is_some() && drain.operation != owner);
        } else {
            // Let the original handoff queue all old files and finish while the new disk is healthy.
            for _ in 0..12 {
                let mut tx = physical::begin(&backend).await?;
                let state = m::job(job).fetch_one(&mut *tx).await?.5;
                tx.commit().await?;
                if state == "completed" {
                    break;
                }
                if let MoveStep::Backup {
                    slot,
                    receipt,
                    remove: true,
                    ..
                } = next_move(&backend, job).await?
                {
                    backend
                        .moved_backup(key, job, slot, &receipt, None, None)
                        .await?;
                }
            }
            let mut tx = physical::begin(&backend).await?;
            ensure!(m::job(job).fetch_one(&mut *tx).await?.5 == "completed");
            ensure!(m::status(ids[0]).fetch_one(&mut *tx).await?.4 == 2);
            tx.commit().await?;
        }
        let worker = || {
            std::sync::Arc::new(crate::storage::native::control::Control::new(
                backend.clone(),
                backend.clone(),
                secrets.clone(),
            ))
        };
        let apply = async |step: MoveStep| -> Result<()> {
            if let MoveStep::Backup {
                job,
                slot,
                receipt,
                remove,
            } = step
            {
                let proof = if remove {
                    None
                } else {
                    worker()
                        .move_backup(&pool, &job, slot, &receipt, None)
                        .await?
                };
                backend
                    .moved_backup(key, job.id, slot, &receipt, proof.as_ref(), None)
                    .await?;
            }
            Ok(())
        };
        let extra = if source == BackupSource::ManualCleanup {
            let current = backend.placement_snapshot(cluster.id).await?.0;
            let manual = backend
                .start_move(
                    p,
                    cluster.id,
                    MoveInput {
                        revision: current.revision,
                        source: target,
                        target: Some(alternate),
                        bytes_per_second: None,
                    },
                )
                .await?;
            sync_handoff_members(&backend, &primaries, key).await?;
            for (i, disk) in disks.iter().enumerate() {
                if i != lost {
                    sync_handoff_members(&backend, std::slice::from_ref(disk), key).await?;
                }
            }
            let advance_manual_to = async |state: &str| -> Result<()> {
                for _ in 0..24 {
                    let mut tx = physical::begin(&backend).await?;
                    let current = m::job(manual.id).fetch_one(&mut *tx).await?.5;
                    tx.commit().await?;
                    if current == state {
                        return Ok(());
                    }
                    apply(next_move(&backend, manual.id).await?).await?;
                }
                anyhow::bail!("manual replacement did not reach {state}")
            };
            advance_manual_to("cleaning").await?;
            let spare = live_member(&backend, key, Some("archive"), true).await?;
            let current = backend.placement_snapshot(cluster.id).await?.0;
            backend
                .add_members(
                    p,
                    cluster.id,
                    Members {
                        revision: current.revision,
                        media_ids: vec![spare.announcement()?.media.media_id],
                    },
                )
                .await?;
            sync_handoff_members(&backend, &primaries, key).await?;
            sync_handoff_members(&backend, std::slice::from_ref(node), key).await?;
            sync_handoff_members(&backend, std::slice::from_ref(&spare), key).await?;
            let busy = &disks[3 - lost];
            busy.set_connected(false);
            backend.close_session(&busy.state, key, busy.run).await?;
            let mut tx = physical::begin(&backend).await?;
            m::checked(manual.id, i64::MAX).execute(&mut *tx).await?;
            for slot in slots {
                ensure!(b::file(slot, 0, 0).fetch_one(&mut *tx).await?.0 == alternate);
            }
            tx.commit().await?;
            for _ in 0..3 {
                next_move(&backend, job).await?;
            }
            let mut tx = physical::begin(&backend).await?;
            ensure!(
                !m::list()
                    .fetch_all(&mut *tx)
                    .await?
                    .iter()
                    .any(|r| r.3 == alternate),
                "automatic drain claimed a disk still owned by a manual replacement"
            );
            tx.commit().await?;
            advance_manual_to("completed").await?;
            Some(spare)
        } else {
            None
        };
        let destination = extra.as_ref().unwrap_or(&disks[3 - lost]);
        let destination_id = destination.announcement()?.media.media_id;
        let due = async |r: &Receipt| -> Result<()> {
            let mut tx = physical::begin(&backend).await?;
            ensure!(
                b::claim_discard(ids[0], r.header.fragment, Uuid::now_v7(), 0)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected()
                    == 1
            );
            tx.commit().await?;
            Ok(())
        };
        if source == BackupSource::OneReadError {
            for piece in &pieces[..2] {
                let r = piece.receipt.as_ref().unwrap();
                let path = disks[lost]
                    .disk()
                    .root
                    .join(r.header.area.path(r.header.fragment));
                std::fs::write(path.with_extension("test-eio-once"), [])?;
                due(r).await?;
                ensure!(
                    worker().discard_backup(&pool).await?,
                    "one disk read error did not recover"
                );
                ensure!(path.is_file() && !path.with_extension("test-eio-once").exists());
                ensure!(
                    !node
                        .disk()
                        .root
                        .join(r.header.area.path(r.header.fragment))
                        .exists()
                );
            }
            let mut tx = physical::begin(&backend).await?;
            ensure!(m::list().fetch_all(&mut *tx).await?.len() == 1);
            for slot in slots {
                ensure!(b::file(slot, 0, 0).fetch_one(&mut *tx).await?.0 == target);
            }
            tx.commit().await?;
            return Ok(());
        }
        if matches!(
            source,
            BackupSource::LayoutSync | BackupSource::TransientCheck
        ) {
            if source == BackupSource::LayoutSync {
                let current = backend.placement_snapshot(cluster.id).await?.0;
                backend
                    .member_state(
                        p,
                        cluster.id,
                        ids[3],
                        crate::model::storage_cluster::MemberState {
                            revision: current.revision,
                            state: "paused".into(),
                        },
                    )
                    .await?;
                for (i, disk) in disks.iter().enumerate() {
                    if i != lost {
                        sync_handoff_members(&backend, std::slice::from_ref(disk), key).await?;
                    }
                }
                let (active, targets) = backend.placement_snapshot(cluster.id).await?;
                ensure!(super::super::storage_cluster::layout_in_transit(
                    targets
                        .iter()
                        .find(|t| t.device.media_id == target)
                        .unwrap(),
                    &active.manifest,
                    chrono::Utc::now().timestamp_micros()
                ));
            } else {
                disks[lost].set_connected(false);
            }
            let first = pieces[0].receipt.as_ref().unwrap();
            due(first).await?;
            ensure!(worker().discard_backup(&pool).await.is_err());
            for _ in 0..3 {
                backend.advance_move().await?;
            }
            let mut tx = physical::begin(&backend).await?;
            ensure!(
                m::list().fetch_all(&mut *tx).await?.len() == 1,
                "a healthy backup was scheduled for replacement during a transient check"
            );
            tx.commit().await?;
            disks[lost].set_connected(true);
            sync(false).await?;
            for (i, slot) in slots.iter().enumerate() {
                let r = pieces[i].receipt.as_ref().unwrap();
                due(r).await?;
                ensure!(worker().discard_backup(&pool).await?);
                let mut tx = physical::begin(&backend).await?;
                ensure!(b::file(*slot, 0, 0).fetch_one(&mut *tx).await?.0 == target);
                tx.commit().await?;
                ensure!(
                    !disks[0]
                        .disk()
                        .root
                        .join(r.header.area.path(r.header.fragment))
                        .exists()
                );
            }
            return Ok(());
        }
        if offline && !reprepare {
            disks[lost].set_connected(false);
            backend
                .close_session(&disks[lost].state, key, disks[lost].run)
                .await?;
        }
        for piece in &pieces[..2] {
            let r = piece.receipt.as_ref().unwrap();
            let h = &r.header;
            let primary = primaries
                .iter()
                .find(|n| n.announcement().unwrap().media.media_id == h.media)
                .unwrap();
            std::fs::remove_file(primary.disk().root.join(h.area.path(h.fragment)))?;
            if source == BackupSource::DiskReadError {
                let path = disks[lost].disk().root.join(h.area.path(h.fragment));
                std::fs::write(path.with_extension("test-eio"), [])?;
            } else if !offline {
                std::fs::remove_file(disks[lost].disk().root.join(h.area.path(h.fragment)))?;
            }
        }
        for turn in 0..80 {
            if extra.is_some() {
                sync_handoff_members(&backend, &primaries, key).await?;
                sync_handoff_members(&backend, std::slice::from_ref(node), key).await?;
                sync_handoff_members(&backend, std::slice::from_ref(destination), key).await?;
            } else if source == BackupSource::DiskReadError {
                sync(false).await?;
            } else {
                sync(true).await?;
            }
            let mut tx = physical::begin(&backend).await?;
            let mut on_target = Vec::new();
            for slot in slots {
                on_target.push(b::file(slot, 0, 0).fetch_one(&mut *tx).await?.0);
            }
            ensure!(
                b::file(unrelated, 0, 0).fetch_one(&mut *tx).await?.0
                    == if extra.is_some() { alternate } else { target }
            );
            let active: Vec<_> = m::list()
                .fetch_all(&mut *tx)
                .await?
                .into_iter()
                .filter(|r| !matches!(r.5.as_str(), "completed" | "cancelled"))
                .collect();
            if !active.is_empty() {
                m::checked(active[turn % active.len()].0, i64::MIN)
                    .execute(&mut *tx)
                    .await?;
            }
            let status = m::status(ids[0]).fetch_one(&mut *tx).await?;
            tx.commit().await?;
            if on_target.iter().all(|&disk| disk == destination_id)
                && status.1 == 0
                && status.4 == 2
            {
                for (index, piece) in pieces[..2].iter().enumerate() {
                    let r = piece.receipt.as_ref().unwrap();
                    let h = &r.header;
                    due(r).await?;
                    worker().discard_backup(&pool).await?;
                    ensure!(!disks[0].disk().root.join(h.area.path(h.fragment)).exists());
                    let read = backup_test_grant(
                        destination,
                        key,
                        Action::BackupRead {
                            receipt: r.clone(),
                            offset: 0,
                            length: h.shard_bytes,
                        },
                    )?;
                    assert_eq!(
                        pool.read(read, worker())
                            .await?
                            .map_ok(|b| b.to_vec())
                            .try_concat()
                            .await?,
                        names[index].as_bytes()
                    );
                }
                let mut tx = physical::begin(&backend).await?;
                ensure!(m::status(ids[0]).fetch_one(&mut *tx).await?.4 == 0);
                tx.commit().await?;
                let node = &disks[0];
                let handoff = backend.handoff(p, node.state.node_id, None).await?;
                backend.report_session(&node.state, key, node.run, &crate::model::node::NodeReport {
                    boot_id: node.run.boot, sequence: 2, sampled_at: chrono::Utc::now(), metadata: None,
                    status: serde_json::json!({"draining":true, "handoff_reconciled":true, "handoff_revision":handoff.revision,
                        "storage_admission_closed":true, "storage_streams":0}),
                }, 0).await?;
                ensure!(
                    backend.handoff(p, node.state.node_id, None).await?.state == "offline_ready"
                );
                return Ok(());
            }
            if !offline {
                for (index, media) in on_target.iter().enumerate() {
                    if *media == target {
                        due(pieces[index].receipt.as_ref().unwrap()).await?;
                        let _ = worker().discard_backup(&pool).await;
                    }
                }
            }
            if let Some(step) = backend.advance_move().await? {
                apply(step).await?;
            }
        }
        anyhow::bail!("drain did not move queued backups off the failed successor");
    }
    if matches!(
        source,
        BackupSource::DelayedRemoval | BackupSource::Return | BackupSource::Restart { .. }
    ) {
        let switched = switched.unwrap();
        let index = slots.iter().position(|s| *s == switched).unwrap();
        let receipt = pieces[index].receipt.as_ref().unwrap();
        let h = &receipt.header;
        let relative = h.area.path(h.fragment);
        let retained = disks[0].disk().root.join(&relative);
        let installed = disks[lost].disk().root.join(&relative);
        let saved = std::fs::read(&installed)?;
        let old_bytes = std::fs::read(&retained)?;
        let queued = !matches!(
            source,
            BackupSource::Return | BackupSource::Restart { queued: false, .. }
        );
        let disconnect = async || -> Result<()> {
            disks[lost].set_connected(false);
            backend
                .close_session(&disks[lost].state, key, disks[lost].run)
                .await?;
            Ok(())
        };
        let due = async |when| -> Result<()> {
            let mut tx = physical::begin(&backend).await?;
            ensure!(
                b::claim_discard(ids[0], h.fragment, Uuid::now_v7(), when)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected()
                    == 1
            );
            tx.commit().await?;
            Ok(())
        };
        if !queued {
            disconnect().await?;
        }
        let node = disks[0].state.node_id;
        let status = backend.handoff(p, node, None).await?;
        backend
            .handoff(
                p,
                node,
                Some(HandoffInput {
                    revision: status.revision,
                    action: HandoffAction::Cancel,
                }),
            )
            .await?;
        for _ in 0..8 {
            let mut tx = physical::begin(&backend).await?;
            let state = m::job(job).fetch_one(&mut *tx).await?.5;
            tx.commit().await?;
            if matches!(state.as_str(), "cancelled" | "undo_cleanup") {
                break;
            }
            next_move(&backend, job).await?;
        }
        let mut tx = physical::begin(&backend).await?;
        ensure!(
            b::discard_exists(ids[0], h.fragment)
                .fetch_one(&mut *tx)
                .await?
                == queued,
            "old backup cleanup did not reach the expected checkpoint"
        );
        tx.commit().await?;
        let worker = || {
            crate::storage::native::control::Control::new(
                backend.clone(),
                backend.clone(),
                secrets.clone(),
            )
        };
        if source == BackupSource::DelayedRemoval {
            disks[lost].set_connected(false);
            due(0).await?;
            let _ = worker().discard_backup(&pool).await;
            ensure!(
                std::fs::read(&retained).ok().as_ref() == Some(&old_bytes),
                "cleanup removed the only reachable backup"
            );
            disks[lost].set_connected(true);
            std::fs::remove_file(&installed)?;
            due(0).await?;
            let _ = worker().discard_backup(&pool).await;
            ensure!(
                retained.exists(),
                "an online disk with a missing backup authorized deletion"
            );
            std::fs::write(&installed, b"damaged")?;
            due(0).await?;
            let _ = worker().discard_backup(&pool).await;
            ensure!(
                retained.exists(),
                "a damaged replacement authorized deletion"
            );
            std::fs::write(&installed, saved)?;
            due(0).await?;
            ensure!(
                worker().discard_backup(&pool).await? && !retained.exists(),
                "valid current backup did not release old file"
            );
            return Ok(());
        }
        if queued {
            disconnect().await?;
        }
        let primary = primaries
            .iter()
            .find(|n| n.announcement().unwrap().media.media_id == h.media)
            .unwrap();
        std::fs::remove_file(primary.disk().root.join(&relative))?;
        let refresh = async || -> Result<()> {
            sync_handoff_members(&backend, &primaries, key).await?;
            for (i, n) in disks.iter().enumerate().filter(|(i, _)| *i != lost) {
                sync_handoff_members(&backend, std::slice::from_ref(n), key).await?;
                if i == 0 && source != BackupSource::Return {
                    let mut report = n.announcement()?;
                    report.capacity.available_bytes = 0;
                    n.apply(backend.announce(&n.state, key, n.run, report).await?)
                        .await?;
                }
            }
            Ok(())
        };
        refresh().await?;
        if source == BackupSource::Return {
            let node = &disks[0];
            let resume = backend.handoff(p, node.state.node_id, None).await?;
            backend.report_session(&node.state, key, node.run, &crate::model::node::NodeReport {
                boot_id: node.run.boot, sequence: 1, sampled_at: chrono::Utc::now(), metadata: None,
                status: serde_json::json!({"draining":true, "handoff_reconciled":true, "handoff_revision":resume.revision}),
            }, 0).await?;
            ensure!(backend.handoff(p, node.state.node_id, None).await?.state == "serving");
        }
        let destination = if source == BackupSource::Return {
            ids[0]
        } else {
            alternate
        };
        let new_job = if matches!(
            source,
            BackupSource::Restart {
                automatic: true,
                ..
            }
        ) {
            let status = backend
                .handoff(
                    p,
                    disks[lost].state.node_id,
                    Some(HandoffInput {
                        revision: 0,
                        action: HandoffAction::Prepare,
                    }),
                )
                .await?;
            let new_owner = status.operation.unwrap();
            ensure!(Some(new_owner) != owner);
            let mut found = None;
            for _ in 0..12 {
                backend.advance_move().await?;
                let mut tx = physical::begin(&backend).await?;
                found = m::handoff_jobs(new_owner).fetch_optional(&mut *tx).await?;
                tx.commit().await?;
                if found.is_some() {
                    break;
                }
            }
            found.context("missing independent handoff")?
        } else {
            let revision = backend.placement_snapshot(cluster.id).await?.0.revision;
            backend
                .start_move(
                    p,
                    cluster.id,
                    MoveInput {
                        revision,
                        source: target,
                        target: Some(destination),
                        bytes_per_second: None,
                    },
                )
                .await?
                .id
        };
        for _ in 0..12 {
            refresh().await?;
            let MoveStep::Backup {
                job: step,
                slot,
                receipt: next,
                remove: false,
            } = next_move(&backend, new_job).await?
            else {
                continue;
            };
            ensure!(
                slot == switched && step.target == destination,
                "new move selected the wrong backup"
            );
            let control = std::sync::Arc::new(worker());
            if queued {
                due(chrono::Utc::now().timestamp_micros() + 90_000_000).await?;
                ensure!(
                    control
                        .move_backup(&pool, &step, slot, &next, None)
                        .await
                        .is_err(),
                    "a read raced an outstanding deletion grant"
                );
                due(0).await?;
                let _ = control.discard_backup(&pool).await;
                ensure!(
                    retained.exists(),
                    "queued source was deleted before it could be borrowed"
                );
            }
            let proof = control
                .move_backup(&pool, &step, slot, &next, None)
                .await
                .context("new move could not read the retained backup")?
                .context("expected a verified replacement")?;
            backend
                .moved_backup(key, step.id, slot, &next, Some(&proof), None)
                .await?;
            let copy = if source == BackupSource::Return {
                &disks[0]
            } else {
                &disks[3 - lost]
            };
            let read = backup_test_grant(
                copy,
                key,
                Action::BackupRead {
                    receipt: next,
                    offset: 0,
                    length: h.shard_bytes,
                },
            )?;
            assert_eq!(
                pool.read(read, control)
                    .await?
                    .map_ok(|b| b.to_vec())
                    .try_concat()
                    .await?,
                names[index].as_bytes()
            );
            if queued {
                due(0).await?;
                ensure!(
                    worker().discard_backup(&pool).await? && !retained.exists(),
                    "a later verified replacement did not release the borrowed file"
                );
            }
            if source == BackupSource::Return {
                for _ in 0..4 {
                    let mut tx = physical::begin(&backend).await?;
                    let state = m::job(job).fetch_one(&mut *tx).await?.5;
                    tx.commit().await?;
                    if state == "cancelled" {
                        break;
                    }
                    next_move(&backend, job)
                        .await
                        .context("settling the re-adopted source checkpoint")?;
                }
                let mut tx = physical::begin(&backend).await?;
                ensure!(m::job(job).fetch_one(&mut *tx).await?.5 == "cancelled");
                ensure!(
                    !b::discard_exists(ids[0], h.fragment)
                        .fetch_one(&mut *tx)
                        .await?
                        && retained.is_file()
                );
            }
            return Ok(());
        }
        anyhow::bail!("new move did not stage the retained backup");
    }
    if offline {
        disks[lost].set_connected(false);
        backend
            .close_session(&disks[lost].state, key, disks[lost].run)
            .await?;
    }
    let switched = switched.unwrap();
    let header = &pieces[slots.iter().position(|s| *s == switched).unwrap()].header;
    let relative = header.area.path(header.fragment);
    match source {
        BackupSource::Offline | BackupSource::Cancel => {
            disks[0].set_connected(false);
            backend
                .close_session(&disks[0].state, key, disks[0].run)
                .await?;
        }
        BackupSource::FullMissing => std::fs::remove_file(disks[0].disk().root.join(&relative))?,
        BackupSource::FullRetained => {
            let home = primaries
                .iter()
                .find(|n| n.announcement().unwrap().media.media_id == header.media)
                .unwrap();
            std::fs::remove_file(home.disk().root.join(&relative))?;
        }
        BackupSource::Online => (),
        BackupSource::DelayedRemoval
        | BackupSource::Return
        | BackupSource::Unwritten
        | BackupSource::PartialWrite
        | BackupSource::CompletePart
        | BackupSource::QueuedDrain
        | BackupSource::Reprepare
        | BackupSource::ManualCleanup
        | BackupSource::ManualRollback(_)
        | BackupSource::OneReadError
        | BackupSource::DiskReadError
        | BackupSource::LayoutSync
        | BackupSource::TransientCheck
        | BackupSource::UnreadablePart
        | BackupSource::Restart { .. } => unreachable!(),
    }
    sync(true).await?;
    let _ = next_move(&backend, job).await?;
    let (slot, r, proof) = late.unwrap();
    if manual {
        assert!(backend.move_live(job, ids[0], target).await?);
        backend
            .moved_backup(key, job, slot, &r, Some(&proof), None)
            .await?;
        return Ok(());
    }
    ensure!(
        !backend.move_live(job, ids[0], target).await?,
        "automatic backup move still owns the unavailable target"
    );
    ensure!(
        backend
            .moved_backup(key, job, slot, &r, Some(&proof), None)
            .await
            .is_err(),
        "withdrawn backup write was published"
    );
    let owner = owner.unwrap();
    for tick in 0..64 {
        sync(true).await?;
        let mut tx = physical::begin(&backend).await?;
        let done = b::file(slot, 0, 0).fetch_one(&mut *tx).await?.0 == alternate;
        let old = b::file(switched, 0, 0).fetch_one(&mut *tx).await?.0;
        if old == target && offline && source != BackupSource::Online {
            ensure!(
                !b::discard_exists(ids[0], header.fragment)
                    .fetch_one(&mut *tx)
                    .await?,
                "retained backup queued for removal before an alternative was verified"
            );
        }
        ensure!(
            b::file(unrelated, 0, 0).fetch_one(&mut *tx).await?.0 == target,
            "automatic redirect moved an unrelated backup"
        );
        if done && old == if offline { alternate } else { target } {
            tx.commit().await?;
            for (index, slot) in slots.iter().enumerate() {
                let mut tx = physical::begin(&backend).await?;
                let (media, receipt, ..) = b::file(*slot, 0, 0).fetch_one(&mut *tx).await?;
                tx.commit().await?;
                let n = &disks[ids.iter().position(|v| *v == media).unwrap()];
                let read = backup_test_grant(
                    n,
                    key,
                    Action::BackupRead {
                        receipt: receipt.0.clone(),
                        offset: 0,
                        length: receipt.header.shard_bytes,
                    },
                )?;
                assert_eq!(
                    pool.read(read, ctl.clone())
                        .await?
                        .map_ok(|b| b.to_vec())
                        .try_concat()
                        .await?,
                    names[index].as_bytes()
                );
            }
            return Ok(());
        }
        let active: Vec<_> = m::list()
            .fetch_all(&mut *tx)
            .await?
            .into_iter()
            .filter(|row| {
                row.8 == Some(owner)
                    && matches!(
                        row.5.as_str(),
                        "moving" | "reverting" | "cleaning" | "undo_cleanup"
                    )
            })
            .map(|row| row.0)
            .collect();
        if !active.is_empty() {
            m::checked(active[tick % active.len()], i64::MIN)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        if let Some(MoveStep::Backup {
            job: step,
            slot,
            receipt,
            remove,
        }) = backend.advance_move().await?
        {
            let proof = if remove {
                None
            } else {
                ensure!(
                    step.target != ids[0]
                        || matches!(source, BackupSource::Online | BackupSource::FullRetained),
                    "automatic backup drain tried to rewrite an unavailable original disk"
                );
                let worker = std::sync::Arc::new(crate::storage::native::control::Control::new(
                    backend.clone(),
                    backend.clone(),
                    secrets.clone(),
                ));
                let proof = worker
                    .move_backup(&pool, &step, slot, &receipt, None)
                    .await?
                    .context("expected a verified replacement")?;
                if source == BackupSource::Cancel && step.source == target {
                    let node = disks[0].state.node_id;
                    let current = backend.handoff(p, node, None).await?;
                    backend
                        .handoff(
                            p,
                            node,
                            Some(HandoffInput {
                                revision: current.revision,
                                action: HandoffAction::Cancel,
                            }),
                        )
                        .await?;
                    ensure!(!backend.move_live(step.id, step.source, step.target).await?);
                    ensure!(
                        backend
                            .moved_backup(key, step.id, slot, &receipt, Some(&proof), None)
                            .await
                            .is_err()
                    );
                    for id in [step.id, job, step.id, job] {
                        let mut tx = physical::begin(&backend).await?;
                        m::checked(id, i64::MIN).execute(&mut *tx).await?;
                        tx.commit().await?;
                        backend.advance_move().await?;
                    }
                    let mut tx = physical::begin(&backend).await?;
                    ensure!(!m::occupied(ids[0], target).fetch_one(&mut *tx).await?);
                    ensure!(b::file(switched, 0, 0).fetch_one(&mut *tx).await?.0 == target);
                    ensure!(
                        !b::discard_exists(ids[0], header.fragment)
                            .fetch_one(&mut *tx)
                            .await?
                    );
                    assert!(disks[0].disk().root.join(&relative).is_file());
                    return Ok(());
                }
                Some(proof)
            };
            backend
                .moved_backup(key, step.id, slot, &receipt, proof.as_ref(), None)
                .await?;
        }
    }
    anyhow::bail!("backup drain did not finish on the independent same-group target")
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_drains_replace_a_full_target() -> Result<()> {
    backup_drain_target(false, false, BackupSource::Online).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_drains_replace_an_offline_target() -> Result<()> {
    backup_drain_target(true, false, BackupSource::Online).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn named_backup_replacements_keep_their_target() -> Result<()> {
    backup_drain_target(false, true, BackupSource::Online).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn interrupted_backup_drains_preserve_installed_files() -> Result<()> {
    backup_drain_target(true, false, BackupSource::Offline).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_drains_bypass_a_full_missing_original() -> Result<()> {
    backup_drain_target(true, false, BackupSource::FullMissing).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_drains_read_a_retained_full_original() -> Result<()> {
    backup_drain_target(true, false, BackupSource::FullRetained).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn cancelling_a_backup_redirect_keeps_the_original() -> Result<()> {
    backup_drain_target(true, false, BackupSource::Cancel).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn old_backup_removal_checks_the_current_disk() -> Result<()> {
    backup_drain_target(true, false, BackupSource::DelayedRemoval).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn manual_replacements_read_cancelled_backups() -> Result<()> {
    backup_drain_target(
        true,
        false,
        BackupSource::Restart {
            automatic: false,
            queued: false,
        },
    )
    .await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn later_drains_read_cancelled_backups() -> Result<()> {
    backup_drain_target(
        true,
        false,
        BackupSource::Restart {
            automatic: true,
            queued: false,
        },
    )
    .await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn queued_backups_can_supply_a_new_replacement() -> Result<()> {
    backup_drain_target(
        true,
        false,
        BackupSource::Restart {
            automatic: false,
            queued: true,
        },
    )
    .await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn queued_backup_drains_replace_offline_successors() -> Result<()> {
    backup_drain_target(true, false, BackupSource::QueuedDrain).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn queued_backup_drains_replace_missing_files() -> Result<()> {
    backup_drain_target(false, false, BackupSource::QueuedDrain).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn unwritten_backup_moves_release_the_destination() -> Result<()> {
    backup_drain_target(true, false, BackupSource::Unwritten).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn returning_backups_settle_the_old_checkpoint() -> Result<()> {
    backup_drain_target(true, false, BackupSource::Return).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn incomplete_backup_writes_release_the_destination() -> Result<()> {
    backup_drain_target(true, false, BackupSource::PartialWrite).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn complete_unpublished_backups_wait_for_a_witness() -> Result<()> {
    backup_drain_target(true, false, BackupSource::CompletePart).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn a_new_drain_rescues_its_retained_backups() -> Result<()> {
    backup_drain_target(true, false, BackupSource::Reprepare).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn unreadable_full_parts_wait_for_a_witness() -> Result<()> {
    backup_drain_target(true, false, BackupSource::UnreadablePart).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_drains_wait_for_layout_sync() -> Result<()> {
    backup_drain_target(false, false, BackupSource::LayoutSync).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn transient_backup_checks_keep_the_current_disk() -> Result<()> {
    backup_drain_target(false, false, BackupSource::TransientCheck).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_drains_wait_for_manual_cleanup() -> Result<()> {
    backup_drain_target(true, false, BackupSource::ManualCleanup).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_drains_reread_transient_disk_errors() -> Result<()> {
    backup_drain_target(false, false, BackupSource::OneReadError).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_drains_replace_a_persistently_unreadable_file() -> Result<()> {
    backup_drain_target(false, false, BackupSource::DiskReadError).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn cancelled_backup_rollbacks_release_an_offline_original() -> Result<()> {
    backup_drain_target(false, true, BackupSource::ManualRollback(Rollback::Offline)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn cancelled_backup_rollbacks_release_a_full_original() -> Result<()> {
    backup_drain_target(false, true, BackupSource::ManualRollback(Rollback::Full)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn cancelled_backup_rollbacks_release_a_read_only_original() -> Result<()> {
    backup_drain_target(
        false,
        true,
        BackupSource::ManualRollback(Rollback::ReadOnly),
    )
    .await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and a fault directory"]
async fn backup_rollbacks_retry_an_unacknowledged_write() -> Result<()> {
    backup_drain_target(false, true, BackupSource::ManualRollback(Rollback::Timeout)).await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and a fault directory"]
async fn backup_rollbacks_replace_a_stalled_source() -> Result<()> {
    backup_drain_target(
        false,
        true,
        BackupSource::ManualRollback(Rollback::StalledBody),
    )
    .await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and a fault directory"]
async fn backup_rollbacks_replace_a_source_stalled_after_its_payload() -> Result<()> {
    backup_drain_target(
        false,
        true,
        BackupSource::ManualRollback(Rollback::StalledEnd),
    )
    .await
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires an isolated database and a fault directory"]
async fn backup_rollbacks_recheck_a_lost_receipt_before_using_primaries() -> Result<()> {
    backup_drain_target(
        false,
        true,
        BackupSource::ManualRollback(Rollback::LostReceipt),
    )
    .await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_rollbacks_wait_for_queued_repair_from_a_retained_primary() -> Result<()> {
    Box::pin(queued_primary_rollback(RetainedPrimary::Healthy)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_rollbacks_release_a_missing_retained_primary() -> Result<()> {
    Box::pin(queued_primary_rollback(RetainedPrimary::Missing)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_rollbacks_release_a_damaged_retained_primary() -> Result<()> {
    Box::pin(queued_primary_rollback(RetainedPrimary::Damaged)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_rollbacks_release_a_truncated_repair_candidate() -> Result<()> {
    Box::pin(queued_primary_rollback(RetainedPrimary::TruncatedCandidate)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_rollbacks_check_the_complete_repair_body() -> Result<()> {
    Box::pin(queued_primary_rollback(RetainedPrimary::CorruptCandidate)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_rollbacks_check_a_sealed_repair_part() -> Result<()> {
    Box::pin(queued_primary_rollback(RetainedPrimary::CorruptPart)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_rollbacks_release_an_unreadable_repair_candidate() -> Result<()> {
    Box::pin(queued_primary_rollback(RetainedPrimary::Unreadable)).await
}

#[derive(PartialEq)]
enum RetainedPrimary {
    Healthy,
    Missing,
    Damaged,
    TruncatedCandidate,
    CorruptCandidate,
    CorruptPart,
    Unreadable,
}

async fn queued_primary_rollback(source: RetainedPrimary) -> Result<()> {
    use super::super::{
        queries::{storage_backup as b, storage_move as m},
        storage_payload::tests::next_move,
    };
    use crate::{
        authorization::Principal,
        model::{
            storage_cluster::{Members, MoveInput, MoveStep, StorageClusters},
            storage_repair::Repairs,
            storage_transfer::Action,
        },
        storage::native::control::Control,
    };
    let (fixture, ctl, pool, rows) =
        Box::pin(replacement_objects(&["retained primary"], 0)).await?;
    let (backend, cluster, primaries, secrets) = &fixture;
    let p = &Principal::Local;
    let key = &secrets.credential_key;
    let old = rows[0].receipt.as_ref().unwrap();
    let h = &old.header;
    let movement = Box::pin(begin_test_replacement(&fixture, 0, 1)).await?;
    Box::pin(run_test_fill(&ctl, &pool, h.fragment)).await?;
    Box::pin(next_move(backend, movement)).await?;
    let current = ctl
        .read_window(h.operation, h.sequence, 1)
        .await?
        .pop()
        .and_then(|m| m.receipt)
        .context("missing moved primary")?;
    ensure!(current.header.generation > h.generation);
    let backups = [
        live_member(backend, key, Some("archive"), true).await?,
        live_member(backend, key, Some("archive"), true).await?,
    ];
    let a = backups[0].announcement()?.media.media_id;
    let b_disk = backups[1].announcement()?.media.media_id;
    let layout = backend
        .add_members(
            p,
            cluster.id,
            Members {
                revision: backend.placement_snapshot(cluster.id).await?.0.revision,
                media_ids: vec![a, b_disk],
            },
        )
        .await?;
    let sync = async || -> Result<()> {
        sync_handoff_members(backend, primaries, key).await?;
        sync_handoff_members(backend, &backups, key).await
    };
    sync().await?;
    let slot = Uuid::now_v7();
    let mut tx = physical::begin(backend).await?;
    b::add(slot, h.operation, 0, 1).execute(&mut *tx).await?;
    b::assign(slot, "archive").execute(&mut *tx).await?;
    b::insert(slot, a, old).execute(&mut *tx).await?;
    b::checked(slot, h.sequence, h.shard, 1)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    let job = backend
        .start_move(
            p,
            cluster.id,
            MoveInput {
                revision: layout.revision,
                source: a,
                target: Some(b_disk),
                bytes_per_second: None,
            },
        )
        .await?;
    sync().await?;
    let ctl = std::sync::Arc::new(Control::new(
        backend.clone(),
        backend.clone(),
        secrets.clone(),
    ));
    let step = async || -> Result<_> {
        let MoveStep::Backup {
            job: selected,
            slot: selected_slot,
            receipt,
            remove: false,
        } = Box::pin(next_move(backend, job.id)).await?
        else {
            anyhow::bail!("missing backup copy")
        };
        ensure!(selected_slot == slot && receipt == *old);
        Ok(selected)
    };
    let forward = step().await?;
    let copy = Box::pin(ctl.move_backup(&pool, &forward, slot, old, None))
        .await?
        .context("backup was not installed")?;
    backend
        .moved_backup(key, job.id, slot, old, Some(&copy), None)
        .await?;
    backend
        .move_state(
            p,
            cluster.id,
            job.id,
            backend.placement_snapshot(cluster.id).await?.0.revision,
            "cancel",
        )
        .await?;
    sync().await?;
    let reverse = step().await?;
    ensure!(reverse.target == a);
    primaries[1].remove_fragment(&current.header).await?;
    backend.observe_damage(&current).await?;
    let repair = backend.repair(current.header.fragment).await?;
    ensure!(repair.damaged && repair.state == "queued" && repair.candidate.is_none());
    std::fs::remove_file(backups[1].disk().root.join(h.area.path(h.fragment)))?;
    ensure!(
        Box::pin(ctl.move_backup(&pool, &reverse, slot, old, None))
            .await
            .is_err(),
        "rollback skipped a queued repair with a retained source"
    );
    let mut tx = physical::begin(backend).await?;
    ensure!(
        m::backup_list(job.id, true).fetch_one(&mut *tx).await?.0 == slot
            && b::file(slot, h.sequence, h.shard)
                .fetch_one(&mut *tx)
                .await?
                .0
                == b_disk
    );
    tx.commit().await?;
    if source != RetainedPrimary::Healthy {
        let file = primaries[0].disk().root.join(h.area.path(h.fragment));
        let good = std::fs::read(&file)?;
        if source == RetainedPrimary::Missing {
            std::fs::remove_file(&file)?;
        } else {
            std::fs::write(&file, b"damaged retained primary")?;
        }
        ensure!(
            Box::pin(run_test_fill(&ctl, &pool, current.header.fragment))
                .await
                .is_err()
        );
        ensure!(backend.repair(current.header.fragment).await?.state == "writing");
        let broken = if matches!(
            source,
            RetainedPrimary::TruncatedCandidate
                | RetainedPrimary::CorruptCandidate
                | RetainedPrimary::CorruptPart
                | RetainedPrimary::Unreadable
        ) {
            use crate::storage::native::replication::{Operation, Reply};
            use futures_util::StreamExt;
            let plan = ctl
                .next_fill(current.header.fragment)
                .await?
                .context("missing repair")?;
            let Reply::Window { mut targets, .. } =
                ctl.replicate(&plan, Operation::Window, i64::MAX).await?
            else {
                anyhow::bail!("missing candidate window")
            };
            let target = targets.pop().context("missing candidate grant")?;
            let proof = pool
                .write(
                    target,
                    futures_util::stream::iter([Ok(bytes::Bytes::from_static(
                        b"retained primary",
                    ))])
                    .boxed(),
                    ctl.as_ref(),
                )
                .await?;
            let header = proof.receipt.receipt.header;
            let mut path = primaries[1].disk().root.join(h.area.path(header.fragment));
            if source == RetainedPrimary::CorruptPart {
                let part = path.with_extension("part");
                std::fs::rename(&path, &part)?;
                path = part;
            }
            let mut bytes = std::fs::read(&path)?;
            if source == RetainedPrimary::TruncatedCandidate {
                bytes.truncate(7);
            } else if source == RetainedPrimary::Unreadable {
                std::fs::write(path.with_added_extension("test-eio"), [])?;
            } else {
                bytes[crate::content::fragment::HEADER_SIZE] ^= 1;
            }
            std::fs::write(&path, &bytes)?;
            Some((path, bytes))
        } else {
            None
        };
        let probe = if source == RetainedPrimary::Unreadable {
            let header = backend
                .repair(current.header.fragment)
                .await?
                .candidate
                .context("missing candidate")?;
            let target = backup_test_grant(
                &primaries[1],
                key,
                Action::Stat {
                    header,
                    verify: true,
                },
            )?;
            let mut initial = target.authorization.grant;
            initial.expires = initial.issued + 15;
            let manifest = primaries[1]
                .announcement()?
                .manifest
                .context("missing storage membership")?;
            let signed =
                crate::model::storage_transfer::SignedGrant::sign(initial, key, &manifest)?;
            let renewed = ctl
                .renew(&signed)
                .await
                .context("renew live candidate probe")?;
            signed.grant.renewal(&renewed.grant)?;
            Some(renewed)
        } else {
            None
        };
        ensure!(
            Box::pin(ctl.move_backup(&pool, &reverse, slot, old, None))
                .await?
                .is_none(),
            "confirmed loss kept the rollback waiting"
        );
        let mut tx = physical::begin(backend).await?;
        ensure!(
            m::backup_list(job.id, true)
                .fetch_optional(&mut *tx)
                .await?
                .is_none()
        );
        ensure!(
            b::file(slot, h.sequence, h.shard)
                .fetch_one(&mut *tx)
                .await?
                .0
                == b_disk
        );
        tx.commit().await?;
        if let Some((path, bytes)) = broken {
            ensure!(
                std::fs::read(path)? == bytes,
                "rollback changed the damaged candidate"
            );
        }
        // A repaired physical disk can still supply a fully verified retry.
        std::fs::write(file, good)?;
        Box::pin(run_test_fill(&ctl, &pool, current.header.fragment)).await?;
        if let Some(probe) = probe {
            ensure!(ctl.renew(&probe).await.is_err());
        }
        return Ok(());
    }
    Box::pin(run_test_fill(&ctl, &pool, current.header.fragment)).await?;
    let copy = Box::pin(ctl.move_backup(&pool, &reverse, slot, old, None))
        .await?
        .context("repaired primary was not used")?;
    backend
        .moved_backup(key, job.id, slot, old, Some(&copy), None)
        .await?;
    let mut tx = physical::begin(backend).await?;
    ensure!(
        b::file(slot, h.sequence, h.shard)
            .fetch_one(&mut *tx)
            .await?
            .0
            == a
    );
    tx.commit().await?;
    let check = backup_test_grant(
        &backups[0],
        key,
        Action::BackupCheck {
            receipt: old.clone(),
            verify_since: None,
            evidence: None,
        },
    )?;
    ensure!(
        pool.check_fragment(&check, &FixedTestGrant)
            .await?
            .receipt
            .receipt
            == *old
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_rollbacks_wait_for_an_in_place_primary() -> Result<()> {
    Box::pin(backup_drain_target(
        false,
        true,
        BackupSource::ManualRollback(Rollback::RepairingPrimary),
    ))
    .await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_rollbacks_restore_a_writable_missing_file() -> Result<()> {
    backup_drain_target(false, true, BackupSource::ManualRollback(Rollback::Missing)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_rollbacks_reuse_intact_files_on_full_disks() -> Result<()> {
    backup_drain_target(false, true, BackupSource::ManualRollback(Rollback::Intact)).await
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_drains_rescue_retained_files_after_rollback() -> Result<()> {
    Box::pin(backup_drain_target(
        false,
        true,
        BackupSource::ManualRollback(Rollback::Drain),
    ))
    .await
}
