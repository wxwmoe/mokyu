use super::*;
use crate::content::fragment::{self, Area};
use crate::model::storage_cluster::{
    Acknowledgement, Cluster, FORMAT, Group, Layout, Manifest, Member, Policy, Topology,
};

pub(crate) async fn fixture() -> Result<(Backend, Cluster)> {
    assert_eq!(
        std::env::var("MOKYU_TEST_ALLOW_STATE_CHANGES")?,
        "isolated-only"
    );
    let backend = q::test_backend().await?;
    let cluster = fixture_cluster(&backend).await?;
    Ok((backend, cluster))
}

async fn fixture_cluster(backend: &Backend) -> Result<Cluster> {
    let mut tx = q::begin(backend).await?;
    let members: Vec<_> = (0..2)
        .map(|index| Member {
            media_id: Uuid::now_v7(),
            node_id: Uuid::now_v7(),
            state: "available".into(),
            topology: Topology {
                url: format!("tcp://storage-{index}.example:9003"),
                region: None,
                storage_group: format!("host-{index}"),
                purpose: "primary".into(),
            },
        })
        .collect();
    let group = Group {
        replacing: None,
        id: Uuid::now_v7(),
        layout: Layout::default(),
        members: members.iter().map(|m| m.media_id).collect(),
    };
    let id = Uuid::now_v7();
    let cluster = Cluster {
        id,
        name: format!("payload-{id}"),
        revision: 1,
        policy: Policy::default(),
        state: "layout_enabled".into(),
        manifest: Manifest {
            format_version: FORMAT,
            record_id: Uuid::now_v7(),
            publication_key: [1; 32],
            cluster_id: id,
            deployment_id: super::super::queries::storage_cluster::deployment()
                .fetch_one(&mut *tx)
                .await?,
            takeover_epoch: 1,
            revision: 1,
            previous: None,
            members,
            groups: vec![group.clone()],
        },
    };
    super::super::queries::storage_cluster::insert(&cluster)
        .execute(&mut *tx)
        .await?;
    super::super::queries::storage_cluster::history(&cluster, &cluster.manifest.digest()?)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(cluster)
}

pub(crate) fn backup_intent(cluster: &Cluster, namespace: Uuid) -> Intent {
    let group = &cluster.manifest.groups[0];
    Intent {
        operation: Uuid::now_v7(),
        namespace,
        payload: Uuid::now_v7(),
        revision: 1,
        cluster: cluster.id,
        layout_revision: cluster.revision as u64,
        takeover_epoch: 1,
        group: group.id,
        layout: group.layout.clone(),
        members: Vec::new(),
        area: Area::Blocks,
        total: 1,
        acknowledgement: Acknowledgement::All,
    }
}

async fn change_copies(backend: &Backend, cluster: &Cluster, copies: u16) -> Result<Cluster> {
    use crate::model::storage_cluster::{StorageClusters, Update};
    let mut policy = cluster.policy.clone();
    policy.backup_copies = copies;
    backend
        .update(
            &crate::authorization::Principal::Local,
            cluster.id,
            Update {
                revision: cluster.revision,
                name: cluster.name.clone(),
                policy,
            },
        )
        .await
}

pub(crate) fn backup_receipt(mut header: crate::content::fragment::Header) -> Result<Receipt> {
    header.digest = [3; 32];
    let root = [1; 32];
    Ok(Receipt {
        commitment: fragment::commitment(&header, &root)?,
        header,
        root,
    })
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_policy_covers_uncommitted_publications() -> Result<()> {
    use super::super::queries::storage_backup as b;
    use crate::model::storage_backup::Backups;
    use std::time::Duration;
    let (backend, cluster) = fixture().await?;
    let intent = backup_intent(&cluster, Uuid::now_v7());
    let until = chrono::Utc::now().timestamp_micros() + 60_000_000;
    backend.prepare(&intent, until).await?;
    let receipts = backend
        .write_window(intent.operation, 0, 1, until)
        .await?
        .into_iter()
        .map(|m| backup_receipt(m.header))
        .collect::<Result<Vec<_>>>()?;
    backend.receipts(intent.operation, &receipts).await?;
    let mut publisher = q::begin(&backend).await?;
    publish_in(&mut publisher, intent.operation).await?;
    assert_eq!(
        b::slots(intent.operation)
            .fetch_one(&mut *publisher)
            .await?,
        0
    );
    let reconcile = async {
        change_copies(&backend, &cluster, 2).await?;
        while backend.backfill_backups().await? {}
        Ok::<_, anyhow::Error>(())
    };
    tokio::pin!(reconcile);
    // An update may proceed, but the scan cannot finish past this uncommitted publication.
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut reconcile)
            .await
            .is_err()
    );
    publisher.commit().await?;
    tokio::time::timeout(Duration::from_secs(10), reconcile).await??;
    let mut tx = q::begin(&backend).await?;
    assert_eq!(b::slots(intent.operation).fetch_one(&mut *tx).await?, 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_workers_wait_for_the_payload_before_the_slot() -> Result<()> {
    use super::super::queries::storage_backup as b;
    use crate::model::storage_backup::Backups;
    use std::time::Duration;
    let (backend, cluster) = fixture().await?;
    let cluster = change_copies(&backend, &cluster, 1).await?;
    let intent = backup_intent(&cluster, Uuid::now_v7());
    let slot = Uuid::now_v7();
    let media = Uuid::now_v7();
    let receipt = backup_receipt(intent.header(
        0,
        0,
        0,
        cluster.manifest.groups[0].members[0],
        Uuid::now_v7(),
    )?)?;
    let mut tx = q::begin(&backend).await?;
    q::insert(&intent).execute(&mut *tx).await?;
    q::publish(intent.operation).execute(&mut *tx).await?;
    b::add(slot, intent.operation, 0, 1)
        .execute(&mut *tx)
        .await?;
    b::insert(slot, media, &receipt).execute(&mut *tx).await?;
    tx.commit().await?;
    for allocate in [false, true] {
        let mut scan = q::begin(&backend).await?;
        current(&mut scan, intent.operation).await?;
        let worker = async {
            if allocate {
                assert_eq!(backend.backup_file(slot, 0, 0).await?.media, media);
            } else {
                let mut tx = q::begin(&backend).await?;
                assert!(fill_plan(&mut tx, slot).await?.is_some());
                tx.commit().await?;
            }
            Ok::<_, anyhow::Error>(())
        };
        tokio::pin!(worker);
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut worker)
                .await
                .is_err()
        );
        tokio::time::timeout(
            Duration::from_secs(2),
            b::reset(slot, 2).execute(&mut *scan),
        )
        .await??;
        scan.commit().await?;
        tokio::time::timeout(Duration::from_secs(10), worker).await??;
    }
    while backend.backfill_backups().await? {}
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn withdrawn_backups_release_only_unconfirmed_bytes() -> Result<()> {
    use super::super::{
        queries::{
            storage_backup as b, storage_capacity as cap, storage_move as moves, storage_repair,
        },
        storage_backup,
    };
    use crate::model::{storage_backup::Backups, storage_cluster::MemberMove};
    let (backend, cluster) = fixture().await?;
    let cluster = change_copies(&backend, &cluster, 1).await?;
    let mut intent = backup_intent(&cluster, Uuid::now_v7());
    intent.total = intent.span() + 1;
    let op = intent.operation;
    let slot = Uuid::now_v7();
    let media = Uuid::now_v7();
    let target = Uuid::now_v7();
    let source = cluster.manifest.groups[0].members[0];
    let kept = backup_receipt(intent.header(0, 0, 0, source, Uuid::now_v7())?)?;
    let pending = backup_receipt(intent.header(1, 0, 0, source, Uuid::now_v7())?)?;
    let size = |r: &Receipt| (r.header.file_bytes() + 65536) as i64;
    let job = MemberMove {
        id: Uuid::now_v7(),
        cluster: cluster.id,
        group: Uuid::nil(),
        source: media,
        target,
        state: "moving".into(),
        bytes_per_second: 8192,
    };
    let mut tx = q::begin(&backend).await?;
    q::insert(&intent).execute(&mut *tx).await?;
    q::publish(op).execute(&mut *tx).await?;
    b::add(slot, op, 0, 1).execute(&mut *tx).await?;
    b::assign(slot, "archive").execute(&mut *tx).await?;
    for r in [&kept, &pending] {
        b::insert(slot, media, r).execute(&mut *tx).await?;
        storage_repair::reserve(op, media, cluster.id, size(r))
            .execute(&mut *tx)
            .await?;
    }
    b::checked(slot, 0, 0, 1).execute(&mut *tx).await?;
    // A move staged by an older control can have allocated its target too.
    moves::add(&job, 1).execute(&mut *tx).await?;
    moves::backup_stage(job.id, slot, &pending)
        .execute(&mut *tx)
        .await?;
    storage_repair::reserve(op, target, cluster.id, size(&pending))
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    let cluster = change_copies(&backend, &cluster, 0).await?;
    while backend.backfill_backups().await? {}
    let mut tx = q::begin(&backend).await?;
    assert_eq!(b::count(slot).fetch_one(&mut *tx).await?, 1);
    assert!(
        b::file(slot, 1, 0)
            .fetch_optional(&mut *tx)
            .await?
            .is_none()
    );
    assert_eq!(
        cap::reserved(op, media).fetch_one(&mut *tx).await?,
        size(&kept)
    );
    assert!(
        cap::reserved(op, target)
            .fetch_optional(&mut *tx)
            .await?
            .is_none()
    );
    assert!(
        moves::backup_list(job.id, false)
            .fetch_optional(&mut *tx)
            .await?
            .is_none()
    );
    assert_eq!(
        moves::backup_ref(media).fetch_one(&mut *tx).await?.2.0,
        kept
    );
    assert!(
        b::discard_exists(media, pending.header.fragment)
            .fetch_one(&mut *tx)
            .await?
    );
    assert!(
        b::discard_exists(target, pending.header.fragment)
            .fetch_one(&mut *tx)
            .await?
    );
    tx.commit().await?;
    assert!(backend.backup_file(slot, 1, 0).await.is_err());
    assert!(backend.claim_backup_discard(&[]).await?.is_none());
    change_copies(&backend, &cluster, 1).await?;
    let mut tx = q::begin(&backend).await?;
    assert!(storage_backup::reusable(&mut tx, media, pending.header.fragment).await?);
    assert_eq!(moves::status(target).fetch_one(&mut *tx).await?.4, 1);
    let token = Uuid::now_v7();
    b::claim_discard(target, pending.header.fragment, token, i64::MAX)
        .execute(&mut *tx)
        .await?;
    assert!(!storage_backup::reusable(&mut tx, target, pending.header.fragment).await?);
    b::finish_discard(target, pending.header.fragment, Uuid::now_v7())
        .execute(&mut *tx)
        .await?;
    assert!(!storage_backup::reusable(&mut tx, target, pending.header.fragment).await?);
    assert_eq!(moves::status(target).fetch_one(&mut *tx).await?.4, 1);
    b::finish_discard(target, pending.header.fragment, token)
        .execute(&mut *tx)
        .await?;
    assert!(!storage_backup::reusable(&mut tx, target, pending.header.fragment).await?);
    assert_eq!(moves::status(target).fetch_one(&mut *tx).await?.4, 0);
    assert_eq!(
        b::reuse(target, pending.header.fragment, i64::MAX)
            .execute(&mut *tx)
            .await?
            .rows_affected(),
        1
    );
    tx.commit().await?;
    while backend.backfill_backups().await? {}
    Ok(())
}

fn backup_move(cluster: &Cluster) -> crate::model::storage_cluster::MemberMove {
    crate::model::storage_cluster::MemberMove {
        id: Uuid::now_v7(),
        cluster: cluster.id,
        group: Uuid::nil(),
        source: Uuid::now_v7(),
        target: Uuid::now_v7(),
        state: "moving".into(),
        bytes_per_second: 8192,
    }
}

pub(crate) async fn next_move(
    backend: &Backend,
    id: Uuid,
) -> Result<crate::model::storage_cluster::MoveStep> {
    use super::super::queries::storage_move as moves;
    use crate::model::storage_cluster::StorageClusters;
    let mut tx = q::begin(backend).await?;
    moves::checked(id, i64::MIN).execute(&mut *tx).await?;
    tx.commit().await?;
    backend.advance_move().await?.context("missing move")
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn cancelling_unswitched_backups_needs_no_source() -> Result<()> {
    use super::super::queries::{storage_journal as journal, storage_move as moves};
    use crate::{
        authorization::Principal,
        model::storage_cluster::{MoveStep, StorageClusters},
    };
    let (backend, cluster) = fixture().await?;
    let job = backup_move(&cluster);
    let busy = backup_move(&cluster);
    let ns = Uuid::now_v7();
    let mut tx = q::begin(&backend).await?;
    moves::add(&job, 1).execute(&mut *tx).await?;
    moves::add(&busy, 1).execute(&mut *tx).await?;
    let owner = Uuid::now_v7();
    moves::claim_copy(
        busy.id,
        owner,
        chrono::Utc::now().timestamp_micros() + 60_000_000,
    )
    .execute(&mut *tx)
    .await?;
    journal::ensure_evidence(ns, job.target)
        .execute(&mut *tx)
        .await?;
    journal::receipt(ns, job.target, 1)
        .execute(&mut *tx)
        .await?;
    assert!(
        moves::lagging(job.target, job.source)
            .fetch_optional(&mut *tx)
            .await?
            .is_some()
    );
    tx.commit().await?;

    backend
        .move_state(
            &Principal::Local,
            cluster.id,
            job.id,
            cluster.revision,
            "cancel",
        )
        .await?;
    for _ in 0..2 {
        assert!(matches!(
            backend.next_move_step(false).await?,
            Some(MoveStep::Advanced)
        ));
    }
    let mut tx = q::begin(&backend).await?;
    assert_eq!(
        moves::copy_owner(busy.id).fetch_one(&mut *tx).await?.0,
        Some(owner)
    );
    assert_eq!(moves::job(job.id).fetch_one(&mut *tx).await?.5, "cancelled");
    assert!(
        !moves::occupied(job.source, job.target)
            .fetch_one(&mut *tx)
            .await?
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn cancelled_stages_release_only_their_reserved_bytes() -> Result<()> {
    use super::super::queries::{
        storage_backup as b, storage_capacity as cap, storage_move as moves, storage_repair,
    };
    use crate::{
        authorization::Principal,
        model::storage_cluster::{Accounting, StorageClusters},
    };
    let (backend, cluster) = fixture().await?;
    let job = backup_move(&cluster);
    let slot = Uuid::now_v7();
    let mut intent = backup_intent(&cluster, Uuid::now_v7());
    intent.total = 2 * intent.span() + 1;
    let op = intent.operation;
    let primary = cluster.manifest.groups[0].members[0];
    let receipt = |seq| backup_receipt(intent.header(seq, 0, 0, primary, Uuid::now_v7())?);
    let (verified, staged, pending) = (receipt(0)?, receipt(1)?, receipt(2)?);
    let bytes = |r: &Receipt| (r.header.file_bytes() + 65536) as i64;
    let stamp = Accounting {
        boot: Uuid::now_v7(),
        revision: 3,
    };
    let mut tx = q::begin(&backend).await?;
    q::insert(&intent).execute(&mut *tx).await?;
    q::publish(op).execute(&mut *tx).await?;
    b::add(slot, op, 0, 1).execute(&mut *tx).await?;
    b::assign(slot, "archive").execute(&mut *tx).await?;
    moves::add(&job, 1).execute(&mut *tx).await?;
    for (media, r) in [
        (job.target, &verified),
        (job.source, &staged),
        (job.target, &pending),
    ] {
        b::insert(slot, media, r).execute(&mut *tx).await?;
        storage_repair::reserve(op, job.target, cluster.id, bytes(r))
            .execute(&mut *tx)
            .await?;
    }
    b::checked(slot, 0, 0, 1).execute(&mut *tx).await?;
    b::checked(slot, 1, 0, 1).execute(&mut *tx).await?;
    cap::stamp(op, job.target, stamp, false)
        .execute(&mut *tx)
        .await?;
    moves::backup_stage(job.id, slot, &staged)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;

    for revision in [cluster.revision, cluster.revision + 1] {
        backend
            .move_state(&Principal::Local, cluster.id, job.id, revision, "cancel")
            .await?;
    }
    let mut tx = q::begin(&backend).await?;
    assert_eq!(
        cap::reserved(op, job.target).fetch_one(&mut *tx).await?,
        bytes(&verified) + bytes(&pending)
    );
    assert!(
        moves::backup_remaining(job.id)
            .fetch_optional(&mut *tx)
            .await?
            .is_none()
    );
    assert!(
        b::discard_exists(job.target, staged.header.fragment)
            .fetch_one(&mut *tx)
            .await?
    );
    assert_eq!(b::file(slot, 1, 0).fetch_one(&mut *tx).await?.0, job.source);
    assert_eq!(b::file(slot, 0, 0).fetch_one(&mut *tx).await?.0, job.target);
    assert!(b::file(slot, 2, 0).fetch_one(&mut *tx).await?.2.is_none());
    moves::state(job.id, "cancelled").execute(&mut *tx).await?;
    // An older cancellation could leave the aggregate incomplete even after all receipts arrived.
    assert_eq!(
        cap::settle_backup(job.target, stamp)
            .execute(&mut *tx)
            .await?
            .rows_affected(),
        0
    );
    b::checked(slot, 2, 0, 1).execute(&mut *tx).await?;
    let other = crate::model::storage_cluster::MemberMove {
        target: job.target,
        ..backup_move(&cluster)
    };
    moves::add(&other, 1).execute(&mut *tx).await?;
    moves::backup_stage(other.id, slot, &staged)
        .execute(&mut *tx)
        .await?;
    assert_eq!(
        cap::settle_backup(job.target, stamp)
            .execute(&mut *tx)
            .await?
            .rows_affected(),
        0
    );
    moves::backup_discarded(other.id, slot, 1, 0)
        .execute(&mut *tx)
        .await?;
    let stale = Accounting {
        revision: stamp.revision - 1,
        ..stamp
    };
    assert_eq!(
        cap::settle_backup(job.target, stale)
            .execute(&mut *tx)
            .await?
            .rows_affected(),
        0
    );
    assert_eq!(
        cap::settle_backup(job.target, stamp)
            .execute(&mut *tx)
            .await?
            .rows_affected(),
        1
    );
    let isolated = backup_move(&cluster);
    moves::add(&isolated, 1).execute(&mut *tx).await?;
    moves::backup_stage(isolated.id, slot, &staged)
        .execute(&mut *tx)
        .await?;
    storage_repair::reserve(op, isolated.target, cluster.id, bytes(&staged))
        .execute(&mut *tx)
        .await?;
    assert_eq!(
        moves::backup_release(op, isolated.target)
            .execute(&mut *tx)
            .await?
            .rows_affected(),
        0
    );
    moves::backup_discarded(isolated.id, slot, 1, 0)
        .execute(&mut *tx)
        .await?;
    assert_eq!(
        moves::backup_release(op, isolated.target)
            .execute(&mut *tx)
            .await?
            .rows_affected(),
        1
    );
    Ok(())
}

pub(crate) async fn failing_backup(
    backend: &Backend,
    cluster: &Cluster,
) -> Result<(crate::model::storage_cluster::MemberMove, Intent)> {
    use super::super::queries::{storage_backup as b, storage_move as moves};
    let blocked = backup_move(cluster);
    let slot = Uuid::now_v7();
    let intent = backup_intent(cluster, Uuid::now_v7());
    let primary = cluster.manifest.groups[0].members[0];
    let r = backup_receipt(intent.header(0, 0, 0, primary, Uuid::now_v7())?)?;
    let mut tx = q::begin(backend).await?;
    q::insert(&intent).execute(&mut *tx).await?;
    q::publish(intent.operation).execute(&mut *tx).await?;
    b::add(slot, intent.operation, 0, 1)
        .execute(&mut *tx)
        .await?;
    b::assign(slot, "archive").execute(&mut *tx).await?;
    b::insert(slot, blocked.source, &r)
        .execute(&mut *tx)
        .await?;
    b::checked(slot, 0, 0, 1).execute(&mut *tx).await?;
    moves::add(&blocked, 1).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok((blocked, intent))
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn blocked_disk_moves_yield_to_other_jobs() -> Result<()> {
    use super::super::queries::{storage_capacity as cap, storage_move as moves};
    use crate::model::storage_cluster::{MoveStep, StorageClusters};
    let (backend, cluster) = fixture().await?;
    let other_cluster = fixture_cluster(&backend).await?;
    let (blocked, intent) = failing_backup(&backend, &cluster).await?;
    let healthy = backup_move(&other_cluster);
    let mut tx = q::begin(&backend).await?;
    moves::add(&healthy, 1).execute(&mut *tx).await?;
    moves::checked(blocked.id, i64::MIN)
        .execute(&mut *tx)
        .await?;
    moves::checked(healthy.id, i64::MIN + 1)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;

    let error = backend
        .advance_move()
        .await
        .err()
        .context("offline target was accepted")?;
    assert!(
        format!("{error:#}").contains("full or unavailable"),
        "{error:#}"
    );
    let mut tx = q::begin(&backend).await?;
    assert_eq!(
        moves::due(chrono::Utc::now().timestamp_micros(), true)
            .fetch_one(&mut *tx)
            .await?,
        healthy.id
    );
    assert!(
        cap::reserved(intent.operation, blocked.target)
            .fetch_optional(&mut *tx)
            .await?
            .is_none()
    );
    assert!(
        moves::backup_remaining(blocked.id)
            .fetch_optional(&mut *tx)
            .await?
            .is_none()
    );
    tx.commit().await?;
    assert!(matches!(
        backend.advance_move().await?,
        Some(MoveStep::Advanced)
    ));
    let mut tx = q::begin(&backend).await?;
    assert_eq!(
        moves::job(healthy.id).fetch_one(&mut *tx).await?.5,
        "cleaning"
    );
    moves::state(blocked.id, "paused").execute(&mut *tx).await?;
    moves::state(healthy.id, "completed")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn damaged_backup_retirement_requires_a_confirmed_move() -> Result<()> {
    use super::super::queries::{storage_backup as b, storage_move as moves};
    use crate::model::storage_backup::{Backups, Discard};
    let (backend, cluster) = fixture().await?;
    let job = backup_move(&cluster);
    let intent = backup_intent(&cluster, Uuid::now_v7());
    let r = backup_receipt(intent.header(
        0,
        0,
        0,
        cluster.manifest.groups[0].members[0],
        Uuid::now_v7(),
    )?)?;
    let slot = Uuid::now_v7();
    let item = Discard {
        media: job.source,
        receipt: r.clone(),
        token: Uuid::now_v7(),
        expires: 90,
    };
    let mut tx = q::begin(&backend).await?;
    q::insert(&intent).execute(&mut *tx).await?;
    b::add(slot, intent.operation, 0, 1)
        .execute(&mut *tx)
        .await?;
    moves::add(&job, 1).execute(&mut *tx).await?;
    b::discard(item.media, &r, 1).execute(&mut *tx).await?;
    b::claim_discard(item.media, r.header.fragment, item.token, 100)
        .execute(&mut *tx)
        .await?;
    moves::backup_stage(job.id, slot, &r)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    assert!(!backend.can_quarantine_discard(&item).await?);
    let mut tx = q::begin(&backend).await?;
    moves::backup_confirm(job.id, slot, 0, 0)
        .execute(&mut *tx)
        .await?;
    moves::backup_removed(job.id, slot, 0, 0)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    assert!(backend.can_quarantine_discard(&item).await?);
    assert!(
        !backend
            .can_quarantine_discard(&Discard {
                token: Uuid::now_v7(),
                ..item
            })
            .await?
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn backup_scans_share_pages_and_finish_their_original_window() -> Result<()> {
    use super::super::queries::{storage_backup as backup, storage_cluster as clusters};
    use crate::model::{storage_backup::Backups, storage_cluster::StorageClusters};
    let (backend, first) = fixture().await?;
    let namespace = Uuid::now_v7();
    let mut second = first.clone();
    second.id = Uuid::now_v7();
    second.name = format!("backup-{}", second.id);
    second.manifest.cluster_id = second.id;
    let mut tx = q::begin(&backend).await?;
    clusters::insert(&second).execute(&mut *tx).await?;
    for cluster in [&first, &second] {
        for _ in 0..33 {
            let intent = backup_intent(cluster, namespace);
            q::insert(&intent).execute(&mut *tx).await?;
            q::publish(intent.operation).execute(&mut *tx).await?;
        }
    }
    tx.commit().await?;
    for cluster in [&first, &second] {
        backend
            .verify_backups(&crate::authorization::Principal::Local, cluster.id, 1)
            .await?;
    }
    assert!(backend.backfill_backups().await?);
    let mut tx = q::begin(&backend).await?;
    let (after, through, _) = backup::cursor(first.id).fetch_one(&mut *tx).await?;
    assert!(!after.is_nil() && after < through);
    assert!(
        backup::cursor(second.id)
            .fetch_one(&mut *tx)
            .await?
            .0
            .is_nil()
    );
    for _ in 0..48 {
        let intent = backup_intent(&first, namespace);
        assert!(intent.operation > through);
        q::insert(&intent).execute(&mut *tx).await?;
        q::publish(intent.operation).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    drop(backend);
    let reopened = q::test_backend().await?;
    assert!(reopened.backfill_backups().await?);
    let mut tx = q::begin(&reopened).await?;
    assert!(
        !backup::cursor(second.id)
            .fetch_one(&mut *tx)
            .await?
            .0
            .is_nil()
    );
    assert_eq!(
        backup::cursor(first.id).fetch_one(&mut *tx).await?.1,
        through
    );
    tx.commit().await?;
    for _ in 0..4 {
        assert!(reopened.backfill_backups().await?);
    }
    assert!(!reopened.backfill_backups().await?);
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn retired_primaries_only_wait_for_requested_backups() -> Result<()> {
    use super::super::queries::{storage_backup as backup, storage_journal};
    use crate::model::storage_cluster::{StorageClusters, Update};
    let (backend, mut cluster) = fixture().await?;
    let namespace = Uuid::now_v7();
    let intent = backup_intent(&cluster, namespace);
    let op = intent.operation;
    let until = chrono::Utc::now().timestamp_micros() + 80_000_000;
    backend.prepare(&intent, until).await?;
    let header = backend
        .write_window(op, 0, 1, until)
        .await?
        .remove(0)
        .header;
    let root = [1; 32];
    let receipt = Receipt {
        commitment: fragment::commitment(&header, &root)?,
        header,
        root,
    };
    backend.retire(op).await?;
    let ids = [Uuid::now_v7(), Uuid::now_v7()];
    let mut tx = q::begin(&backend).await?;
    storage_journal::test_expire(op).execute(&mut *tx).await?;
    for (index, id) in ids.iter().enumerate() {
        backup::add(*id, op, index as i32, 1)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    for copies in [2, 1, 0, 2] {
        let mut policy = cluster.policy.clone();
        policy.backup_copies = copies;
        cluster = backend
            .update(
                &crate::authorization::Principal::Local,
                cluster.id,
                Update {
                    revision: cluster.revision,
                    name: cluster.name.clone(),
                    policy,
                },
            )
            .await?;
        let mut tx = q::begin(&backend).await?;
        for (i, id) in ids.iter().enumerate() {
            assert_eq!(
                backup::required(*id).fetch_one(&mut *tx).await?,
                i < copies as usize
            );
        }
        assert_eq!(backup::pending(op).fetch_one(&mut *tx).await?, copies > 0);
        if copies == 1 {
            backup::finish(ids[0], 1).execute(&mut *tx).await?;
            assert!(!backup::pending(op).fetch_one(&mut *tx).await?);
        }
        if copies == 0 {
            // Rechecking an existing surplus file must not renew the retired primary's lease.
            backup::insert(ids[1], Uuid::now_v7(), &receipt)
                .execute(&mut *tx)
                .await?;
            backup::checked(ids[1], 0, 0, 1).execute(&mut *tx).await?;
            backup::reset(ids[1], 2).execute(&mut *tx).await?;
            assert!(fill_plan(&mut tx, ids[1]).await?.is_some());
            assert_eq!(current(&mut tx, op).await?.protected_until, 0);
        }
        tx.commit().await?;
        if copies < 2 {
            assert_eq!(backend.reclaim_page(op, false).await?.unwrap().len(), 2);
        } else {
            assert!(backend.reclaim_page(op, false).await.is_err());
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires MOKYU_TEST_PAYLOAD_CONFIG and an isolated database"]
async fn storage_collection_rotates_failed_batches() -> Result<()> {
    let (backend, cluster) = fixture().await?;
    let group = &cluster.manifest.groups[0];
    let namespace = Uuid::now_v7();
    let mut operations = Vec::new();
    for _ in 0..66 {
        let intent = Intent {
            operation: Uuid::now_v7(),
            namespace,
            payload: Uuid::now_v7(),
            revision: 1,
            cluster: cluster.id,
            layout_revision: 1,
            takeover_epoch: 1,
            group: group.id,
            layout: group.layout.clone(),
            members: Vec::new(),
            area: Area::Blocks,
            total: 1,
            acknowledgement: Acknowledgement::All,
        };
        let until = chrono::Utc::now().timestamp_micros() + 80_000_000;
        backend.prepare(&intent, until).await?;
        backend.write_window(intent.operation, 0, 1, until).await?;
        backend.retire(intent.operation).await?;
        let mut tx = q::begin(&backend).await?;
        super::super::queries::storage_journal::test_expire(intent.operation)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        operations.push(intent.operation);
    }
    operations.sort();
    assert_eq!(
        backend.collect_candidates(namespace, 64).await?,
        operations[..64]
    );
    // Unreachable storage in the first batch must not starve later files.
    assert_eq!(
        backend.collect_candidates(namespace, 64).await?,
        operations[64..]
    );
    assert!(backend.collect_candidates(namespace, 64).await?.is_empty());
    let mut tx = q::begin(&backend).await?;
    q::claim_collection(operations[0], i64::MAX, 0)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    assert_eq!(
        backend.collect_candidates(namespace, 64).await?,
        [operations[0]]
    );
    assert_eq!(
        backend
            .reclaim_page(operations[0], false)
            .await?
            .unwrap()
            .len(),
        2
    );
    assert!(matches!(
        backend.claim_collection_page(operations[0], Uuid::now_v7()).await?,
        CollectionPage::Ready(rows, _) if rows.len() == 2
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires MOKYU_TEST_PAYLOAD_CONFIG and an isolated database"]
async fn storage_cleanup_passes_a_full_page_of_unavailable_fragments() -> Result<()> {
    let (backend, cluster) = fixture().await?;
    let group = &cluster.manifest.groups[0];
    for area in [Area::Blocks, Area::Recovery] {
        let mut intent = Intent {
            operation: Uuid::now_v7(),
            namespace: Uuid::now_v7(),
            payload: Uuid::now_v7(),
            revision: 1,
            cluster: cluster.id,
            layout_revision: 1,
            takeover_epoch: 1,
            group: group.id,
            layout: group.layout.clone(),
            members: group.members.clone(),
            area,
            total: 1,
            acknowledgement: Acknowledgement::All,
        };
        intent.total = intent.span() * 65;
        let op = intent.operation;
        let until = chrono::Utc::now().timestamp_micros() + 80_000_000;
        backend.prepare(&intent, until).await?;
        let base = Uuid::new_v4().as_u128() & !0xffff;
        let mut headers = Vec::new();
        for (copy, media) in group.members.iter().enumerate() {
            for seq in 0..65 {
                let id = Uuid::from_u128(base + (copy as u128 * 65) + u128::from(seq));
                headers.push(intent.header(seq, copy as u16, 0, *media, id)?);
            }
        }
        backend.stage(op, &headers).await?;
        backend.retire(op).await?;
        let mut tx = q::begin(&backend).await?;
        super::super::queries::storage_journal::test_expire(op)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        let mut healthy = 0;
        for _ in 0..3 {
            let page = backend.reclaim_page(op, true).await?.unwrap();
            let removed: Vec<_> = page
                .iter()
                .filter(|r| r.header.copy == 1)
                .map(|r| r.header.fragment)
                .collect();
            healthy += removed.len();
            if !removed.is_empty() {
                backend.removed(op, &removed).await?;
            }
        }
        assert_eq!(healthy, 65);
        while let Some(page) = backend.reclaim_page(op, true).await? {
            assert!(page.iter().all(|r| r.header.copy == 0));
            backend
                .removed(
                    op,
                    &page.iter().map(|r| r.header.fragment).collect::<Vec<_>>(),
                )
                .await?;
        }
        assert!(backend.reclaim_page(op, false).await?.is_none());
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires MOKYU_TEST_PAYLOAD_CONFIG and an isolated database"]
async fn storage_payload_contract() -> Result<()> {
    let (backend, cluster) = fixture().await?;
    let id = cluster.id;
    let group = &cluster.manifest.groups[0];

    for (index, acknowledgement) in [
        Acknowledgement::All,
        Acknowledgement::DataAndParity,
        Acknowledgement::Data,
    ]
    .into_iter()
    .enumerate()
    {
        let intent = Intent {
            operation: Uuid::now_v7(),
            namespace: Uuid::now_v7(),
            payload: Uuid::now_v7(),
            revision: 1,
            cluster: id,
            layout_revision: 1,
            takeover_epoch: 1,
            group: group.id,
            layout: group.layout.clone(),
            members: if index == 1 {
                group.members.iter().rev().copied().collect()
            } else {
                Vec::new()
            },
            area: Area::Blocks,
            total: if index == 2 { 0 } else { 70_000 },
            acknowledgement,
        };
        let until = chrono::Utc::now().timestamp_micros() + 4_000_000;
        backend.prepare(&intent, until).await?;
        backend.prepare(&intent, until).await?;
        let mut wrong = intent.clone();
        wrong.total += 1;
        assert!(backend.prepare(&wrong, until).await.is_err());
        wrong = intent.clone();
        wrong.operation = Uuid::now_v7();
        assert!(backend.prepare(&wrong, until).await.is_err());
        let bytes = vec![71; intent.total as usize];
        let mut headers = Vec::new();
        let mut receipts = Vec::new();
        for copy in 0..=1 {
            let header = Header {
                area: intent.area,
                namespace: intent.namespace,
                payload: intent.payload,
                fragment: Uuid::now_v7(),
                media: intent.members(group)?[copy as usize],
                cluster: id,
                group: group.id,
                operation: intent.operation,
                layout_revision: 1,
                revision: 1,
                generation: 0,
                takeover_epoch: 1,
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
            headers.push(header.clone());
            let mut header = header;
            header.digest = *blake3::hash(&bytes).as_bytes();
            let leaves = if bytes.is_empty() {
                vec![fragment::leaf(0, &[])]
            } else {
                bytes
                    .chunks(fragment::UNIT)
                    .enumerate()
                    .map(|(i, data)| fragment::leaf(i, data))
                    .collect()
            };
            let root = fragment::tree(&header, &leaves)?[0];
            receipts.push(Receipt {
                commitment: fragment::commitment(&header, &root)?,
                header,
                root,
            });
        }
        let mut wrong = headers.clone();
        wrong[1].media = headers[0].media;
        assert!(backend.stage(intent.operation, &wrong).await.is_err());
        // The first insertion must roll back with the invalid second member.
        let mut tx = q::begin(&backend).await?;
        assert!(
            q::fragment(headers[0].fragment, intent.operation)
                .fetch_optional(&mut *tx)
                .await?
                .is_none()
        );
        tx.commit().await?;
        backend.stage(intent.operation, &headers).await?;
        backend.stage(intent.operation, &headers).await?;
        assert!(backend.publish(intent.operation).await.is_err());
        assert!(backend.read(intent.operation, 0, 1, until).await.is_err());
        let conflicting = if !bytes.is_empty() {
            let bytes = vec![72; bytes.len()];
            let mut value = receipts[1].clone();
            value.header.digest = *blake3::hash(&bytes).as_bytes();
            let leaves = bytes
                .chunks(fragment::UNIT)
                .enumerate()
                .map(|(index, bytes)| fragment::leaf(index, bytes))
                .collect::<Vec<_>>();
            value.root = fragment::tree(&value.header, &leaves)?[0];
            value.commitment = fragment::commitment(&value.header, &value.root)?;
            value.validate()?;
            assert!(
                backend
                    .receipts(intent.operation, &[receipts[0].clone(), value.clone()])
                    .await
                    .is_err()
            );
            let mut tx = q::begin(&backend).await?;
            let row = q::fragment(headers[0].fragment, intent.operation)
                .fetch_one(&mut *tx)
                .await?;
            assert!(mapping(row)?.receipt.is_none());
            tx.commit().await?;
            Some(value)
        } else {
            None
        };
        backend.receipts(intent.operation, &receipts[..1]).await?;
        if index == 0 {
            assert!(backend.publish(intent.operation).await.is_err());
        } else {
            backend.publish(intent.operation).await?;
        }
        if let Some(conflicting) = conflicting {
            assert!(
                backend
                    .receipts(intent.operation, &[conflicting])
                    .await
                    .is_err()
            );
        }
        backend.receipts(intent.operation, &receipts).await?;
        backend.publish(intent.operation).await?;
        backend.publish(intent.operation).await?;
        backend.stage(intent.operation, &headers).await?;
        let mut corrupt = receipts[0].clone();
        corrupt.header.digest[0] ^= 1;
        corrupt.commitment = fragment::commitment(&corrupt.header, &corrupt.root)?;
        assert!(
            backend
                .receipts(intent.operation, &[corrupt])
                .await
                .is_err()
        );
        let mappings = backend.read(intent.operation, 0, 1, until).await?;
        assert_eq!(mappings.len(), 2);
        assert_eq!(mappings[1].receipt, Some(receipts[1].clone()));
        assert!(backend.read(intent.operation, 1, 1, until).await.is_err());
        backend.retire(intent.operation).await?;
        assert!(backend.read(intent.operation, 0, 1, until).await.is_err());
        assert!(backend.publish(intent.operation).await.is_err());
        assert!(backend.prepare(&intent, until).await.is_err());
        assert!(backend.reclaim_page(intent.operation, false).await.is_err());
        let remaining = (until - chrono::Utc::now().timestamp_micros()).max(0) as u64;
        tokio::time::sleep(std::time::Duration::from_micros(remaining + 20_000)).await;
        let garbage = backend
            .reclaim_page(intent.operation, false)
            .await?
            .unwrap_or_default();
        assert_eq!(garbage.len(), 2);
        let ids: Vec<_> = garbage.iter().map(|m| m.header.fragment).collect();
        backend.removed(intent.operation, &ids).await?;
        backend.removed(intent.operation, &ids).await?;
        assert!(
            backend
                .reclaim_page(intent.operation, false)
                .await?
                .unwrap_or_default()
                .is_empty()
        );
        assert_eq!(backend.get(intent.operation).await?.state, "retired");
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn spare_capacity_waits_only_for_admitted_shards() -> Result<()> {
    use super::super::{queries::storage_repair as repairs, storage_capacity::received_on};
    use crate::model::storage_repair::Origin;
    let (backend, cluster) = fixture().await?;
    let mut intent = backup_intent(&cluster, Uuid::now_v7());
    intent.total = intent.span() + 1;
    let primary = cluster.manifest.groups[0].members[0];
    let spare = Uuid::now_v7();
    let original = backup_receipt(intent.header(0, 0, 0, primary, Uuid::now_v7())?)?;
    let mut candidate = original.header.clone();
    candidate.media = spare;
    candidate.generation += 1;
    candidate.layout_revision += 1;
    candidate.fragment = Uuid::now_v7();
    let mut tx = q::begin(&backend).await?;
    q::insert(&intent).execute(&mut *tx).await?;
    let id = original.header.fragment;
    repairs::create(&Origin::Durable(original))
        .execute(&mut *tx)
        .await?;
    let stored = repairs::row(id).fetch_one(&mut *tx).await?.0;
    repairs::prepare(id, &candidate, &stored)
        .execute(&mut *tx)
        .await?;
    assert!(!received_on(&mut tx, &intent, spare, true).await?);
    repairs::installed(id, &candidate, 0)
        .execute(&mut *tx)
        .await?;
    for members in [Vec::new(), cluster.manifest.groups[0].members.clone()] {
        intent.members = members;
        assert!(received_on(&mut tx, &intent, spare, true).await?);
        assert!(!received_on(&mut tx, &intent, primary, true).await?);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated database"]
async fn partial_moves_keep_outstanding_source_reservations() -> Result<()> {
    use super::super::queries::{storage_capacity as cap, storage_repair as repairs};
    use crate::model::storage_repair::Origin;
    let (backend, cluster) = fixture().await?;
    let mut intent = backup_intent(&cluster, Uuid::now_v7());
    intent.total = intent.span() + 73;
    intent.acknowledgement = Acknowledgement::Data;
    let members = &cluster.manifest.groups[0].members;
    let (old, spare) = (members[1], Uuid::now_v7());
    let op = intent.operation;
    let mut tx = q::begin(&backend).await?;
    q::insert(&intent).execute(&mut *tx).await?;
    q::publish(op).execute(&mut *tx).await?;
    let reserved = super::super::storage_capacity::bytes(&intent, 1, 0)? as i64;
    cap::insert(op, old, cluster.id, reserved)
        .execute(&mut *tx)
        .await?;
    cap::insert(op, spare, cluster.id, 789)
        .execute(&mut *tx)
        .await?;
    let mut stages = Vec::new();
    for sequence in 0..2 {
        let original = intent.header(sequence, 1, 0, old, Uuid::now_v7())?;
        let peer = backup_receipt(intent.header(sequence, 0, 0, members[0], Uuid::now_v7())?)?;
        let source = Origin::Planned {
            header: original.clone(),
            peer,
        };
        q::stage(&original, original.encode()?.to_vec(), false)
            .execute(&mut *tx)
            .await?;
        repairs::create(&source).execute(&mut *tx).await?;
        let mut candidate = original.clone();
        candidate.fragment = Uuid::now_v7();
        candidate.media = spare;
        candidate.generation += 1;
        candidate.layout_revision += 1;
        let receipt = backup_receipt(candidate)?;
        stages.push((original.fragment, receipt));
    }
    tx.commit().await?;
    for (i, (id, receipt)) in stages.iter().enumerate() {
        let mut tx = q::begin(&backend).await?;
        let stored = repairs::row(*id).fetch_one(&mut *tx).await?.0;
        repairs::prepare(*id, &receipt.header, &stored)
            .execute(&mut *tx)
            .await?;
        repairs::replace(*id, receipt, receipt.header.encode()?.to_vec())
            .execute(&mut *tx)
            .await?;
        repairs::installed(*id, &receipt.header, 0)
            .execute(&mut *tx)
            .await?;
        repairs::collecting(*id).execute(&mut *tx).await?;
        tx.commit().await?;
        backend.removed(op, &[*id]).await?;
        backend.removed(op, &[*id]).await?;
        let mut tx = q::begin(&backend).await?;
        let remainder = cap::reserved(op, old).fetch_optional(&mut *tx).await?;
        if i == 0 {
            assert!(remainder.unwrap() >= stages[1].1.header.file_bytes() as i64 + 65536);
        } else {
            assert!(remainder.is_none());
        }
        assert_eq!(cap::reserved(op, spare).fetch_one(&mut *tx).await?, 789);
    }
    Ok(())
}
