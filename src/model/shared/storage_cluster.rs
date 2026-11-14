use super::{Backend, queries::storage_cluster as q};
use crate::{
    authorization::Principal,
    cluster::NodeState,
    content::codec::Key,
    model::{Error, session::Run, storage_cluster::*},
};
use anyhow::{Context, Result, ensure};
use sqlx::types::Json;
use uuid::Uuid;

type Row = (Uuid, String, i64, Json<Policy>, Json<Manifest>);
type DeviceRow = (Uuid, Uuid, Option<Uuid>, i64, Json<Announcement>);

const COPY_LEASE_US: i64 = 60_000_000;

async fn check_copy_owner(tx: &mut q::Tx<'_>, job: Uuid, token: Option<Uuid>) -> Result<()> {
    let (owner, expires) = super::queries::storage_move::copy_owner(job)
        .fetch_one(&mut **tx)
        .await?;
    ensure!(
        owner == token && (token.is_none() || expires > chrono::Utc::now().timestamp_micros()),
        Error::OperationAborted
    );
    Ok(())
}

fn validate_sample_time(observed: i64) -> Result<()> {
    let age = chrono::Utc::now().timestamp_micros().checked_sub(observed);
    ensure!(
        age.is_some_and(|age| (0..15_000_000).contains(&age)),
        "storage capacity sample is outside its freshness window"
    );
    Ok(())
}

fn member_move(row: super::queries::storage_move::Row) -> MemberMove {
    MemberMove {
        id: row.0,
        cluster: row.1,
        group: row.2,
        source: row.3,
        target: row.4,
        state: row.5,
        bytes_per_second: row.6,
    }
}

fn cluster(row: Row) -> Result<Cluster> {
    let (id, name, revision, policy, manifest) = row;
    manifest.validate()?;
    ensure!(
        manifest.cluster_id == id && manifest.revision == revision,
        "cluster manifest revision differs from its record"
    );
    let state = if manifest.members.is_empty() {
        "waiting_members"
    } else if manifest.groups.is_empty() {
        "waiting_layout"
    } else {
        "layout_enabled"
    }
    .into();
    Ok(Cluster {
        id,
        name,
        revision,
        policy: policy.0,
        manifest: manifest.0,
        state,
    })
}

fn device(row: DeviceRow) -> Device {
    Device {
        media_id: row.0,
        node_id: row.1,
        cluster_id: row.2,
        observed_at: row.3,
        announcement: row.4.0,
    }
}

async fn current(tx: &mut q::Tx<'_>, id: Uuid, revision: i64) -> Result<Cluster> {
    let row = q::cluster(id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(|| s3s::s3_error!(NoSuchKey))?;
    let row = cluster(row)?;
    ensure!(
        row.revision == revision && revision > 0,
        Error::OperationAborted
    );
    Ok(row)
}

pub(super) async fn save(tx: &mut q::Tx<'_>, mut value: Cluster) -> Result<Cluster> {
    let previous = q::cluster(value.id)
        .fetch_one(&mut **tx)
        .await?
        .4
        .digest()?;
    value.revision = value
        .revision
        .checked_add(1)
        .context("cluster revision exhausted")?;
    value.manifest.revision = value.revision;
    value.manifest.record_id = Uuid::now_v7();
    value.manifest.previous = Some(previous);
    value.manifest.validate()?;
    let hash = value.manifest.digest()?;
    q::history(&value, &hash).execute(&mut **tx).await?;
    ensure!(
        q::save(&value).execute(&mut **tx).await?.rows_affected() == 1,
        Error::OperationAborted
    );
    cluster((
        value.id,
        value.name,
        value.revision,
        Json(value.policy),
        Json(value.manifest),
    ))
}

async fn group_preview(
    backend: &Backend,
    tx: &mut q::Tx<'_>,
    value: &Cluster,
    ids: &[Uuid],
) -> Result<GroupPreview> {
    use std::collections::{HashMap, HashSet};
    let layout = &value.policy.layout;
    if !layout.supported() {
        return Ok(GroupPreview::denied("unsupported_layout", None));
    }
    if ids.is_empty() || !ids.len().is_multiple_of(layout.width()) {
        return Ok(GroupPreview::denied("incomplete_group", None));
    }
    let targets = q::targets(backend, tx, Some(value.id), None, false).await?;
    let reserved: HashMap<_, _> = super::queries::storage_capacity::totals(value.id)
        .fetch_all(&mut **tx)
        .await?
        .into_iter()
        .collect();
    let excluded: HashSet<_> = super::queries::storage_move::excluded(value.id)
        .fetch_all(&mut **tx)
        .await?
        .into_iter()
        .collect();
    let now = chrono::Utc::now().timestamp_micros();
    let mut plan = GroupPreview::default();
    for group in ids.chunks(layout.width()) {
        let mut domains = HashSet::new();
        let mut least = u64::MAX;
        for id in group {
            let deny = |why| Ok(GroupPreview::denied(why, Some(*id)));
            let Some(member) = value.manifest.members.iter().find(|m| m.media_id == *id) else {
                return deny("not_member");
            };
            if member.topology.purpose != "primary"
                || member.state != "available"
                || excluded.contains(id)
                || value.manifest.groups.iter().any(|g| {
                    g.members.contains(id) || g.replacing.as_ref().is_some_and(|r| r.target == *id)
                })
            {
                return deny("member_busy");
            }
            if (layout.parity_shards > 0 || layout.extra_copies > 0)
                && !domains.insert(&member.topology.storage_group)
            {
                return deny("same_group");
            }
            let Some(t) = targets.iter().find(|t| t.device.media_id == *id) else {
                return deny("member_offline");
            };
            let cap = &t.device.announcement.capacity;
            if t.run.is_none() || t.expires <= now || now - t.device.observed_at >= 15_000_000 {
                return deny("member_offline");
            }
            if !cap.accounting_ready
                || !t
                    .run
                    .is_some_and(|run| cap.accounting.is_some_and(|stamp| stamp.boot == run.boot))
            {
                return deny("awaiting_capacity");
            }
            let free = cap
                .writable()
                .saturating_sub(reserved.get(id).copied().unwrap_or(0).max(0) as u64);
            if free < u64::from(layout.stripe_bytes) {
                return deny("member_full");
            }
            least = least.min(free);
        }
        plan.groups += 1;
        plan.logical_bytes = plan
            .logical_bytes
            .saturating_add(least.saturating_mul(u64::from(layout.data_shards)));
    }
    Ok(plan)
}

fn validate_ids(ids: &[Uuid]) -> Result<()> {
    let unique: std::collections::HashSet<_> = ids.iter().collect();
    ensure!(
        !ids.is_empty()
            && ids.len() <= MEMBER_LIMIT
            && unique.len() == ids.len()
            && !ids.iter().any(Uuid::is_nil),
        s3s::s3_error!(InvalidArgument, "select distinct storage media")
    );
    Ok(())
}

async fn independent_destination(
    tx: &mut q::Tx<'_>,
    manifest: &Manifest,
    source: Uuid,
    target: &Member,
) -> Result<bool> {
    use super::queries::storage_move as moves;
    let slot = manifest.groups.iter().find_map(|group| {
        let index = group.members.iter().position(|id| *id == source)?;
        Some((
            group.id,
            index as i32,
            i32::from(group.layout.data_shards + group.layout.parity_shards),
        ))
    });
    for peer in &manifest.members {
        if (target.media_id == peer.media_id
            || peer.topology.storage_group == target.topology.storage_group)
            && moves::live(peer.media_id).fetch_one(&mut **tx).await?
            && moves::shares_stripe(peer.media_id, source, target.media_id, slot)
                .fetch_one(&mut **tx)
                .await?
        {
            return Ok(false);
        }
    }
    Ok(true)
}

type RetainedShard = (crate::model::storage_payload::Mapping, Uuid);

// Interrupted handoffs can leave a disk serving shards from more than one layout slot.
async fn first_retained(
    tx: &mut q::Tx<'_>,
    manifest: &Manifest,
    media: Uuid,
) -> Result<Option<RetainedShard>> {
    use super::queries::{storage_move, storage_payload};
    let owned = manifest.groups.iter().find_map(|group| {
        group
            .members
            .iter()
            .position(|id| *id == media)
            .map(|slot| (group, slot))
    });
    let row = match owned {
        Some((group, slot)) => storage_move::first_for_slot(
            media,
            group.id,
            slot.try_into()?,
            i32::from(group.layout.data_shards + group.layout.parity_shards),
            true,
        ),
        None => storage_move::first_live(media),
    }
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let mapping = super::storage_payload::mapping(row)?;
    let header = &mapping.header;
    let payload = super::storage_payload::current(tx, header.operation).await?;
    let intent = payload.intent;
    let original = storage_payload::manifest(intent.cluster, intent.layout_revision)
        .fetch_one(&mut **tx)
        .await?;
    let (_, home) = intent.assigned_slot(header.copy, header.shard, &original, manifest)?;
    Ok(Some((mapping, home)))
}

async fn retained_slots(
    tx: &mut q::Tx<'_>,
    manifest: &Manifest,
    source: Uuid,
) -> Result<Vec<Uuid>> {
    let mut slots = std::collections::BTreeSet::new();
    for (group, slot) in super::queries::storage_move::sourced_slots(source)
        .fetch_all(&mut **tx)
        .await?
    {
        let group = Uuid::parse_str(&group)?;
        let home = manifest
            .groups
            .iter()
            .find(|g| g.id == group)
            .and_then(|g| {
                usize::try_from(slot)
                    .ok()
                    .and_then(|index| g.members.get(index))
            })
            .context("missing retained layout slot")?;
        if *home != source {
            slots.insert(*home);
        }
    }
    Ok(slots.into_iter().collect())
}

fn retained_bytes(first: Option<&RetainedShard>, stripe: u64) -> u64 {
    first.map_or(stripe, |(m, _)| m.header.file_bytes() + 65536)
}

#[derive(PartialEq, Eq)]
enum TargetReadiness {
    Ready,
    AwaitingLayout,
    Unavailable,
}

pub(super) fn layout_in_transit(target: &Target, manifest: &Manifest, now: i64) -> bool {
    if !super::storage_capacity::fresh_capacity(target, now)
        || !target
            .device
            .announcement
            .manifest
            .as_ref()
            .is_some_and(|previous| {
                previous.cluster_id == manifest.cluster_id
                    && previous.deployment_id == manifest.deployment_id
                    && previous.takeover_epoch == manifest.takeover_epoch
                    && previous.revision < manifest.revision
            })
    {
        return false;
    }
    // The control-generated record ID dates this revision, so repeated reports cannot extend the wait.
    crate::model::node_write::operation_time(manifest.record_id).is_ok_and(|issued| {
        now.saturating_sub(issued.timestamp_micros())
            < 4 * super::storage_capacity::SAMPLE_WINDOW_US
    })
}

async fn transfer_target(
    tx: &mut q::Tx<'_>,
    allocation: &super::storage_capacity::Allocation,
    target: Uuid,
    first: Option<&crate::model::storage_payload::Mapping>,
    needed: u64,
    now: i64,
    returning: bool,
) -> Result<TargetReadiness> {
    let Some(status) = allocation
        .status
        .get(&target)
        .filter(|s| returning || !s.draining)
    else {
        return Ok(TargetReadiness::Unavailable);
    };
    let Some(device) = allocation
        .targets
        .iter()
        .find(|t| t.device.media_id == target)
    else {
        return Ok(TargetReadiness::Unavailable);
    };
    let readiness = if status.online {
        TargetReadiness::Ready
    } else if layout_in_transit(device, &allocation.cluster.manifest, now) {
        TargetReadiness::AwaitingLayout
    } else {
        return Ok(TargetReadiness::Unavailable);
    };
    if status.free >= needed {
        return Ok(readiness);
    }
    let Some(mapping) = first else {
        return Ok(TargetReadiness::Unavailable);
    };
    let candidate = super::queries::storage_repair::row(mapping.header.fragment)
        .fetch_optional(&mut **tx)
        .await?
        .and_then(|(_, candidate, state, ..)| {
            candidate.filter(|h| state == "writing" && h.media == target)
        });
    let report = &device.device.announcement;
    // The disk can already be writing this grant using its local allocation.
    Ok(
        if candidate.is_some_and(|h| {
            report.capacity.writable() >= needed
                || report
                    .load
                    .as_ref()
                    .is_some_and(|l| l.active.contains(&h.fragment))
        }) {
            readiness
        } else {
            TargetReadiness::Unavailable
        },
    )
}

async fn retained_destination(
    tx: &mut q::Tx<'_>,
    manifest: &Manifest,
    source: Uuid,
    status: &std::collections::HashMap<Uuid, placement::Status>,
    needed: u64,
    first: Option<&RetainedShard>,
) -> Result<Option<(Uuid, Uuid)>> {
    let mut members: Vec<_> = manifest
        .members
        .iter()
        .filter(|m| {
            m.media_id != source
                && m.topology.purpose == "primary"
                && matches!(m.state.as_str(), "available" | "spare")
                && status
                    .get(&m.media_id)
                    .is_some_and(|s| s.online && !s.draining && s.free >= needed)
        })
        .collect();
    members.sort_by_key(|m| {
        (
            first.as_ref().is_some_and(|(_, home)| *home != m.media_id),
            std::cmp::Reverse(status[&m.media_id].free),
            m.media_id,
        )
    });
    for member in members {
        let target = member.media_id;
        // With only signed recovery history left, copy it to a member of an active layout.
        let slot = first.map_or(target, |(_, home)| *home);
        if !super::queries::storage_move::occupied(target, target)
            .fetch_one(&mut **tx)
            .await?
            && manifest.clone().begin_return(source, target, slot).is_ok()
            && (match first {
                Some((m, _)) => {
                    super::storage_repair::can_place_shard(tx, manifest, &m.header, target).await?
                }
                None => true,
            })
        {
            return Ok(Some((target, slot)));
        }
    }
    Ok(None)
}

async fn spare_destination(
    tx: &mut q::Tx<'_>,
    manifest: &Manifest,
    source: &Member,
    status: &std::collections::HashMap<Uuid, placement::Status>,
    needed: u64,
    pinned_slots: &[Uuid],
    drain: bool,
) -> Result<Option<Uuid>> {
    use super::queries::storage_move as moves;
    let backup = source.topology.purpose == "backup";
    let mut spares: Vec<_> = manifest
        .members
        .iter()
        .filter(|m| {
            m.media_id != source.media_id
                && (if backup {
                    m.state == "available"
                        && m.topology.purpose == "backup"
                        && m.topology.storage_group == source.topology.storage_group
                } else {
                    m.topology.purpose == "primary"
                        && (m.state == "spare" || drain && m.state == "available")
                })
                && status
                    .get(&m.media_id)
                    .is_some_and(|v| v.online && !v.draining && v.free >= needed)
        })
        .collect();
    spares.sort_by_key(|m| (std::cmp::Reverse(status[&m.media_id].free), m.media_id));
    for m in spares {
        if !moves::occupied(m.media_id, m.media_id)
            .fetch_one(&mut **tx)
            .await?
            && !super::queries::node_handoff::gate(m.node_id)
                .fetch_one(&mut **tx)
                .await?
            && (backup
                || manifest
                    .clone()
                    .replace_disk(source.media_id, m.media_id, pinned_slots, false)
                    .is_ok()
                    && independent_destination(tx, manifest, source.media_id, m).await?)
        {
            return Ok(Some(m.media_id));
        }
    }
    Ok(None)
}

async fn first_live(
    tx: &mut q::Tx<'_>,
    source: Uuid,
) -> Result<Option<crate::model::storage_payload::Mapping>> {
    super::queries::storage_move::first_live(source)
        .fetch_optional(&mut **tx)
        .await?
        .map(super::storage_payload::mapping)
        .transpose()
}

async fn begin_move(
    backend: &Backend,
    tx: &mut q::Tx<'_>,
    mut value: Cluster,
    input: MoveInput,
    handoff: Option<Uuid>,
) -> Result<MemberMove> {
    let drain = handoff.is_some();
    use super::queries::{storage_capacity, storage_move as moves};
    let id = value.id;
    let targets = q::targets(backend, tx, Some(id), None, true).await?;
    storage_capacity::allocation(id)
        .fetch_one(&mut **tx)
        .await?;
    let reserved = storage_capacity::totals(id)
        .fetch_all(&mut **tx)
        .await?
        .into_iter()
        .collect();
    let now = chrono::Utc::now().timestamp_micros();
    let status =
        super::storage_capacity::observations(tx, &value, &targets, &reserved, now).await?;
    let source = value
        .manifest
        .members
        .iter()
        .find(|m| m.media_id == input.source)
        .ok_or(Error::NodeInactive)?;
    let backup = source.topology.purpose == "backup";
    let stripe = u64::from(value.policy.layout.stripe_bytes);
    let first = if !backup {
        first_retained(tx, &value.manifest, input.source).await?
    } else {
        None
    };
    let pinned_slots = if !drain && let Some((_, home)) = &first {
        let slots = retained_slots(tx, &value.manifest, input.source).await?;
        ensure!(
            slots.contains(home),
            "missing historical slot of retained shard"
        );
        slots
    } else {
        Vec::new()
    };
    let returning = drain
        && !backup
        && (first.is_some()
            || !value
                .manifest
                .groups
                .iter()
                .any(|g| g.members.contains(&input.source)));
    let required = if drain && backup {
        moves::backup_ref(input.source)
            .fetch_optional(&mut **tx)
            .await?
            .map_or(stripe, |(_, _, r)| r.header.file_bytes() + 65536)
    } else if drain && !backup && !returning {
        let shard = match first_live(tx, input.source).await? {
            Some(m) => Some(m),
            None => stranded_shard(tx, &value, input.source, Uuid::nil()).await?,
        };
        shard.map_or(stripe, |m| m.header.file_bytes() + 65536)
    } else {
        retained_bytes(first.as_ref(), stripe)
    };
    let retained = if returning {
        Some(
            retained_destination(
                tx,
                &value.manifest,
                input.source,
                &status,
                required,
                first.as_ref(),
            )
            .await?
            .context(
                "no independent primary has space for the retained fragment or recovery history",
            )?,
        )
    } else {
        None
    };
    let target = if let Some((target, _)) = retained {
        target
    } else if let Some(id) = input.target {
        id
    } else {
        ensure!(
            drain
                || source.state == "paused"
                || !status.get(&source.media_id).is_some_and(|v| v.online),
            s3s::s3_error!(
                InvalidRequest,
                "confirm a failed or paused member before assigning a spare"
            )
        );
        spare_destination(
            tx,
            &value.manifest,
            source,
            &status,
            required,
            &pinned_slots,
            drain,
        )
        .await?
        .context("no eligible spare is available")?
    };
    ensure!(
        status
            .get(&target)
            .is_some_and(|v| v.online && v.free >= required),
        s3s::s3_error!(SlowDown, "replacement needs available space on its target")
    );
    let rate = input.bytes_per_second.unwrap_or(16 * 1024 * 1024);
    ensure!(
        (1..=1_099_511_627_776).contains(&rate),
        s3s::s3_error!(InvalidArgument, "invalid transfer rate")
    );
    ensure!(
        !moves::occupied(input.source, target)
            .fetch_one(&mut **tx)
            .await?,
        Error::OperationAborted
    );
    let dest = value
        .manifest
        .members
        .iter()
        .find(|m| m.media_id == target)
        .ok_or(Error::NodeInactive)?;
    ensure!(
        !super::queries::node_handoff::gate(dest.node_id)
            .fetch_one(&mut **tx)
            .await?,
        "replacement target is preparing to go offline"
    );
    let group = if backup {
        ensure!(
            target != source.media_id
                && dest.topology.purpose == "backup"
                && dest.topology.storage_group == source.topology.storage_group
                && dest.state == "available",
            "backups must move within their assigned storage group"
        );
        Uuid::nil()
    } else if let Some((_, slot)) = retained {
        value.manifest.begin_return(input.source, target, slot)?
    } else {
        if input.target.is_some() {
            ensure!(
                independent_destination(tx, &value.manifest, input.source, dest).await?,
                s3s::s3_error!(
                    InvalidRequest,
                    "replacement would place multiple shards in one failure domain"
                )
            );
        }
        let retained_target = moves::retains_data(target).fetch_one(&mut **tx).await?;
        value
            .manifest
            .replace_disk(input.source, target, &pinned_slots, retained_target)?
    };
    let job = MemberMove {
        id: Uuid::now_v7(),
        cluster: id,
        group,
        source: input.source,
        target,
        state: "moving".into(),
        bytes_per_second: rate,
    };
    moves::add(&job, now).execute(&mut **tx).await?;
    if let Some(operation) = handoff {
        moves::track_handoff(job.id, operation)
            .execute(&mut **tx)
            .await?;
    }
    save(tx, value).await?;
    Ok(job)
}

async fn withdraw_moving_file(
    tx: &mut q::Tx<'_>,
    slot: Uuid,
    source: Uuid,
    r: &crate::model::storage_payload::Receipt,
) -> Result<bool> {
    use super::{queries::storage_backup as b, storage_backup, storage_payload};
    let value = storage_payload::current(tx, r.header.operation).await?;
    let Some((media, stored, verified)) = b::file(slot, r.header.sequence, r.header.shard)
        .fetch_optional(&mut **tx)
        .await?
    else {
        return Ok(true);
    };
    if media != source || stored.0 != *r {
        return Ok(true);
    }
    if verified.is_some() {
        return Ok(false);
    }
    if storage_backup::withdraw(tx, slot, source, r).await?
        && b::required(slot).fetch_one(&mut **tx).await?
    {
        storage_backup::resume(tx, slot, value.intent.namespace).await?;
    }
    Ok(true)
}

async fn backup_transfer(
    tx: &mut q::Tx<'_>,
    job: MemberMove,
    slot: Uuid,
    receipt: crate::model::storage_payload::Receipt,
    remove: bool,
) -> Result<MoveStep> {
    if !remove && receipt.header.area == crate::content::fragment::Area::Recovery {
        use super::queries::{storage_backup as b, storage_journal as j};
        let ns = receipt.header.namespace;
        let through = b::publication(ns, receipt.header.operation)
            .fetch_one(&mut **tx)
            .await?;
        let after = j::evidence(ns, job.target)
            .fetch_optional(&mut **tx)
            .await?
            .unwrap_or(0);
        if after < through {
            return Ok(MoveStep::Evidence {
                job: job.id,
                media: job.target,
                namespace: ns,
                after: after.try_into()?,
                through: through.try_into()?,
                rollback: (job.state == "reverting").then_some((slot, receipt)),
            });
        }
    }
    Ok(MoveStep::Backup {
        job,
        slot,
        receipt,
        remove,
    })
}

async fn next_backup(
    tx: &mut q::Tx<'_>,
    source: Uuid,
    scope: Option<Uuid>,
) -> Result<Option<(Uuid, bool, Json<crate::model::storage_payload::Receipt>)>> {
    use super::queries::storage_move as m;
    // A follow-up on a failed destination owns only this handoff's installed files.
    Ok(match scope {
        Some(operation) => {
            m::stranded_backup(operation, source)
                .fetch_optional(&mut **tx)
                .await?
        }
        None => m::backup_ref(source).fetch_optional(&mut **tx).await?,
    })
}

async fn redirect_backup_drain(
    backend: &Backend,
    tx: &mut q::Tx<'_>,
    job: &MemberMove,
    cluster: &Cluster,
    now: i64,
    scope: Option<Uuid>,
) -> Result<bool> {
    use super::queries::storage_move as moves;
    if !matches!(job.state.as_str(), "moving" | "reverting" | "cleaning") {
        return Ok(false);
    }
    let staged = moves::backup_list(job.id, false)
        .fetch_optional(&mut **tx)
        .await?;
    let pending = next_backup(tx, job.source, scope).await?;
    let evidence = if scope.is_none() && job.state == "moving" {
        moves::lagging(job.source, job.target)
            .fetch_optional(&mut **tx)
            .await?
    } else {
        None
    };
    let switched = moves::backup_list(job.id, true)
        .fetch_optional(&mut **tx)
        .await?;
    let reversing = job.state == "reverting";
    if staged.is_none() && pending.is_none() && evidence.is_none() && switched.is_none() {
        return Ok(false);
    }
    let next = staged
        .as_ref()
        .map(|(_, r)| &r.0)
        .or_else(|| pending.as_ref().map(|(_, _, r)| &r.0));
    let amount = next.map_or_else(
        || {
            if evidence.is_some() {
                u64::from(cluster.policy.layout.stripe_bytes)
            } else {
                0
            }
        },
        |r| r.header.file_bytes() + 65536,
    );
    let allocation = super::storage_capacity::lock(backend, tx, cluster.id).await?;
    let dest = allocation
        .targets
        .iter()
        .find(|t| t.device.media_id == job.target);
    let online = allocation
        .status
        .get(&job.target)
        .is_some_and(|s| s.online && !s.draining);
    let can_return = switched.as_ref().is_some_and(|(_, r)| {
        allocation
            .status
            .get(&job.source)
            .is_some_and(|s| s.online && s.free >= r.header.file_bytes() + 65536)
    });
    if reversing {
        if can_return || switched.is_none() {
            return Ok(false);
        }
    } else {
        if !online && dest.is_some_and(|t| layout_in_transit(t, &cluster.manifest, now)) {
            return Ok(false);
        }
        // An admitted file owns its reservation until its receipt is installed or withdrawn.
        let reserved = staged.as_ref().is_some_and(|(_, r)| {
            dest.is_some_and(|t| {
                let a = &t.device.announcement;
                a.capacity.writable() >= amount
                    || a.load
                        .as_ref()
                        .is_some_and(|l| l.active.contains(&r.header.fragment))
            })
        });
        if online && (reserved || allocation.status[&job.target].free >= amount) {
            return Ok(false);
        }
    }
    let source = cluster
        .manifest
        .members
        .iter()
        .find(|m| m.media_id == job.source)
        .ok_or(Error::NodeInactive)?;
    let needed = if amount == 0 {
        switched
            .as_ref()
            .map_or(0, |(_, r)| r.header.file_bytes() + 65536)
    } else {
        amount
    };
    if spare_destination(
        tx,
        &cluster.manifest,
        source,
        &allocation.status,
        needed,
        &[],
        true,
    )
    .await?
    .is_none()
    {
        return Ok(false);
    }
    if job.state == "moving" && !online && can_return {
        // Reverify the retained source before relinquishing an unreachable installed copy.
        moves::state(job.id, "reverting").execute(&mut **tx).await?;
    } else {
        moves::interrupt_backup(job.id).execute(&mut **tx).await?;
    }
    Ok(true)
}

async fn stage_backup(
    tx: &mut q::Tx<'_>,
    job: &MemberMove,
    slot: Uuid,
    receipt: &crate::model::storage_payload::Receipt,
) -> Result<()> {
    use super::queries::{storage_move, storage_repair};
    storage_repair::reserve(
        receipt.header.operation,
        job.target,
        job.cluster,
        (receipt.header.file_bytes() + 65536).try_into()?,
    )
    .execute(&mut **tx)
    .await?;
    storage_move::backup_stage(job.id, slot, receipt)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn backup_step(
    backend: &Backend,
    tx: &mut q::Tx<'_>,
    job: &MemberMove,
    cluster: &Cluster,
    scope: Option<Uuid>,
) -> Result<MoveStep> {
    use super::queries::storage_move as m;
    let undo = matches!(job.state.as_str(), "reverting" | "undo_cleanup");
    let cleaning = matches!(job.state.as_str(), "cleaning" | "undo_cleanup");
    let (source, target) = if undo {
        (job.target, job.source)
    } else {
        (job.source, job.target)
    };
    // Rollback needs evidence only for recovery fragments that actually switched disks.
    if job.state == "moving"
        && scope.is_none()
        && let Some((ns, through, after)) =
            m::lagging(source, target).fetch_optional(&mut **tx).await?
    {
        return Ok(MoveStep::Evidence {
            job: job.id,
            media: target,
            namespace: ns,
            after: after.try_into()?,
            through: through.try_into()?,
            rollback: None,
        });
    }
    if undo {
        if !cleaning {
            if let Some((slot, r)) = m::backup_list(job.id, true)
                .fetch_optional(&mut **tx)
                .await?
            {
                let mut reversed = job.clone();
                std::mem::swap(&mut reversed.source, &mut reversed.target);
                return backup_transfer(tx, reversed, slot, r.0, false).await;
            }
            m::state(job.id, "undo_cleanup").execute(&mut **tx).await?;
        } else if let Some((slot, r)) = m::backup_remaining(job.id)
            .fetch_optional(&mut **tx)
            .await?
        {
            let mut reversed = job.clone();
            std::mem::swap(&mut reversed.source, &mut reversed.target);
            return backup_transfer(tx, reversed, slot, r.0, true).await;
        } else {
            m::state(job.id, "cancelled").execute(&mut **tx).await?;
        }
        return Ok(MoveStep::Advanced);
    }
    if let Some((slot, r)) = m::backup_list(job.id, cleaning)
        .fetch_optional(&mut **tx)
        .await?
    {
        if !cleaning && withdraw_moving_file(tx, slot, job.source, &r).await? {
            return Ok(MoveStep::Advanced);
        }
        return backup_transfer(tx, job.clone(), slot, r.0, cleaning).await;
    }
    if cleaning {
        if scope.is_some() || !m::remains(job.source).fetch_one(&mut **tx).await? {
            if scope.is_none() {
                m::clear_evidence(job.source).execute(&mut **tx).await?;
            }
            m::state(job.id, "completed").execute(&mut **tx).await?;
        }
    } else if let Some((slot, verified, r)) = next_backup(tx, job.source, scope).await? {
        r.validate()?;
        let allocation = super::storage_capacity::lock(backend, tx, cluster.id).await?;
        if !verified && withdraw_moving_file(tx, slot, job.source, &r).await? {
            return Ok(MoveStep::Advanced);
        }
        ensure!(
            super::storage_backup::reusable(tx, job.target, r.header.fragment).await?,
            s3s::s3_error!(SlowDown, "backup replacement target is still being cleaned")
        );
        let amount = r.header.file_bytes() + 65536;
        ensure!(
            allocation
                .status
                .get(&job.target)
                .is_some_and(|s| s.online && s.free >= amount),
            s3s::s3_error!(SlowDown, "backup replacement target is full or unavailable")
        );
        stage_backup(tx, job, slot, &r).await?;
        return backup_transfer(tx, job.clone(), slot, r.0, false).await;
    } else {
        m::state(job.id, "cleaning").execute(&mut **tx).await?;
    }
    Ok(MoveStep::Advanced)
}

async fn stranded_shard(
    tx: &mut q::Tx<'_>,
    cluster: &Cluster,
    source: Uuid,
    target: Uuid,
) -> Result<Option<crate::model::storage_payload::Mapping>> {
    use super::queries::storage_move as moves;
    let group = cluster
        .manifest
        .groups
        .iter()
        .find(|g| g.members.contains(&source))
        .context("missing replacement group")?;
    let slot = group
        .members
        .iter()
        .position(|&id| id == source)
        .context("missing replacement slot")?;
    let width = i32::from(group.layout.data_shards + group.layout.parity_shards);
    for disk in moves::former_targets(cluster.id, source, group.id)
        .fetch_all(&mut **tx)
        .await?
    {
        if disk != target
            && disk != source
            && let Some(row) = moves::first_for_slot(disk, group.id, slot.try_into()?, width, false)
                .fetch_optional(&mut **tx)
                .await?
        {
            return Ok(Some(super::storage_payload::mapping(row)?));
        }
    }
    Ok(None)
}

// A named replacement stays pinned. A node handoff can give its slot to another spare.
async fn redirect_primary_drain(
    backend: &Backend,
    tx: &mut q::Tx<'_>,
    job: &MemberMove,
    value: &mut Cluster,
    has_evidence: bool,
    now: i64,
) -> Result<bool> {
    use super::queries::storage_move as moves;
    let allocation = super::storage_capacity::lock(backend, tx, job.cluster).await?;
    let first = match stranded_shard(tx, value, job.source, job.target).await? {
        Some(mapping) => Some(mapping),
        None => first_live(tx, job.source).await?,
    };
    let finished = first.is_none() && !has_evidence;
    let needed = first.as_ref().map_or(
        if finished {
            0
        } else {
            u64::from(value.policy.layout.stripe_bytes)
        },
        |m| m.header.file_bytes() + 65536,
    );
    if job.state != "reverting" {
        match transfer_target(
            tx,
            &allocation,
            job.target,
            first.as_ref(),
            needed,
            now,
            false,
        )
        .await?
        {
            TargetReadiness::Ready => {
                if let Some(mapping) = &first {
                    if super::storage_repair::can_place_shard(
                        tx,
                        &value.manifest,
                        &mapping.header,
                        job.target,
                    )
                    .await?
                    {
                        return Ok(false);
                    }
                } else {
                    return Ok(false);
                }
            }
            TargetReadiness::AwaitingLayout
                if finished && !moves::live(job.target).fetch_one(&mut **tx).await? =>
            {
                return Ok(false);
            }
            TargetReadiness::AwaitingLayout => return Ok(true),
            TargetReadiness::Unavailable => (),
        }
    }
    let returned = first_live(tx, job.target).await?;
    let return_ready = if let Some(m) = &returned {
        transfer_target(
            tx,
            &allocation,
            job.source,
            Some(m),
            m.header.file_bytes() + 65536,
            now,
            true,
        )
        .await?
    } else {
        TargetReadiness::Ready
    };
    if job.state == "reverting" && return_ready != TargetReadiness::Unavailable {
        return Ok(false);
    }
    let mut manifest = value.manifest.clone();
    manifest.finish_replacement(job.group, job.source, job.target, false)?;
    let source = manifest
        .members
        .iter()
        .find(|m| m.media_id == job.source)
        .ok_or(Error::NodeInactive)?;
    let other_bytes = if finished {
        returned
            .as_ref()
            .map_or(needed, |m| m.header.file_bytes() + 65536)
    } else {
        needed
    };
    if spare_destination(
        tx,
        &manifest,
        source,
        &allocation.status,
        other_bytes,
        &[],
        true,
    )
    .await?
    .is_none()
    {
        return Ok(true);
    }
    if job.state == "moving"
        && return_ready != TargetReadiness::Unavailable
        && value
            .manifest
            .transfer_for(job.source)
            .is_some_and(|r| r.reversible())
        && returned.is_some()
    {
        // Return already installed shards before assigning the complete slot to a new disk.
        moves::state(job.id, "reverting").execute(&mut **tx).await?;
    } else {
        moves::interrupt(job.id).execute(&mut **tx).await?;
        moves::uncapture(job.source).execute(&mut **tx).await?;
        if job.state == "reverting" {
            moves::uncapture(job.target).execute(&mut **tx).await?;
        }
        value.manifest = manifest;
    }
    save(tx, value.clone()).await?;
    Ok(true)
}

async fn advance_job(
    backend: &Backend,
    tx: &mut q::Tx<'_>,
    job: &MemberMove,
    operation: Option<Uuid>,
    now: i64,
) -> Result<MoveStep> {
    use super::queries::{storage_move as moves, storage_payload as physical, storage_repair};
    let undo = matches!(job.state.as_str(), "reverting" | "undo_cleanup");
    let (source, target) = if undo {
        (job.target, job.source)
    } else {
        (job.source, job.target)
    };
    let mut step = MoveStep::Advanced;
    let mut value = cluster(q::cluster(job.cluster).fetch_one(&mut **tx).await?)?;
    let handoff = operation.is_some();
    if job.group.is_nil() {
        let scope = if let Some(op) = operation {
            moves::redirected_backup(op, job.source)
                .fetch_one(&mut **tx)
                .await?
                .then_some(op)
        } else {
            None
        };
        if handoff && redirect_backup_drain(backend, tx, job, &value, now, scope).await? {
            return Ok(MoveStep::Advanced);
        }
        if !handoff
            && job.state == "reverting"
            && moves::backup_list(job.id, true)
                .fetch_optional(&mut **tx)
                .await?
                .is_some()
            && !q::targets(backend, tx, Some(job.cluster), Some(job.source), false)
                .await?
                .iter()
                .any(|t| t.run.is_some() && t.expires > now)
        {
            // The original disk cannot receive the rollback. Keep each verified mapping in place.
            moves::interrupt_backup(job.id).execute(&mut **tx).await?;
            return Ok(MoveStep::Advanced);
        }
        step = backup_step(backend, tx, job, &value, scope).await?;
    } else if job.state == "reverting"
        && let Some((id, operation)) = moves::candidate(job.id, job.source, job.target)
            .fetch_optional(&mut **tx)
            .await?
    {
        super::storage_capacity::lock(backend, tx, job.cluster).await?;
        super::storage_repair::withdraw_candidate(tx, job.source, job.target, id, operation)
            .await?;
    } else if matches!(job.state.as_str(), "cleaning" | "undo_cleanup") {
        // A returning disk can acknowledge its last reservation even with no new writes.
        super::storage_capacity::lock(backend, tx, job.cluster).await?;
        let intent = match moves::cleanup(source, now)
            .fetch_optional(&mut **tx)
            .await?
        {
            Some(intent) => Some(intent),
            None => {
                moves::retired(source, now)
                    .fetch_optional(&mut **tx)
                    .await?
            }
        };
        if let Some(intent) = intent {
            step = MoveStep::Collect {
                namespace: intent.namespace,
                operation: intent.operation,
                area: intent.area,
            };
        } else {
            // A recorded deletion can outlive the worker that reconciles the disk's budget.
            for op in moves::cleared_reservations(source, now)
                .fetch_all(&mut **tx)
                .await?
            {
                if physical::claim_collection(op, now, now + 5_000_000)
                    .execute(&mut **tx)
                    .await?
                    .rows_affected()
                    == 1
                {
                    let payload = super::storage_payload::current(tx, op).await?;
                    super::storage_capacity::retired_source(tx, &payload.intent, source).await?;
                }
            }
            if !moves::remains(source).fetch_one(&mut **tx).await? {
                moves::clear_evidence(source).execute(&mut **tx).await?;
                moves::state(job.id, if undo { "cancelled" } else { "completed" })
                    .execute(&mut **tx)
                    .await?;
            }
        }
    } else {
        let retained_slot = value
            .manifest
            .groups
            .iter()
            .find(|g| g.id == job.group)
            .and_then(|g| g.replacing.as_ref())
            .and_then(|r| r.retained_slot);
        let evidence = moves::lagging(source, target)
            .fetch_optional(&mut **tx)
            .await?;
        if handoff
            && matches!(job.state.as_str(), "moving" | "reverting")
            && retained_slot.is_none()
            && redirect_primary_drain(backend, tx, job, &mut value, evidence.is_some(), now).await?
        {
            return Ok(MoveStep::Advanced);
        }
        let mut next_slot = false;
        let mut reselect = false;
        let rows = if let Some(slot) = retained_slot {
            let allocation = super::storage_capacity::lock(backend, tx, job.cluster).await?;
            let first = first_retained(tx, &value.manifest, source).await?;
            let stripe = u64::from(value.policy.layout.stripe_bytes);
            let needed = retained_bytes(first.as_ref(), stripe);
            let ready = if first.is_none() && evidence.is_none() {
                true
            } else {
                match transfer_target(
                    tx,
                    &allocation,
                    target,
                    first.as_ref().map(|(m, _)| m),
                    needed,
                    now,
                    false,
                )
                .await?
                {
                    TargetReadiness::Ready => true,
                    TargetReadiness::AwaitingLayout => return Ok(MoveStep::Advanced),
                    TargetReadiness::Unavailable => false,
                }
            };
            if !ready {
                let mut manifest = value.manifest.clone();
                manifest.finish_replacement(job.group, source, target, false)?;
                reselect = retained_destination(
                    tx,
                    &manifest,
                    source,
                    &allocation.status,
                    needed,
                    first.as_ref(),
                )
                .await?
                .is_some();
            }
            match first {
                Some((mapping, home))
                    if home == slot
                        && super::storage_repair::can_place_shard(
                            tx,
                            &value.manifest,
                            &mapping.header,
                            target,
                        )
                        .await? =>
                {
                    if ready {
                        vec![mapping]
                    } else {
                        Vec::new()
                    }
                }
                Some(_) => {
                    next_slot = true;
                    Vec::new()
                }
                None => {
                    // A reassigned disk still needs a separate replacement for its own layout slot.
                    next_slot = value
                        .manifest
                        .groups
                        .iter()
                        .any(|g| g.members.contains(&source));
                    Vec::new()
                }
            }
        } else if handoff
            && !undo
            && let Some(mapping) = stranded_shard(tx, &value, job.source, job.target).await?
        {
            vec![mapping]
        } else if let Some(id) = moves::transfer_task(source)
            .fetch_optional(&mut **tx)
            .await?
        {
            storage_repair::restart_task(id).execute(&mut **tx).await?;
            Vec::new()
        } else {
            moves::waiting(source)
                .fetch_all(&mut **tx)
                .await?
                .into_iter()
                .map(super::storage_payload::mapping)
                .collect::<Result<Vec<_>>>()?
        };
        let waiting = !rows.is_empty();
        for mapping in rows {
            let h = &mapping.header;
            let origin = match mapping.receipt {
                Some(receipt) => crate::model::storage_repair::Origin::Durable(receipt),
                None => {
                    use crate::model::storage_repair::{Origin, Reconstruction};
                    if let Some(row) = physical::receipt_peer(h).fetch_optional(&mut **tx).await? {
                        let peer = super::storage_payload::mapping(row)?
                            .receipt
                            .context("peer lacks a durable receipt")?;
                        Origin::Planned {
                            header: h.clone(),
                            peer,
                        }
                    } else if h.layout.parity_shards > 0 {
                        let mut shards = std::collections::HashSet::new();
                        for row in
                            physical::range(h.operation, h.sequence, u64::from(h.sequence) + 1)
                                .fetch_all(&mut **tx)
                                .await?
                        {
                            let piece = super::storage_payload::mapping(row)?;
                            if !piece.deleted && piece.receipt.is_some() {
                                shards.insert(piece.header.shard);
                            }
                        }
                        if shards.len() < usize::from(h.layout.data_shards) {
                            continue;
                        }
                        Origin::Erasure {
                            header: h.clone(),
                            reconstruction: Reconstruction::Pending,
                        }
                    } else {
                        continue;
                    }
                }
            };
            origin.validate()?;
            storage_repair::create(&origin).execute(&mut **tx).await?;
            storage_repair::restart(h.fragment)
                .execute(&mut **tx)
                .await?;
            physical::enqueue_fill(h.fragment, h.namespace)
                .execute(&mut **tx)
                .await?;
            storage_repair::restart_task(h.fragment)
                .execute(&mut **tx)
                .await?;
        }
        if reselect || next_slot && evidence.is_none() {
            // Revoke grants before another disk can claim the slot. Installed receipts remain authoritative.
            value
                .manifest
                .finish_replacement(job.group, source, target, false)?;
            save(tx, value).await?;
            if let Some((id, op)) = moves::candidate(job.id, source, target)
                .fetch_optional(&mut **tx)
                .await?
            {
                super::storage_repair::withdraw_candidate(tx, job.source, job.target, id, op)
                    .await?;
            }
            if moves::candidate(job.id, source, target)
                .fetch_optional(&mut **tx)
                .await?
                .is_none()
            {
                moves::state(job.id, "completed").execute(&mut **tx).await?;
            } else {
                moves::interrupt(job.id).execute(&mut **tx).await?;
            }
        } else if let Some((namespace, through, after)) = evidence {
            step = MoveStep::Evidence {
                job: job.id,
                media: target,
                namespace,
                after: after.try_into()?,
                through: through.try_into()?,
                rollback: None,
            };
        } else if !waiting
            && !moves::live(source).fetch_one(&mut **tx).await?
            && !moves::prepared(job.cluster, source)
                .fetch_one(&mut **tx)
                .await?
            && (!undo
                || moves::candidate(job.id, job.source, job.target)
                    .fetch_optional(&mut **tx)
                    .await?
                    .is_none())
        {
            if !handoff && !undo && retained_slot.is_none() {
                let allocation = super::storage_capacity::lock(backend, tx, job.cluster).await?;
                match transfer_target(tx, &allocation, target, None, 0, now, false).await? {
                    TargetReadiness::Ready => (),
                    TargetReadiness::AwaitingLayout
                        if !moves::live(target).fetch_one(&mut **tx).await? =>
                    {
                        ()
                    }
                    _ => return Ok(MoveStep::Advanced),
                }
            }
            if undo {
                moves::uncapture(job.source).execute(&mut **tx).await?;
            }
            value.manifest.finish_replacement(
                job.group,
                job.source,
                job.target,
                !undo && retained_slot.is_none(),
            )?;
            save(tx, value).await?;
            moves::state(job.id, if undo { "undo_cleanup" } else { "cleaning" })
                .execute(&mut **tx)
                .await?;
        }
    }
    Ok(step)
}

pub(super) async fn interrupt_handoff(
    backend: &Backend,
    tx: &mut q::Tx<'_>,
    operation: Uuid,
) -> Result<()> {
    use super::queries::storage_move as moves;
    for id in moves::handoff_jobs(operation).fetch_all(&mut **tx).await? {
        let job = member_move(moves::job(id).fetch_one(&mut **tx).await?);
        super::storage_capacity::lock(backend, tx, job.cluster).await?;
        moves::interrupt(job.id).execute(&mut **tx).await?;
        if !job.group.is_nil() {
            moves::uncapture(job.source).execute(&mut **tx).await?;
            if job.state == "reverting" {
                moves::uncapture(job.target).execute(&mut **tx).await?;
            }
            let mut cluster = cluster(q::cluster(job.cluster).fetch_one(&mut **tx).await?)?;
            cluster
                .manifest
                .finish_replacement(job.group, job.source, job.target, false)?;
            save(tx, cluster).await?;
        }
    }
    Ok(())
}

async fn finish_interrupted_backup(
    backend: &Backend,
    tx: &mut q::Tx<'_>,
    job: &MemberMove,
    handoff: Option<Uuid>,
    slot: Uuid,
    r: &crate::model::storage_payload::Receipt,
    now: i64,
) -> Result<()> {
    use super::{queries::storage_move as m, storage_backup, storage_payload};
    let allocation = super::storage_capacity::lock(backend, tx, job.cluster).await?;
    storage_payload::current(tx, r.header.operation).await?;
    let (media, actual, checked) =
        super::queries::storage_backup::file(slot, r.header.sequence, r.header.shard)
            .fetch_one(&mut **tx)
            .await?;
    ensure!(actual.0 == *r && checked.is_some(), Error::OperationAborted);
    if media == job.source {
        // Another move verified and adopted this file. Only its old checkpoint is obsolete.
        m::backup_removed(job.id, slot, r.header.sequence, r.header.shard)
            .execute(&mut **tx)
            .await?;
        return Ok(());
    }
    if allocation.status.get(&media).is_some_and(|s| s.online) {
        // The replacement can have moved again. Release the retained source only after
        // checking the current verified location in this transaction.
        storage_backup::queue_removal(tx, job.source, r).await?;
        m::backup_removed(job.id, slot, r.header.sequence, r.header.shard)
            .execute(&mut **tx)
            .await?;
        m::backup_release(r.header.operation, job.source)
            .execute(&mut **tx)
            .await?;
        return Ok(());
    }
    let preparing = if let Some(op) = handoff {
        m::preparing_handoff(op)
            .fetch_one(&mut **tx)
            .await?
            .then_some(op)
    } else {
        None
    };
    let operation = match preparing {
        Some(op) => Some(op),
        None => {
            // A later prepare on the retained disk may rescue this receipt under its own operation.
            if job.state != "undo_cleanup" {
                m::state(job.id, "undo_cleanup").execute(&mut **tx).await?;
            }
            m::backup_drain(job.source)
                .fetch_optional(&mut **tx)
                .await?
        }
    };
    if let Some(op) = operation
        && !m::occupied_except(media, media, Some(job.id))
            .fetch_one(&mut **tx)
            .await?
        && let Some(member) = allocation
            .cluster
            .manifest
            .members
            .iter()
            .find(|m| m.media_id == media)
    {
        redirect_backup_file(tx, &allocation, member, op, slot, r, now).await?;
    }
    Ok(())
}

async fn interrupt_step(
    backend: &Backend,
    tx: &mut q::Tx<'_>,
    job: &MemberMove,
    handoff: Option<Uuid>,
    now: i64,
) -> Result<MoveStep> {
    use super::{queries::storage_move as m, storage_backup, storage_payload};
    if job.group.is_nil() {
        if let Some((slot, r)) = m::backup_list(job.id, false)
            .fetch_optional(&mut **tx)
            .await?
        {
            storage_payload::current(tx, r.header.operation).await?;
            storage_backup::discard_stage(tx, job.id, job.target, slot, &r).await?;
            return Ok(MoveStep::Advanced);
        }
        if let Some((slot, r)) = m::backup_list(job.id, true)
            .fetch_optional(&mut **tx)
            .await?
        {
            finish_interrupted_backup(backend, tx, job, handoff, slot, &r, now).await?;
            return Ok(MoveStep::Advanced);
        }
    } else {
        super::storage_capacity::lock(backend, tx, job.cluster).await?;
        if job.state != "undo_cleanup" {
            if let Some((id, op)) = m::owned_candidate(job.id).fetch_optional(&mut **tx).await? {
                let repair = super::storage_repair::current(tx, id).await?;
                let to = repair
                    .candidate
                    .context("missing interrupted candidate")?
                    .media;
                super::storage_repair::withdraw_candidate(
                    tx,
                    repair.original.header().media,
                    to,
                    id,
                    op,
                )
                .await?;
                return Ok(MoveStep::Advanced);
            }
            // The retired files are protected independently of subsequent disk moves.
            m::state(job.id, "undo_cleanup").execute(&mut **tx).await?;
        }
        let mut pending = false;
        for (from, to) in [(job.source, job.target), (job.target, job.source)] {
            let Some((intent, protected, collect_after)) = m::retained_original(job.id, from, to)
                .fetch_optional(&mut **tx)
                .await?
            else {
                continue;
            };
            pending = true;
            if protected <= now && collect_after <= now {
                return Ok(MoveStep::Collect {
                    namespace: intent.namespace,
                    operation: intent.operation,
                    area: intent.area,
                });
            }
        }
        if pending {
            return Ok(MoveStep::Advanced);
        }
    }
    m::state(job.id, "cancelled").execute(&mut **tx).await?;
    Ok(MoveStep::Advanced)
}

async fn redirect_backup_file(
    tx: &mut q::Tx<'_>,
    allocation: &super::storage_capacity::Allocation,
    member: &Member,
    operation: Uuid,
    slot: Uuid,
    receipt: &crate::model::storage_payload::Receipt,
    now: i64,
) -> Result<bool> {
    use super::queries::storage_move as m;
    let manifest = &allocation.cluster.manifest;
    if allocation
        .targets
        .iter()
        .any(|t| t.device.media_id == member.media_id && layout_in_transit(t, manifest, now))
    {
        return Ok(false);
    }
    let needed = receipt.header.file_bytes() + 65536;
    let mut eligible = allocation.status.clone();
    while let Some(target) =
        spare_destination(tx, manifest, member, &eligible, needed, &[], true).await?
    {
        if !super::storage_backup::reusable(tx, target, receipt.header.fragment).await? {
            eligible.remove(&target);
            continue;
        }
        let job = MemberMove {
            id: Uuid::now_v7(),
            cluster: allocation.cluster.id,
            group: Uuid::nil(),
            source: member.media_id,
            target,
            state: "moving".into(),
            bytes_per_second: 16 * 1024 * 1024,
        };
        m::add(&job, now).execute(&mut **tx).await?;
        m::track_handoff(job.id, operation)
            .execute(&mut **tx)
            .await?;
        // Bind the new move to this verified slot even when the retained checkpoint has an older owner.
        stage_backup(tx, &job, slot, receipt).await?;
        return Ok(true);
    }
    Ok(false)
}

async fn redirect_queued_backup(
    backend: &Backend,
    tx: &mut q::Tx<'_>,
    cluster: Uuid,
    retained: Uuid,
    failed: Option<(Uuid, Uuid, &crate::model::storage_payload::Receipt)>,
    unreadable: bool,
) -> Result<bool> {
    use super::queries::{storage_backup as b, storage_move as m};
    // Only a currently preparing disk may redirect cleanup debt, including debt from an earlier move.
    let Some(operation) = m::backup_drain(retained).fetch_optional(&mut **tx).await? else {
        return Ok(false);
    };
    let allocation = super::storage_capacity::lock(backend, tx, cluster).await?;
    let manifest = &allocation.cluster.manifest;
    let Some(origin) = manifest
        .members
        .iter()
        .find(|m| m.media_id == retained && m.topology.purpose == "backup")
    else {
        return Ok(false);
    };
    let now = chrono::Utc::now().timestamp_micros();
    // A transport error alone cannot displace a disk with a live control session.
    if !unreadable
        && let Some((_, current, _)) = failed
        && allocation
            .targets
            .iter()
            .any(|t| t.device.media_id == current && t.run.is_some() && t.expires > now)
    {
        return Ok(false);
    }
    for member in &manifest.members {
        let media = member.media_id;
        if media == retained
            || member.topology.purpose != "backup"
            || member.topology.storage_group != origin.topology.storage_group
            || match failed {
                Some((_, observed, _)) => media != observed,
                None => allocation.status.get(&media).is_some_and(|s| s.online),
            }
        {
            continue;
        }
        if m::occupied(media, media).fetch_one(&mut **tx).await? {
            continue;
        }
        let Some((slot, receipt)) =
            m::queued_backup(retained, media, failed.map(|v| v.2.header.fragment))
                .fetch_optional(&mut **tx)
                .await?
        else {
            continue;
        };
        if failed.is_some_and(|(id, _, observed)| id != slot || *observed != receipt.0) {
            continue;
        }
        let h = &receipt.header;
        super::storage_payload::current(tx, h.operation).await?;
        let current = b::file(slot, h.sequence, h.shard)
            .fetch_optional(&mut **tx)
            .await?;
        if !current.is_some_and(|(disk, r, checked)| {
            disk == media && r.0 == receipt.0 && checked.is_some()
        }) {
            continue;
        }
        if redirect_backup_file(tx, &allocation, member, operation, slot, &receipt, now).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn admit_drain(backend: &Backend, tx: &mut q::Tx<'_>) -> Result<bool> {
    use super::queries::storage_move as moves;
    use sqlx::Acquire;
    // The cursor only orders scans; all handoff and move ownership is transactional.
    let mut cursor = backend.drain_cursor.lock().await;
    let mut page = moves::draining(*cursor).fetch_all(&mut **tx).await?;
    if page.is_empty() && !cursor.is_nil() {
        *cursor = Uuid::nil();
        page = moves::draining(*cursor).fetch_all(&mut **tx).await?;
    }
    for (node, cid, source, operation) in page {
        *cursor = node;
        let value = cluster(q::cluster(cid).fetch_one(&mut **tx).await?)?;
        if moves::occupied(source, source).fetch_one(&mut **tx).await? {
            continue;
        }
        let slots = moves::status(source).fetch_one(&mut **tx).await?;
        if !value
            .manifest
            .groups
            .iter()
            .any(|g| g.members.contains(&source))
            && slots.0 == 0
            && slots.3 == 0
        {
            if slots.4 > 0
                && value
                    .manifest
                    .members
                    .iter()
                    .any(|m| m.media_id == source && m.topology.purpose == "backup")
                && redirect_queued_backup(backend, tx, cid, source, None, false).await?
            {
                return Ok(true);
            }
            continue;
        }
        if !super::queries::node_handoff::gate(node)
            .fetch_one(&mut **tx)
            .await?
        {
            continue;
        }
        let input = MoveInput {
            revision: value.revision,
            source,
            target: None,
            bytes_per_second: None,
        };
        // A blocked source must not prevent another drain from claiming an eligible slot.
        let mut savepoint = tx.begin().await?;
        if begin_move(backend, &mut savepoint, value, input, Some(operation))
            .await
            .is_ok()
        {
            savepoint.commit().await?;
            return Ok(true);
        }
        savepoint.rollback().await?;
    }
    Ok(false)
}

pub(super) async fn draining_source(
    tx: &mut q::Tx<'_>,
    node: Uuid,
) -> Result<Option<(Cluster, Uuid)>> {
    let Some(media) = q::node_media(node).fetch_optional(&mut **tx).await? else {
        return Ok(None);
    };
    let d = q::device(media).fetch_one(&mut **tx).await?;
    let Some(id) = d.2 else { return Ok(None) };
    Ok(Some((
        cluster(q::cluster(id).fetch_one(&mut **tx).await?)?,
        media,
    )))
}

#[async_trait::async_trait]
impl StorageClusters for Backend {
    async fn takeover_targets(&self, principal: &Principal, media: &[Uuid]) -> Result<Vec<Target>> {
        validate_ids(media)?;
        let mut tx = q::begin(self).await?;
        q::admin(&mut tx, principal).await?;
        let mut targets = Vec::new();
        for id in media {
            let assigned = q::device(*id).fetch_one(&mut *tx).await?.2;
            let mut rows = q::targets(self, &mut tx, assigned, Some(*id), false).await?;
            ensure!(rows.len() == 1, "storage media is missing");
            targets.push(rows.pop().unwrap());
        }
        tx.commit().await?;
        Ok(targets)
    }

    async fn takeover(
        &self,
        principal: &Principal,
        key: &Key,
        catalog: Uuid,
        anchor: &Manifest,
        input: Takeover,
    ) -> Result<Cluster> {
        use crate::model::storage_recovery::CatalogEntry;
        validate_ids(&input.media_ids)?;
        crate::config::storage::label(&input.name, "cluster name")?;
        anchor.validate()?;
        let mut tx = q::begin(self).await?;
        q::admin(&mut tx, principal).await?;
        let (namespace, frozen) = super::queries::storage_recovery::catalog(catalog)
            .fetch_one(&mut *tx)
            .await?;
        ensure!(
            namespace == anchor.cluster_id && frozen.0 == *anchor,
            "takeover history changed"
        );
        let deployment = q::deployment().fetch_one(&mut *tx).await?;
        if let Some(existing) = q::cluster(anchor.cluster_id)
            .fetch_optional(&mut *tx)
            .await?
        {
            let mut existing = cluster(existing)?;
            ensure!(
                existing.name == input.name
                    && existing.manifest.deployment_id == deployment
                    && existing.manifest.publication_key
                        == crate::model::storage_recovery::public_key(key, anchor.cluster_id)?,
                "storage belongs to another active cluster"
            );
            ensure!(
                anchor.revision <= existing.revision
                    && q::historical_hash(existing.id, anchor.revision)
                        .fetch_optional(&mut *tx)
                        .await?
                        .as_deref()
                        == Some(anchor.digest()?.as_str()),
                "storage presents a conflicting layout"
            );
            let mut changed = false;
            for media in &input.media_ids {
                let observed = device(q::device_for_update(*media).fetch_one(&mut *tx).await?);
                if observed.cluster_id == Some(existing.id) {
                    continue;
                }
                ensure!(
                    observed.cluster_id.is_none()
                        && q::node_active(&mut tx, observed.node_id).await?,
                    Error::NodeInactive
                );
                let head = observed
                    .announcement
                    .manifest
                    .as_ref()
                    .context("storage has no committed layout")?;
                ensure!(
                    head.cluster_id == existing.id
                        && head.revision <= existing.revision
                        && q::historical_hash(existing.id, head.revision)
                            .fetch_optional(&mut *tx)
                            .await?
                            .as_deref()
                            == Some(head.digest()?.as_str()),
                    "storage layout is outside the recovered chain"
                );
                let member = existing
                    .manifest
                    .members
                    .iter_mut()
                    .find(|m| m.media_id == *media)
                    .context("storage has no recovered slot")?;
                ensure!(
                    member.topology.storage_group == observed.announcement.topology.storage_group
                        && member.topology.purpose == observed.announcement.topology.purpose,
                    "storage failure domain or purpose changed"
                );
                member.node_id = observed.node_id;
                member.topology = observed.announcement.topology;
                ensure!(
                    q::assign(*media, existing.id)
                        .execute(&mut *tx)
                        .await?
                        .rows_affected()
                        == 1,
                    Error::OperationAborted
                );
                changed = true;
            }
            if changed {
                existing = save(&mut tx, existing).await?
            }
            tx.commit().await?;
            return Ok(existing);
        }
        ensure!(
            q::clusters().fetch_all(&mut *tx).await?.len() < 256,
            "storage cluster limit reached"
        );
        let mut manifest = anchor.clone();
        manifest.deployment_id = deployment;
        manifest.publication_key =
            crate::model::storage_recovery::public_key(key, anchor.cluster_id)?;
        manifest.takeover_epoch = anchor
            .takeover_epoch
            .checked_add(1)
            .context("takeover epoch exhausted")?;
        manifest.revision = anchor
            .revision
            .checked_add(1)
            .context("cluster revision exhausted")?;
        manifest.record_id = Uuid::now_v7();
        manifest.previous = Some(anchor.digest()?);
        let mut observed = Vec::new();
        for media in &input.media_ids {
            let targets = q::targets(self, &mut tx, None, Some(*media), true).await?;
            let target = targets
                .first()
                .filter(|_| targets.len() == 1)
                .context("takeover storage is missing or already assigned")?;
            ensure!(
                target.run.is_some() && target.expires > chrono::Utc::now().timestamp_micros(),
                "takeover storage is offline"
            );
            let announcement = &target.device.announcement;
            let head = announcement
                .manifest
                .as_ref()
                .context("storage has no committed layout")?;
            ensure!(
                head.cluster_id == anchor.cluster_id && head.revision <= anchor.revision,
                "takeover storage has another layout"
            );
            observed.push((head.revision, head.digest()?));
            let member = manifest
                .members
                .iter_mut()
                .find(|m| m.media_id == *media)
                .context("storage media is outside the recovered layout")?;
            ensure!(
                member.topology.purpose == announcement.topology.purpose
                    && member.topology.storage_group == announcement.topology.storage_group,
                "restore the original storage group and purpose before takeover"
            );
            member.node_id = target.device.node_id;
            member.topology = announcement.topology.clone();
        }
        manifest.follows(anchor)?;
        let policy = Policy {
            layout: manifest
                .groups
                .first()
                .map(|g| g.layout.clone())
                .unwrap_or_default(),
            ..Policy::default()
        };
        let value = Cluster {
            id: anchor.cluster_id,
            name: input.name,
            revision: manifest.revision,
            policy,
            manifest,
            state: "layout_enabled".into(),
        };
        ensure!(
            q::recovered_count(catalog).fetch_one(&mut *tx).await? == anchor.revision,
            "takeover history contains gaps or competing revisions"
        );
        q::insert(&value).execute(&mut *tx).await?;
        let mut previous: Option<Manifest> = None;
        loop {
            let rows = q::recovered_history(catalog, previous.as_ref().map_or(0, |m| m.revision))
                .fetch_all(&mut *tx)
                .await?;
            if rows.is_empty() {
                break;
            }
            for (digest, entry) in rows {
                ensure!(
                    digest == blake3::hash(&serde_json::to_vec(&entry.0)?).as_bytes(),
                    "takeover history is damaged"
                );
                let CatalogEntry::Manifest(record) = entry.0 else {
                    anyhow::bail!("invalid takeover history")
                };
                record.validate()?;
                if let Some(old) = &previous {
                    record.follows(old)?;
                } else {
                    ensure!(
                        record.revision == 1 && record.previous.is_none(),
                        "takeover history has no origin"
                    );
                }
                ensure!(
                    record.cluster_id == value.id,
                    "takeover history changed cluster"
                );
                let hash = record.digest()?;
                for (_, expected) in observed
                    .iter()
                    .filter(|(revision, _)| *revision == record.revision)
                {
                    ensure!(*expected == hash, "storage has a competing layout history");
                }
                let historical = Cluster {
                    manifest: record.clone(),
                    revision: record.revision,
                    ..value.clone()
                };
                q::history(&historical, &hash).execute(&mut *tx).await?;
                previous = Some(record);
            }
        }
        ensure!(
            previous.as_ref() == Some(anchor),
            "takeover history does not reach the selected head"
        );
        q::history(&value, &value.manifest.digest()?)
            .execute(&mut *tx)
            .await?;
        for media in input.media_ids {
            ensure!(
                q::assign(media, value.id)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected()
                    == 1,
                Error::OperationAborted
            );
        }
        tx.commit().await?;
        Ok(value)
    }

    async fn knows_layout(&self, anchor: &Manifest) -> Result<bool> {
        let mut tx = q::begin_view(self).await?;
        let digest = q::historical_hash(anchor.cluster_id, anchor.revision)
            .fetch_optional(&mut *tx)
            .await?;
        Ok(digest.as_deref() == Some(anchor.digest()?.as_str()))
    }

    async fn placement_snapshot(&self, id: Uuid) -> Result<(Cluster, Vec<Target>)> {
        let mut tx = q::begin(self).await?;
        let value = cluster(
            q::cluster(id)
                .fetch_optional(&mut *tx)
                .await?
                .context("storage cluster is missing")?,
        )?;
        let targets = q::targets(self, &mut tx, Some(id), None, false).await?;
        tx.commit().await?;
        Ok((value, targets))
    }

    async fn start_move(
        &self,
        principal: &Principal,
        id: Uuid,
        input: MoveInput,
    ) -> Result<MemberMove> {
        let mut tx = q::begin(self).await?;
        q::admin(&mut tx, principal).await?;
        let value = current(&mut tx, id, input.revision).await?;
        let job = begin_move(self, &mut tx, value, input, None).await?;
        tx.commit().await?;
        Ok(job)
    }

    async fn move_state(
        &self,
        principal: &Principal,
        id: Uuid,
        job: Uuid,
        revision: i64,
        action: &str,
    ) -> Result<MemberMove> {
        use super::queries::storage_move as moves;
        let mut tx = q::begin(self).await?;
        q::admin(&mut tx, principal).await?;
        let mut value = current(&mut tx, id, revision).await?;
        super::storage_capacity::lock(self, &mut tx, id).await?;
        let mut job = member_move(moves::job(job).fetch_one(&mut *tx).await?);
        ensure!(job.cluster == id, Error::OperationAborted);
        let preserve_installed = value.manifest.groups.iter().any(|g| {
            g.id == job.group
                && g.replacing.as_ref().is_some_and(|r| {
                    r.source == job.source && r.target == job.target && !r.reversible()
                })
        });
        let next = match (job.state.as_str(), action) {
            ("moving" | "paused", "cancel") if preserve_installed => {
                moves::interrupt(job.id).execute(&mut *tx).await?;
                moves::uncapture(job.source).execute(&mut *tx).await?;
                value
                    .manifest
                    .finish_replacement(job.group, job.source, job.target, false)?;
                "cleaning"
            }
            ("moving", "pause") => "paused",
            ("paused", "resume") => "moving",
            ("moving" | "paused", "cancel") => {
                if job.group.is_nil() {
                    // Only the forward phase can distinguish a staged write from a restored copy.
                    if let Some((slot, receipt)) = moves::backup_list(job.id, false)
                        .fetch_optional(&mut *tx)
                        .await?
                    {
                        super::storage_payload::current(&mut tx, receipt.header.operation).await?;
                        super::storage_backup::discard_stage(
                            &mut tx, job.id, job.target, slot, &receipt,
                        )
                        .await?;
                    }
                    "reverting"
                } else if moves::started(job.id, job.source, job.target)
                    .fetch_one(&mut *tx)
                    .await?
                {
                    "reverting"
                } else {
                    moves::uncapture(job.source).execute(&mut *tx).await?;
                    value
                        .manifest
                        .finish_replacement(job.group, job.source, job.target, false)?;
                    "cancelled"
                }
            }
            ("paused", "pause")
            | ("moving", "resume")
            | ("cancelled" | "reverting" | "undo_cleanup", "cancel") => return Ok(job),
            _ => return Err(Error::OperationAborted.into()),
        };
        moves::state(job.id, next).execute(&mut *tx).await?;
        save(&mut tx, value).await?;
        job.state = next.to_owned();
        tx.commit().await?;
        Ok(job)
    }

    async fn move_rate(&self, cluster: Uuid, source: Uuid) -> Result<Option<u64>> {
        let mut tx = q::begin(self).await?;
        let Some(job) = super::queries::storage_move::assigned(cluster, source)
            .fetch_optional(&mut *tx)
            .await?
        else {
            return Ok(None);
        };
        ensure!(job.5 != "paused", Error::OperationAborted);
        Ok(Some(job.6.try_into()?))
    }

    async fn claim_move_copy(
        &self,
        job: &MemberMove,
        slot: Uuid,
        receipt: &crate::model::storage_payload::Receipt,
    ) -> Result<Option<Uuid>> {
        use super::queries::storage_move as m;
        let mut tx = q::begin(self).await?;
        let row = m::job(job.id).fetch_one(&mut *tx).await?;
        let undo = job.state == "reverting";
        if row.7
            || row.5 != job.state
            || !(undo || job.state == "moving")
            || (row.3, row.4)
                != if undo {
                    (job.target, job.source)
                } else {
                    (job.source, job.target)
                }
            || !m::backup_list(job.id, undo)
                .fetch_optional(&mut *tx)
                .await?
                .is_some_and(|(id, r)| id == slot && r.0 == *receipt)
        {
            return Ok(None);
        }
        let token = Uuid::now_v7();
        let until = chrono::Utc::now().timestamp_micros() + COPY_LEASE_US;
        let acquired = m::claim_copy(job.id, token, until)
            .execute(&mut *tx)
            .await?
            .rows_affected()
            == 1;
        tx.commit().await?;
        Ok(acquired.then_some(token))
    }

    async fn renew_move_copy(&self, job: Uuid, token: Uuid) -> Result<bool> {
        use super::queries::storage_move as m;
        let mut tx = q::begin(self).await?;
        let now = chrono::Utc::now().timestamp_micros();
        let live = m::renew_copy(job, token, now, now + COPY_LEASE_US)
            .execute(&mut *tx)
            .await?
            .rows_affected()
            == 1;
        tx.commit().await?;
        Ok(live)
    }

    async fn release_move_copy(&self, job: Uuid, token: Uuid) -> Result<()> {
        let mut tx = q::begin(self).await?;
        super::queries::storage_move::release_copy(
            job,
            token,
            chrono::Utc::now().timestamp_micros() + 2_000_000,
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn move_live(&self, id: Uuid, source: Uuid, target: Uuid) -> Result<bool> {
        let mut tx = q::begin(self).await?;
        let job = member_move(
            super::queries::storage_move::job(id)
                .fetch_one(&mut *tx)
                .await?,
        );
        Ok(match job.state.as_str() {
            "moving" => job.source == source && job.target == target,
            "reverting" => job.source == target && job.target == source,
            _ => false,
        })
    }

    async fn redirect_failed_backup(
        &self,
        retained: Uuid,
        slot: Uuid,
        failed: Uuid,
        unreadable: bool,
        receipt: &crate::model::storage_payload::Receipt,
    ) -> Result<()> {
        let mut tx = q::begin(self).await?;
        redirect_queued_backup(
            self,
            &mut tx,
            receipt.header.cluster,
            retained,
            Some((slot, failed, receipt)),
            unreadable,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn retained_backups(
        &self,
        job: Uuid,
        slot: Uuid,
        receipt: &crate::model::storage_payload::Receipt,
        borrow: Option<Uuid>,
    ) -> Result<Vec<Uuid>> {
        use super::queries::{storage_backup as b, storage_move as m};
        let mut tx = q::begin(self).await?;
        let row = m::job(job).fetch_one(&mut *tx).await?;
        ensure!(
            !row.7
                && row.1 == receipt.header.cluster
                && row.2.is_nil()
                && matches!(row.5.as_str(), "moving" | "reverting"),
            Error::OperationAborted
        );
        let undo = row.5 == "reverting";
        let file = b::file(slot, receipt.header.sequence, receipt.header.shard)
            .fetch_one(&mut *tx)
            .await?;
        ensure!(
            file.0 == (if undo { row.4 } else { row.3 }) && file.1.0 == *receipt,
            Error::OperationAborted
        );
        ensure!(
            m::backup_list(job, undo)
                .fetch_optional(&mut *tx)
                .await?
                .is_some_and(|(id, staged)| id == slot && staged.0 == *receipt),
            Error::OperationAborted
        );

        let mut sources = Vec::new();
        let fragment = receipt.header.fragment;
        let now = chrono::Utc::now().timestamp_micros();
        for (media, stored, queued) in m::retained_backups(slot, receipt)
            .fetch_all(&mut *tx)
            .await?
        {
            if media == row.3
                || media == row.4
                || borrow.is_some_and(|id| id != media)
                || stored.0 != *receipt
                || sources.last() == Some(&media)
            {
                continue;
            }
            match b::discard_state(media, fragment)
                .fetch_optional(&mut *tx)
                .await?
            {
                Some((token, removed, ready)) => {
                    if removed || (token.is_some() && ready > now) {
                        continue;
                    }
                    if borrow.is_some() {
                        b::hold_discard(media, fragment, now + 90_000_000)
                            .execute(&mut *tx)
                            .await?;
                    }
                }
                None if queued => continue,
                // A future discard starts with a full grace period, longer than this read grant.
                None => (),
            }
            sources.push(media);
        }
        tx.commit().await?;
        Ok(sources)
    }

    async fn retain_rollback_backup(
        &self,
        id: Uuid,
        original: Uuid,
        slot: Uuid,
        receipt: &crate::model::storage_payload::Receipt,
        token: Option<Uuid>,
    ) -> Result<bool> {
        use super::queries::{storage_backup as b, storage_move as m};
        let mut tx = q::begin(self).await?;
        let row = m::job(id).fetch_one(&mut *tx).await?;
        check_copy_owner(&mut tx, id, token).await?;
        if row.7 || row.8.is_some() || row.5 != "reverting" {
            return Ok(false);
        }
        let job = member_move(row);
        let h = &receipt.header;
        ensure!(
            job.group.is_nil() && job.cluster == h.cluster && job.source == original,
            Error::OperationAborted
        );
        super::storage_payload::current(&mut tx, h.operation).await?;
        let (media, stored, checked) = b::file(slot, h.sequence, h.shard)
            .fetch_one(&mut *tx)
            .await?;
        ensure!(
            media == job.target
                && stored.0 == *receipt
                && checked.is_some()
                && m::backup_list(job.id, true)
                    .fetch_optional(&mut *tx)
                    .await?
                    .is_some_and(|(id, r)| id == slot && r.0 == *receipt),
            Error::OperationAborted
        );
        // Keep the current mapping. The discard worker verifies it before removing anything.
        super::storage_backup::queue_removal(&mut tx, job.source, receipt).await?;
        m::backup_removed(job.id, slot, h.sequence, h.shard)
            .execute(&mut *tx)
            .await?;
        m::backup_release(h.operation, job.source)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn moved_backup(
        &self,
        key: &Key,
        job: Uuid,
        slot: Uuid,
        r: &crate::model::storage_payload::Receipt,
        completion: Option<&crate::model::storage_transfer::Completion>,
        token: Option<Uuid>,
    ) -> Result<()> {
        use super::queries::{storage_backup as b, storage_capacity as cap, storage_move as m};
        r.validate()?;
        let mut tx = q::begin(self).await?;
        let row = m::job(job).fetch_one(&mut *tx).await?;
        check_copy_owner(&mut tx, job, token).await?;
        ensure!(!row.7, Error::OperationAborted);
        let handoff = row.8;
        let job = member_move(row);
        ensure!(
            job.group.is_nil() && job.cluster == r.header.cluster,
            Error::OperationAborted
        );
        let undo = matches!(job.state.as_str(), "reverting" | "undo_cleanup");
        let (source, target) = if undo {
            (job.target, job.source)
        } else {
            (job.source, job.target)
        };
        if let Some(proof) = completion {
            ensure!(
                matches!(job.state.as_str(), "moving" | "reverting"),
                Error::OperationAborted
            );
            let alloc = super::storage_capacity::lock(self, &mut tx, job.cluster).await?;
            let dest = alloc
                .targets
                .iter()
                .find(|t| t.device.media_id == target)
                .ok_or(Error::NodeInactive)?;
            proof.verify(key, &alloc.cluster.manifest, dest)?;
        } else if handoff.is_some() {
            let allocation = super::storage_capacity::lock(self, &mut tx, job.cluster).await?;
            ensure!(
                allocation.status.get(&target).is_some_and(|s| s.online),
                Error::OperationAborted
            );
        }
        super::storage_payload::current(&mut tx, r.header.operation).await?;
        let file = b::file(slot, r.header.sequence, r.header.shard)
            .fetch_one(&mut *tx)
            .await?;
        ensure!(&file.1.0 == r, Error::OperationAborted);
        let selected = if job.state == "undo_cleanup" {
            m::backup_remaining(job.id).fetch_optional(&mut *tx).await?
        } else {
            m::backup_list(job.id, completion.is_none() || undo)
                .fetch_optional(&mut *tx)
                .await?
        }
        .context("backup move checkpoint changed")?;
        ensure!(
            selected.0 == slot && selected.1.0 == *r,
            Error::OperationAborted
        );
        if let Some(proof) = completion {
            ensure!(
                file.0 == source
                    && proof.authorization.grant.media == target
                    && matches!(&proof.authorization.grant.action,crate::model::storage_transfer::Action::BackupCheck{receipt,..} if receipt==r)
                    && proof.receipt.receipt == *r,
                Error::OperationAborted
            );
            ensure!(
                m::backup_switch(
                    slot,
                    r,
                    source,
                    target,
                    chrono::Utc::now().timestamp_micros()
                )
                .execute(&mut *tx)
                .await?
                .rows_affected()
                    == 1,
                Error::OperationAborted
            );
            if undo {
                m::backup_restored(job.id, slot, r.header.sequence, r.header.shard)
                    .execute(&mut *tx)
                    .await?;
            } else {
                m::backup_confirm(job.id, slot, r.header.sequence, r.header.shard)
                    .execute(&mut *tx)
                    .await?;
            }
            let settled = !b::outstanding(target, r.header.operation)
                .fetch_one(&mut *tx)
                .await?;
            cap::stamp(
                r.header.operation,
                target,
                proof.receipt.accounting,
                settled,
            )
            .execute(&mut *tx)
            .await?;
        } else {
            ensure!(
                matches!(job.state.as_str(), "cleaning" | "undo_cleanup") && file.0 == target,
                Error::OperationAborted
            );
            ensure!(
                handoff.is_none() || file.2.is_some(),
                Error::OperationAborted
            );
            super::storage_backup::queue_removal(&mut tx, source, r).await?;
            if undo {
                m::backup_discarded(job.id, slot, r.header.sequence, r.header.shard)
                    .execute(&mut *tx)
                    .await?;
            } else {
                m::backup_removed(job.id, slot, r.header.sequence, r.header.shard)
                    .execute(&mut *tx)
                    .await?;
            }
            m::backup_release(r.header.operation, source)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn move_evidence(
        &self,
        id: Uuid,
        media: Uuid,
        namespace: Uuid,
        proof: Option<&crate::model::storage_recovery::Proof>,
        token: Option<Uuid>,
    ) -> Result<()> {
        use super::queries::{storage_journal as j, storage_move as moves};
        let mut tx = q::begin(self).await?;
        check_copy_owner(&mut tx, id, token).await?;
        let job = member_move(moves::job(id).fetch_one(&mut *tx).await?);
        ensure!(
            matches!(job.state.as_str(), "moving" | "reverting"),
            Error::OperationAborted
        );
        ensure!(
            media
                == if job.state == "reverting" {
                    job.source
                } else {
                    job.target
                },
            Error::OperationAborted
        );
        let Some(proof) = proof else {
            ensure!(job.group.is_nil(), Error::OperationAborted);
            let (first, manifest) = j::history(namespace, 0, 1).fetch_one(&mut *tx).await?;
            ensure!(
                first.publication.namespace == namespace
                    && first.publication.cluster == job.cluster,
                Error::OperationAborted
            );
            first.verify(&manifest)?;
            super::queries::storage_backup::reset_evidence(namespace, media)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            return Ok(());
        };
        ensure!(
            proof.publication.namespace == namespace && proof.publication.cluster == job.cluster,
            Error::OperationAborted
        );
        let rev = proof.publication.revision;
        let (old, manifest) = j::history(namespace, rev - 1, rev)
            .fetch_one(&mut *tx)
            .await?;
        ensure!(old.0 == *proof, Error::OperationAborted);
        proof.verify(&manifest)?;
        j::ensure_evidence(namespace, media)
            .execute(&mut *tx)
            .await?;
        if j::evidence(namespace, media).fetch_one(&mut *tx).await? < rev as i64 {
            ensure!(
                j::receipt(namespace, media, rev)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected()
                    == 1,
                Error::OperationAborted
            );
        }
        tx.commit().await?;
        Ok(())
    }

    async fn poll_move(&self, allow_io: bool, active: &[Uuid]) -> Result<Option<MoveStep>> {
        use super::queries::storage_move as moves;
        use sqlx::Acquire;
        let mut tx = q::begin(self).await?;
        let now = chrono::Utc::now().timestamp_micros();
        let due = moves::due(now, allow_io).fetch_optional(&mut *tx).await?;
        let admitted = admit_drain(self, &mut tx).await?;
        let Some(id) = due else {
            tx.commit().await?;
            return Ok(admitted.then_some(MoveStep::Advanced));
        };
        let row = moves::job(id).fetch_one(&mut *tx).await?;
        let interrupted = row.7;
        let handoff = row.8;
        let job = member_move(row);
        if !matches!(
            job.state.as_str(),
            "moving" | "reverting" | "cleaning" | "undo_cleanup"
        ) {
            tx.commit().await?;
            return Ok(admitted.then_some(MoveStep::Advanced));
        }
        if moves::take_due(job.id, now, now + 2_000_000)
            .execute(&mut *tx)
            .await?
            .rows_affected()
            == 0
        {
            tx.commit().await?;
            return Ok(admitted.then_some(MoveStep::Advanced));
        }
        // A failed step rolls back its work but keeps its place in the retry schedule.
        let mut attempt = tx.begin().await?;
        let outcome: Result<_> = async {
            let step = if interrupted {
                interrupt_step(self, &mut attempt, &job, handoff, now).await?
            } else {
                advance_job(self, &mut attempt, &job, handoff, now).await?
            };
            if step
                .storage_io_key()
                .is_some_and(|key| !allow_io || active.contains(&key))
            {
                // Retain staged metadata and leave collection available to an idle scheduler.
                moves::defer_io(job.id, now, now + 2_000_000)
                    .execute(&mut *attempt)
                    .await?;
                return Ok((!allow_io || admitted).then_some(MoveStep::Advanced));
            }
            if let MoveStep::Collect { operation, .. } = &step
                && super::queries::storage_payload::claim_collection(
                    *operation,
                    now,
                    now + 5_000_000,
                )
                .execute(&mut *attempt)
                .await?
                .rows_affected()
                    == 0
            {
                return Ok(Some(MoveStep::Advanced));
            }
            Ok(Some(step))
        }
        .await;
        match &outcome {
            Ok(_) => attempt.commit().await?,
            Err(_) => attempt.rollback().await?,
        }
        tx.commit().await?;
        outcome
    }

    async fn sample_health(
        &self,
        principal: &Principal,
        id: Uuid,
        samples: Option<&ProtectionSamples>,
    ) -> Result<Health> {
        let _refresh = if let Some(samples) = samples {
            Some(samples.lock(id).await)
        } else {
            None
        };
        let mut tx = q::begin_view(self).await?;
        q::admin(&mut tx, principal).await?;
        let value = cluster(q::cluster(id).fetch_one(&mut *tx).await?)?;
        let targets = q::targets(self, &mut tx, Some(id), None, false).await?;
        let now = chrono::Utc::now().timestamp_micros();
        let reserved = super::queries::storage_capacity::totals(id)
            .fetch_all(&mut *tx)
            .await?
            .into_iter()
            .collect();
        let status =
            super::storage_capacity::observations(&mut tx, &value, &targets, &reserved, now)
                .await?;
        let online: Vec<_> = value
            .manifest
            .members
            .iter()
            .filter(|m| {
                m.topology.purpose == "primary"
                    && m.state != "paused"
                    && status.get(&m.media_id).is_some_and(|s| s.online)
            })
            .collect();
        let primary: Vec<_> = online
            .iter()
            .copied()
            .filter(|m| m.state == "available")
            .collect();
        let mut domains = std::collections::HashMap::new();
        let members: Vec<_> = online
            .iter()
            .map(|m| {
                let domain = *domains
                    .entry(&m.topology.storage_group)
                    .or_insert(m.media_id);
                (m.media_id, domain)
            })
            .collect();
        let (counts, checked_at) =
            if let Some(sample) = samples.and_then(|s| s.get(id, value.revision, &members)) {
                sample
            } else if let Some(samples) = samples {
                let counts = q::protection(id, members.clone())
                    .fetch_one(&mut *tx)
                    .await?;
                samples.record(id, value.revision, members, counts, now);
                (counts, now)
            } else {
                (q::protection(id, members).fetch_one(&mut *tx).await?, now)
            };
        let (tracked, readable, fully_protected, pending_bytes, complete_copies) = counts;
        let selected = if value
            .manifest
            .groups
            .iter()
            .any(|g| g.layout == value.policy.layout && g.replacing.is_none())
        {
            placement::Table::new(&value)?
                .select(Uuid::nil(), None, 1, &status, None)
                .ok()
        } else {
            None
        };
        let all_groups_online = value.manifest.groups.iter().all(|g| {
            g.members
                .iter()
                .all(|id| primary.iter().any(|m| m.media_id == *id))
        });
        let state = if value.manifest.members.is_empty() {
            "waiting_members"
        } else if value.manifest.groups.is_empty() {
            "waiting_layout"
        } else if readable < tracked {
            "incomplete"
        } else if fully_protected < tracked && all_groups_online {
            "synchronizing"
        } else if value.manifest.takeover_epoch > 1 && tracked == 0 {
            "awaiting_recovery"
        } else if !all_groups_online {
            "degraded"
        } else {
            "healthy"
        };
        let result = Health {
            state: state.into(),
            checked_at,
            tracked,
            readable,
            fully_protected,
            pending_bytes,
            complete_copies,
            online_members: targets
                .iter()
                .filter(|target| super::storage_capacity::fresh_capacity(target, now))
                .count(),
            total_members: value.manifest.members.len(),
            online_primary: primary.len(),
            primary_domains: primary
                .iter()
                .map(|m| &m.topology.storage_group)
                .collect::<std::collections::HashSet<_>>()
                .len(),
            effective_acknowledgement: selected.map(|s| s.acknowledgement),
        };
        tx.commit().await?;
        Ok(result)
    }

    async fn space(&self, principal: &Principal, id: Uuid) -> Result<Space> {
        let mut tx = q::begin_view(self).await?;
        q::admin(&mut tx, principal).await?;
        let value = cluster(q::cluster(id).fetch_one(&mut *tx).await?)?;
        let targets = q::targets(self, &mut tx, Some(id), None, false).await?;
        let totals = super::queries::storage_capacity::totals(id)
            .fetch_all(&mut *tx)
            .await?
            .into_iter()
            .collect();
        let status = super::storage_capacity::observations(
            &mut tx,
            &value,
            &targets,
            &totals,
            chrono::Utc::now().timestamp_micros(),
        )
        .await?;
        let used = targets
            .iter()
            .filter(|t| t.device.announcement.topology.purpose == "primary")
            .fold(0u64, |n, t| {
                n.saturating_add(t.device.announcement.capacity.used_bytes)
            });
        let space = placement::space(&value.manifest, &value.policy.layout, &status, used);
        tx.commit().await?;
        Ok(space)
    }

    async fn backup_points(
        &self,
        principal: &Principal,
        id: Uuid,
        after: Option<Uuid>,
    ) -> Result<BackupPoints> {
        use super::queries::{storage_backup as b, storage_journal as j};
        use std::collections::BTreeMap;
        let mut tx = q::begin(self).await?;
        q::admin(&mut tx, principal).await?;
        let cluster = cluster(q::cluster(id).fetch_one(&mut *tx).await?)?;
        let mut groups = BTreeMap::<String, Vec<Uuid>>::new();
        for m in cluster
            .manifest
            .members
            .iter()
            .filter(|m| m.topology.purpose == "backup")
        {
            groups
                .entry(m.topology.storage_group.clone())
                .or_default()
                .push(m.media_id);
        }
        let mut out = Vec::new();
        let namespaces = b::namespaces(id, after.unwrap_or(Uuid::nil()))
            .fetch_all(&mut *tx)
            .await?;
        let next = (namespaces.len() > 8).then(|| namespaces[7].0);
        for (storage, name) in namespaces.into_iter().take(8) {
            let latest = j::latest(storage).fetch_optional(&mut *tx).await?;
            let revision = latest
                .as_ref()
                .map_or(0, |(p, _)| p.publication.revision as i64);
            for (group, members) in &groups {
                let (missing_bodies, missing_metadata) =
                    b::gaps(storage, group).fetch_one(&mut *tx).await?;
                let mut evidence = 0;
                for media in members {
                    evidence = evidence.max(
                        j::evidence(storage, *media)
                            .fetch_optional(&mut *tx)
                            .await?
                            .unwrap_or(0),
                    );
                }
                let recoverable_through = latest.as_ref().and_then(|(p, settled)| {
                    (*settled
                        && evidence == revision
                        && missing_bodies == 0
                        && missing_metadata == 0)
                        .then_some(p.publication.through)
                });
                out.push(BackupPoint {
                    storage,
                    name: name.clone(),
                    group: group.clone(),
                    missing_bodies,
                    missing_metadata,
                    published_revision: revision,
                    evidence_revision: evidence,
                    recoverable_through,
                });
            }
        }
        tx.commit().await?;
        Ok(BackupPoints {
            entries: out,
            after: next,
        })
    }

    async fn verify_backups(&self, principal: &Principal, id: Uuid, revision: i64) -> Result<()> {
        let mut tx = q::begin(self).await?;
        q::admin(&mut tx, principal).await?;
        let cluster = current(&mut tx, id, revision).await?;
        for member in &cluster.manifest.members {
            if member.topology.purpose == "backup" {
                super::queries::storage_backup::recheck_history(id, member.media_id)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        super::storage_backup::schedule(&mut tx, id, true).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn overview(&self) -> Result<Overview> {
        let mut tx = q::begin_view(self).await?;
        let clusters = q::clusters().fetch_all(&mut *tx).await?;
        let devices = q::devices().fetch_all(&mut *tx).await?;
        ensure!(
            clusters.len() <= 256 && devices.len() <= 1024,
            "storage catalog exceeds the management page limit"
        );
        let result = Overview {
            defaults: Policy::default(),
            layouts: Layout::catalog(),
            runs: super::queries::storage_runs::list()
                .fetch_all(&mut *tx)
                .await?,
            member_moves: super::queries::storage_move::list()
                .fetch_all(&mut *tx)
                .await?
                .into_iter()
                .map(|row| {
                    let interrupted = row.7;
                    let mut job = member_move(row);
                    if !job.group.is_nil() {
                        match (interrupted, job.state.as_str()) {
                            (true, "undo_cleanup") => job.state = "retained_cleanup".into(),
                            (false, "cleaning") => job.state = "source_cleanup".into(),
                            (false, "undo_cleanup") => job.state = "target_cleanup".into(),
                            _ => {}
                        }
                    }
                    job
                })
                .collect(),
            backups: super::queries::storage_backup::stats()
                .fetch_all(&mut *tx)
                .await?
                .into_iter()
                .map(
                    |(
                        cluster,
                        storage_group,
                        pending,
                        verified,
                        pending_bytes,
                        oldest_pending,
                        last_verified,
                    )| BackupGroup {
                        cluster,
                        storage_group,
                        pending,
                        verified,
                        pending_bytes,
                        oldest_pending,
                        last_verified,
                    },
                )
                .collect(),
            clusters: clusters.into_iter().map(cluster).collect::<Result<_>>()?,
            devices: devices.into_iter().map(device).collect(),
        };
        tx.commit().await?;
        Ok(result)
    }

    async fn create(&self, principal: &Principal, key: &Key, input: Create) -> Result<Cluster> {
        crate::config::storage::label(&input.name, "cluster name")?;
        input.policy.validate()?;
        ensure!(
            input.policy.layout.supported(),
            s3s::s3_error!(NotImplemented, "unsupported storage layout")
        );
        let mut tx = q::begin(self).await?;
        q::admin(&mut tx, principal).await?;
        ensure!(
            q::clusters().fetch_all(&mut *tx).await?.len() < 256,
            "storage cluster limit reached"
        );
        let deployment = q::deployment().fetch_one(&mut *tx).await?;
        let id = Uuid::now_v7();
        let value = Cluster {
            id,
            name: input.name,
            revision: 1,
            policy: input.policy,
            state: "waiting_members".into(),
            manifest: Manifest {
                record_id: Uuid::now_v7(),
                format_version: FORMAT,
                cluster_id: id,
                deployment_id: deployment,
                publication_key: crate::model::storage_recovery::public_key(key, id)?,
                takeover_epoch: 1,
                revision: 1,
                previous: None,
                members: Vec::new(),
                groups: Vec::new(),
            },
        };
        q::insert(&value).execute(&mut *tx).await?;
        q::history(&value, &value.manifest.digest()?)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(value)
    }

    async fn update(&self, principal: &Principal, id: Uuid, input: Update) -> Result<Cluster> {
        crate::config::storage::label(&input.name, "cluster name")?;
        input.policy.validate()?;
        ensure!(
            input.policy.layout.supported(),
            s3s::s3_error!(NotImplemented, "unsupported storage layout")
        );
        let mut tx = q::begin(self).await?;
        q::admin(&mut tx, principal).await?;
        let mut value = current(&mut tx, id, input.revision).await?;
        let copies_changed = input.policy.backup_copies != value.policy.backup_copies;
        value.name = input.name;
        value.policy = input.policy;
        let value = save(&mut tx, value).await?;
        if copies_changed {
            // Preparation shares the manifest lock. Include every operation prepared under the old policy.
            super::storage_backup::schedule(&mut tx, id, false).await?;
        }
        tx.commit().await?;
        Ok(value)
    }

    async fn add_members(
        &self,
        principal: &Principal,
        id: Uuid,
        input: Members,
    ) -> Result<Cluster> {
        validate_ids(&input.media_ids)?;
        let mut tx = q::begin(self).await?;
        q::admin(&mut tx, principal).await?;
        let mut value = current(&mut tx, id, input.revision).await?;
        ensure!(
            value.manifest.members.len() + input.media_ids.len() <= MEMBER_LIMIT,
            "cluster member limit reached"
        );
        for media in input.media_ids {
            let observed = device(
                q::device(media)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| s3s::s3_error!(NoSuchKey))?,
            );
            ensure!(
                observed.cluster_id.is_none(),
                s3s::s3_error!(InvalidRequest, "storage already belongs to a cluster")
            );
            ensure!(
                observed.announcement.manifest.is_none()
                    && observed.announcement.pending_manifest.is_none(),
                s3s::s3_error!(InvalidRequest, "existing layout requires takeover review")
            );
            ensure!(
                q::node_active(&mut tx, observed.node_id).await?,
                Error::NodeInactive
            );
            q::assign(media, id).execute(&mut *tx).await?;
            value.manifest.members.push(Member {
                media_id: media,
                node_id: observed.node_id,
                topology: observed.announcement.topology,
                state: "available".into(),
            });
        }
        value.manifest.members.sort_by_key(|member| member.media_id);
        let value = save(&mut tx, value).await?;
        tx.commit().await?;
        Ok(value)
    }

    async fn preview_groups(
        &self,
        principal: &Principal,
        id: Uuid,
        input: Members,
    ) -> Result<GroupPreview> {
        validate_ids(&input.media_ids)?;
        let mut tx = q::begin(self).await?;
        q::admin(&mut tx, principal).await?;
        let value = current(&mut tx, id, input.revision).await?;
        let result = group_preview(self, &mut tx, &value, &input.media_ids).await?;
        tx.commit().await?;
        Ok(result)
    }

    async fn enable_groups(
        &self,
        principal: &Principal,
        id: Uuid,
        input: Members,
    ) -> Result<Cluster> {
        validate_ids(&input.media_ids)?;
        let mut tx = q::begin(self).await?;
        q::admin(&mut tx, principal).await?;
        let mut value = cluster(q::cluster(id).fetch_one(&mut *tx).await?)?;
        ensure!(input.revision > 0, Error::OperationAborted);
        let width = value.policy.layout.width();
        if input.media_ids.chunks(width).all(|members| {
            value
                .manifest
                .groups
                .iter()
                .any(|g| g.layout == value.policy.layout && g.members == members)
        }) {
            if value.revision != input.revision {
                let previous =
                    super::queries::storage_payload::manifest(id, input.revision.try_into()?)
                        .fetch_one(&mut *tx)
                        .await?;
                ensure!(
                    value.revision.checked_sub(1) == Some(input.revision)
                        && !input
                            .media_ids
                            .iter()
                            .any(|m| previous.groups.iter().any(|g| g.members.contains(m))),
                    Error::OperationAborted
                );
            }
            tx.commit().await?;
            return Ok(value);
        }
        ensure!(value.revision == input.revision, Error::OperationAborted);
        let preview = group_preview(self, &mut tx, &value, &input.media_ids).await?;
        if let Some(reason) = preview.reason {
            return Err(s3s::s3_error!(InvalidRequest, "{reason}").into());
        }
        for members in input.media_ids.chunks(width) {
            value.manifest.groups.push(Group {
                replacing: None,
                id: Uuid::now_v7(),
                layout: value.policy.layout.clone(),
                members: members.to_vec(),
            });
        }
        let value = save(&mut tx, value).await?;
        tx.commit().await?;
        Ok(value)
    }

    async fn member_state(
        &self,
        principal: &Principal,
        id: Uuid,
        media: Uuid,
        input: MemberState,
    ) -> Result<Cluster> {
        ensure!(
            matches!(input.state.as_str(), "available" | "paused" | "spare"),
            s3s::s3_error!(InvalidArgument, "unknown storage member state")
        );
        let mut tx = q::begin(self).await?;
        q::admin(&mut tx, principal).await?;
        let mut value = current(&mut tx, id, input.revision).await?;
        if input.state == "spare" {
            ensure!(
                !value
                    .manifest
                    .groups
                    .iter()
                    .any(|group| group.members.contains(&media)),
                "assigned storage cannot become a spare before evacuation"
            );
        }
        let member = value
            .manifest
            .members
            .iter_mut()
            .find(|m| m.media_id == media)
            .ok_or_else(|| s3s::s3_error!(NoSuchKey))?;
        ensure!(
            input.state != "spare" || member.topology.purpose == "primary",
            "only primary storage can be a spare"
        );
        member.state = input.state;
        let value = save(&mut tx, value).await?;
        tx.commit().await?;
        Ok(value)
    }

    async fn sample_capacity(
        &self,
        node: &NodeState,
        key: &Key,
        run: Run,
        sample: CapacitySample,
    ) -> Result<bool> {
        ensure!(node.role == "storage", Error::NodeAuthentication);
        let mut tx = q::begin_sample(self).await?;
        q::authenticate(&mut tx, node, key, run).await?;
        let Some(row) = q::device_for_update(sample.media)
            .fetch_optional(&mut *tx)
            .await?
        else {
            return Ok(true);
        };
        let mut old = device(row);
        ensure!(old.node_id == node.node_id, Error::NodeConflict);
        let expected = if let Some(cluster) = old.cluster_id {
            Some(q::revision(cluster).fetch_one(&mut *tx).await?)
        } else {
            None
        };
        let needs_announce = expected != sample.revision
            || sample.pending.is_some()
            || sample.history_after != expected.unwrap_or(0)
            || sample.revision != old.announcement.manifest.as_ref().map(|m| m.revision)
            || old.announcement.pending_manifest.is_some();
        if sample.observed_us > old.observed_at {
            validate_sample_time(sample.observed_us)?;
            ensure!(
                sample
                    .capacity
                    .accounting
                    .is_none_or(|s| s.boot == run.boot),
                "capacity belongs to another boot"
            );
            if let (Some(before), Some(after)) = (
                old.announcement.capacity.accounting,
                sample.capacity.accounting,
            ) {
                ensure!(
                    before.boot != after.boot || before.revision <= after.revision,
                    "storage capacity moved backwards"
                );
            }
            sample.load.validate()?;
            if let Some(stamp) = sample.capacity.accounting {
                stamp.validate()?;
            }
            old.announcement.capacity = sample.capacity;
            old.announcement.load = Some(sample.load);
            q::announce(node.node_id, &old.announcement, sample.observed_us)
                .execute(&mut *tx)
                .await?;
            q::authenticate(&mut tx, node, key, run).await?;
        }
        tx.commit().await?;
        Ok(needs_announce)
    }

    async fn announce_at(
        &self,
        node: &NodeState,
        key: &Key,
        run: Run,
        input: Announcement,
        observed: Option<i64>,
    ) -> Result<Registration> {
        if let Some(time) = observed {
            validate_sample_time(time)?;
        }
        ensure!(node.role == "storage", Error::NodeAuthentication);
        input.validate()?;
        if let Some(stamp) = input.capacity.accounting {
            ensure!(
                stamp.boot == run.boot,
                "storage capacity belongs to another boot"
            );
        }
        let mut tx = q::begin(self).await?;
        q::authenticate(&mut tx, node, key, run).await?;
        if let Some(bound) = q::node_media(node.node_id).fetch_optional(&mut *tx).await? {
            ensure!(
                bound == input.media.media_id,
                s3s::s3_error!(
                    InvalidRequest,
                    "node is bound to another media; check the mount"
                )
            );
        }
        let old = q::device_for_update(input.media.media_id)
            .fetch_optional(&mut *tx)
            .await?
            .map(device);
        if observed.is_some_and(|at| old.as_ref().is_some_and(|device| at <= device.observed_at)) {
            return Ok(Registration {
                manifest: None,
                history: Vec::new(),
            });
        }
        if let Some(old) = &old {
            if let (Some(before), Some(after)) = (
                old.announcement.capacity.accounting,
                input.capacity.accounting,
            ) {
                ensure!(
                    before.boot != after.boot || before.revision <= after.revision,
                    "storage capacity report moved backwards"
                );
            }
            ensure!(
                old.node_id == node.node_id || !q::node_active(&mut tx, old.node_id).await?,
                Error::NodeConflict
            );
            ensure!(
                old.node_id == node.node_id || old.cluster_id.is_none(),
                s3s::s3_error!(
                    InvalidRequest,
                    "member identity change requires takeover review"
                )
            );
        } else {
            ensure!(
                q::devices().fetch_all(&mut *tx).await?.len() < 1024,
                "storage device limit reached"
            );
        }
        let mut reply = Registration {
            manifest: None,
            history: Vec::new(),
        };
        if let Some(id) = old.as_ref().and_then(|old| old.cluster_id) {
            let mut value = cluster(q::cluster(id).fetch_one(&mut *tx).await?)?;
            let member = value
                .manifest
                .members
                .iter_mut()
                .find(|m| m.media_id == input.media.media_id)
                .context("registered member is missing")?;
            let changed = member.topology != input.topology;
            if changed {
                ensure!(
                    member.topology.purpose == input.topology.purpose
                        && member.topology.storage_group == input.topology.storage_group,
                    s3s::s3_error!(
                        InvalidRequest,
                        "drain the member before changing its purpose or storage group"
                    )
                );
                member.topology = input.topology.clone();
                value = save(&mut tx, value).await?;
            }
            for observed in input.manifest.iter().chain(input.pending_manifest.iter()) {
                ensure!(
                    observed.cluster_id == id
                        && observed.takeover_epoch <= value.manifest.takeover_epoch
                        && observed.revision <= value.revision,
                    Error::OperationAborted
                );
                let known = q::historical_hash(id, observed.revision)
                    .fetch_optional(&mut *tx)
                    .await?;
                ensure!(
                    known.as_deref() == Some(observed.digest()?.as_str()),
                    Error::OperationAborted
                );
            }
            ensure!(
                input.history_after <= value.revision,
                Error::OperationAborted
            );
            let mut bytes = 0;
            for record in q::histories(id, input.history_after)
                .fetch_all(&mut *tx)
                .await?
            {
                let size = serde_json::to_vec(&record.0)?.len();
                if bytes + size > 256 * 1024 && !reply.history.is_empty() {
                    break;
                }
                bytes += size;
                reply.history.push(record.0);
            }
            reply.manifest = Some(value.manifest);
        }
        q::announce(
            node.node_id,
            &input,
            observed.unwrap_or_else(|| chrono::Utc::now().timestamp_micros()),
        )
        .execute(&mut *tx)
        .await?;
        q::authenticate(&mut tx, node, key, run).await?;
        tx.commit().await?;
        Ok(reply)
    }
}
