use super::{
    Backend,
    queries::{storage_capacity as q, storage_cluster, storage_payload},
};
use crate::model::{
    Error,
    storage_cluster::{
        Cluster, Target,
        placement::{Status, Table},
    },
    storage_payload::Intent,
};
use anyhow::{Context, Result, ensure};
use std::collections::HashMap;
use uuid::Uuid;

pub(super) struct Allocation {
    pub cluster: Cluster,
    pub targets: Vec<Target>,
    pub(super) status: HashMap<Uuid, Status>,
    cursor: Option<Uuid>,
}

async fn original_slot(
    tx: &mut storage_payload::Tx<'_>,
    intent: &Intent,
    media: Uuid,
) -> Result<Option<(u16, u16)>> {
    let index = if intent.members.is_empty() {
        let manifest = storage_payload::manifest(intent.cluster, intent.layout_revision)
            .fetch_one(&mut **tx)
            .await?;
        let group = manifest
            .groups
            .iter()
            .find(|g| g.id == intent.group)
            .context("original group is missing")?;
        intent.members(group)?.iter().position(|id| *id == media)
    } else {
        intent.members.iter().position(|id| *id == media)
    };
    let width = usize::from(intent.layout.data_shards + intent.layout.parity_shards);
    Ok(index.map(|i| ((i / width) as u16, (i % width) as u16)))
}

pub(super) async fn received_on(
    tx: &mut storage_payload::Tx<'_>,
    intent: &Intent,
    media: Uuid,
    repair: bool,
) -> Result<bool> {
    if repair
        && super::queries::storage_repair::writing_target(intent.operation, media)
            .fetch_one(&mut **tx)
            .await?
    {
        return Ok(false);
    }
    let Some((copy, shard)) = original_slot(tx, intent, media).await? else {
        // A spare reserves only the individual repair writes admitted so far.
        return Ok(repair);
    };
    let received = q::slot_received(intent.operation, copy, shard)
        .fetch_one(&mut **tx)
        .await?;
    Ok(received as u64 == intent.sequences()
        && !super::queries::storage_repair::incomplete(intent.operation, media)
            .fetch_one(&mut **tx)
            .await?)
}

pub(super) async fn retired_source(
    tx: &mut storage_payload::Tx<'_>,
    intent: &Intent,
    media: Uuid,
) -> Result<()> {
    let op = intent.operation;
    if q::reserved(op, media)
        .fetch_optional(&mut **tx)
        .await?
        .is_none()
        || q::source_pending(op, media).fetch_one(&mut **tx).await?
        || !received_on(tx, intent, media, true).await?
    {
        return Ok(());
    }
    // Every original slot is accounted for. Live files still need their disk's accounting report.
    if q::received(op, media).fetch_one(&mut **tx).await? == 0 {
        q::release(op, media).execute(&mut **tx).await?;
    } else {
        q::complete_reservation(op, media)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

pub(super) async fn lock(
    backend: &Backend,
    tx: &mut storage_payload::Tx<'_>,
    id: Uuid,
) -> Result<Allocation> {
    // Identity locks precede the cluster allocation lock, then object/payload locks.
    let targets = storage_cluster::targets(backend, tx, Some(id), None, true).await?;
    let (policy, manifest, cursor) = q::allocation(id).fetch_one(&mut **tx).await?;
    let cluster = Cluster {
        id,
        name: String::new(),
        revision: manifest.revision,
        policy: policy.0,
        manifest: manifest.0,
        state: String::new(),
    };
    let now = chrono::Utc::now().timestamp_micros();
    q::abandoned(id, now).execute(&mut **tx).await?;
    for target in &targets {
        let capacity = &target.device.announcement.capacity;
        if capacity.accounting_ready
            && let Some(stamp) = capacity.accounting
        {
            if target.run.is_some_and(|run| run.boot == stamp.boot) {
                let media = target.device.media_id;
                let settle = if target.device.announcement.topology.purpose == "backup" {
                    // Older cancelled moves can leave an incomplete reservation with no pending write.
                    q::settle_backup(media, stamp)
                } else {
                    q::settle(media, stamp)
                };
                settle.execute(&mut **tx).await?;
            }
        }
    }
    let reserved: HashMap<_, _> = q::totals(id)
        .fetch_all(&mut **tx)
        .await?
        .into_iter()
        .collect();
    let status = observations(tx, &cluster, &targets, &reserved, now).await?;
    Ok(Allocation {
        cluster,
        targets,
        status,
        cursor,
    })
}

pub(super) const SAMPLE_WINDOW_US: i64 = 15_000_000;

pub(super) fn fresh_capacity(target: &Target, now: i64) -> bool {
    target.expires > now
        && now.saturating_sub(target.device.observed_at) < SAMPLE_WINDOW_US
        && target.run.is_some_and(|run| {
            target
                .device
                .announcement
                .capacity
                .accounting
                .is_some_and(|stamp| stamp.boot == run.boot)
        })
}

pub(super) async fn observations(
    tx: &mut storage_payload::Tx<'_>,
    cluster: &Cluster,
    targets: &[Target],
    reserved: &HashMap<Uuid, i64>,
    now: i64,
) -> Result<HashMap<Uuid, Status>> {
    let excluded: std::collections::HashSet<_> = super::queries::storage_move::excluded(cluster.id)
        .fetch_all(&mut **tx)
        .await?
        .into_iter()
        .collect();
    Ok(targets
        .iter()
        .map(|target| {
            let announcement = &target.device.announcement;
            (
                target.device.media_id,
                Status {
                    draining: excluded.contains(&target.device.media_id),
                    online: fresh_capacity(target, now)
                        && announcement.manifest.as_ref().is_some_and(|head| {
                            head.cluster_id == cluster.id && head.revision == cluster.revision
                        }),
                    free: announcement.capacity.writable().saturating_sub(
                        reserved
                            .get(&target.device.media_id)
                            .copied()
                            .unwrap_or(0)
                            .max(0) as u64,
                    ),
                    requests: announcement.load.as_ref().map(|load| {
                        (
                            u64::from(load.admitting) + load.active.len() as u64,
                            load.slots,
                        )
                    }),
                },
            )
        })
        .collect())
}

// Includes file headers, proofs, footers and the writer's allocation allowance.
pub(super) fn bytes(intent: &Intent, copy: u16, shard: u16) -> Result<u64> {
    let media = Uuid::from_u128(1);
    let first = intent.header(0, copy, shard, media, media)?.file_bytes() + 65536;
    let last = intent
        .header((intent.sequences() - 1) as u32, copy, shard, media, media)?
        .file_bytes()
        + 65536;
    let bytes = first
        .checked_mul(intent.sequences() - 1)
        .and_then(|value| value.checked_add(last))
        .context("storage reservation overflow")?;
    ensure!(bytes <= i64::MAX as u64, "storage reservation is too large");
    Ok(bytes)
}

impl Allocation {
    pub async fn reserve_repair(
        &self,
        tx: &mut storage_payload::Tx<'_>,
        source: Uuid,
        header: &crate::content::fragment::Header,
    ) -> Result<()> {
        let amount = header
            .file_bytes()
            .checked_add(65536)
            .context("repair reservation overflow")?;
        ensure!(
            self.cluster
                .manifest
                .members
                .iter()
                .any(|member| member.media_id == header.media
                    && (member.state == "available"
                        || member.state == "spare"
                            && (source == header.media
                                || self.cluster.manifest.permits_transfer(
                                    header.group,
                                    source,
                                    header.media
                                ))))
                && self
                    .status
                    .get(&header.media)
                    .is_some_and(|status| status.online && status.free >= amount),
            s3s::s3_error!(
                SlowDown,
                "repair target has insufficient available capacity"
            )
        );
        super::queries::storage_repair::reserve(
            header.operation,
            header.media,
            header.cluster,
            amount as i64,
        )
        .execute(&mut **tx)
        .await?;
        Ok(())
    }
    pub fn select(&self, intent: &mut Intent, region: Option<&str>, rebuild: bool) -> Result<()> {
        ensure!(
            self.cluster.manifest.revision as u64 == intent.layout_revision
                && self.cluster.manifest.takeover_epoch == intent.takeover_epoch
                && self.cluster.policy.layout == intent.layout,
            Error::OperationAborted
        );
        let recovery;
        let cluster = if rebuild || intent.area == crate::content::fragment::Area::Recovery {
            recovery = Cluster {
                policy: crate::model::storage_cluster::Policy {
                    acknowledgement: crate::model::storage_cluster::Acknowledgement::All,
                    degraded_acknowledgement: None,
                    ..self.cluster.policy.clone()
                },
                ..self.cluster.clone()
            };
            &recovery
        } else {
            &self.cluster
        };
        let selected = Table::new(cluster)?.select(
            intent.payload,
            region,
            bytes(intent, 0, 0)?,
            &self.status,
            self.cursor,
        )?;
        intent.group = selected.group;
        intent.members = selected.members;
        intent.acknowledgement = selected.acknowledgement;
        Ok(())
    }

    pub async fn reserve(
        &self,
        tx: &mut storage_payload::Tx<'_>,
        intent: &Intent,
        initial: bool,
    ) -> Result<Vec<Uuid>> {
        let mut result = Vec::new();
        for (index, media) in intent.members.iter().copied().enumerate() {
            let width = usize::from(intent.layout.data_shards + intent.layout.parity_shards);
            let (copy, shard) = ((index / width) as u16, (index % width) as u16);
            let active = self
                .cluster
                .manifest
                .members
                .iter()
                .any(|m| m.media_id == media && m.state == "available")
                && self.status.get(&media).is_some_and(|status| status.online);
            if !active {
                ensure!(
                    !initial || !intent.required(copy, shard),
                    Error::OperationAborted
                );
                continue;
            }
            if q::reserved(intent.operation, media)
                .fetch_optional(&mut **tx)
                .await?
                .is_some()
                || q::slot_received(intent.operation, copy, shard)
                    .fetch_one(&mut **tx)
                    .await? as u64
                    == intent.sequences()
            {
                result.push(media);
                continue;
            }
            let amount = bytes(intent, copy, shard)?;
            if self.status[&media].free < amount {
                ensure!(
                    !intent.required(copy, shard),
                    s3s::s3_error!(SlowDown, "storage capacity is reserved by other writes")
                );
                continue;
            }
            q::insert(intent.operation, media, intent.cluster, amount as i64)
                .execute(&mut **tx)
                .await?;
            result.push(media);
        }
        if initial {
            q::cursor(intent.cluster, intent.group)
                .execute(&mut **tx)
                .await?;
        }
        Ok(result)
    }

    pub async fn received(
        &self,
        tx: &mut storage_payload::Tx<'_>,
        intent: &Intent,
        proofs: &[crate::model::storage_transfer::Completion],
    ) -> Result<()> {
        for proof in proofs {
            let media = proof.receipt.receipt.header.media;
            let complete = received_on(
                tx,
                intent,
                media,
                proof.receipt.receipt.header.generation > 0,
            )
            .await?;
            q::stamp(intent.operation, media, proof.receipt.accounting, complete)
                .execute(&mut **tx)
                .await?;
        }
        for target in &self.targets {
            let capacity = &target.device.announcement.capacity;
            if capacity.accounting_ready
                && let Some(stamp) = capacity.accounting
            {
                if target.run.is_some_and(|run| run.boot == stamp.boot) {
                    q::settle(target.device.media_id, stamp)
                        .execute(&mut **tx)
                        .await?;
                }
            }
        }
        Ok(())
    }
}
