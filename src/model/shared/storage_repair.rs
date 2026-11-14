use super::{
    Backend,
    queries::{storage_payload as p, storage_repair as q},
    storage_payload,
};
use crate::{
    authorization::Principal,
    content::codec::Key,
    model::{
        Error,
        storage_repair::{Inspection, Origin, Reconstruction, Repair, Repairs},
        storage_transfer::Completion,
    },
};
use anyhow::{Context, Result, ensure};
use uuid::Uuid;

async fn slot_movement(
    tx: &mut p::Tx<'_>,
    header: &crate::content::fragment::Header,
    intent: &crate::model::storage_payload::Intent,
    manifest: &crate::model::storage_cluster::Manifest,
) -> Result<
    Option<(
        super::queries::storage_move::Row,
        sqlx::types::Json<crate::model::storage_cluster::Manifest>,
    )>,
> {
    use super::queries::storage_move as moves;
    if !manifest.groups.iter().any(|g| g.replacing.is_some()) {
        return Ok(None);
    }
    let origin = p::manifest(header.cluster, intent.layout_revision)
        .fetch_one(&mut **tx)
        .await?;
    let (_, home) = intent.assigned_slot(header.copy, header.shard, &origin, manifest)?;
    let Some(r) = manifest.transfer_for(home) else {
        return Ok(None);
    };
    let source = if header.media == r.source || header.media == r.target {
        header.media
    } else {
        r.source
    };
    let Some(job) = moves::assigned(header.cluster, source)
        .fetch_optional(&mut **tx)
        .await?
    else {
        return Ok(None);
    };
    let forward = r.target == job.4
        && (r.source == header.media
            || (job.8.is_some()
                && r.retained_slot.is_none()
                && matches!(job.5.as_str(), "moving" | "paused")
                && moves::former_targets(header.cluster, r.source, job.2)
                    .fetch_all(&mut **tx)
                    .await?
                    .contains(&header.media)));
    let reverse = job.5 == "reverting" && r.target == header.media && r.source == job.4;
    Ok((forward || reverse).then_some((job, origin)))
}

fn require_movement(
    source: Uuid,
    target: Uuid,
    owner: Option<Uuid>,
    job: Option<&super::queries::storage_move::Row>,
) -> Result<()> {
    if source != target {
        ensure!(
            job.is_some_and(|j| j.4 == target
                && j.5 != "paused"
                && owner.is_none_or(|id| j.0 == id)),
            Error::OperationAborted
        );
    }
    Ok(())
}

pub(super) async fn can_place_shard(
    tx: &mut p::Tx<'_>,
    manifest: &crate::model::storage_cluster::Manifest,
    original: &crate::content::fragment::Header,
    target: Uuid,
) -> Result<bool> {
    if original.media == target {
        return Ok(true);
    }
    let member = |id| {
        manifest
            .members
            .iter()
            .find(|m| m.media_id == id)
            .context("fragment media is missing from the cluster")
    };
    let destination = member(target)?;
    for peer in super::queries::storage_move::stripe_peers(
        original.operation,
        original.sequence,
        original.fragment,
    )
    .fetch_all(&mut **tx)
    .await?
    {
        if destination.conflicts_with(member(peer)?, &original.layout) {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) async fn withdraw_candidate(
    tx: &mut p::Tx<'_>,
    source: Uuid,
    target: Uuid,
    id: Uuid,
    op: Uuid,
) -> Result<()> {
    use super::{
        queries::{storage_backup as b, storage_move as m},
        storage_backup,
    };
    let payload = storage_payload::current(tx, op).await?;
    let repair = current(tx, id).await?;
    let h = repair
        .candidate
        .context("missing interrupted repair candidate")?;
    ensure!(
        repair.state == "writing" && h.media == target && repair.original.header().media == source,
        Error::OperationAborted
    );
    let root = repair
        .original
        .proof()
        .context("repair has no verified content")?
        .root;
    let receipt = crate::model::storage_payload::Receipt {
        commitment: crate::content::fragment::commitment(&h, &root)?,
        header: h,
        root,
    };
    ensure!(
        m::interrupt_candidate(id, receipt.header.fragment)
            .execute(&mut **tx)
            .await?
            .rows_affected()
            == 1,
        Error::OperationAborted
    );
    storage_backup::queue_removal(tx, target, &receipt).await?;
    let bytes = i64::try_from(receipt.header.file_bytes() + 65536)?;
    let released = b::drop_reservation(op, target, bytes)
        .execute(&mut **tx)
        .await?;
    if released.rows_affected() == 0 {
        let complete =
            super::storage_capacity::received_on(tx, &payload.intent, target, true).await?;
        b::shrink_reservation(op, target, bytes, complete)
            .execute(&mut **tx)
            .await?;
    }
    if repair.original.receipt().is_none() {
        m::uncapture(source).execute(&mut **tx).await?;
    }
    Ok(())
}

pub(super) fn decode(row: q::Row) -> Result<Repair> {
    let owner = row.0.move_id;
    let damaged = row.0.damaged;
    let original = row.0.0.original;
    original.validate()?;
    if let Some(candidate) = &row.1 {
        candidate.validate()?;
        let mut expected = original.header().clone();
        expected.fragment = candidate.fragment;
        expected.digest = original
            .proof()
            .context("repair has no verified content")?
            .digest;
        ensure!(
            candidate.layout_revision >= expected.layout_revision
                && (expected.media == candidate.media
                    || candidate.layout_revision > expected.layout_revision),
            "repair placement revision is invalid"
        );
        expected.media = candidate.media;
        expected.layout_revision = candidate.layout_revision;
        expected.generation = expected
            .generation
            .checked_add(1)
            .context("fragment generation exhausted")?;
        ensure!(
            expected == candidate.0,
            "repair candidate changed its content or layout"
        );
    }
    Ok(Repair {
        damaged,
        original,
        candidate: row.1.map(|v| v.0),
        retained_sources: Vec::new(),
        retained_before: None,
        movement: None,
        owner,
        state: row.2,
        original_removed: row.3,
        candidate_removed: row.4,
        protected_until: row.5,
        collecting: row.6,
    })
}

async fn retained_sources(
    tx: &mut p::Tx<'_>,
    allocation: &super::storage_capacity::Allocation,
    origin: &Origin,
    before: Uuid,
    until: i64,
) -> Result<(Vec<crate::model::storage_payload::Receipt>, Option<Uuid>)> {
    let now = chrono::Utc::now().timestamp_micros();
    let rows = q::retained(origin.header(), before, now, true)
        .fetch_all(&mut **tx)
        .await?;
    let next = if rows.len() == 32 {
        rows.last().map(|r| r.0)
    } else {
        None
    };
    let mut sources = Vec::new();
    for (id, stored) in rows {
        let Origin::Durable(receipt) = stored.0.original else {
            anyhow::bail!("retained fragment has no durable receipt")
        };
        let revision = allocation
            .targets
            .iter()
            .find(|t| t.device.media_id == receipt.header.media)
            .and_then(|t| storage_payload::readable_revision(t, &allocation.cluster.manifest, now));
        if revision.is_none_or(|r| r < receipt.header.layout_revision) {
            continue;
        }
        ensure!(
            id == receipt.header.fragment && origin.can_restore_from(&receipt)?,
            "retained receipt differs from its published slot"
        );
        q::protect(id, until).execute(&mut **tx).await?;
        sources.push(receipt);
    }
    if !sources.is_empty() {
        p::protect(origin.header().operation, until)
            .execute(&mut **tx)
            .await?;
    }
    Ok((sources, next))
}

pub(super) async fn current(tx: &mut p::Tx<'_>, id: Uuid) -> Result<Repair> {
    decode(
        q::row(id)
            .fetch_optional(&mut **tx)
            .await?
            .ok_or(Error::OperationAborted)?,
    )
}

pub(super) async fn plan(
    tx: &mut p::Tx<'_>,
    id: Uuid,
) -> Result<Option<crate::model::storage_native::Fill>> {
    let operation = q::operation(id).fetch_one(&mut **tx).await?;
    let value = storage_payload::current(tx, operation).await?;
    let repair = current(tx, id).await?;
    let header = repair.original.header();
    if value.state != "published" || matches!(repair.state.as_str(), "installed" | "healthy") {
        return Ok(None);
    }
    p::protect(
        header.operation,
        chrono::Utc::now().timestamp_micros() + 90_000_000,
    )
    .execute(&mut **tx)
    .await?;
    Ok(Some(crate::model::storage_native::Fill {
        storage: header.namespace,
        operation: header.operation,
        sequence: header.sequence,
        repair: Some(id),
        backup: None,
        shard: header.shard,
    }))
}

pub(super) async fn garbage(
    tx: &mut p::Tx<'_>,
    operation: Uuid,
    after: Uuid,
) -> Result<Vec<crate::model::storage_payload::Mapping>> {
    let mut result = Vec::new();
    for row in q::garbage(operation, after).fetch_all(&mut **tx).await? {
        let repair = decode(row)?;
        if repair.state == "installed"
            && !repair.original_removed
            && repair.original.header().fragment > after
        {
            result.push(crate::model::storage_payload::Mapping {
                header: repair.original.header().clone(),
                receipt: repair.original.receipt().cloned(),
                deleted: false,
            });
        } else if repair.state == "writing"
            && !repair.candidate_removed
            && let Some(header) = repair.candidate
            && header.fragment > after
        {
            result.push(crate::model::storage_payload::Mapping {
                header,
                receipt: None,
                deleted: false,
            });
        }
    }
    Ok(result)
}

async fn record_damage(
    backend: &Backend,
    receipt: &crate::model::storage_payload::Receipt,
    ordinary_read: bool,
) -> Result<()> {
    receipt.validate()?;
    let header = &receipt.header;
    let mut tx = p::begin(backend).await?;
    let payload = storage_payload::current(&mut tx, header.operation).await?;
    if payload.state != "published" {
        return Ok(());
    }
    let mapped = p::fragment(header.fragment, header.operation)
        .fetch_optional(&mut *tx)
        .await?
        .map(storage_payload::mapping)
        .transpose()?;
    let active = mapped.is_some_and(|m| !m.deleted && m.receipt.as_ref() == Some(receipt));
    if !active {
        if ordinary_read && let Some(row) = q::row(header.fragment).fetch_optional(&mut *tx).await?
        {
            let mut origin = row.0.0;
            if row.2 == "installed"
                && !row.3
                && !origin.retained_read_failed
                && origin.original.receipt() == Some(receipt)
            {
                origin.retained_read_failed = true;
                q::record_damage(header.fragment, &origin)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        tx.commit().await?;
        return Ok(());
    }
    if ordinary_read {
        q::create(&Origin::Durable(receipt.clone()))
            .execute(&mut *tx)
            .await?;
    }
    let repair = current(&mut tx, header.fragment).await?;
    if !repair.damaged
        && repair.original.receipt() == Some(receipt)
        && (ordinary_read || repair.state == "queued")
    {
        if ordinary_read {
            q::restart(header.fragment).execute(&mut *tx).await?;
        }
        let stored = crate::model::storage_repair::StoredOrigin {
            damaged: true,
            retained_read_failed: false,
            original: repair.original,
            move_id: repair.owner,
        };
        ensure!(
            q::record_damage(header.fragment, &stored)
                .execute(&mut *tx)
                .await?
                .rows_affected()
                == 1,
            Error::OperationAborted
        );
        if ordinary_read {
            p::enqueue_fill(header.fragment, header.namespace)
                .execute(&mut *tx)
                .await?;
            q::restart_task(header.fragment).execute(&mut *tx).await?;
        }
    }
    tx.commit().await?;
    Ok(())
}

#[async_trait::async_trait]
impl Repairs for Backend {
    async fn observe_damage(&self, receipt: &crate::model::storage_payload::Receipt) -> Result<()> {
        record_damage(self, receipt, true).await
    }

    async fn request_repair(
        &self,
        principal: &Principal,
        cluster: Uuid,
        fragment: Uuid,
    ) -> Result<Uuid> {
        let mut tx = p::begin(self).await?;
        super::queries::storage_cluster::admin(&mut tx, principal).await?;
        let operation = q::locate(fragment)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(Error::OperationAborted)?;
        let value = storage_payload::current(&mut tx, operation).await?;
        ensure!(
            value.intent.cluster == cluster && value.state == "published",
            Error::OperationAborted
        );
        ensure!(
            super::queries::journal_restore::native_pending(value.intent.namespace)
                .fetch_optional(&mut *tx)
                .await?
                .is_none(),
            s3s::s3_error!(ServiceUnavailable, "storage takeover is not complete")
        );
        if let Some(row) = q::row(fragment).fetch_optional(&mut *tx).await? {
            let repair = decode(row)?;
            ensure!(
                repair.original.header().operation == operation,
                Error::OperationAborted
            );
            if repair.state == "healthy" {
                q::restart(fragment).execute(&mut *tx).await?;
                q::restart_task(fragment).execute(&mut *tx).await?;
            }
        } else {
            let mapping = storage_payload::mapping(
                p::fragment(fragment, operation).fetch_one(&mut *tx).await?,
            )?;
            let original = mapping
                .receipt
                .context("repair requires a published receipt")?;
            ensure!(
                !mapping.deleted && original.header.layout.supported(),
                "unsupported repair layout"
            );
            q::create(&crate::model::storage_repair::Origin::Durable(original))
                .execute(&mut *tx)
                .await?;
            p::enqueue_fill(fragment, value.intent.namespace)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(fragment)
    }

    async fn repair(&self, id: Uuid) -> Result<Repair> {
        let mut tx = p::begin(self).await?;
        let value = current(&mut tx, id).await?;
        tx.commit().await?;
        Ok(value)
    }

    async fn prepare_repair(&self, id: Uuid, inspection: Option<Inspection>) -> Result<Repair> {
        let observed = self.repair(id).await?;
        if matches!(inspection, Some(Inspection::Checked(true)))
            && observed.state == "queued"
            && !observed.damaged
            && let Some(receipt) = observed.original.receipt()
        {
            record_damage(self, receipt, false).await?;
        }
        let header = observed.original.header();
        let mut tx = p::begin(self).await?;
        let allocation = super::storage_capacity::lock(self, &mut tx, header.cluster).await?;
        let payload = storage_payload::current(&mut tx, header.operation).await?;
        ensure!(
            super::queries::journal_restore::native_pending(payload.intent.namespace)
                .fetch_optional(&mut *tx)
                .await?
                .is_none(),
            Error::OperationAborted
        );
        ensure!(payload.state == "published", Error::OperationAborted);
        let mut repair = current(&mut tx, id).await?;
        ensure!(
            repair.original == observed.original,
            Error::OperationAborted
        );
        let movement = slot_movement(
            &mut tx,
            header,
            &payload.intent,
            &allocation.cluster.manifest,
        )
        .await?;
        ensure!(
            movement.as_ref().is_none_or(|(job, _)| job.5 != "paused"),
            Error::OperationAborted
        );
        if repair.state == "queued" && repair.original.receipt().is_none() {
            ensure!(movement.is_some(), Error::OperationAborted);
        }
        if let Some(Inspection::Derived(proof)) = &inspection {
            ensure!(movement.is_some(), Error::OperationAborted);
            let Origin::Erasure { reconstruction, .. } = &mut repair.original else {
                return Err(Error::OperationAborted.into());
            };
            match reconstruction {
                Reconstruction::Verified(saved) => ensure!(saved == proof, Error::OperationAborted),
                Reconstruction::Pending => {
                    ensure!(repair.state == "queued", Error::OperationAborted);
                    *reconstruction = Reconstruction::Verified(*proof);
                    repair.original.validate()?;
                }
            }
        }
        if repair.state == "writing"
            && let Some(candidate) = &repair.candidate
        {
            if candidate.media == header.media && movement.is_some() {
                withdraw_candidate(&mut tx, header.media, candidate.media, id, header.operation)
                    .await?;
                repair = current(&mut tx, id).await?;
            } else {
                require_movement(
                    header.media,
                    candidate.media,
                    repair.owner,
                    movement.as_ref().map(|(job, _)| job),
                )?;
            }
        }
        if let Some(Inspection::Peers {
            target,
            shard,
            before,
        }) = &inspection
        {
            let deriving = repair.state == "queued"
                && repair.original.proof().is_none()
                && header.fragment == *target;
            let writing = repair.state == "writing"
                && repair
                    .candidate
                    .as_ref()
                    .is_some_and(|h| h.fragment == *target);
            ensure!(
                (deriving || writing)
                    && header.layout.parity_shards > 0
                    && *shard != header.shard
                    && *shard < header.layout.data_shards + header.layout.parity_shards,
                Error::OperationAborted
            );
            // An offline slot still has an authoritative receipt for its own shard index.
            let mut slot = header.clone();
            slot.shard = *shard;
            if let Some(row) = p::receipt_peer(&slot).fetch_optional(&mut *tx).await? {
                let receipt = storage_payload::mapping(row)?
                    .receipt
                    .context("missing published shard receipt")?;
                let until = chrono::Utc::now().timestamp_micros() + 90_000_000;
                (repair.retained_sources, repair.retained_before) = retained_sources(
                    &mut tx,
                    &allocation,
                    &Origin::Durable(receipt),
                    *before,
                    until,
                )
                .await?;
                p::renew(header.operation, until).execute(&mut *tx).await?;
            }
            tx.commit().await?;
            return Ok(repair);
        }
        if repair.state == "queued" {
            let mapped = storage_payload::mapping(
                p::fragment(id, header.operation)
                    .fetch_one(&mut *tx)
                    .await?,
            )?;
            ensure!(
                mapped.header == *repair.original.header()
                    && mapped.receipt.as_ref() == repair.original.receipt()
                    && !mapped.deleted,
                Error::OperationAborted
            );
            if (repair.damaged || movement.is_some())
                && let Some(proof) = repair.original.proof()
            {
                let mut candidate = header.clone();
                candidate.digest = proof.digest;
                candidate.fragment = Uuid::now_v7();
                candidate.generation = candidate
                    .generation
                    .checked_add(1)
                    .context("fragment generation exhausted")?;
                if let Some((job, origin)) = &movement {
                    ensure!(
                        can_place_shard(&mut tx, &allocation.cluster.manifest, header, job.4)
                            .await?,
                        s3s::s3_error!(
                            InvalidRequest,
                            "replacement would place multiple shards in one failure domain"
                        )
                    );
                    candidate.media = job.4;
                    candidate.layout_revision = allocation.cluster.revision as u64;
                    payload
                        .intent
                        .placement(&candidate, origin, &allocation.cluster.manifest)?;
                }
                candidate.validate()?;
                allocation
                    .reserve_repair(
                        &mut tx,
                        movement.as_ref().map_or(header.media, |(job, _)| job.3),
                        &candidate,
                    )
                    .await?;
                let stored = crate::model::storage_repair::StoredOrigin {
                    damaged: repair.damaged,
                    retained_read_failed: false,
                    original: repair.original.clone(),
                    move_id: movement.as_ref().map(|(job, _)| job.0),
                };
                q::prepare(id, &candidate, &stored)
                    .execute(&mut *tx)
                    .await?;
                repair.candidate = Some(candidate);
                repair.state = "writing".into();
            } else if matches!(inspection, Some(Inspection::Checked(false)))
                && repair.original.receipt().is_some()
            {
                q::healthy(id).execute(&mut *tx).await?;
                repair.state = "healthy".into();
            }
        }
        repair.movement = movement.as_ref().map(|(job, _)| (job.3, job.6));
        let until = chrono::Utc::now().timestamp_micros() + 90_000_000;
        let before = if let Some(Inspection::Earlier { candidate, before }) = inspection {
            ensure!(
                repair.state == "writing"
                    && repair
                        .candidate
                        .as_ref()
                        .is_some_and(|h| h.fragment == candidate),
                Error::OperationAborted
            );
            before
        } else {
            Uuid::from_u128(u128::MAX)
        };
        if repair.state == "writing" && (header.generation > 0 || header.layout.extra_copies > 0) {
            (repair.retained_sources, repair.retained_before) =
                retained_sources(&mut tx, &allocation, &repair.original, before, until).await?;
        }
        p::renew(header.operation, until).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(repair)
    }

    async fn resume_repair(
        &self,
        id: Uuid,
        until: i64,
    ) -> Result<Option<crate::model::storage_payload::Mapping>> {
        let now = chrono::Utc::now().timestamp_micros();
        ensure!(
            until > now && until <= now + 90_000_000,
            "invalid repair read lease"
        );
        let mut tx = p::begin(self).await?;
        let Some(operation) = q::operation(id).fetch_optional(&mut *tx).await? else {
            return Ok(None);
        };
        let payload = storage_payload::current(&mut tx, operation).await?;
        let repair = current(&mut tx, id).await?;
        if repair.state != "installed" {
            return Ok(None);
        }
        ensure!(
            repair.original.receipt().is_some()
                && !repair.damaged
                && !repair.original_removed
                && !repair.collecting
                && repair.protected_until > now
                && (payload.state == "published" || payload.protected_until > now),
            Error::OperationAborted
        );
        q::protect(id, until).execute(&mut *tx).await?;
        p::protect(operation, until).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(Some(crate::model::storage_payload::Mapping {
            header: repair.original.header().clone(),
            receipt: repair.original.receipt().cloned(),
            deleted: false,
        }))
    }

    async fn accept_repair(&self, key: &Key, id: Uuid, proof: &Completion) -> Result<()> {
        ensure!(
            matches!(
                proof.authorization.grant.action,
                crate::model::storage_transfer::Action::Repair { .. }
            ),
            Error::OperationAborted
        );
        let receipt = &proof.receipt.receipt;
        let header = &receipt.header;
        let mut tx = p::begin(self).await?;
        let allocation = super::storage_capacity::lock(self, &mut tx, header.cluster).await?;
        let target = allocation
            .targets
            .iter()
            .find(|target| target.device.media_id == header.media)
            .context("repair target is unavailable")?;
        proof.verify(key, &allocation.cluster.manifest, target)?;
        let payload = storage_payload::current(&mut tx, header.operation).await?;
        ensure!(
            payload.state == "published"
                && payload.write_until > chrono::Utc::now().timestamp_micros(),
            Error::OperationAborted
        );
        let repair = current(&mut tx, id).await?;
        let expected = repair
            .original
            .proof()
            .context("repair has no verified content")?;
        ensure!(
            repair.candidate.as_ref() == Some(header)
                && receipt.root == expected.root
                && header.digest == expected.digest,
            "repair bytes differ from the original receipt"
        );
        if repair.state == "installed" {
            tx.commit().await?;
            return Ok(());
        }
        ensure!(repair.state == "writing", Error::OperationAborted);
        let source = repair.original.header();
        let movement = slot_movement(
            &mut tx,
            source,
            &payload.intent,
            &allocation.cluster.manifest,
        )
        .await?;
        if source.media == header.media {
            ensure!(movement.is_none(), Error::OperationAborted);
        } else {
            require_movement(
                source.media,
                header.media,
                repair.owner,
                movement.as_ref().map(|(job, _)| job),
            )?;
        }
        ensure!(
            can_place_shard(
                &mut tx,
                &allocation.cluster.manifest,
                repair.original.header(),
                header.media
            )
            .await?,
            s3s::s3_error!(
                InvalidRequest,
                "replacement would place multiple shards in one failure domain"
            )
        );
        let mapped = storage_payload::mapping(
            p::fragment(id, header.operation)
                .fetch_one(&mut *tx)
                .await?,
        )?;
        ensure!(
            mapped.header == *repair.original.header()
                && mapped.receipt.as_ref() == repair.original.receipt()
                && !mapped.deleted,
            Error::OperationAborted
        );
        ensure!(
            q::replace(id, receipt, header.encode()?.to_vec())
                .execute(&mut *tx)
                .await?
                .rows_affected()
                == 1,
            Error::OperationAborted
        );
        q::installed(id, header, payload.protected_until)
            .execute(&mut *tx)
            .await?;
        if repair.original.header().media != header.media {
            if let Some(path) = super::queries::storage_move::root_path(header.operation)
                .fetch_optional(&mut *tx)
                .await?
            {
                super::queries::storage_journal::track(header.operation, header.namespace, &path)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        super::queries::storage_journal::dirty(header.operation)
            .execute(&mut *tx)
            .await?;
        allocation
            .received(&mut tx, &payload.intent, std::slice::from_ref(proof))
            .await?;
        tx.commit().await?;
        Ok(())
    }
}
