use super::{
    Backend,
    queries::{storage_backup as q, storage_payload as p},
    storage_capacity, storage_payload,
};
use crate::{
    content::codec::Key,
    model::{
        Error,
        storage_backup::{Backups, Discard, DiscardKey, File, choose},
        storage_native::Fill,
        storage_payload::{Intent, Payload, Receipt},
        storage_transfer::{Action, Completion},
    },
};
use anyhow::{Context, Result, ensure};
use uuid::Uuid;

async fn discard_source(tx: &mut p::Tx<'_>, item: &Discard) -> Result<Option<(Uuid, Uuid)>> {
    let h = &item.receipt.header;
    let state = q::discard_state(item.media, h.fragment)
        .fetch_optional(&mut **tx)
        .await?;
    ensure!(
        matches!(state, Some((Some(token), false, _)) if token == item.token)
            && chrono::Utc::now().timestamp_micros() < item.expires,
        Error::OperationAborted
    );
    if h.media == item.media {
        return Ok(None);
    }
    let Some((slot, media, receipt, checked)) =
        q::discard_witness(item).fetch_optional(&mut **tx).await?
    else {
        return Ok(None);
    };
    ensure!(
        media != item.media && checked.is_some() && receipt.0 == item.receipt,
        Error::OperationAborted
    );
    Ok(Some((slot, media)))
}

pub(super) async fn schedule(tx: &mut p::Tx<'_>, cluster: Uuid, verify: bool) -> Result<()> {
    let through = q::latest(cluster)
        .fetch_optional(&mut **tx)
        .await?
        .unwrap_or_default();
    let now = chrono::Utc::now().timestamp_micros();
    q::schedule(cluster, through, if verify { now } else { 0 }, now)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

pub(super) async fn enqueue(tx: &mut p::Tx<'_>, intent: &Intent) -> Result<()> {
    let copies = q::copies(intent.cluster).fetch_one(&mut **tx).await?;
    ensure!((0..=256).contains(&copies), "invalid backup count");
    add_copies(tx, intent, 0, copies).await
}

pub(super) async fn recheck(tx: &mut p::Tx<'_>, intent: &Intent, stamp: i64) -> Result<()> {
    for id in q::queued_checks(intent.operation, stamp)
        .fetch_all(&mut **tx)
        .await?
    {
        q::reset(id, stamp).execute(&mut **tx).await?;
        resume(tx, id, intent.namespace).await?;
    }
    Ok(())
}

pub(super) async fn resume(tx: &mut p::Tx<'_>, id: Uuid, namespace: Uuid) -> Result<()> {
    p::enqueue_fill(id, namespace).execute(&mut **tx).await?;
    super::queries::storage_repair::restart_task(id)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn add_copies(tx: &mut p::Tx<'_>, intent: &Intent, existing: i64, copies: i64) -> Result<()> {
    let now = chrono::Utc::now().timestamp_micros();
    for ordinal in existing..copies {
        let id = Uuid::now_v7();
        q::add(id, intent.operation, ordinal as i32, now)
            .execute(&mut **tx)
            .await?;
        p::enqueue_fill(id, intent.namespace)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

// The payload lock precedes its backup slots and files.
pub(super) async fn withdraw(
    tx: &mut p::Tx<'_>,
    id: Uuid,
    media: Uuid,
    receipt: &Receipt,
) -> Result<bool> {
    if q::forget(id, receipt)
        .execute(&mut **tx)
        .await?
        .rows_affected()
        == 0
    {
        return Ok(false);
    }
    let now = chrono::Utc::now().timestamp_micros();
    let staged = q::staged_moves(id, media, receipt)
        .fetch_all(&mut **tx)
        .await?;
    for (job, target) in staged {
        discard_stage(tx, job, target, id, receipt).await?;
    }
    release(tx, media, receipt).await?;
    q::reset(id, now).execute(&mut **tx).await?;
    q::unassign(id).execute(&mut **tx).await?;
    Ok(true)
}

pub(super) async fn discard_stage(
    tx: &mut p::Tx<'_>,
    job: Uuid,
    target: Uuid,
    slot: Uuid,
    receipt: &Receipt,
) -> Result<()> {
    let h = &receipt.header;
    if super::queries::storage_move::backup_discarded(job, slot, h.sequence, h.shard)
        .execute(&mut **tx)
        .await?
        .rows_affected()
        == 1
    {
        release(tx, target, receipt).await?;
    }
    Ok(())
}

pub(super) async fn queue_removal(
    tx: &mut p::Tx<'_>,
    media: Uuid,
    receipt: &Receipt,
) -> Result<()> {
    // A write can have reached disk before its receipt reached control. Wait out its grant.
    q::discard(
        media,
        receipt,
        chrono::Utc::now().timestamp_micros() + 90_000_000,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn release(tx: &mut p::Tx<'_>, media: Uuid, receipt: &Receipt) -> Result<()> {
    let operation = receipt.header.operation;
    let bytes = i64::try_from(receipt.header.file_bytes() + 65536)?;
    queue_removal(tx, media, receipt).await?;
    if q::drop_reservation(operation, media, bytes)
        .execute(&mut **tx)
        .await?
        .rows_affected()
        == 0
    {
        let complete = !q::outstanding(media, operation)
            .fetch_one(&mut **tx)
            .await?;
        q::shrink_reservation(operation, media, bytes, complete)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

pub(super) async fn reusable(tx: &mut p::Tx<'_>, media: Uuid, fragment: Uuid) -> Result<bool> {
    if !q::discard_exists(media, fragment)
        .fetch_one(&mut **tx)
        .await?
    {
        return Ok(true);
    }
    let now = chrono::Utc::now().timestamp_micros();
    // A pending delete can be cancelled until control actually issues a deletion lease.
    q::reuse(media, fragment, now).execute(&mut **tx).await?;
    Ok(!q::discard_exists(media, fragment)
        .fetch_one(&mut **tx)
        .await?)
}

pub(super) async fn plan(tx: &mut p::Tx<'_>, id: Uuid, operation: Uuid) -> Result<Option<Fill>> {
    let value = storage_payload::current(tx, operation).await?;
    let (_, _, done) = q::row(id).fetch_one(&mut **tx).await?;
    if done.is_some() {
        return Ok(None);
    }
    let width = u64::from(value.intent.layout.data_shards);
    let count = u64::try_from(q::count(id).fetch_one(&mut **tx).await?)?;
    // Keep completed, independent copies verifiable even after the requested count drops.
    let required = q::required(id).fetch_one(&mut **tx).await?;
    if !required && count < value.intent.sequences() * width {
        return Ok(None);
    }
    let stale = q::stale(id).fetch_optional(&mut **tx).await?;
    if stale.is_none() && count == value.intent.sequences() * width {
        q::finish(id, chrono::Utc::now().timestamp_micros())
            .execute(&mut **tx)
            .await?;
        return Ok(None);
    }
    ensure!(
        count <= value.intent.sequences() * width,
        Error::OperationAborted
    );
    let (seq, shard) = stale.unwrap_or(((count / width).try_into()?, (count % width).try_into()?));
    if required {
        p::protect(
            operation,
            chrono::Utc::now().timestamp_micros() + 90_000_000,
        )
        .execute(&mut **tx)
        .await?;
    }
    Ok(Some(Fill {
        storage: value.intent.namespace,
        operation,
        sequence: seq.try_into()?,
        shard: shard.try_into()?,
        backup: Some(id),
        repair: None,
    }))
}

pub(super) async fn captured(tx: &mut p::Tx<'_>, id: Uuid, plan: &Fill) -> Result<()> {
    let row = q::file(id, plan.sequence, plan.shard)
        .fetch_one(&mut **tx)
        .await?;
    let cutoff = q::cutoff(id).fetch_one(&mut **tx).await?;
    ensure!(
        row.1.header.operation == plan.operation && row.2.is_some_and(|v| v >= cutoff),
        Error::OperationAborted
    );
    Ok(())
}

fn decoded(
    (media, receipt, verified): (
        Uuid,
        sqlx::types::Json<crate::model::storage_payload::Receipt>,
        Option<i64>,
    ),
    cutoff: i64,
) -> Result<File> {
    receipt.validate()?;
    Ok(File {
        media,
        receipt: receipt.0,
        verified: verified.is_some_and(|v| v >= cutoff),
        recheck: verified.is_some_and(|v| v < cutoff),
        verify_since: cutoff,
    })
}

#[async_trait::async_trait]
impl Backups for Backend {
    async fn backfill_backups(&self) -> Result<bool> {
        let mut tx = p::begin(self).await?;
        let Some((cluster, after, through, stamp)) = q::due().fetch_optional(&mut *tx).await?
        else {
            return Ok(false);
        };
        let copies = q::copies(cluster).fetch_one(&mut *tx).await?;
        ensure!((0..=256).contains(&copies), "invalid backup count");
        let rows = q::scan(cluster, after, through).fetch_all(&mut *tx).await?;
        for op in &rows {
            let value = storage_payload::current(&mut tx, *op).await?;
            for (id, media, receipt) in q::surplus(*op, copies).fetch_all(&mut *tx).await? {
                withdraw(&mut tx, id, media, &receipt).await?;
            }
            if value.state == "published"
                || super::queries::storage_journal::held(*op)
                    .fetch_one(&mut *tx)
                    .await?
            {
                let count = q::slots(*op).fetch_one(&mut *tx).await?;
                if count > 0 {
                    for id in q::unfinished(*op, copies).fetch_all(&mut *tx).await? {
                        resume(&mut tx, id, value.intent.namespace).await?;
                    }
                }
                add_copies(&mut tx, &value.intent, count, copies).await?;
                if stamp > 0 {
                    recheck(&mut tx, &value.intent, stamp).await?;
                }
            }
        }
        if rows.len() < 16 || rows.last() == Some(&through) {
            q::end(cluster).execute(&mut *tx).await?;
        } else {
            q::advance(
                cluster,
                *rows.last().unwrap(),
                chrono::Utc::now().timestamp_micros(),
            )
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(true)
    }
    async fn find_backup_discard(&self, busy: &[Uuid]) -> Result<Option<DiscardKey>> {
        let now = chrono::Utc::now().timestamp_micros();
        Ok(q::find_discard(self, busy, now)
            .await?
            .map(|(media, fragment)| DiscardKey { media, fragment }))
    }

    async fn take_backup_discard(&self, key: DiscardKey, busy: &[Uuid]) -> Result<Option<Discard>> {
        let mut tx = p::begin(self).await?;
        let now = chrono::Utc::now().timestamp_micros();
        let row = q::discard_candidate(&mut tx, key, busy, now).await?;
        let result = if let Some((media, fragment, receipt)) = row {
            let expires = chrono::Utc::now().timestamp_micros() + 60_000_000;
            let token = Uuid::now_v7();
            q::claim_discard(media, fragment, token, expires + 30_000_000)
                .execute(&mut *tx)
                .await?;
            Some(Discard {
                media,
                receipt: receipt.0,
                token,
                expires,
            })
        } else {
            None
        };
        tx.commit().await?;
        Ok(result)
    }

    async fn renew_discard_witness(&self, item: &Discard, slot: Uuid, media: Uuid) -> Result<i64> {
        let mut tx = p::begin(self).await?;
        #[cfg(all(test, feature = "fault-injection"))]
        crate::faults::point(&format!("backup-discard-renewal-{}", item.media)).await;
        ensure!(
            discard_source(&mut tx, item).await? == Some((slot, media)),
            Error::OperationAborted
        );
        let expires = chrono::Utc::now().timestamp_micros() + 60_000_000;
        q::claim_discard(
            item.media,
            item.receipt.header.fragment,
            item.token,
            expires + 30_000_000,
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(expires)
    }

    async fn discard_witness(
        &self,
        item: &Discard,
        proof: Option<(&Key, &Completion)>,
    ) -> Result<Option<(Uuid, Uuid)>> {
        let mut tx = p::begin(self).await?;
        let h = &item.receipt.header;
        let allocation = if proof.is_some() {
            Some(storage_capacity::lock(self, &mut tx, h.cluster).await?)
        } else {
            None
        };
        let Some((slot, media)) = discard_source(&mut tx, item).await? else {
            ensure!(proof.is_none(), Error::OperationAborted);
            return Ok(None);
        };
        if let (Some((key, proof)), Some(allocation)) = (proof, allocation) {
            let target = allocation
                .targets
                .iter()
                .find(|t| t.device.media_id == media)
                .ok_or(Error::NodeInactive)?;
            proof.verify(key, &allocation.cluster.manifest, target)?;
            ensure!(
                proof.receipt.receipt == item.receipt
                    && matches!(&proof.authorization.grant.action, Action::BackupCheck {receipt,..} if *receipt == item.receipt),
                Error::OperationAborted
            );
            return Ok(None);
        }
        Ok(Some((slot, media)))
    }

    async fn defer_backup_discard(&self, item: &Discard, retry_at: Option<i64>) -> Result<()> {
        let mut tx = p::begin(self).await?;
        q::defer_discard(item, retry_at).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn can_quarantine_discard(&self, item: &Discard) -> Result<bool> {
        let mut tx = p::begin(self).await?;
        if item.receipt.header.media == item.media {
            return Ok(item.receipt.header.generation > 0
                && q::withdrawn_candidate(item)
                    .fetch_optional(&mut *tx)
                    .await?
                    .is_some_and(|stored| stored.0 == item.receipt));
        }
        Ok(q::relocated_discard(item).fetch_one(&mut *tx).await?)
    }

    async fn finish_backup_discard(&self, item: &Discard) -> Result<()> {
        let mut tx = p::begin(self).await?;
        q::finish_discard(item.media, item.receipt.header.fragment, item.token)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn backup_file(&self, id: Uuid, sequence: u32, shard: u16) -> Result<File> {
        let mut tx = p::begin(self).await?;
        let (operation, cluster) = q::subject(id).fetch_one(&mut *tx).await?;
        let mut allocation = storage_capacity::lock(self, &mut tx, cluster).await?;
        let value: Payload = storage_payload::current(&mut tx, operation).await?;
        let (checked, group, done) = q::row(id).fetch_one(&mut *tx).await?;
        ensure!(
            checked == operation
                && value.intent.cluster == cluster
                && !matches!(value.state.as_str(), "prepared")
                && u64::from(sequence) < value.intent.sequences()
                && shard < value.intent.layout.data_shards,
            Error::OperationAborted
        );
        let cutoff = q::cutoff(id).fetch_one(&mut *tx).await?;
        let required = q::required(id).fetch_one(&mut *tx).await?;
        let result = if let Some(existing) = q::file(id, sequence, shard)
            .fetch_optional(&mut *tx)
            .await?
        {
            ensure!(required || existing.2.is_some(), Error::OperationAborted);
            decoded(existing, cutoff)?
        } else {
            let count = u64::try_from(q::count(id).fetch_one(&mut *tx).await?)?;
            ensure!(
                required
                    && done.is_none()
                    && count
                        == u64::from(sequence) * u64::from(value.intent.layout.data_shards)
                            + u64::from(shard),
                Error::OperationAborted
            );
            let mut source = None;
            for row in p::range(operation, sequence, u64::from(sequence) + 1)
                .fetch_all(&mut *tx)
                .await?
            {
                let mapping = storage_payload::mapping(row)?;
                if mapping.header.shard == shard
                    && !mapping.deleted
                    && let Some(receipt) = mapping.receipt
                {
                    source = Some(receipt);
                    break;
                }
            }
            let receipt = source.context("no durable backup source")?;
            let occupied = q::groups(operation)
                .fetch_all(&mut *tx)
                .await?
                .into_iter()
                .collect();
            let bytes = receipt.header.file_bytes() + 65536;
            let member = loop {
                let candidate = choose(
                    &allocation.cluster.manifest.members,
                    &allocation.status,
                    group.as_deref(),
                    &occupied,
                    bytes,
                )
                .ok_or_else(|| {
                    s3s::s3_error!(
                        SlowDown,
                        "no independent backup group has available capacity"
                    )
                })?;
                if reusable(&mut tx, candidate.media_id, receipt.header.fragment).await? {
                    break candidate;
                }
                allocation.status.remove(&candidate.media_id);
            };
            if group.is_none() {
                ensure!(
                    q::assign(id, &member.topology.storage_group)
                        .execute(&mut *tx)
                        .await?
                        .rows_affected()
                        == 1,
                    Error::OperationAborted
                );
            }
            super::queries::storage_repair::reserve(
                operation,
                member.media_id,
                cluster,
                bytes.try_into()?,
            )
            .execute(&mut *tx)
            .await?;
            q::insert(id, member.media_id, &receipt)
                .execute(&mut *tx)
                .await?;
            File {
                media: member.media_id,
                receipt,
                verified: false,
                recheck: false,
                verify_since: cutoff,
            }
        };
        tx.commit().await?;
        Ok(result)
    }

    async fn backup_link(&self, id: Uuid) -> Result<crate::model::storage_recovery::Link> {
        let mut tx = p::begin(self).await?;
        let (op, _) = q::subject(id).fetch_one(&mut *tx).await?;
        let value = storage_payload::current(&mut tx, op).await?;
        let ns = value.intent.namespace;
        let rev = u64::try_from(q::publication(ns, op).fetch_one(&mut *tx).await?)?;
        let (proof, manifest) = super::queries::storage_journal::history(ns, rev - 1, rev)
            .fetch_one(&mut *tx)
            .await?;
        proof.verify(&manifest)?;
        proof.link()
    }

    async fn reset_evidence(&self, id: Uuid, media: Uuid, sequence: u32, shard: u16) -> Result<()> {
        let mut tx = p::begin(self).await?;
        let (op, _) = q::subject(id).fetch_one(&mut *tx).await?;
        let value = storage_payload::current(&mut tx, op).await?;
        let (member, _, _) = q::file(id, sequence, shard).fetch_one(&mut *tx).await?;
        ensure!(
            member == media && value.intent.area == crate::content::fragment::Area::Recovery,
            Error::OperationAborted
        );
        q::reset_evidence(value.intent.namespace, media)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn backup_evidence(
        &self,
        id: Uuid,
        media: Uuid,
    ) -> Result<
        Option<(
            crate::model::storage_recovery::Proof,
            crate::model::storage_cluster::Manifest,
        )>,
    > {
        let mut tx = p::begin(self).await?;
        let (op, _) = q::subject(id).fetch_one(&mut *tx).await?;
        let value = storage_payload::current(&mut tx, op).await?;
        if value.intent.area != crate::content::fragment::Area::Recovery {
            return Ok(None);
        }
        let namespace = value.intent.namespace;
        let desired = q::publication(namespace, op).fetch_one(&mut *tx).await?;
        let after = super::queries::storage_journal::evidence(namespace, media)
            .fetch_optional(&mut *tx)
            .await?
            .unwrap_or(0);
        let result = if after < desired {
            let (proof, manifest) = super::queries::storage_journal::history(
                namespace,
                after.try_into()?,
                (after + 1).try_into()?,
            )
            .fetch_one(&mut *tx)
            .await?;
            proof.verify(&manifest)?;
            Some((proof.0, manifest.0))
        } else {
            None
        };
        tx.commit().await?;
        Ok(result)
    }
    async fn backup_published(
        &self,
        id: Uuid,
        media: Uuid,
        sequence: u32,
        shard: u16,
        revision: u64,
        link: &crate::model::storage_recovery::Link,
    ) -> Result<()> {
        let mut tx = p::begin(self).await?;
        let (op, _) = q::subject(id).fetch_one(&mut *tx).await?;
        let value = storage_payload::current(&mut tx, op).await?;
        let ns = value.intent.namespace;
        let assigned = q::file(id, sequence, shard).fetch_one(&mut *tx).await?;
        ensure!(
            assigned.0 == media && value.intent.area == crate::content::fragment::Area::Recovery,
            Error::OperationAborted
        );
        super::queries::storage_journal::ensure_evidence(ns, media)
            .execute(&mut *tx)
            .await?;
        let after = super::queries::storage_journal::evidence(ns, media)
            .fetch_one(&mut *tx)
            .await?;
        if after < i64::try_from(revision)? {
            let (proof, _) =
                super::queries::storage_journal::history(ns, after.try_into()?, revision)
                    .fetch_one(&mut *tx)
                    .await?;
            ensure!(
                proof.link()? == *link && revision == u64::try_from(after)? + 1,
                Error::OperationAborted
            );
            ensure!(
                super::queries::storage_journal::receipt(ns, media, revision)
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
    async fn backup_accept(&self, key: &Key, id: Uuid, proof: &Completion) -> Result<()> {
        let receipt = &proof.receipt.receipt;
        let h = &receipt.header;
        let mut tx = p::begin(self).await?;
        let allocation = storage_capacity::lock(self, &mut tx, h.cluster).await?;
        let target = allocation
            .targets
            .iter()
            .find(|v| v.device.media_id == proof.authorization.grant.media)
            .context("backup target is missing")?;
        proof.verify(key, &allocation.cluster.manifest, target)?;
        storage_payload::current(&mut tx, h.operation).await?;
        let (operation, group, _) = q::row(id).fetch_one(&mut *tx).await?;
        let cutoff = q::cutoff(id).fetch_one(&mut *tx).await?;
        let f = decoded(
            q::file(id, h.sequence, h.shard).fetch_one(&mut *tx).await?,
            cutoff,
        )?;
        ensure!(
            f.verified || f.recheck || q::required(id).fetch_one(&mut *tx).await?,
            Error::OperationAborted
        );
        ensure!(
            proof
                .authorization
                .grant
                .action
                .confirms_backup(receipt, cutoff),
            Error::OperationAborted
        );
        ensure!(
            operation == h.operation
                && f.receipt == *receipt
                && f.media == target.device.media_id
                && target.device.announcement.topology.purpose == "backup"
                && group.as_deref()
                    == Some(target.device.announcement.topology.storage_group.as_str()),
            "backup receipt differs from its assigned source or group"
        );
        {
            if h.area == crate::content::fragment::Area::Recovery {
                let desired = q::publication(h.namespace, h.operation)
                    .fetch_one(&mut *tx)
                    .await?;
                super::queries::storage_journal::ensure_evidence(h.namespace, f.media)
                    .execute(&mut *tx)
                    .await?;
                let after = super::queries::storage_journal::evidence(h.namespace, f.media)
                    .fetch_one(&mut *tx)
                    .await?;
                ensure!(after >= desired, "backup evidence chain has a gap");
                if let Action::BackupCheck { evidence, .. } = &proof.authorization.grant.action {
                    let (published, manifest) = super::queries::storage_journal::history(
                        h.namespace,
                        (desired - 1).try_into()?,
                        desired.try_into()?,
                    )
                    .fetch_one(&mut *tx)
                    .await?;
                    published.verify(&manifest)?;
                    ensure!(
                        Some(published.link()?) == *evidence,
                        "backup verification used another recovery publication"
                    );
                }
            }
            ensure!(
                q::checked(
                    id,
                    h.sequence,
                    h.shard,
                    chrono::Utc::now().timestamp_micros()
                )
                .execute(&mut *tx)
                .await?
                .rows_affected()
                    == 1,
                Error::OperationAborted
            );
        }
        let complete = !q::outstanding(f.media, h.operation)
            .fetch_one(&mut *tx)
            .await?;
        super::queries::storage_capacity::stamp(
            h.operation,
            f.media,
            proof.receipt.accounting,
            complete,
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }
}
