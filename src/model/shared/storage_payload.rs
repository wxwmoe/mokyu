use super::{Backend, queries::storage_payload as q};
use crate::content::fragment::Header;
use crate::model::{Error, storage_payload::*};
use anyhow::{Context, Result, ensure};
use uuid::Uuid;

#[cfg(test)]
#[path = "../../../tests/recovery/storage_payload.rs"]
pub(crate) mod tests;

pub(super) fn payload(row: q::PayloadRow) -> Result<Payload> {
    row.0.validate()?;
    Ok(Payload {
        intent: row.0.0,
        state: row.1,
        protected_until: row.2,
        write_until: row.3,
    })
}

pub(super) fn mapping(row: q::FragmentRow) -> Result<Mapping> {
    let header = Header::decode(&row.0)?;
    let receipt = match (row.1, row.2) {
        (Some(root), Some(commitment)) => {
            let value = Receipt {
                header: header.clone(),
                root: root
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("invalid persisted checksum root"))?,
                commitment: commitment
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("invalid persisted commitment"))?,
            };
            value.validate()?;
            Some(value)
        }
        (None, None) => None,
        _ => anyhow::bail!("incomplete persisted fragment receipt"),
    };
    Ok(Mapping {
        header,
        receipt,
        deleted: row.3,
    })
}

pub(super) async fn current(tx: &mut q::Tx<'_>, operation: Uuid) -> Result<Payload> {
    payload(
        q::payload(operation)
            .fetch_optional(&mut **tx)
            .await?
            .ok_or(Error::OperationAborted)?,
    )
}

fn writing(value: &Payload) -> Result<()> {
    ensure!(
        value.state != "retired" && value.write_until > chrono::Utc::now().timestamp_micros(),
        Error::OperationAborted
    );
    Ok(())
}

async fn reclaimable(tx: &mut q::Tx<'_>, value: &Payload) -> Result<()> {
    let now = chrono::Utc::now().timestamp_micros();
    ensure!(
        value.state == "retired" && value.write_until <= now && value.protected_until <= now,
        Error::OperationAborted
    );
    ensure!(
        !super::queries::storage_backup::pending(value.intent.operation)
            .fetch_one(&mut **tx)
            .await?,
        Error::OperationAborted
    );
    recovery_clear(tx, value, None).await
}

async fn recovery_clear(tx: &mut q::Tx<'_>, value: &Payload, fragment: Option<Uuid>) -> Result<()> {
    ensure!(
        super::queries::journal_restore::native_pending(value.intent.namespace)
            .fetch_optional(&mut **tx)
            .await?
            .is_none(),
        Error::OperationAborted
    );
    let proofs = if fragment.is_some() {
        super::queries::storage_journal::protected_roots(value.intent.namespace)
            .fetch_all(&mut **tx)
            .await?
    } else {
        super::queries::storage_journal::roots(value.intent.namespace)
            .fetch_all(&mut **tx)
            .await?
    };
    for proof in proofs {
        ensure!(
            proof
                .publication
                .root
                .as_ref()
                .is_none_or(|root| root.intent.operation != value.intent.operation
                    || fragment
                        .is_some_and(|f| root.receipts.iter().all(|r| r.header.fragment != f))),
            Error::OperationAborted
        );
    }
    ensure!(
        !super::queries::journal_snapshots::pinned(value.intent.namespace)
            .fetch_one(&mut **tx)
            .await?,
        Error::OperationAborted
    );
    Ok(())
}

async fn repair_reclaimable(tx: &mut q::Tx<'_>, value: &Payload) -> Result<()> {
    ensure!(value.state == "published", Error::OperationAborted);
    ensure!(
        !super::queries::storage_backup::pending(value.intent.operation)
            .fetch_one(&mut **tx)
            .await?,
        Error::OperationAborted
    );
    ensure!(
        super::queries::journal_restore::native_pending(value.intent.namespace)
            .fetch_optional(&mut **tx)
            .await?
            .is_none()
            && !super::queries::journal_snapshots::pinned(value.intent.namespace)
                .fetch_one(&mut **tx)
                .await?,
        Error::OperationAborted
    );
    ensure!(
        super::queries::storage_repair::handoff(value.intent.operation)
            .fetch_one(&mut **tx)
            .await?,
        Error::OperationAborted
    );
    Ok(())
}

pub(super) async fn collected(tx: &mut q::Tx<'_>, operation: Uuid) -> Result<bool> {
    let value = current(tx, operation).await?;
    if value.state == "published" {
        return Ok(super::queries::storage_repair::live_garbage(
            operation,
            Uuid::nil(),
            chrono::Utc::now().timestamp_micros(),
        )
        .fetch_optional(&mut **tx)
        .await?
        .is_none());
    }
    Ok(q::garbage(operation, Uuid::nil())
        .fetch_optional(&mut **tx)
        .await?
        .is_none()
        && super::queries::storage_repair::garbage(operation, Uuid::nil())
            .fetch_optional(&mut **tx)
            .await?
            .is_none())
}

pub(super) async fn collect_in(
    tx: &mut q::Tx<'_>,
    namespace: Uuid,
    limit: usize,
) -> Result<Vec<Uuid>> {
    ensure!(
        limit <= crate::model::node_work::MAX_ITEMS,
        "invalid physical cleanup batch"
    );
    let mut selected = Vec::new();
    if limit == 0 {
        return Ok(selected);
    }
    super::storage_native::collect_parts(tx, namespace, limit).await?;
    let now = chrono::Utc::now().timestamp_micros();
    for operation in q::collect_candidates(namespace, now)
        .fetch_all(&mut **tx)
        .await?
    {
        let value = current(tx, operation).await?;
        // Rotate failed and protected candidates without changing their read/write protection.
        if q::claim_collection(operation, now, now + 30_000_000)
            .execute(&mut **tx)
            .await?
            .rows_affected()
            == 0
        {
            continue;
        }
        let eligible = if value.state == "published" {
            repair_reclaimable(tx, &value).await
        } else {
            reclaimable(tx, &value).await
        };
        match eligible {
            Ok(()) => selected.push(operation),
            Err(error)
                if matches!(error.downcast_ref::<Error>(), Some(Error::OperationAborted)) =>
            {
                ()
            }
            Err(error) => return Err(error),
        }
        if selected.len() == limit {
            break;
        }
    }
    Ok(selected)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadMode {
    Open,
    Resume,
    Backup,
}

async fn read_mappings(
    backend: &Backend,
    operation: Uuid,
    first: u32,
    count: u32,
    until: i64,
    mode: ReadMode,
) -> Result<ReadWindow> {
    let now = chrono::Utc::now().timestamp_micros();
    ensure!(
        until > now && until <= now + 90_000_000,
        "invalid physical read lease"
    );
    let mut tx = q::begin(backend).await?;
    let value = current(&mut tx, operation).await?;
    ensure!(
        value.state == "published"
            || mode != ReadMode::Open && value.state == "retired" && value.protected_until > now,
        Error::OperationAborted
    );
    let end = u64::from(first) + u64::from(count);
    ensure!(
        count > 0
            && u64::from(count) * value.intent.layout.width() as u64 <= BATCH_LIMIT as u64
            && end <= value.intent.sequences(),
        "invalid mapping window"
    );
    q::protect(operation, until).execute(&mut *tx).await?;
    let result = visible_mappings(&mut tx, operation, first, end, mode == ReadMode::Backup).await?;
    tx.commit().await?;
    Ok(result)
}

async fn visible_mappings(
    tx: &mut q::Tx<'_>,
    operation: Uuid,
    first: u32,
    end: u64,
    for_backup: bool,
) -> Result<ReadWindow> {
    let rows = q::range(operation, first, end).fetch_all(&mut **tx).await?;
    ensure!(
        rows.len() <= BATCH_LIMIT,
        "mapping window exceeded its limit"
    );
    let hidden: std::collections::HashMap<_, _> =
        super::queries::storage_repair::pending(operation, first, end)
            .fetch_all(&mut **tx)
            .await?
            .into_iter()
            .map(|(id, candidate, running)| (id, (candidate, running)))
            .collect();
    let mut readable = Vec::with_capacity(rows.len());
    let mut repairing_shards = Vec::new();
    let mut repair_candidates = Vec::new();
    for row in rows {
        let entry = mapping(row)?;
        match hidden.get(&entry.header.fragment) {
            None => readable.push(entry),
            Some((candidate, running))
                if for_backup
                    && !entry.deleted
                    && !repairing_shards.contains(&entry.header.shard) =>
            {
                // An earlier generation can supply a queued repair until deletion is confirmed.
                // Include originals held by a collector; a failed collection releases them.
                if candidate.is_some() && *running
                    || Box::pin(
                        super::queries::storage_repair::retained(
                            &entry.header,
                            Uuid::from_u128(u128::MAX),
                            i64::MAX,
                            false,
                        )
                        .fetch_optional(&mut **tx),
                    )
                    .await?
                    .is_some()
                {
                    repairing_shards.push(entry.header.shard);
                } else if let Some(header) = candidate {
                    repair_candidates.push(header.0.clone());
                }
            }
            Some(_) => (),
        }
    }
    Ok(ReadWindow {
        readable,
        repairing_shards,
        repair_candidates,
    })
}

pub(super) async fn publish_in(tx: &mut q::Tx<'_>, operation: Uuid) -> Result<()> {
    let value = current(tx, operation).await?;
    ensure!(value.state != "retired", Error::OperationAborted);
    if value.state == "published" {
        return Ok(());
    }
    ensure!(
        q::complete(operation).fetch_one(&mut **tx).await? as u64 == value.intent.required_files(),
        Error::OperationAborted
    );
    q::publish(operation).execute(&mut **tx).await?;
    super::storage_backup::enqueue(tx, &value.intent).await?;
    super::queries::storage_journal::dirty(operation)
        .execute(&mut **tx)
        .await?;
    if value.intent.required_files() < value.intent.sequences() * value.intent.layout.width() as u64
    {
        q::enqueue_fill(operation, value.intent.namespace)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

pub(super) async fn fill_plan(
    tx: &mut q::Tx<'_>,
    operation: Uuid,
) -> Result<Option<crate::model::storage_native::Fill>> {
    if let Some((source, _)) = super::queries::storage_backup::subject(operation)
        .fetch_optional(&mut **tx)
        .await?
    {
        return super::storage_backup::plan(tx, operation, source).await;
    }
    if super::queries::storage_repair::operation(operation)
        .fetch_optional(&mut **tx)
        .await?
        .is_some()
    {
        return super::storage_repair::plan(tx, operation).await;
    }
    let value = current(tx, operation).await?;
    if value.state != "published" {
        return Ok(None);
    }
    let Some(sequence) = q::missing_sequence(operation).fetch_one(&mut **tx).await? else {
        return Ok(None);
    };
    q::protect(
        operation,
        chrono::Utc::now().timestamp_micros() + 90_000_000,
    )
    .execute(&mut **tx)
    .await?;
    Ok(Some(crate::model::storage_native::Fill {
        storage: value.intent.namespace,
        operation,
        sequence: sequence.try_into()?,
        repair: None,
        backup: None,
        shard: 0,
    }))
}

pub(super) async fn filled(
    tx: &mut q::Tx<'_>,
    plan: &crate::model::storage_native::Fill,
) -> Result<()> {
    let value = current(tx, plan.operation).await?;
    if let Some(id) = plan.backup {
        return super::storage_backup::captured(tx, id, plan).await;
    }
    if value.state == "retired" {
        return Ok(());
    }
    if let Some(id) = plan.repair {
        let repair = super::storage_repair::current(tx, id).await?;
        ensure!(
            matches!(repair.state.as_str(), "installed" | "healthy"),
            Error::OperationAborted
        );
        return Ok(());
    }
    let rows = q::range(plan.operation, plan.sequence, u64::from(plan.sequence) + 1)
        .fetch_all(&mut **tx)
        .await?;
    ensure!(
        rows.len() == value.intent.layout.width() && rows.iter().all(|r| r.1.is_some() && !r.3),
        Error::OperationAborted
    );
    Ok(())
}

pub(super) async fn receipts_in(
    tx: &mut q::Tx<'_>,
    operation: Uuid,
    receipts: &[Receipt],
) -> Result<()> {
    ensure!(
        !receipts.is_empty() && receipts.len() <= BATCH_LIMIT,
        "invalid receipt batch"
    );
    let value = current(tx, operation).await?;
    writing(&value)?;
    let mut changed = false;
    for receipt in receipts {
        receipt.validate()?;
        value.intent.accepts(&receipt.header)?;
        let existing = mapping(
            q::fragment(receipt.header.fragment, operation)
                .fetch_optional(&mut **tx)
                .await?
                .context("fragment was not prepared")?,
        )?;
        ensure!(!existing.deleted, Error::OperationAborted);
        if existing.receipt.is_none()
            && let Some(row) = super::queries::storage_repair::row(receipt.header.fragment)
                .fetch_optional(&mut **tx)
                .await?
        {
            ensure!(row.0.original.receipt().is_some(), Error::OperationAborted);
        }
        let mut expected = receipt.header.clone();
        if existing.header.digest == [0; 32] {
            expected.digest = [0; 32];
        }
        ensure!(expected == existing.header, Error::OperationAborted);
        if let Some(saved) = existing.receipt {
            ensure!(saved == *receipt, Error::OperationAborted);
        } else {
            if value.intent.layout.extra_copies > 0
                && let Some(peer) = q::receipt_peer(&receipt.header)
                    .fetch_optional(&mut **tx)
                    .await?
            {
                let peer = mapping(peer)?.receipt.context("copy receipt is missing")?;
                ensure!(
                    peer.header.digest == receipt.header.digest && peer.root == receipt.root,
                    "copies contain different fragment bytes"
                );
            }
            q::receipt(receipt, receipt.header.encode()?.to_vec())
                .execute(&mut **tx)
                .await?;
            changed = true;
        }
    }
    if changed {
        super::queries::storage_journal::dirty(operation)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

pub(super) async fn prepare_in(tx: &mut q::Tx<'_>, intent: &Intent, until: i64) -> Result<Payload> {
    intent.validate()?;
    let now = chrono::Utc::now().timestamp_micros();
    ensure!(
        until > now && until <= now + 90_000_000,
        "invalid physical write lease"
    );
    if let Some(row) = q::payload(intent.operation)
        .fetch_optional(&mut **tx)
        .await?
    {
        let mut existing = payload(row)?;
        ensure!(&existing.intent == intent, Error::OperationAborted);
        ensure!(existing.state != "retired", Error::OperationAborted);
        q::renew(intent.operation, until).execute(&mut **tx).await?;
        existing.write_until = existing.write_until.max(until);
        return Ok(existing);
    }
    let head = q::current_manifest(intent.cluster)
        .fetch_one(&mut **tx)
        .await?;
    ensure!(
        head.revision as u64 == intent.layout_revision
            && head.takeover_epoch == intent.takeover_epoch,
        Error::OperationAborted
    );
    let manifest = q::manifest(intent.cluster, intent.layout_revision)
        .fetch_optional(&mut **tx)
        .await?
        .context("payload layout is unavailable")?;
    manifest.validate()?;
    ensure!(
        manifest.takeover_epoch == intent.takeover_epoch
            && manifest
                .groups
                .iter()
                .any(|group| group.id == intent.group && group.layout == intent.layout),
        "payload group differs from its historical layout"
    );
    intent.members(
        manifest
            .groups
            .iter()
            .find(|group| group.id == intent.group)
            .unwrap(),
    )?;
    q::insert(intent).execute(&mut **tx).await?;
    let mut value = current(tx, intent.operation).await?;
    ensure!(&value.intent == intent, Error::OperationAborted);
    q::renew(intent.operation, until).execute(&mut **tx).await?;
    value.write_until = value.write_until.max(until);
    Ok(value)
}

pub(super) fn readable_revision(
    target: &crate::model::storage_cluster::Target,
    manifest: &crate::model::storage_cluster::Manifest,
    now: i64,
) -> Option<u64> {
    let head = target.device.announcement.manifest.as_ref()?;
    (target.run.is_some()
        && target.credential.is_some()
        && target.expires / 1_000_000 > now / 1_000_000 + 5
        && head.cluster_id == manifest.cluster_id
        && head.deployment_id == manifest.deployment_id
        && head.takeover_epoch == manifest.takeover_epoch
        && manifest.members.iter().any(|m| {
            m.media_id == target.device.media_id
                && m.topology.purpose == "primary"
                && m.state != "paused"
        }))
    .then_some(head.revision as u64)
}

async fn readable_media(
    backend: &Backend,
    tx: &mut q::Tx<'_>,
    cluster: Uuid,
) -> Result<std::collections::HashMap<Uuid, u64>> {
    use super::queries::storage_cluster;
    let manifest = storage_cluster::cluster(cluster)
        .fetch_one(&mut **tx)
        .await?
        .4;
    let targets = storage_cluster::targets(backend, tx, Some(cluster), None, false).await?;
    let now = chrono::Utc::now().timestamp_micros();
    Ok(readable_targets(&manifest, &targets, now))
}

fn readable_targets(
    manifest: &crate::model::storage_cluster::Manifest,
    targets: &[crate::model::storage_cluster::Target],
    now: i64,
) -> std::collections::HashMap<Uuid, u64> {
    targets
        .iter()
        .filter(|t| super::storage_capacity::fresh_capacity(t, now))
        .filter_map(|t| readable_revision(t, manifest, now).map(|r| (t.device.media_id, r)))
        .collect()
}

async fn moved_shard_witnesses(
    tx: &mut q::Tx<'_>,
    header: &Header,
    job: Uuid,
    online: &std::collections::HashMap<Uuid, u64>,
) -> Result<Vec<Receipt>> {
    let current = mapping(q::slot(header).fetch_one(&mut **tx).await?)?.header;
    let moving = super::queries::storage_move::protects_source(job)
        .fetch_one(&mut **tx)
        .await?;
    let mut witnesses = Vec::new();
    for peer in visible_mappings(
        tx,
        header.operation,
        header.sequence,
        u64::from(header.sequence) + 1,
        false,
    )
    .await?
    .readable
    {
        // Before activation, the stripe must survive loss of the replacement disk.
        if !peer.deleted
            && online
                .get(&peer.header.media)
                .is_some_and(|rev| *rev >= peer.header.layout_revision)
            && (peer.header.media != current.media
                || !moving && peer.header.fragment == current.fragment)
            && let Some(receipt) = peer.receipt
        {
            witnesses.push(receipt);
        }
    }
    witnesses.sort_by_key(|r| r.header.shard != header.shard);
    Ok(witnesses)
}

async fn next_garbage_page(
    backend: &Backend,
    tx: &mut q::Tx<'_>,
    value: &Payload,
    advance: bool,
) -> Result<Option<Vec<RetiredFragment>>> {
    let operation = value.intent.operation;
    let cursor = if advance {
        q::cursor(operation).fetch_one(&mut **tx).await?
    } else {
        None
    };
    let (mut rows, mut scanned) =
        garbage_page(backend, tx, value, cursor.unwrap_or(Uuid::nil())).await?;
    if scanned.is_none() && cursor.is_some() {
        (rows, scanned) = garbage_page(backend, tx, value, Uuid::nil()).await?;
    }
    if advance && scanned != cursor {
        q::advance_cursor(operation, scanned)
            .execute(&mut **tx)
            .await?;
    }
    Ok(scanned.map(|_| rows))
}

async fn garbage_page(
    backend: &Backend,
    tx: &mut q::Tx<'_>,
    value: &Payload,
    after: Uuid,
) -> Result<(Vec<RetiredFragment>, Option<Uuid>)> {
    let operation = value.intent.operation;
    if value.state == "published" {
        repair_reclaimable(tx, value).await?;
        let mut result = Vec::new();
        let mut scanned = None;
        let mut targets = None;
        for row in super::queries::storage_repair::live_garbage(
            operation,
            after,
            chrono::Utc::now().timestamp_micros(),
        )
        .fetch_all(&mut **tx)
        .await?
        {
            let repair = super::storage_repair::decode(row)?;
            scanned = Some(repair.original.header().fragment);
            let witnesses = if let Some(job) = repair.owner
                && let Some(next) = &repair.candidate
                && next.media != repair.original.header().media
            {
                if targets.is_none() {
                    targets = Some(readable_media(backend, tx, next.cluster).await?);
                }
                let mut witnesses =
                    moved_shard_witnesses(tx, next, job, targets.as_ref().unwrap()).await?;
                let shards: std::collections::HashSet<_> =
                    witnesses.iter().map(|r| r.header.shard).collect();
                if !RetiredFragment::recoverable(next, shards.iter()) {
                    witnesses.clear();
                }
                Some(witnesses)
            } else {
                None
            };
            match recovery_clear(tx, value, Some(repair.original.header().fragment)).await {
                Err(e) if matches!(e.downcast_ref::<Error>(), Some(Error::OperationAborted)) => {
                    continue;
                }
                outcome => outcome?,
            }
            if witnesses.is_none() {
                super::queries::storage_repair::collecting(repair.original.header().fragment)
                    .execute(&mut **tx)
                    .await?;
            }
            result.push(RetiredFragment {
                header: repair.original.header().clone(),
                receipt: repair.original.receipt().cloned(),
                witnesses,
            });
        }
        return Ok((result, scanned));
    }
    reclaimable(tx, value).await?;
    ensure!(
        !super::queries::storage_journal::held(operation)
            .fetch_one(&mut **tx)
            .await?,
        Error::OperationAborted
    );
    let rows = q::garbage(operation, after).fetch_all(&mut **tx).await?;
    let mut result = rows.into_iter().map(mapping).collect::<Result<Vec<_>>>()?;
    result.extend(super::storage_repair::garbage(tx, operation, after).await?);
    result.sort_by_key(|entry| entry.header.fragment);
    result.truncate(64);
    let scanned = result.last().map(|r| r.header.fragment);
    Ok((
        result
            .into_iter()
            .map(|m| RetiredFragment {
                header: m.header,
                receipt: m.receipt,
                witnesses: None,
            })
            .collect(),
        scanned,
    ))
}

#[async_trait::async_trait]
impl StoragePayloads for Backend {
    async fn prepare(&self, intent: &Intent, until: i64) -> Result<Payload> {
        let mut tx = q::begin(self).await?;
        let value = prepare_in(&mut tx, intent, until).await?;
        tx.commit().await?;
        Ok(value)
    }

    async fn stage(&self, operation: Uuid, headers: &[Header]) -> Result<()> {
        ensure!(
            !headers.is_empty() && headers.len() <= BATCH_LIMIT,
            "invalid fragment plan batch"
        );
        let mut tx = q::begin(self).await?;
        let value = current(&mut tx, operation).await?;
        writing(&value)?;
        let manifest = q::manifest(value.intent.cluster, value.intent.layout_revision)
            .fetch_one(&mut *tx)
            .await?;
        manifest.validate()?;
        let group = manifest
            .groups
            .iter()
            .find(|g| g.id == value.intent.group)
            .context("payload group is missing")?;
        let members = value.intent.members(group)?;
        for header in headers {
            value.intent.accepts(header)?;
            let slot = usize::from(header.copy)
                * (usize::from(header.layout.data_shards)
                    + usize::from(header.layout.parity_shards))
                + usize::from(header.shard);
            ensure!(
                members.get(slot) == Some(&header.media),
                "fragment targets another layout member"
            );
            if let Some(row) = q::fragment(header.fragment, operation)
                .fetch_optional(&mut *tx)
                .await?
            {
                let mut existing = mapping(row)?;
                ensure!(!existing.deleted, Error::OperationAborted);
                if header.digest == [0; 32] {
                    existing.header.digest = [0; 32];
                }
                ensure!(existing.header == *header, Error::OperationAborted);
            } else {
                q::stage(
                    header,
                    header.encode()?.to_vec(),
                    value.intent.required(header.copy, header.shard),
                )
                .execute(&mut *tx)
                .await?;
            }
        }
        tx.commit().await?;
        Ok(())
    }

    async fn receipts(&self, operation: Uuid, receipts: &[Receipt]) -> Result<()> {
        let mut tx = q::begin(self).await?;
        receipts_in(&mut tx, operation, receipts).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn publish(&self, operation: Uuid) -> Result<()> {
        let mut tx = q::begin(self).await?;
        publish_in(&mut tx, operation).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn get(&self, operation: Uuid) -> Result<Payload> {
        let mut tx = q::begin(self).await?;
        let result = current(&mut tx, operation).await?;
        tx.commit().await?;
        Ok(result)
    }

    async fn read(
        &self,
        operation: Uuid,
        first: u32,
        count: u32,
        until: i64,
    ) -> Result<Vec<Mapping>> {
        Ok(
            read_mappings(self, operation, first, count, until, ReadMode::Open)
                .await?
                .readable,
        )
    }

    async fn resume_read(
        &self,
        operation: Uuid,
        first: u32,
        count: u32,
        until: i64,
    ) -> Result<Vec<Mapping>> {
        Ok(
            read_mappings(self, operation, first, count, until, ReadMode::Resume)
                .await?
                .readable,
        )
    }

    async fn backup_read_window(
        &self,
        operation: Uuid,
        sequence: u32,
        until: i64,
    ) -> Result<ReadWindow> {
        read_mappings(self, operation, sequence, 1, until, ReadMode::Backup).await
    }

    async fn write_window(
        &self,
        operation: Uuid,
        first: u32,
        count: u32,
        until: i64,
    ) -> Result<Vec<Mapping>> {
        let now = chrono::Utc::now().timestamp_micros();
        ensure!(
            until > now && until <= now + 90_000_000,
            "invalid physical write lease"
        );
        let mut tx = q::begin(self).await?;
        let value = current(&mut tx, operation).await?;
        ensure!(value.state != "retired", Error::OperationAborted);
        let end = u64::from(first) + u64::from(count);
        ensure!(
            count > 0
                && u64::from(count) * value.intent.layout.width() as u64 <= BATCH_LIMIT as u64
                && end <= value.intent.sequences(),
            "invalid mapping window"
        );
        q::renew(operation, until).execute(&mut *tx).await?;
        let rows = q::range(operation, first, end).fetch_all(&mut *tx).await?;
        ensure!(
            rows.len() <= BATCH_LIMIT,
            "mapping window exceeded its limit"
        );
        let mut values = rows.into_iter().map(mapping).collect::<Result<Vec<_>>>()?;
        let manifest = q::manifest(value.intent.cluster, value.intent.layout_revision)
            .fetch_one(&mut *tx)
            .await?;
        let group = manifest
            .groups
            .iter()
            .find(|group| group.id == value.intent.group)
            .context("payload group is missing")?;
        let members = value.intent.members(group)?;
        for sequence in first..end as u32 {
            for copy in 0..=value.intent.layout.extra_copies {
                for shard in 0..value.intent.layout.data_shards + value.intent.layout.parity_shards
                {
                    if values.iter().any(|entry| {
                        entry.header.sequence == sequence
                            && entry.header.copy == copy
                            && entry.header.shard == shard
                    }) {
                        continue;
                    }
                    let index = usize::from(copy)
                        * (usize::from(value.intent.layout.data_shards)
                            + usize::from(value.intent.layout.parity_shards))
                        + usize::from(shard);
                    let header = value.intent.header(
                        sequence,
                        copy,
                        shard,
                        members[index],
                        Uuid::now_v7(),
                    )?;
                    q::stage(
                        &header,
                        header.encode()?.to_vec(),
                        value.intent.required(copy, shard),
                    )
                    .execute(&mut *tx)
                    .await?;
                    values.push(Mapping {
                        header,
                        receipt: None,
                        deleted: false,
                    });
                }
            }
        }
        values.sort_by_key(|entry| (entry.header.sequence, entry.header.copy, entry.header.shard));
        tx.commit().await?;
        Ok(values)
    }

    async fn retire(&self, operation: Uuid) -> Result<()> {
        let mut tx = q::begin(self).await?;
        current(&mut tx, operation).await?;
        q::retire(operation).execute(&mut *tx).await?;
        super::queries::storage_journal::dirty(operation)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    #[cfg(test)]
    async fn reclaim_page(
        &self,
        operation: Uuid,
        advance: bool,
    ) -> Result<Option<Vec<RetiredFragment>>> {
        let mut tx = q::begin(self).await?;
        let value = current(&mut tx, operation).await?;
        let page = next_garbage_page(self, &mut tx, &value, advance).await?;
        tx.commit().await?;
        Ok(page)
    }

    async fn claim_collection_page(&self, operation: Uuid, token: Uuid) -> Result<CollectionPage> {
        let mut tx = q::begin(self).await?;
        let value = current(&mut tx, operation).await?;
        let (owner, retry_at, now) = q::collection_state(operation).fetch_one(&mut *tx).await?;
        if owner.is_some() && retry_at > now {
            tx.commit().await?;
            return Ok(CollectionPage::Pending);
        }
        let page = match next_garbage_page(self, &mut tx, &value, true).await? {
            None => CollectionPage::Complete,
            Some(rows) if rows.is_empty() => CollectionPage::Pending,
            Some(rows) => {
                let lease = CollectionLease {
                    operation,
                    token,
                    retry_at,
                };
                q::start_collection(
                    operation,
                    lease.token,
                    CollectionLease::DURATION.as_micros() as i64,
                )
                .execute(&mut *tx)
                .await?;
                CollectionPage::Ready(rows, lease)
            }
        };
        tx.commit().await?;
        Ok(page)
    }

    async fn renew_collection(&self, lease: &CollectionLease) -> Result<bool> {
        let mut tx = q::begin(self).await?;
        let renewed = q::renew_collection(
            lease.operation,
            lease.token,
            CollectionLease::DURATION.as_micros() as i64,
        )
        .execute(&mut *tx)
        .await?
        .rows_affected()
            == 1;
        tx.commit().await?;
        Ok(renewed)
    }

    async fn release_collection(&self, lease: &CollectionLease) -> Result<()> {
        let mut tx = q::begin(self).await?;
        q::release_collection(lease.operation, lease.token, lease.retry_at)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn claim_retirement(
        &self,
        key: &crate::content::codec::Key,
        header: &Header,
        token: Uuid,
        proofs: &[crate::model::storage_transfer::Completion],
    ) -> Result<bool> {
        use crate::model::storage_transfer::Action;
        let mut tx = q::begin(self).await?;
        let allocation = super::storage_capacity::lock(self, &mut tx, header.cluster).await?;
        let value = current(&mut tx, header.operation).await?;
        let (owner, until, clock) = q::collection_state(header.operation)
            .fetch_one(&mut *tx)
            .await?;
        if owner != Some(token) || until <= clock {
            return Ok(false);
        }
        repair_reclaimable(&mut tx, &value).await?;
        let repair = super::storage_repair::current(&mut tx, header.fragment).await?;
        let now = chrono::Utc::now().timestamp_micros();
        if repair.original.header() != header
            || repair.state != "installed"
            || repair.original_removed
            || !repair.collecting && repair.protected_until > now
        {
            return Ok(false);
        }
        recovery_clear(&mut tx, &value, Some(header.fragment)).await?;
        let manifest = &allocation.cluster.manifest;
        let online = readable_targets(manifest, &allocation.targets, now);
        let candidates = moved_shard_witnesses(
            &mut tx,
            repair.candidate.as_ref().ok_or(Error::OperationAborted)?,
            repair.owner.ok_or(Error::OperationAborted)?,
            &online,
        )
        .await?;
        let mut shards = std::collections::HashSet::new();
        for proof in proofs {
            let Action::Check { receipt } = &proof.authorization.grant.action else {
                return Ok(false);
            };
            if candidates.contains(receipt)
                && let Some(target) = allocation
                    .targets
                    .iter()
                    .find(|t| t.device.media_id == receipt.header.media)
                && proof.verify(key, manifest, target).is_ok()
            {
                shards.insert(receipt.header.shard);
            }
        }
        if !RetiredFragment::recoverable(header, shards.iter()) {
            return Ok(false);
        }
        super::queries::storage_repair::collecting(header.fragment)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn confirm_missing_retirement(&self, header: &Header, token: Uuid) -> Result<bool> {
        let mut tx = q::begin(self).await?;
        super::queries::storage_capacity::lock_published(header.operation)
            .fetch_optional(&mut *tx)
            .await?;
        let value = current(&mut tx, header.operation).await?;
        let (owner, until, now) = q::collection_state(header.operation)
            .fetch_one(&mut *tx)
            .await?;
        if owner != Some(token) || until <= now {
            return Ok(false);
        }
        repair_reclaimable(&mut tx, &value).await?;
        recovery_clear(&mut tx, &value, Some(header.fragment)).await?;
        let repair = super::storage_repair::current(&mut tx, header.fragment).await?;
        if repair.original.header() != header
            || repair.state != "installed"
            || repair.owner.is_none()
            || !repair
                .candidate
                .is_some_and(|candidate| candidate.media != header.media)
            || !repair.collecting && repair.protected_until > now
        {
            return Ok(false);
        }
        if !repair.original_removed {
            super::queries::storage_repair::removed_original(header.operation, header.fragment)
                .execute(&mut *tx)
                .await?;
            super::storage_capacity::retired_source(&mut tx, &value.intent, header.media).await?;
        }
        tx.commit().await?;
        Ok(true)
    }

    async fn collection_complete(&self, operation: Uuid) -> Result<bool> {
        let mut tx = q::begin(self).await?;
        let complete = collected(&mut tx, operation).await?;
        tx.commit().await?;
        Ok(complete)
    }

    async fn collect_candidates(&self, namespace: Uuid, limit: usize) -> Result<Vec<Uuid>> {
        let mut tx = q::begin(self).await?;
        let result = collect_in(&mut tx, namespace, limit).await?;
        tx.commit().await?;
        Ok(result)
    }

    async fn removed(&self, operation: Uuid, fragments: &[Uuid]) -> Result<()> {
        ensure!(
            !fragments.is_empty() && fragments.len() <= BATCH_LIMIT,
            "invalid deleted fragment batch"
        );
        let mut tx = q::begin(self).await?;
        // Capacity reconciliation takes the same cluster-before-payload lock order as admission.
        super::queries::storage_capacity::lock_published(operation)
            .fetch_optional(&mut *tx)
            .await?;
        let value = current(&mut tx, operation).await?;
        if value.state == "published" {
            let mut media = std::collections::HashSet::new();
            for id in fragments {
                let repair = super::storage_repair::current(&mut tx, *id).await?;
                ensure!(
                    repair.original.header().operation == operation
                        && repair.state == "installed"
                        && repair.collecting,
                    Error::OperationAborted
                );
                media.insert(repair.original.header().media);
                super::queries::storage_repair::removed_original(operation, *id)
                    .execute(&mut *tx)
                    .await?;
            }
            for source in media {
                super::storage_capacity::retired_source(&mut tx, &value.intent, source).await?;
            }
            tx.commit().await?;
            return Ok(());
        }
        reclaimable(&mut tx, &value).await?;
        ensure!(
            !super::queries::storage_journal::held(operation)
                .fetch_one(&mut *tx)
                .await?,
            Error::OperationAborted
        );
        for id in fragments {
            q::removed(operation, *id).execute(&mut *tx).await?;
            super::queries::storage_repair::removed_original(operation, *id)
                .execute(&mut *tx)
                .await?;
            super::queries::storage_repair::removed_candidate(operation, *id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }
}
