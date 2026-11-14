use crate::{
    config::Secrets,
    content::fragment::{Area, Header},
    model::{
        storage_cluster::{Cluster, MemberMove, StorageClusters, Target},
        storage_native::{Condition, Object, ReadLease, Write},
        storage_payload::{
            BATCH_LIMIT, CollectionLease, CollectionPage, Intent, Mapping, Receipt,
            RetiredFragment, StoragePayloads,
        },
        storage_transfer::{Action, Completion, Destination, Grant, SignedGrant},
    },
};
use anyhow::{Context, Result, ensure};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{sync::Mutex, time::Instant};
use uuid::Uuid;

mod maintenance;

pub(super) struct Snapshot {
    pub(super) cluster: Cluster,
    targets: Vec<Target>,
    expires: Instant,
}

pub(super) struct BackupSources {
    readable: Vec<Destination>,
    unavailable: Vec<u16>,
    candidates: Vec<Header>,
}

#[derive(Debug)]
struct UnreadableBackup;

impl std::fmt::Display for UnreadableBackup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("current backup fragment is missing or damaged")
    }
}

#[derive(Debug)]
enum BackupIo {
    Source,
    Target,
}

impl std::fmt::Display for BackupIo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Source => "reading a backup source",
            Self::Target => "writing a backup fragment",
        })
    }
}

struct RetirementWitness {
    proof: Completion,
    elapsed: Duration,
}

pub(crate) struct Control {
    pub(crate) peers: Arc<std::sync::OnceLock<crate::rpc::transport::peers::Local>>,
    clusters: Arc<dyn StorageClusters>,
    payloads: Arc<dyn StoragePayloads>,
    secrets: Arc<Secrets>,
    cached: Mutex<HashMap<Uuid, Arc<Snapshot>>>,
    refresh: crate::runtime::locks::Locks<Uuid>,
    releasing: Arc<std::sync::Mutex<HashMap<Uuid, CollectionLease>>>,
}

struct CollectionRun<'a> {
    control: &'a Control,
    lease: CollectionLease,
    released: bool,
}

impl Drop for CollectionRun<'_> {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let releases = self.control.releasing.clone();
        let payloads = self.control.payloads.clone();
        let lease = self.lease.clone();
        releases.lock().unwrap().insert(lease.token, lease.clone());
        runtime.spawn(async move {
            if let Err(error) = payloads.release_collection(&lease).await {
                tracing::warn!(%error, operation=%lease.operation, "interrupted collection lease will expire");
            }
            releases.lock().unwrap().remove(&lease.token);
        });
    }
}

pub(crate) struct WriteRequest<'a> {
    pub namespace: Uuid,
    pub cluster: Uuid,
    pub path: &'a str,
    pub owner: Uuid,
    pub condition: Condition,
    pub area: Area,
    pub total: u64,
    pub region: Option<&'a str>,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct Piece {
    pub mapping: Mapping,
    pub destination: Option<Destination>,
    pub region: Option<String>,
}

fn until() -> i64 {
    chrono::Utc::now().timestamp_micros() + 90_000_000
}

impl Control {
    #[cfg(test)]
    pub(crate) async fn maintain_member(
        self: &Arc<Self>,
        journal: &dyn crate::model::journal::native::NativeJournal,
        pool: &super::transport::Pool,
    ) -> Result<bool> {
        let Some(step) = self.clusters.poll_move(true, &[]).await? else {
            return Ok(false);
        };
        self.apply_member_step(journal, pool, step).await
    }

    async fn apply_member_step(
        self: &Arc<Self>,
        journal: &dyn crate::model::journal::native::NativeJournal,
        pool: &super::transport::Pool,
        step: crate::model::storage_cluster::MoveStep,
    ) -> Result<bool> {
        use crate::model::storage_cluster::MoveStep;
        match step {
            MoveStep::Advanced => (),
            MoveStep::Evidence {
                job,
                media,
                namespace,
                after,
                through,
                rollback,
            } => {
                for (proof, manifest) in journal.native_history(namespace, after, through).await? {
                    let target = self.publication_target(&proof, &manifest, media).await?;
                    if let Err(error) = pool.publish(&target).await {
                        // Replay a missing predecessor first. A disk that cannot accept the
                        // evidence cannot provide a verified recovery copy for rollback.
                        if let Some((slot, receipt)) = &rollback
                            && unusable_backup_evidence(&error)
                            && (after == 0 || !missing_backup_evidence(&error))
                            && self
                                .clusters
                                .retain_rollback_backup(job, media, *slot, receipt, None)
                                .await?
                        {
                            return Ok(true);
                        }
                        if missing_backup_evidence(&error) {
                            self.clusters
                                .move_evidence(job, media, namespace, None, None)
                                .await?;
                            return Ok(true);
                        }
                        return Err(error);
                    }
                    self.clusters
                        .move_evidence(job, media, namespace, Some(&proof), None)
                        .await?;
                }
            }
            MoveStep::Backup {
                job,
                slot,
                receipt,
                remove,
            } => {
                if !remove {
                    return Box::pin(self.copy_member_backup(pool, job, slot, receipt)).await;
                }
                self.clusters
                    .moved_backup(
                        &self.secrets.credential_key,
                        job.id,
                        slot,
                        &receipt,
                        None,
                        None,
                    )
                    .await?;
            }
            MoveStep::Collect {
                namespace,
                operation,
                area,
            } => {
                self.reclaim(namespace, operation, area, pool).await?;
            }
        }
        Ok(true)
    }

    async fn copy_member_backup(
        self: &Arc<Self>,
        pool: &super::transport::Pool,
        job: MemberMove,
        slot: Uuid,
        receipt: Receipt,
    ) -> Result<bool> {
        let Some(token) = self.clusters.claim_move_copy(&job, slot, &receipt).await? else {
            return Ok(false);
        };
        let copy = async {
            match self
                .move_backup(pool, &job, slot, &receipt, Some(token))
                .await
            {
                Ok(Some(proof)) => {
                    self.clusters
                        .moved_backup(
                            &self.secrets.credential_key,
                            job.id,
                            slot,
                            &receipt,
                            Some(&proof),
                            Some(token),
                        )
                        .await?
                }
                Ok(None) => (),
                Err(error) if unusable_backup_evidence(&error) => {
                    self.clusters
                        .move_evidence(
                            job.id,
                            job.target,
                            receipt.header.namespace,
                            None,
                            Some(token),
                        )
                        .await?;
                    if !missing_backup_evidence(&error) && job.state == "reverting" {
                        self.clusters
                            .retain_rollback_backup(job.id, job.target, slot, &receipt, Some(token))
                            .await?;
                    }
                }
                Err(error) => return Err(error),
            }
            Ok(true)
        };
        let result = tokio::select! {
            result = copy => result,
            stopped = self.wait_for_move_stop(&job, token) => stopped.map(|()| true),
        };
        self.clusters.release_move_copy(job.id, token).await?;
        result
    }

    async fn backup_primary_sources(
        &self,
        snapshot: &Snapshot,
        expected: &Receipt,
        expires: i64,
    ) -> Result<BackupSources> {
        let h = &expected.header;
        let window = self
            .payloads
            .backup_read_window(h.operation, h.sequence, until())
            .await?;
        let mut sources = Vec::new();
        let mut unavailable = window.repairing_shards;
        for mapping in window.readable {
            if mapping.deleted {
                continue;
            }
            let Some(receipt) = mapping
                .receipt
                .filter(|r| backup_primary_source(r, expected))
            else {
                continue;
            };
            let shard = receipt.header.shard;
            if let Some(target) = snapshot
                .targets
                .iter()
                .find(|t| t.device.media_id == receipt.header.media)
                && let Ok(source) = self.sign_until(
                    snapshot,
                    target,
                    Action::Read {
                        receipt,
                        offset: 0,
                        length: h.shard_bytes,
                    },
                    None,
                    expires,
                )
            {
                sources.push(source);
            } else {
                unavailable.push(shard);
            }
        }
        Ok(BackupSources {
            readable: sources,
            unavailable,
            candidates: window.repair_candidates,
        })
    }

    // Consult unconfirmed writes only after the known readable sources fail.
    pub(super) async fn backup_may_recover(
        &self,
        pool: &super::transport::Pool,
        expected: &Header,
        sources: &BackupSources,
        mut possible: Vec<bool>,
    ) -> Result<bool> {
        use crate::model::storage_transfer::FragmentState;
        let enough = |slots: &[bool]| {
            slots[usize::from(expected.shard)]
                || expected.layout.parity_shards > 0
                    && slots.iter().filter(|&&present| present).count()
                        >= usize::from(expected.layout.data_shards)
        };
        for &slot in &sources.unavailable {
            possible[usize::from(slot)] = true;
        }
        if enough(&possible) {
            return Ok(true);
        }
        let mut potential = possible.clone();
        for h in &sources.candidates {
            potential[usize::from(h.shard)] = true;
        }
        if !enough(&potential) {
            return Ok(false);
        }
        for header in &sources.candidates {
            let i = usize::from(header.shard);
            if possible[i] || expected.layout.parity_shards == 0 && header.shard != expected.shard {
                continue;
            }
            let current = self.snapshot(expected.cluster).await?;
            if let Some(node) = current
                .targets
                .iter()
                .find(|t| t.device.media_id == header.media)
                && let Ok(target) = self.sign(
                    &current,
                    node,
                    Action::Stat {
                        header: header.clone(),
                        verify: true,
                    },
                    None,
                )
                && matches!(
                    pool.probe_candidate(&target, self).await,
                    Ok(FragmentState::Missing
                        | FragmentState::Damaged
                        | FragmentState::Pending { complete: None, .. })
                )
            {
                continue;
            }
            possible[i] = true;
            if enough(&possible) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn wait_for_move_stop(&self, job: &MemberMove, token: Uuid) -> Result<()> {
        let mut renew_at = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            if !self
                .clusters
                .move_live(job.id, job.source, job.target)
                .await?
            {
                return Ok(());
            }
            if tokio::time::Instant::now() >= renew_at {
                if !self.clusters.renew_move_copy(job.id, token).await? {
                    return Ok(());
                }
                renew_at = tokio::time::Instant::now() + Duration::from_secs(20);
            }
        }
    }

    async fn verify_backup_on(
        &self,
        pool: &super::transport::Pool,
        slot: Uuid,
        receipt: &Receipt,
        media: Uuid,
        renewal: &dyn super::transport::Renewal,
    ) -> Result<Completion> {
        let snap = self.snapshot(receipt.header.cluster).await?;
        let target = snap
            .targets
            .iter()
            .find(|t| t.device.media_id == media)
            .context("backup medium is unavailable")?;
        let evidence = if receipt.header.area == Area::Recovery {
            Some(self.payloads.backup_link(slot).await?)
        } else {
            None
        };
        let grant = self.sign(
            &snap,
            target,
            Action::BackupCheck {
                receipt: receipt.clone(),
                verify_since: None,
                evidence,
            },
            None,
        )?;
        pool.check_fragment(&grant, renewal).await.map_err(|error| {
            if super::replication::fragment_loss(&error) {
                error.context(UnreadableBackup)
            } else {
                error
            }
        })
    }

    pub(crate) async fn move_backup(
        self: &Arc<Self>,
        pool: &super::transport::Pool,
        job: &MemberMove,
        slot: Uuid,
        receipt: &Receipt,
        token: Option<Uuid>,
    ) -> Result<Option<Completion>> {
        let renewal = MoveRenewal {
            control: self.clone(),
            job: job.clone(),
            receipt: receipt.clone(),
            read_media: job.source,
            retained_slot: None,
            token,
        };
        let check = || self.verify_backup_on(pool, slot, receipt, job.target, &renewal);
        // Rollback can usually verify the original in place, even after losing the replacement disk.
        match check().await {
            Ok(proof) => return Ok(Some(proof)),
            Err(e) if e.is::<UnreadableBackup>() => (),
            Err(e) => return Err(e),
        }
        match Box::pin(self.copy_backup(pool, job, slot, receipt, token)).await {
            Ok(()) => check().await.map(Some),
            Err(error) if job.state == "reverting" && confirmed_copy_failure(&error) => {
                // A previous writer may have published between the initial check and this attempt.
                match check().await {
                    Ok(proof) => return Ok(Some(proof)),
                    Err(e) if e.is::<UnreadableBackup>() => (),
                    Err(e) => return Err(e),
                }
                if self
                    .clusters
                    .retain_rollback_backup(job.id, job.target, slot, receipt, token)
                    .await?
                {
                    Ok(None)
                } else {
                    Err(error)
                }
            }
            Err(error) => Err(error),
        }
    }

    async fn copy_backup(
        self: &Arc<Self>,
        pool: &super::transport::Pool,
        job: &MemberMove,
        slot: Uuid,
        receipt: &Receipt,
        token: Option<Uuid>,
    ) -> Result<()> {
        use futures_util::{StreamExt, TryStreamExt};
        let h = &receipt.header;
        enum Source<'a> {
            File(&'a Destination, Option<Uuid>),
            Stripe(&'a BackupSources),
        }
        let copy = async |source: Source<'_>| -> Result<()> {
            let (read_media, retained_slot) = match source {
                Source::File(grant, slot) => (grant.authorization.grant.media, slot),
                Source::Stripe(..) => (job.source, None),
            };
            let renewal = Arc::new(MoveRenewal {
                control: self.clone(),
                job: job.clone(),
                receipt: receipt.clone(),
                read_media,
                retained_slot,
                token,
            });
            let snap = self.snapshot(job.cluster).await?;
            let dest = snap
                .targets
                .iter()
                .find(|t| t.device.media_id == job.target)
                .context("backup replacement target is unavailable")?;
            let expires = renewal.lease().await?;
            let target = self.sign_until(
                &snap,
                dest,
                Action::Backup {
                    header: h.clone(),
                    verify_since: None,
                },
                None,
                expires,
            )?;
            let body = match source {
                Source::File(grant, _) => pool.read(grant.clone(), renewal.clone()).await?,
                Source::Stripe(sources) => super::replication::reconstructed(
                    h,
                    &sources.readable,
                    pool,
                    renewal.clone(),
                    None,
                    Some((self, sources)),
                )?,
            };
            pool.copy_from_storage(
                target,
                super::replication::paced(
                    body.map_err(|e| e.context(BackupIo::Source)).boxed(),
                    job.bytes_per_second as u64,
                ),
                renewal.as_ref(),
            )
            .await
            .map_err(|e| {
                if e.is::<BackupIo>() {
                    e
                } else {
                    e.context(BackupIo::Target)
                }
            })?;
            Ok(())
        };
        let snap = self.snapshot(job.cluster).await?;
        let from_backup = async |media| -> Result<()> {
            let member = snap
                .targets
                .iter()
                .find(|t| t.device.media_id == media)
                .context("backup source is offline")?;
            let source = self.sign(
                &snap,
                member,
                Action::BackupRead {
                    receipt: receipt.clone(),
                    offset: 0,
                    length: h.shard_bytes,
                },
                None,
            )?;
            copy(Source::File(&source, (media != job.source).then_some(slot))).await
        };
        let mut failure = None;
        if copied(from_backup(job.source).await, &mut failure)? {
            return Ok(());
        }
        for media in self
            .clusters
            .retained_backups(job.id, slot, receipt, None)
            .await?
        {
            if copied(from_backup(media).await, &mut failure)? {
                return Ok(());
            }
        }
        let snap = self.snapshot(job.cluster).await?;
        let sources = self.backup_primary_sources(&snap, receipt, until()).await?;
        for source in &sources.readable {
            if !source
                .authorization
                .grant
                .action
                .read_range()
                .is_some_and(|(r, _, _)| r.header.shard == h.shard)
            {
                continue;
            }
            if copied(copy(Source::File(source, None)).await, &mut failure)? {
                return Ok(());
            }
        }
        if h.layout.parity_shards > 0 {
            if copied(copy(Source::Stripe(&sources)).await, &mut failure)? {
                return Ok(());
            }
        } else if failure.as_ref().is_none_or(confirmed_copy_failure)
            && self
                .backup_may_recover(
                    pool,
                    h,
                    &sources,
                    vec![false; usize::from(h.layout.data_shards)],
                )
                .await?
        {
            return Err(tonic::Status::unavailable(
                "a matching primary shard is temporarily unavailable",
            )
            .into());
        }
        Err(failure.unwrap_or_else(|| anyhow::anyhow!("no verified source for backup replacement")))
    }

    pub async fn maintain_cluster(self: &Arc<Self>, app: &crate::app::App) -> Result<()> {
        let pool = Arc::new(super::transport::Pool::routed(
            Duration::from_secs(30),
            self.routes(),
        ));
        let slots = Arc::new(tokio::sync::Semaphore::new(
            app.budget.upload_concurrency.clamp(1, 4),
        ));
        let admit = || {
            app.control_admission
                .enter()
                .filter(|_| app.writable().is_ok())
        };
        let members = self.member_queue(
            app.journal.clone(),
            pool.clone(),
            slots.clone(),
            &app.wake_tasks,
            &admit,
        );
        let discards = self.discard_queue(pool.clone(), slots, &admit);
        tokio::select! {
            result = members => result,
            () = discards => Ok(()),
            result = self.scan_backups(app) => result,
            result = self.maintain_runs(app, pool.clone()) => result,
        }
    }

    pub(crate) async fn member_queue(
        self: &Arc<Self>,
        journal: Arc<dyn crate::model::journal::native::NativeJournal>,
        pool: Arc<super::transport::Pool>,
        slots: Arc<tokio::sync::Semaphore>,
        wake: &tokio::sync::Notify,
        admit: impl Fn() -> Option<crate::cluster::handoff::Permit> + Send + Sync,
    ) -> Result<()> {
        let mut work = tokio::task::JoinSet::<Result<bool>>::new();
        let mut active = HashMap::new();
        let mut next = Instant::now();
        let mut ticket = Box::pin(slots.clone().acquire_owned());
        let mut waiting = false;
        let next_poll = |result: Result<bool>, idle: Instant| match result {
            Ok(true) => {
                wake.notify_waiters();
                Instant::now() + Duration::from_millis(150)
            }
            Ok(false) => idle,
            Err(error) => {
                tracing::warn!(%error, "member maintenance will retry");
                idle
            }
        };
        loop {
            let io = tokio::select! {
                Some(done) = work.join_next_with_id(), if !work.is_empty() => {
                    let (id, result) = done.unwrap_or_else(|e| (e.id(), Err(e.into())));
                    active.remove(&id);
                    next = next_poll(result, next);
                    continue;
                }
                acquired = &mut ticket, if waiting => {
                    waiting = false;
                    ticket.set(slots.clone().acquire_owned());
                    Some(acquired?)
                }
                _ = tokio::time::sleep_until(next) => {
                    if waiting {
                        None
                    } else {
                        let io = slots.clone().try_acquire_owned().ok();
                        waiting = io.is_none();
                        io
                    }
                }
            };
            next = Instant::now() + Duration::from_secs(2);
            let Some(permit) = admit() else {
                if waiting {
                    waiting = false;
                    ticket.set(slots.clone().acquire_owned());
                }
                continue;
            };
            let keys: Vec<_> = active.values().copied().collect();
            let outcome = match self.clusters.poll_move(io.is_some(), &keys).await {
                Ok(Some(step)) => {
                    if let Some(key) = step.storage_io_key() {
                        let io = io.context("member I/O was claimed without a maintenance slot")?;
                        let control = self.clone();
                        let journal = journal.clone();
                        let pool = pool.clone();
                        let task = work.spawn(async move {
                            let _permits = (permit, io);
                            Box::pin(control.apply_member_step(journal.as_ref(), &pool, step)).await
                        });
                        active.insert(task.id(), key);
                        Ok(true)
                    } else {
                        drop(io);
                        self.apply_member_step(journal.as_ref(), &pool, step).await
                    }
                }
                Ok(None) => Ok(false),
                Err(error) => Err(error),
            };
            next = next_poll(outcome, next);
        }
    }

    async fn verify_discard(
        &self,
        pool: &super::transport::Pool,
        item: &mut crate::model::storage_backup::Discard,
        slot: Uuid,
        media: Uuid,
    ) -> Result<()> {
        let renewal = DiscardRenewal {
            control: self,
            item: item.clone(),
            slot,
            media,
            expires: std::sync::atomic::AtomicI64::new(item.expires),
        };
        let h = &item.receipt.header;
        let check = || self.verify_backup_on(pool, slot, &item.receipt, media, &renewal);
        let result = match check().await {
            Err(error) if missing_backup_evidence(&error) => {
                Box::pin(async {
                    if self.payloads.backup_evidence(slot, media).await?.is_none() {
                        self.payloads
                            .reset_evidence(slot, media, h.sequence, h.shard)
                            .await?;
                    }
                    let complete = self.replay_backup_evidence(pool, slot, media, h).await?;
                    ensure!(complete, "backup evidence replay is in progress");
                    check().await
                })
                .await
            }
            Err(error) if unusable_backup_evidence(&error) => {
                self.payloads
                    .reset_evidence(slot, media, h.sequence, h.shard)
                    .await?;
                Err(error)
            }
            result => result,
        };
        item.expires = renewal.expires.load(std::sync::atomic::Ordering::Relaxed);
        let proof = result?;
        // The mapping or the storage session may have changed during the disk read.
        ensure!(
            self.payloads
                .discard_witness(item, Some((&self.secrets.credential_key, &proof)))
                .await?
                .is_none(),
            "backup discard witness changed"
        );
        Ok(())
    }

    async fn discard_grant(
        &self,
        item: &crate::model::storage_backup::Discard,
        action: Action,
    ) -> Result<Destination> {
        let snapshot = self.snapshot(item.receipt.header.cluster).await?;
        let target = snapshot
            .targets
            .iter()
            .find(|t| t.device.media_id == item.media)
            .context("discard medium is offline")?;
        self.sign_until(&snapshot, target, action, None, item.expires)
    }

    #[cfg(test)]
    pub(crate) async fn discard_backup(&self, pool: &super::transport::Pool) -> Result<bool> {
        let Some(item) = self.payloads.claim_backup_discard(&[]).await? else {
            return Ok(false);
        };
        let witness = self.payloads.discard_witness(&item, None).await?;
        Box::pin(self.discard_item(pool, item, witness)).await?;
        Ok(true)
    }

    async fn discard_item(
        &self,
        pool: &super::transport::Pool,
        mut item: crate::model::storage_backup::Discard,
        witness: Option<(Uuid, Uuid)>,
    ) -> Result<()> {
        let removal = |item: &crate::model::storage_backup::Discard, quarantine| match (
            item.receipt.header.media == item.media,
            quarantine,
        ) {
            (true, true) => Action::QuarantineCandidate {
                receipt: item.receipt.clone(),
            },
            (true, false) => Action::Remove {
                receipt: item.receipt.clone(),
                quarantine: false,
            },
            (false, _) => Action::BackupRemove {
                receipt: item.receipt.clone(),
                quarantine,
            },
        };
        if let Some((slot, media)) = witness
            && let Err(error) = Box::pin(self.verify_discard(pool, &mut item, slot, media)).await
        {
            use crate::model::storage_transfer::FragmentState;
            let stat = self
                .discard_grant(
                    &item,
                    Action::BackupStat {
                        header: item.receipt.header.clone(),
                    },
                )
                .await?;
            let state = pool.state(&stat).await;
            ensure!(
                self.payloads.discard_witness(&item, None).await? == Some((slot, media)),
                "backup discard witness changed"
            );
            match state {
                Ok(FragmentState::Missing) => {
                    self.payloads.finish_backup_discard(&item).await?;
                    return Ok(());
                }
                Ok(FragmentState::Pending {
                    bytes,
                    complete: None,
                }) if bytes < item.receipt.header.file_bytes() => {
                    let partial = self
                        .discard_grant(
                            &item,
                            Action::DiscardPartialBackup {
                                header: item.receipt.header.clone(),
                            },
                        )
                        .await?;
                    pool.remove(&partial).await?;
                    self.payloads.finish_backup_discard(&item).await?;
                    return Ok(());
                }
                _ => (),
            }
            // No deletion grant was sent. A new move can borrow the retained file during backoff.
            self.payloads.defer_backup_discard(&item, None).await?;
            if matches!(state, Ok(FragmentState::Complete(ref r)) if *r == item.receipt) {
                self.clusters
                    .redirect_failed_backup(
                        item.media,
                        slot,
                        media,
                        error.is::<UnreadableBackup>() || unusable_backup_evidence(&error),
                        &item.receipt,
                    )
                    .await?;
            }
            return Err(error);
        }
        if let Err(error) = pool
            .remove(&self.discard_grant(&item, removal(&item, false)).await?)
            .await
        {
            if !error
                .downcast_ref::<tonic::Status>()
                .is_some_and(|status| status.code() == tonic::Code::DataLoss)
                || !self.payloads.can_quarantine_discard(&item).await?
            {
                return Err(error);
            }
            if let Some((slot, media)) = self.payloads.discard_witness(&item, None).await? {
                Box::pin(self.verify_discard(pool, &mut item, slot, media)).await?;
            }
            pool.remove(&self.discard_grant(&item, removal(&item, true)).await?)
                .await?;
        }
        self.payloads.finish_backup_discard(&item).await?;
        Ok(())
    }

    pub(crate) async fn discard_queue(
        self: &Arc<Self>,
        pool: Arc<super::transport::Pool>,
        slots: Arc<tokio::sync::Semaphore>,
        admit: impl Fn() -> Option<crate::cluster::handoff::Permit> + Send + Sync,
    ) {
        let mut work = tokio::task::JoinSet::<Result<()>>::new();
        let mut active = HashMap::<_, std::sync::Weak<(Uuid, Option<Uuid>)>>::new();
        let mut next = Instant::now();
        loop {
            let outcome = tokio::select! {
                Some(done) = work.join_next_with_id(), if !work.is_empty() => {
                    let (id, result) = done.unwrap_or_else(|e| (e.id(), Err(e.into())));
                    active.remove(&id);
                    result.map(|()| true)
                }
                _ = tokio::time::sleep_until(next) => {
                    next = Instant::now() + Duration::from_secs(5);
                    let Some(probe) = admit() else { continue };
                    let claim = async {
                        let busy_disks = || {
                            active.values().filter_map(std::sync::Weak::upgrade)
                                .flat_map(|disks| std::iter::once(disks.0).chain(disks.1))
                                .collect::<Vec<_>>()
                        };
                        let candidate = self.payloads.find_backup_discard(&busy_disks()).await?;
                        drop(probe);
                        let Some(key) = candidate else { return Ok(false) };
                        // Queue once for real disk work. No database lease is held while waiting.
                        let io = slots.clone().acquire_owned().await?;
                        let Some(permit) = admit() else { return Ok(false) };
                        let busy = busy_disks();
                        let Some(item) = self.payloads.take_backup_discard(key, &busy).await? else {
                            return Ok(true);
                        };
                        let witness = self.payloads.discard_witness(&item, None).await?;
                        let witness_media = witness.map(|(_, disk)| disk);
                        if witness_media.is_some_and(|disk| busy.contains(&disk)) {
                            let retry_at = chrono::Utc::now().timestamp_micros() + 1_000_000;
                            self.payloads.defer_backup_discard(&item, Some(retry_at)).await?;
                            return Ok(true);
                        }
                        let disks = Arc::new((item.media, witness_media));
                        let running = Arc::downgrade(&disks);
                        let control = self.clone();
                        let pool = pool.clone();
                        let task = work.spawn(async move {
                            // Release the disk markers before waking the next I/O waiter.
                            let _permits = (disks, io, permit);
                            Box::pin(control.discard_item(&pool, item, witness)).await
                        });
                        active.insert(task.id(), running);
                        Ok(true)
                    };
                    claim.await
                }
            };
            match outcome {
                Ok(true) => next = Instant::now() + Duration::from_millis(100),
                Ok(false) => (),
                Err(_) if slots.is_closed() => return,
                Err(error) => tracing::warn!(%error, "withdrawn backup cleanup will retry"),
            }
        }
    }

    async fn scan_backups(&self, app: &crate::app::App) -> Result<()> {
        loop {
            let delay = if let Some(_control) = app.control_admission.enter()
                && app.writable().is_ok()
            {
                match self.payloads.backfill_backups().await {
                    Ok(true) => {
                        app.wake_tasks.notify_waiters();
                        Duration::from_millis(100)
                    }
                    Ok(false) => Duration::from_secs(5),
                    Err(error) => {
                        tracing::warn!(%error,"backup reconciliation will retry");
                        Duration::from_secs(5)
                    }
                }
            } else {
                Duration::from_secs(5)
            };
            tokio::time::sleep(delay).await;
        }
    }
    pub(super) async fn recovery_view(
        &self,
        anchor: &crate::model::storage_cluster::Manifest,
        backup: bool,
        accepted: &Mutex<Option<Uuid>>,
        refresh: Option<Uuid>,
    ) -> Result<Arc<Snapshot>> {
        if let Some(record) = refresh {
            let mut cached = self.cached.lock().await;
            if cached
                .get(&anchor.cluster_id)
                .is_some_and(|s| s.cluster.manifest.record_id == record)
            {
                cached.remove(&anchor.cluster_id);
            }
        }
        let snapshot = self.snapshot(anchor.cluster_id).await?;
        let current = &snapshot.cluster.manifest;
        if current.record_id == anchor.record_id {
            ensure!(current == anchor, "recovery membership changed");
        } else {
            ensure!(
                backup
                    && current.revision > anchor.revision
                    && current.cluster_id == anchor.cluster_id
                    && current.deployment_id == anchor.deployment_id
                    && current.takeover_epoch == anchor.takeover_epoch
                    && current.publication_key == anchor.publication_key,
                "recovery layout changed authority"
            );
            let mut accepted = accepted.lock().await;
            if *accepted != Some(current.record_id) {
                ensure!(
                    self.clusters.knows_layout(anchor).await?,
                    "recovery layout left its recorded history"
                );
                *accepted = Some(current.record_id);
            }
        }
        Ok(snapshot)
    }

    pub(super) fn recovery_target(
        &self,
        snapshot: &Snapshot,
        media: Uuid,
        action: Action,
        previous: Option<&SignedGrant>,
    ) -> Result<Destination> {
        let anchor = &snapshot.cluster.manifest;
        ensure!(
            matches!(
                action,
                Action::Scan {
                    area: Area::Recovery,
                    ..
                } | Action::History { .. }
                    | Action::Layouts
                    | Action::Namespaces
            ) || matches!(&action, Action::Read { receipt, .. } if receipt.header.area == Area::Recovery)
                || matches!(&action,Action::BackupRead {..} if anchor.members.iter().any(|m|m.media_id==media && m.topology.purpose=="backup")),
            "recovery access is read-only"
        );
        let target = snapshot
            .targets
            .iter()
            .find(|t| t.device.media_id == media)
            .context("recovery member is unavailable")?;
        if let Some(previous) = previous {
            previous.verify(anchor)?;
            ensure!(
                previous.grant.expires > chrono::Utc::now().timestamp(),
                "recovery authority expired"
            );
        }
        self.sign(snapshot, target, action, previous.map(|p| &p.grant))
    }

    pub async fn publication_target(
        &self,
        proof: &crate::model::storage_recovery::Proof,
        history: &crate::model::storage_cluster::Manifest,
        media: Uuid,
    ) -> Result<Destination> {
        proof.verify(history)?;
        let snapshot = self.snapshot(proof.publication.cluster).await?;
        ensure!(
            history.revision <= snapshot.cluster.revision,
            "future recovery publication"
        );
        let target = snapshot
            .targets
            .iter()
            .find(|target| target.device.media_id == media)
            .context("recovery evidence target is unavailable")?;
        self.sign(
            &snapshot,
            target,
            Action::Publish {
                proof: proof.clone(),
                manifest: history.clone(),
            },
            None,
        )
    }

    pub async fn next_fill(
        &self,
        operation: Uuid,
    ) -> Result<Option<crate::model::storage_native::Fill>> {
        self.payloads.next_fill(operation).await
    }
    pub async fn node_replicate(
        &self,
        node: &crate::cluster::NodeState,
        run: crate::model::session::Run,
        request: super::replication::Request,
    ) -> Result<super::replication::Reply> {
        let (plan, expires) = self
            .payloads
            .authorize_fill(node, &self.secrets.credential_key, run, request.work)
            .await?;
        self.replicate(&plan, request.action, expires).await
    }

    pub async fn replicate(
        &self,
        plan: &crate::model::storage_native::Fill,
        action: super::replication::Operation,
        expires: i64,
    ) -> Result<super::replication::Reply> {
        use super::replication::{Operation, Reply};
        let payload = self.payloads.get(plan.operation).await?;
        ensure!(
            (payload.state == "published" || plan.backup.is_some() && payload.state == "retired")
                && payload.intent.namespace == plan.storage,
            crate::model::Error::OperationAborted
        );
        if let Some(id) = plan.backup {
            return self.replicate_backup(plan, id, action, expires).await;
        }
        if let Some(id) = plan.repair {
            return self.replicate_repair(plan, id, action, expires).await;
        }
        let matches = |header: &Header| {
            header.operation == plan.operation
                && header.namespace == plan.storage
                && header.sequence == plan.sequence
        };
        match action {
            Operation::Checked { .. }
            | Operation::BackupFailure { .. }
            | Operation::Derived { .. }
            | Operation::Earlier { .. }
            | Operation::Peers { .. } => {
                anyhow::bail!("replication is not a repair check")
            }
            Operation::Window => {
                let rows = self
                    .write_window_until(plan.operation, plan.sequence, 1, expires)
                    .await?;
                let mut targets = Vec::new();
                for piece in rows.iter().filter(|p| p.mapping.receipt.is_none()) {
                    targets.push(
                        piece
                            .destination
                            .clone()
                            .context("replica target is unavailable")?,
                    );
                }
                let mappings = self.read_window(plan.operation, plan.sequence, 1).await?;
                let mut sources = Vec::new();
                for mapping in mappings
                    .iter()
                    .filter(|m| m.receipt.is_some() && !m.deleted)
                {
                    let snapshot = self
                        .snapshot_since(mapping.header.cluster, mapping.header.layout_revision)
                        .await?;
                    if let Some(target) = snapshot
                        .targets
                        .iter()
                        .find(|t| t.device.media_id == mapping.header.media)
                        && let Ok(destination) = self.sign_until(
                            &snapshot,
                            target,
                            Action::Read {
                                receipt: mapping.receipt.clone().unwrap(),
                                offset: 0,
                                length: mapping.header.shard_bytes,
                            },
                            None,
                            expires,
                        )
                    {
                        sources.push(destination);
                    }
                }
                ensure!(
                    targets.is_empty() || !sources.is_empty(),
                    "no durable replica source is online"
                );
                Ok(Reply::Window {
                    check_existing: false,
                    retained_before: None,
                    sources,
                    targets,
                    rate: 0,
                })
            }
            Operation::Accept { receipts } => {
                ensure!(
                    !receipts.is_empty()
                        && receipts.len() <= crate::model::storage_payload::BATCH_LIMIT
                        && receipts.iter().all(|r| matches(&r.receipt.receipt.header)),
                    "replica receipts differ from the task"
                );
                self.accept(plan.operation, &receipts).await?;
                Ok(Reply::Accepted)
            }
            Operation::Renew { grant } => {
                let header = match &grant.grant.action {
                    Action::Read { receipt, .. } => &receipt.header,
                    Action::Write { header } => header,
                    _ => anyhow::bail!("replica task cannot renew this action"),
                };
                ensure!(matches(header), "replica renewal differs from the task");
                Ok(Reply::Renewed {
                    grant: self.renew_until(&grant, expires).await?,
                })
            }
        }
    }

    // Persist progress per medium so long histories can span grants and cleanup claims.
    async fn replay_backup_evidence(
        &self,
        pool: &super::transport::Pool,
        id: Uuid,
        media: Uuid,
        header: &Header,
    ) -> Result<bool> {
        for _ in 0..32 {
            let Some((proof, history)) = self.payloads.backup_evidence(id, media).await? else {
                return Ok(true);
            };
            let link = proof.link()?;
            let target = self.publication_target(&proof, &history, media).await?;
            if let Err(error) = pool.publish(&target).await {
                if missing_backup_evidence(&error) {
                    self.payloads
                        .reset_evidence(id, media, header.sequence, header.shard)
                        .await?;
                    return Ok(false);
                }
                return Err(error);
            }
            self.payloads
                .backup_published(
                    id,
                    media,
                    header.sequence,
                    header.shard,
                    proof.publication.revision,
                    &link,
                )
                .await?;
        }
        Ok(false)
    }

    async fn replicate_backup(
        &self,
        plan: &crate::model::storage_native::Fill,
        id: Uuid,
        action: super::replication::Operation,
        expires: i64,
    ) -> Result<super::replication::Reply> {
        use super::replication::{Operation, Reply};
        let file = self
            .payloads
            .backup_file(id, plan.sequence, plan.shard)
            .await?;
        let header = &file.receipt.header;
        ensure!(
            header.operation == plan.operation
                && header.namespace == plan.storage
                && header.sequence == plan.sequence
                && header.shard == plan.shard,
            "backup task differs from its carrier"
        );
        let snapshot = self.snapshot(header.cluster).await?;
        let destination = snapshot
            .targets
            .iter()
            .find(|v| v.device.media_id == file.media)
            .context("backup media is offline")?;
        ensure!(
            snapshot
                .cluster
                .manifest
                .members
                .iter()
                .any(|m| m.media_id == file.media
                    && m.state == "available"
                    && m.topology.purpose == "backup"),
            "backup media is unavailable"
        );
        let check_matches = |grant: &Grant| {
            file.recheck
                && grant.media == file.media
                && destination
                    .run
                    .is_some_and(|run| run.boot == grant.boot && run.fence == grant.fence)
                && matches!(&grant.action, Action::BackupCheck { receipt, verify_since, .. }
                    if receipt == &file.receipt && *verify_since == Some(file.verify_since))
        };
        match action {
            Operation::Accept { receipts } => {
                ensure!(receipts.len() == 1, "backup requires one full receipt");
                self.payloads
                    .backup_accept(&self.secrets.credential_key, id, &receipts[0])
                    .await?;
                Ok(Reply::Accepted)
            }
            Operation::Renew { grant } => {
                grant.verify(&snapshot.cluster.manifest)?;
                match &grant.grant.action {
                    Action::BackupCheck { .. }
                        if check_matches(&grant.grant)
                            && grant.grant.expires > chrono::Utc::now().timestamp() =>
                    {
                        Ok(Reply::Renewed {
                            grant: self
                                .sign_until(
                                    &snapshot,
                                    destination,
                                    grant.grant.action.clone(),
                                    Some(&grant.grant),
                                    expires,
                                )?
                                .authorization,
                        })
                    }
                    Action::Backup {
                        header: planned,
                        verify_since,
                    } if !file.verified
                        && verify_since.unwrap_or(0) == file.verify_since
                        && planned == header
                        && grant.grant.media == file.media =>
                    {
                        Ok(Reply::Renewed {
                            grant: self
                                .sign_until(
                                    &snapshot,
                                    destination,
                                    grant.grant.action.clone(),
                                    Some(&grant.grant),
                                    expires,
                                )?
                                .authorization,
                        })
                    }
                    Action::Read {
                        receipt,
                        offset: 0,
                        length,
                    } if backup_primary_source(receipt, &file.receipt)
                        && *length == header.shard_bytes =>
                    {
                        Ok(Reply::Renewed {
                            grant: self.renew_until(&grant, expires).await?,
                        })
                    }
                    _ => anyhow::bail!("backup renewal differs from its task"),
                }
            }
            Operation::Window if file.verified => Ok(Reply::Window {
                check_existing: false,
                retained_before: None,
                sources: vec![],
                targets: vec![],
                rate: 0,
            }),
            Operation::Window | Operation::BackupFailure { .. } => {
                let recheck = match &action {
                    Operation::BackupFailure { check, evidence } => {
                        check.verify(&snapshot.cluster.manifest)?;
                        ensure!(
                            check_matches(&check.grant),
                            "failed backup check no longer matches its task"
                        );
                        if *evidence {
                            ensure!(
                                header.area == Area::Recovery,
                                "backup has no recovery evidence"
                            );
                            self.payloads
                                .reset_evidence(id, file.media, plan.sequence, plan.shard)
                                .await?;
                            return Ok(Reply::MoreEvidence);
                        }
                        false
                    }
                    _ => file.recheck,
                };
                if header.area == Area::Recovery {
                    let pool =
                        super::transport::Pool::routed(Duration::from_secs(30), self.routes());
                    if !self
                        .replay_backup_evidence(&pool, id, file.media, header)
                        .await?
                    {
                        return Ok(Reply::MoreEvidence);
                    }
                }
                if recheck {
                    let evidence = if header.area == Area::Recovery {
                        Some(self.payloads.backup_link(id).await?)
                    } else {
                        None
                    };
                    let grant = self.sign_until(
                        &snapshot,
                        destination,
                        Action::BackupCheck {
                            receipt: file.receipt.clone(),
                            verify_since: Some(file.verify_since),
                            evidence,
                        },
                        None,
                        expires,
                    )?;
                    return Ok(Reply::Check { target: grant });
                }
                let sources = self
                    .backup_primary_sources(&snapshot, &file.receipt, expires)
                    .await?
                    .readable;
                ensure!(!sources.is_empty(), "no verified primary source for backup");
                let target = self.sign_until(
                    &snapshot,
                    destination,
                    Action::Backup {
                        header: header.clone(),
                        verify_since: Some(file.verify_since),
                    },
                    None,
                    expires,
                )?;
                Ok(Reply::Window {
                    check_existing: false,
                    retained_before: None,
                    sources,
                    targets: vec![target],
                    rate: snapshot.cluster.policy.backup_bytes_per_second,
                })
            }
            Operation::Checked { .. }
            | Operation::Derived { .. }
            | Operation::Earlier { .. }
            | Operation::Peers { .. } => {
                anyhow::bail!("backup is not a repair check")
            }
        }
    }

    async fn replicate_repair(
        &self,
        plan: &crate::model::storage_native::Fill,
        id: Uuid,
        action: super::replication::Operation,
        expires: i64,
    ) -> Result<super::replication::Reply> {
        use super::replication::{Operation, Reply};
        let repair = self.payloads.repair(id).await?;
        let original = repair.original.header();
        ensure!(
            original.operation == plan.operation
                && original.namespace == plan.storage
                && original.sequence == plan.sequence,
            "repair task differs from its physical source"
        );
        let resuming = if matches!(&action, Operation::Window) && repair.state == "writing" {
            repair
                .candidate
                .as_ref()
                .map(|candidate| candidate.fragment)
        } else {
            None
        };
        let cursor = match &action {
            Operation::Earlier { before, .. } => Some(*before),
            _ => None,
        };
        let inspection = match action {
            Operation::Accept { receipts } => {
                ensure!(receipts.len() == 1, "repair needs one complete receipt");
                self.payloads
                    .accept_repair(&self.secrets.credential_key, id, &receipts[0])
                    .await?;
                return Ok(Reply::Accepted);
            }
            Operation::Renew { grant } => {
                let revision = repair
                    .candidate
                    .as_ref()
                    .map_or(original.layout_revision, |h| h.layout_revision);
                let snapshot = self.snapshot_since(original.cluster, revision).await?;
                grant.verify(&snapshot.cluster.manifest)?;
                if let Action::Repair { header, .. } = &grant.grant.action {
                    ensure!(
                        repair.state == "writing" && repair.candidate.as_ref() == Some(header),
                        "repair grant was replaced"
                    );
                    let current = self.payloads.prepare_repair(id, None).await?;
                    ensure!(
                        current.state == "writing" && current.candidate.as_ref() == Some(header),
                        "repair grant was replaced"
                    );
                    let target = snapshot
                        .targets
                        .iter()
                        .find(|target| target.device.media_id == header.media)
                        .context("repair target is offline")?;
                    return Ok(Reply::Renewed {
                        grant: self
                            .sign_until(
                                &snapshot,
                                target,
                                grant.grant.action.clone(),
                                Some(&grant.grant),
                                expires,
                            )?
                            .authorization,
                    });
                }
                ensure!(
                    matches!(&grant.grant.action, Action::Read { receipt, .. } if receipt.header.operation == plan.operation && receipt.header.sequence == plan.sequence),
                    "repair source renewal differs from its task"
                );
                return Ok(Reply::Renewed {
                    grant: self.renew_until(&grant, expires).await?,
                });
            }
            Operation::Peers {
                target,
                shard,
                before,
            } => {
                let page = self
                    .payloads
                    .prepare_repair(
                        id,
                        Some(crate::model::storage_repair::Inspection::Peers {
                            target,
                            shard,
                            before,
                        }),
                    )
                    .await?;
                let header = page.candidate.as_ref().unwrap_or(original);
                let snapshot = self
                    .snapshot_since(header.cluster, header.layout_revision)
                    .await?;
                return Ok(Reply::Peers {
                    sources: self.repair_grants(
                        &snapshot,
                        original,
                        header,
                        page.retained_sources,
                        expires,
                    ),
                    before: page.retained_before,
                });
            }
            Operation::Checked { damaged } => {
                Some(crate::model::storage_repair::Inspection::Checked(damaged))
            }
            Operation::Derived { proof } => {
                Some(crate::model::storage_repair::Inspection::Derived(proof))
            }
            Operation::BackupFailure { .. } => anyhow::bail!("backup check outside a backup task"),
            Operation::Window => None,
            Operation::Earlier { candidate, before } => {
                Some(crate::model::storage_repair::Inspection::Earlier { candidate, before })
            }
        };
        let repair = self.payloads.prepare_repair(id, inspection).await?;
        if repair.state == "queued" {
            let snapshot = self
                .snapshot_since(original.cluster, original.layout_revision)
                .await?;
            if repair.original.proof().is_none() {
                let sources = self
                    .current_repair_sources(&snapshot, original, original, expires)
                    .await?;
                return Ok(Reply::Derive {
                    header: original.clone(),
                    sources,
                    rate: self
                        .clusters
                        .move_rate(original.cluster, original.media)
                        .await?
                        .unwrap_or(0),
                });
            }
            let target = snapshot
                .targets
                .iter()
                .find(|t| t.device.media_id == original.media)
                .context("repair target is offline")?;
            return Ok(Reply::Check {
                target: self.sign_until(
                    &snapshot,
                    target,
                    Action::Read {
                        receipt: repair
                            .original
                            .receipt()
                            .context("unwritten replica requires a replacement")?
                            .clone(),
                        offset: 0,
                        length: original.shard_bytes,
                    },
                    None,
                    expires,
                )?,
            });
        }
        if matches!(repair.state.as_str(), "installed" | "healthy") {
            return Ok(Reply::Window {
                check_existing: false,
                retained_before: None,
                rate: 0,
                sources: vec![],
                targets: vec![],
            });
        }
        let header = repair.candidate.context("repair candidate is missing")?;
        let movement = repair.movement;
        let snapshot = self
            .snapshot_since(header.cluster, header.layout_revision)
            .await?;
        let target = snapshot
            .targets
            .iter()
            .find(|t| t.device.media_id == header.media)
            .context("repair target is offline")?;
        let mut sources = if cursor.is_some() {
            Vec::new()
        } else {
            self.current_repair_sources(&snapshot, original, &header, expires)
                .await?
        };
        let older = self.repair_grants(
            &snapshot,
            original,
            &header,
            repair.retained_sources,
            expires,
        );
        let retained_before =
            if sources.len() + older.len() > crate::model::storage_cluster::MEMBER_LIMIT {
                // A full stripe keeps all of its current read sources. Its retained copies start on the next page.
                Some(Uuid::from_u128(u128::MAX))
            } else {
                sources.extend(older);
                repair.retained_before
            };
        let check_existing = resuming == Some(header.fragment);
        ensure!(
            check_existing
                || header.layout.parity_shards > 0
                || cursor.is_some()
                || !sources.is_empty()
                || retained_before.is_some(),
            "no verified primary copy is available for repair"
        );
        if let Some(region) = target.device.announcement.topology.region.as_deref() {
            sources.sort_by_key(|source| {
                !snapshot.targets.iter().any(|t| {
                    t.device.media_id == source.authorization.grant.media
                        && t.device.announcement.topology.region.as_deref() == Some(region)
                })
            });
        }
        Ok(Reply::Window {
            check_existing,
            retained_before,
            rate: movement.map_or(0, |(_, rate)| rate as u64),
            sources,
            targets: vec![self.sign_until(
                &snapshot,
                target,
                Action::Repair {
                    source_media: movement.map(|(source, _)| source),
                    header,
                },
                None,
                expires,
            )?],
        })
    }

    async fn current_repair_sources(
        &self,
        snapshot: &Snapshot,
        original: &Header,
        header: &Header,
        expires: i64,
    ) -> Result<Vec<Destination>> {
        let current = self
            .read_window(header.operation, header.sequence, 1)
            .await?;
        Ok(self.repair_grants(
            snapshot,
            original,
            header,
            current
                .into_iter()
                .filter(|m| !m.deleted)
                .filter_map(|m| m.receipt),
            expires,
        ))
    }

    fn repair_grants(
        &self,
        snapshot: &Snapshot,
        original: &Header,
        header: &Header,
        receipts: impl IntoIterator<Item = Receipt>,
        expires: i64,
    ) -> Vec<Destination> {
        let mut sources = Vec::new();
        for receipt in receipts {
            if (receipt.header.fragment == original.fragment && header.media == original.media)
                || (header.layout.parity_shards == 0 && receipt.header.shard != header.shard)
            {
                continue;
            }
            if let Some(target) = snapshot
                .targets
                .iter()
                .find(|target| target.device.media_id == receipt.header.media)
                && let Ok(source) = self.sign_until(
                    snapshot,
                    target,
                    Action::Read {
                        offset: 0,
                        length: receipt.header.shard_bytes,
                        receipt,
                    },
                    None,
                    expires,
                )
            {
                sources.push(source);
            }
        }
        sources
    }

    pub async fn read_damage(
        &self,
        report: &crate::model::storage_transfer::ReadDamage,
    ) -> Result<()> {
        let grant = &report.authorization.grant;
        let snapshot = self
            .snapshot_since(grant.cluster, grant.manifest_revision)
            .await?;
        let target = snapshot
            .targets
            .iter()
            .find(|t| t.device.media_id == grant.media)
            .context("missing storage member for read failure")?;
        let receipt = report.verify(
            &self.secrets.credential_key,
            &snapshot.cluster.manifest,
            target,
        )?;
        self.payloads.observe_damage(receipt).await
    }

    pub async fn request_repair(
        &self,
        principal: &crate::authorization::Principal,
        cluster: Uuid,
        fragment: Uuid,
    ) -> Result<Uuid> {
        self.payloads
            .request_repair(principal, cluster, fragment)
            .await
    }

    pub(crate) fn routes(&self) -> crate::rpc::transport::peers::Routes {
        crate::rpc::transport::peers::Routes::Control(self.peers.clone())
    }
    pub fn new(
        clusters: Arc<dyn StorageClusters>,
        payloads: Arc<dyn StoragePayloads>,
        secrets: Arc<Secrets>,
    ) -> Self {
        Self {
            clusters,
            payloads,
            secrets,
            peers: Default::default(),
            cached: Mutex::new(HashMap::new()),
            refresh: Default::default(),
            releasing: Default::default(),
        }
    }

    async fn snapshot(&self, cluster: Uuid) -> Result<Arc<Snapshot>> {
        self.snapshot_since(cluster, 0).await
    }

    async fn snapshot_since(&self, cluster: Uuid, revision: u64) -> Result<Arc<Snapshot>> {
        if let Some(value) = self.cached.lock().await.get(&cluster).filter(|value| {
            value.expires > Instant::now() && value.cluster.revision as u64 >= revision
        }) {
            return Ok(value.clone());
        }
        let _refresh = self.refresh.get(cluster).lock_owned().await;
        if let Some(value) = self.cached.lock().await.get(&cluster).filter(|value| {
            value.expires > Instant::now() && value.cluster.revision as u64 >= revision
        }) {
            return Ok(value.clone());
        }
        let (cluster, targets) = self.clusters.placement_snapshot(cluster).await?;
        ensure!(
            cluster.revision as u64 >= revision,
            "fragment layout is newer than control"
        );
        let value = Arc::new(Snapshot {
            cluster,
            targets,
            expires: Instant::now() + Duration::from_secs(1),
        });
        let mut cached = self.cached.lock().await;
        if cached.len() >= 256 {
            cached.retain(|_, value| value.expires > Instant::now());
        }
        ensure!(
            cached.len() < 256 || cached.contains_key(&value.cluster.id),
            "too many active storage clusters"
        );
        cached.insert(value.cluster.id, value.clone());
        Ok(value)
    }

    pub async fn reserve(&self, request: WriteRequest<'_>) -> Result<Object> {
        self.reserve_with(request, None).await
    }

    pub async fn reserve_recovery(
        &self,
        request: WriteRequest<'_>,
        identity: crate::model::storage_native::RecoveryIdentity,
    ) -> Result<Object> {
        ensure!(
            request.area == Area::Recovery && !identity.payload.is_nil() && identity.revision > 0,
            "invalid native recovery write"
        );
        self.reserve_with(request, Some(identity)).await
    }

    async fn reserve_with(
        &self,
        request: WriteRequest<'_>,
        recovery: Option<crate::model::storage_native::RecoveryIdentity>,
    ) -> Result<Object> {
        if let Some((object, condition)) = self
            .payloads
            .find_write(request.namespace, request.path, request.owner)
            .await?
        {
            ensure!(
                condition == request.condition
                    && object.payload.intent.cluster == request.cluster
                    && object.payload.intent.total == request.total
                    && object.payload.intent.area == request.area,
                crate::model::Error::OperationAborted
            );
            ensure!(
                recovery.is_none_or(|identity| object.payload.intent.payload == identity.payload
                    && object.payload.intent.revision == identity.revision),
                "recovery write identity changed"
            );
            return Ok(object);
        }
        let snapshot = self.snapshot(request.cluster).await?;
        let cluster = &snapshot.cluster;
        let group = cluster
            .manifest
            .groups
            .iter()
            .find(|g| g.layout == cluster.policy.layout && g.replacing.is_none())
            .ok_or_else(|| {
                s3s::s3_error!(
                    ServiceUnavailable,
                    "storage cluster has no enabled layout group"
                )
            })?;
        let payload = recovery.map_or_else(Uuid::now_v7, |identity| identity.payload);
        self.payloads
            .reserve_object(
                &Write {
                    recovery,
                    region: request.region.map(str::to_owned),
                    path: request.path.to_owned(),
                    owner: request.owner,
                    condition: request.condition,
                    intent: Intent {
                        operation: Uuid::now_v7(),
                        namespace: request.namespace,
                        payload,
                        revision: recovery.map_or(1, |identity| identity.revision),
                        cluster: cluster.id,
                        layout_revision: cluster.manifest.revision as u64,
                        takeover_epoch: cluster.manifest.takeover_epoch,
                        group: group.id,
                        layout: cluster.policy.layout.clone(),
                        members: group.members.clone(),
                        area: request.area,
                        total: request.total,
                        acknowledgement: cluster.policy.acknowledgement,
                    },
                },
                until(),
            )
            .await
    }

    pub async fn open(&self, namespace: Uuid, path: &str, owner: Option<Uuid>) -> Result<Object> {
        self.payloads
            .read_object(namespace, path, owner, until())
            .await
    }

    pub async fn publish(&self, namespace: Uuid, payload: Uuid, owner: Uuid) -> Result<()> {
        self.payloads
            .publish_object(namespace, payload, owner)
            .await
    }

    pub async fn remove(&self, namespace: Uuid, path: &str) -> Result<()> {
        self.payloads.remove_object(namespace, path, None).await
    }

    pub async fn list(
        &self,
        namespace: Uuid,
        after: Option<&str>,
    ) -> Result<Vec<crate::model::storage_native::Metadata>> {
        self.payloads.list_objects(namespace, after).await
    }

    pub async fn node_read(
        &self,
        node: &crate::cluster::NodeState,
        run: crate::model::session::Run,
        request: &crate::model::storage_native::access::ReadRequest,
    ) -> Result<super::reader::Plan> {
        request.validate()?;
        let scope = &request.access;
        let expires = self
            .payloads
            .authorize_read(node, &self.secrets.credential_key, run, scope)
            .await?;
        let plan = self
            .plan_read(
                scope.storage,
                &scope.path,
                request.version,
                request.lease.as_ref(),
                scope.range.clone(),
                request.region.as_deref(),
                expires,
            )
            .await?;
        let Some(range) = request
            .first
            .as_ref()
            .and_then(|r| r.resolve(plan.object.size, plan.window))
        else {
            return Ok(plan);
        };
        let mut access = scope.clone();
        access.range = Some(range.clone());
        let expires = self
            .payloads
            .authorize_read(node, &self.secrets.credential_key, run, &access)
            .await?;
        self.plan_read(
            scope.storage,
            &scope.path,
            Some(plan.object.version),
            Some(&plan.lease),
            Some(range),
            request.region.as_deref(),
            expires,
        )
        .await
    }

    pub async fn node_maintenance(
        &self,
        node: &crate::cluster::NodeState,
        run: crate::model::session::Run,
        input: &crate::model::storage_native::access::Maintenance,
    ) -> Result<Vec<crate::model::storage_native::Metadata>> {
        self.payloads
            .maintain(node, &self.secrets.credential_key, run, input)
            .await
    }

    pub async fn node_upload(
        &self,
        node: &crate::cluster::NodeState,
        run: crate::model::session::Run,
        input: &crate::model::storage_native::access::Upload,
        region: Option<&str>,
    ) -> Result<(Intent, i64)> {
        if let Some(region) = region {
            crate::config::storage::label(region, "region")?;
        }
        let access = self
            .payloads
            .authorize_upload(node, &self.secrets.credential_key, run, input)
            .await?;
        let expires = access.expires;
        let intent = self
            .reserve(WriteRequest {
                namespace: input.storage,
                cluster: access.cluster,
                path: &input.path,
                owner: access.owner,
                condition: Condition::Create,
                area: Area::Blocks,
                total: input.size,
                region,
            })
            .await?
            .payload
            .intent;
        Ok((intent, expires))
    }

    async fn upload_access(
        &self,
        node: &crate::cluster::NodeState,
        run: crate::model::session::Run,
        input: &crate::model::storage_native::access::Upload,
        operation: Uuid,
    ) -> Result<i64> {
        let access = self
            .payloads
            .authorize_upload(node, &self.secrets.credential_key, run, input)
            .await?;
        let object = self
            .open(input.storage, &input.path, Some(access.owner))
            .await?;
        ensure!(
            object.payload.intent.operation == operation
                && object.payload.intent.total == input.size
                && object.payload.intent.cluster == access.cluster
                && object.payload.intent.area == Area::Blocks,
            s3s::s3_error!(AccessDenied)
        );
        Ok(access.expires)
    }

    pub async fn node_write_window(
        &self,
        node: &crate::cluster::NodeState,
        run: crate::model::session::Run,
        input: &crate::model::storage_native::access::Upload,
        operation: Uuid,
        sequence: u32,
        desired: u32,
        sequence_ms: u32,
    ) -> Result<Vec<Piece>> {
        let expires = self.upload_access(node, run, input, operation).await?;
        let now = chrono::Utc::now().timestamp_micros();
        let remaining_ms = expires.saturating_sub(now).min(90_000_000) / 1000;
        let count = if sequence_ms == 0 {
            1
        } else {
            desired.clamp(1, 4).min(
                (remaining_ms.saturating_sub(5_000).max(0) as u64 / u64::from(sequence_ms))
                    .clamp(1, 4) as u32,
            )
        };
        self.write_window_until(operation, sequence, count, expires)
            .await
    }

    pub async fn node_accept(
        &self,
        node: &crate::cluster::NodeState,
        run: crate::model::session::Run,
        input: &crate::model::storage_native::access::Upload,
        operation: Uuid,
        completed: &[Completion],
    ) -> Result<()> {
        ensure!(
            !completed.is_empty() && completed.len() <= crate::model::storage_payload::BATCH_LIMIT,
            "invalid native completion batch"
        );
        self.upload_access(node, run, input, operation).await?;
        self.accept(operation, completed).await
    }

    pub async fn renew_write(
        &self,
        node: &crate::cluster::NodeState,
        run: crate::model::session::Run,
        input: &crate::model::storage_native::access::Upload,
        signed: &SignedGrant,
    ) -> Result<SignedGrant> {
        let Action::Write { header } = &signed.grant.action else {
            anyhow::bail!("write authority required");
        };
        let expires = self
            .upload_access(node, run, input, header.operation)
            .await?;
        self.renew_until(signed, expires).await
    }

    pub async fn renew_read(
        &self,
        node: &crate::cluster::NodeState,
        run: crate::model::session::Run,
        access: &crate::model::storage_native::access::Read,
        signed: &SignedGrant,
    ) -> Result<SignedGrant> {
        let expires = self
            .payloads
            .authorize_read(node, &self.secrets.credential_key, run, access)
            .await?;
        let Action::Read {
            receipt,
            offset,
            length,
        } = &signed.grant.action
        else {
            anyhow::bail!("read authority required");
        };
        let range = access.range.as_ref().context("read range is missing")?;
        let start = receipt
            .header
            .offset
            .checked_add(*offset)
            .context("native read offset overflow")?;
        let end = start
            .checked_add(*length)
            .context("native read end overflow")?;
        ensure!(
            receipt.header.namespace == access.storage && start >= range.start && end <= range.end,
            s3s::s3_error!(AccessDenied)
        );
        let object = self.open(access.storage, &access.path, None).await?;
        ensure!(
            object.payload.intent.operation == receipt.header.operation,
            crate::model::Error::StorageObjectChanged
        );
        self.renew_until(signed, expires).await
    }

    pub async fn plan_read(
        &self,
        namespace: Uuid,
        path: &str,
        expected: Option<Uuid>,
        lease: Option<&ReadLease>,
        range: Option<std::ops::Range<u64>>,
        region: Option<&str>,
        expires: i64,
    ) -> Result<super::reader::Plan> {
        use super::reader::{Metadata, Part, Plan};
        let resuming = lease.is_some();
        let object = if let Some(lease) = lease {
            lease.verify(&self.secrets.credential_key, namespace, path)?;
            ensure!(
                expected == Some(lease.operation),
                "native read lease differs from its version"
            );
            let mut object = self
                .payloads
                .resume_object(namespace, path, lease.operation, until())
                .await?;
            object.modified = lease.modified;
            object
        } else {
            self.open(namespace, path, None).await?
        };
        let intent = &object.payload.intent;
        ensure!(
            expected.is_none_or(|id| id == intent.operation),
            crate::model::Error::StorageObjectChanged
        );
        ensure!(intent.layout.supported(), "unsupported native read layout");
        let lease = ReadLease::issue(&self.secrets.credential_key, namespace, path, &object)?;
        let mut plan = Plan {
            lease,
            object: Metadata {
                path: path.into(),
                version: intent.operation,
                size: intent.total,
                modified: object.modified,
            },
            range,
            parts: Vec::new(),
            parallelism: 1,
            window: super::reader::window(&intent.layout),
        };
        let Some(range) = &plan.range else {
            return Ok(plan);
        };
        ensure!(
            range.start <= range.end
                && range.end <= intent.total
                && range.end - range.start <= plan.window,
            "invalid native read range"
        );
        if range.is_empty() {
            return Ok(plan);
        }
        let first = range.start / intent.span();
        let count = (range.end - 1) / intent.span() - first + 1;
        ensure!(count <= 16, "native read exceeds its window");
        let snapshot = self.snapshot(intent.cluster).await?;
        plan.parallelism = snapshot
            .cluster
            .policy
            .read_parallelism
            .min(intent.layout.width() as u16);
        let mappings = if resuming {
            self.payloads
                .resume_read(intent.operation, first as u32, count as u32, until())
                .await?
        } else {
            self.read_window(intent.operation, first as u32, count as u32)
                .await?
        };
        for sequence in first..first + count {
            let start = range.start.max(sequence * intent.span());
            let end = range.end.min((sequence + 1) * intent.span());
            let mut copies: Vec<_> = mappings
                .iter()
                .filter(|mapping| {
                    u64::from(mapping.header.sequence) == sequence
                        && mapping.receipt.is_some()
                        && !mapping.deleted
                })
                .filter_map(|mapping| {
                    snapshot
                        .targets
                        .iter()
                        .find(|target| target.device.media_id == mapping.header.media)
                        .map(|target| (mapping, target))
                })
                .filter(|(_, target)| {
                    target.run.is_some() && target.expires > chrono::Utc::now().timestamp_micros()
                })
                .collect();
            copies.sort_by_key(|(mapping, target)| {
                (
                    region.is_some()
                        && target.device.announcement.topology.region.as_deref() != region,
                    mapping.header.copy,
                )
            });
            ensure!(
                !copies.is_empty(),
                s3s::s3_error!(ServiceUnavailable, "no durable storage copy is online")
            );
            let local = copies
                .iter()
                .take_while(|(_, target)| {
                    region.is_some()
                        && target.device.announcement.topology.region.as_deref() == region
                })
                .count();
            let prefer_local = intent.layout.data_shards == 1
                && intent.layout.parity_shards == 0
                && (1..copies.len()).contains(&local);
            let rotating = if prefer_local { local } else { copies.len() };
            let mut offset = start;
            while offset < end {
                let (wanted, physical, contiguous) = crate::content::erasure::locate(
                    &intent.layout,
                    offset - sequence * intent.span(),
                );
                let length = super::reader::part_length(&intent.layout)
                    .min(end - offset)
                    .min(contiguous);
                let preferred = if plan.parallelism > 1 && intent.layout.data_shards == 1 {
                    plan.parts.len() % rotating
                } else {
                    0
                };
                let mut direct = Vec::new();
                let mut recovery = Vec::new();
                for &(mapping, target) in copies[preferred..rotating]
                    .iter()
                    .chain(&copies[..preferred])
                    .chain(&copies[rotating..])
                {
                    let same = mapping.header.shard == wanted;
                    if !same && intent.layout.parity_shards == 0 {
                        continue;
                    }
                    if let Ok(destination) = self.sign_until(
                        &snapshot,
                        target,
                        Action::Read {
                            receipt: mapping.receipt.clone().unwrap(),
                            offset: physical,
                            length,
                        },
                        None,
                        expires,
                    ) {
                        if same {
                            direct.push(destination);
                        } else {
                            recovery.push(destination);
                        }
                    }
                }
                ensure!(
                    !direct.is_empty()
                        || recovery
                            .iter()
                            .filter_map(|t| t
                                .authorization
                                .grant
                                .action
                                .read_range()
                                .map(|(r, _, _)| r.header.shard))
                            .collect::<std::collections::HashSet<_>>()
                            .len()
                            >= usize::from(intent.layout.data_shards),
                    s3s::s3_error!(
                        ServiceUnavailable,
                        "too few durable fragments are online for this range"
                    )
                );
                plan.parts.push(Part {
                    offset,
                    length,
                    prefer_local: prefer_local
                        || (intent.layout.parity_shards > 0 && (1..copies.len()).contains(&local)),
                    copies: direct,
                    recovery,
                });
                offset += length;
            }
        }
        plan.validate()?;
        Ok(plan)
    }

    pub async fn write_window(
        &self,
        operation: Uuid,
        first: u32,
        count: u32,
    ) -> Result<Vec<Piece>> {
        self.write_window_until(operation, first, count, i64::MAX)
            .await
    }

    pub(crate) async fn write_window_until(
        &self,
        operation: Uuid,
        first: u32,
        count: u32,
        expires: i64,
    ) -> Result<Vec<Piece>> {
        let value = self.payloads.get(operation).await?;
        let remaining = value
            .intent
            .sequences()
            .checked_sub(u64::from(first))
            .context("native window past end")?;
        let count = u64::from(count)
            .min(remaining)
            .min((crate::model::storage_payload::BATCH_LIMIT / value.intent.layout.width()) as u64)
            as u32;
        ensure!(count > 0, "empty native window");
        let snapshot = self.snapshot(value.intent.cluster).await?;
        let reserved = self.payloads.reserve_targets(operation).await?;
        let mappings = self
            .payloads
            .write_window(operation, first, count, until())
            .await?;
        let mut pieces = Vec::with_capacity(mappings.len());
        for mapping in mappings {
            let target = snapshot
                .targets
                .iter()
                .find(|target| target.device.media_id == mapping.header.media);
            let available = snapshot.cluster.manifest.members.iter().any(|member| {
                member.media_id == mapping.header.media && member.state == "available"
            });
            let destination = if available && reserved.contains(&mapping.header.media) {
                target.and_then(|target| {
                    self.sign_until(
                        &snapshot,
                        target,
                        Action::Write {
                            header: mapping.header.clone(),
                        },
                        None,
                        expires,
                    )
                    .ok()
                })
            } else {
                None
            };
            ensure!(
                destination.is_some()
                    || mapping.receipt.is_some()
                    || !value
                        .intent
                        .required(mapping.header.copy, mapping.header.shard),
                "required storage write target is unavailable"
            );
            pieces.push(Piece {
                mapping,
                destination,
                region: target
                    .and_then(|target| target.device.announcement.topology.region.clone()),
            });
        }
        Ok(pieces)
    }

    pub async fn read_window(
        &self,
        operation: Uuid,
        first: u32,
        count: u32,
    ) -> Result<Vec<Mapping>> {
        self.payloads.read(operation, first, count, until()).await
    }

    pub async fn read(&self, mapping: &Mapping, offset: u64, length: u64) -> Result<Destination> {
        ensure!(!mapping.deleted, "storage fragment was retired");
        let receipt = mapping
            .receipt
            .as_ref()
            .context("storage fragment is not durable")?;
        let snapshot = self
            .snapshot_since(mapping.header.cluster, mapping.header.layout_revision)
            .await?;
        let target = snapshot
            .targets
            .iter()
            .find(|target| target.device.media_id == mapping.header.media)
            .context("storage read target is unavailable")?;
        self.sign(
            &snapshot,
            target,
            Action::Read {
                receipt: receipt.clone(),
                offset,
                length,
            },
            None,
        )
    }

    pub async fn accept(&self, operation: Uuid, completed: &[Completion]) -> Result<()> {
        self.payloads
            .accept_receipts(&self.secrets.credential_key, operation, completed)
            .await
    }

    pub async fn collect_candidates(&self, namespace: Uuid, limit: usize) -> Result<Vec<Uuid>> {
        self.payloads.collect_candidates(namespace, limit).await
    }

    async fn retirement_witness(
        &self,
        pool: &super::transport::Pool,
        receipt: &Receipt,
    ) -> Result<RetirementWitness> {
        let start = Instant::now();
        let h = &receipt.header;
        let snapshot = self.snapshot_since(h.cluster, h.layout_revision).await?;
        let target = snapshot
            .targets
            .iter()
            .find(|t| t.device.media_id == h.media)
            .context("retirement witness is offline")?;
        let grant = self.sign(
            &snapshot,
            target,
            Action::Check {
                receipt: receipt.clone(),
            },
            None,
        )?;
        let proof = match pool.check_fragment(&grant, self).await {
            Ok(proof) => proof,
            Err(error) => {
                if let Some(report) = error
                    .downcast_ref::<tonic::Status>()
                    .and_then(|s| super::transport::confirmed_damage(&grant.authorization, s))
                    && let Err(e) = self.read_damage(&report).await
                {
                    tracing::warn!(fragment = %h.fragment, error = %e, "could not record storage verification failure");
                }
                return Err(error);
            }
        };
        let current = self
            .snapshot_since(h.cluster, proof.authorization.grant.manifest_revision)
            .await?;
        let active = current
            .targets
            .iter()
            .find(|t| t.device.media_id == h.media)
            .context("retirement witness is offline")?;
        proof.verify(
            &self.secrets.credential_key,
            &current.cluster.manifest,
            active,
        )?;
        Ok(RetirementWitness {
            proof,
            elapsed: start.elapsed(),
        })
    }

    async fn refresh_retirement_witnesses(
        &self,
        pool: &super::transport::Pool,
        witnesses: &mut HashMap<u16, RetirementWitness>,
    ) {
        let now = chrono::Utc::now().timestamp();
        let mut longest = Duration::ZERO;
        // Include any check whose receipt could expire while the slower disks are read.
        let cutoff = loop {
            let cutoff = now + longest.as_secs() as i64 + 6;
            let duration = witnesses
                .values()
                .filter(|w| w.proof.authorization.grant.expires <= cutoff)
                .map(|w| w.elapsed)
                .max()
                .unwrap_or_default();
            if duration <= longest {
                break cutoff;
            }
            longest = duration;
        };
        let finish = Instant::now() + longest;
        let due = witnesses
            .iter()
            .filter(|(_, w)| w.proof.authorization.grant.expires <= cutoff);
        let updates = futures_util::future::join_all(due.map(|(&shard, witness)| async move {
            // Start slower disks first so that the new signed receipts arrive together.
            tokio::time::sleep_until(finish - witness.elapsed).await;
            let receipt = &witness.proof.receipt.receipt;
            (shard, self.retirement_witness(pool, receipt).await)
        }))
        .await;
        for (shard, update) in updates {
            match update {
                Ok(witness) => {
                    witnesses.insert(shard, witness);
                }
                Err(error) => {
                    tracing::debug!(shard, %error, "retirement witness failed verification");
                    witnesses.remove(&shard);
                }
            }
        }
    }

    async fn verify_retirement(
        &self,
        row: &RetiredFragment,
        candidates: &[Receipt],
        token: Uuid,
        pool: &super::transport::Pool,
    ) -> Result<Option<i64>> {
        let mut witnesses = HashMap::new();
        for receipt in candidates {
            let shard = receipt.header.shard;
            if witnesses.contains_key(&shard) {
                continue;
            }
            let Ok(witness) = self.retirement_witness(pool, receipt).await else {
                continue;
            };
            witnesses.insert(shard, witness);
            if !RetiredFragment::recoverable(&row.header, witnesses.keys()) {
                continue;
            }
            self.refresh_retirement_witnesses(pool, &mut witnesses)
                .await;
            if RetiredFragment::recoverable(&row.header, witnesses.keys()) {
                let until = crate::model::storage_repair::delete_deadline();
                let proofs = witnesses.into_values().map(|w| w.proof).collect::<Vec<_>>();
                let claimed = self
                    .payloads
                    .claim_retirement(&self.secrets.credential_key, &row.header, token, &proofs)
                    .await?;
                return Ok(claimed.then_some(until));
            }
        }
        Ok(None)
    }

    async fn reconcile_missing_retirement(
        &self,
        header: &Header,
        token: Uuid,
        pool: &super::transport::Pool,
    ) -> Result<bool> {
        let snapshot = self.snapshot(header.cluster).await?;
        let target = snapshot
            .targets
            .iter()
            .find(|t| t.device.media_id == header.media)
            .context("retired storage is unavailable")?;
        let stat = self.sign(
            &snapshot,
            target,
            Action::Stat {
                header: header.clone(),
                verify: false,
            },
            None,
        )?;
        if !matches!(
            pool.state(&stat).await?,
            crate::model::storage_transfer::FragmentState::Missing
        ) {
            return Ok(false);
        }
        self.payloads
            .confirm_missing_retirement(header, token)
            .await
    }

    pub async fn reclaim(
        &self,
        namespace: Uuid,
        operation: Uuid,
        area: Area,
        pool: &super::transport::Pool,
    ) -> Result<bool> {
        let value = self.payloads.get(operation).await?;
        ensure!(
            value.intent.namespace == namespace && value.intent.area == area,
            "cleanup belongs to another physical payload"
        );
        // A cancelled local caller may still be releasing the lease for this operation.
        let interrupted: Vec<_> = self
            .releasing
            .lock()
            .unwrap()
            .values()
            .filter(|lease| lease.operation == operation)
            .cloned()
            .collect();
        for lease in interrupted {
            self.payloads.release_collection(&lease).await?;
        }
        let mut run = CollectionRun {
            control: self,
            lease: CollectionLease {
                operation,
                token: Uuid::now_v7(),
                retry_at: 0,
            },
            released: false,
        };
        // Sample before claiming so no issued delete grant can outlive its database lease.
        let delete_until = crate::model::storage_repair::delete_deadline();
        let (rows, lease) = match self
            .payloads
            .claim_collection_page(operation, run.lease.token)
            .await
        {
            Ok(CollectionPage::Ready(rows, lease)) => (rows, lease),
            Ok(CollectionPage::Complete) => {
                run.released = true;
                return Ok(true);
            }
            Ok(CollectionPage::Pending) => {
                run.released = true;
                return Ok(false);
            }
            Err(error)
                if matches!(
                    error.downcast_ref::<crate::model::Error>(),
                    Some(crate::model::Error::OperationAborted)
                ) =>
            {
                run.released = true;
                return Ok(false);
            }
            Err(error) => return Err(error),
        };
        run.lease = lease;
        let lease = &run.lease;
        let remove = self.remove_collection_page(
            value.intent.cluster,
            operation,
            lease.token,
            delete_until,
            rows,
            pool,
        );
        let keep_lease = async {
            let interval = CollectionLease::DURATION / 3;
            loop {
                tokio::time::sleep(interval).await;
                let renewed = tokio::time::timeout(interval, self.payloads.renew_collection(lease))
                    .await
                    .context("storage collection lease renewal timed out")??;
                if !renewed {
                    return Ok(false);
                }
            }
        };
        let result = tokio::select! {
            result = remove => result,
            stopped = keep_lease => stopped,
        };
        self.payloads.release_collection(lease).await?;
        run.released = true;
        result
    }

    async fn remove_collection_page(
        &self,
        cluster: Uuid,
        operation: Uuid,
        token: Uuid,
        delete_until: i64,
        rows: Vec<RetiredFragment>,
        pool: &super::transport::Pool,
    ) -> Result<bool> {
        let mut media = HashMap::<_, Vec<_>>::new();
        for row in rows {
            media.entry(row.header.media).or_default().push(row);
        }
        use futures_util::StreamExt;
        let groups = futures_util::stream::iter(media).map(|(media, rows)| {
            async move {
                let expected = rows.len();
                let mut removed = Vec::new();
                let mut confirmed = 0;
                let outcome: Result<()> = async {
                    for row in rows {
                        let id = row.header.fragment;
                        let until = if let Some(candidates) = &row.witnesses {
                            let verified = self.verify_retirement(&row, candidates, token, pool).await;
                            if let Ok(Some(until)) = verified {
                                until
                            } else {
                                if let Err(error) = verified {
                                    tracing::warn!(%operation, %id, %error, "storage fragment retirement will retry");
                                }
                                // A previous grant may have removed the file before its receipt was recorded.
                                match self.reconcile_missing_retirement(&row.header, token, pool).await {
                                    Ok(true) => confirmed += 1,
                                    Ok(false) => (),
                                    Err(error) => tracing::warn!(%operation, %id, %error, "retired storage inspection will retry"),
                                }
                                continue;
                            }
                        } else { delete_until };
                        let snapshot = self.snapshot(cluster).await?;
                        let target = snapshot.targets.iter().find(|t| t.device.media_id == media)
                            .context("storage cleanup target is unavailable")?;
                        let action = match row.receipt {
                            Some(receipt) => Action::Remove { receipt, quarantine: true },
                            None => Action::Discard { header: row.header },
                        };
                        let destination = self.sign_until(&snapshot, target, action, None, until)?;
                        match pool.remove(&destination).await {
                            Ok(()) if row.witnesses.is_some() => {
                                self.payloads.removed(operation, &[id]).await?;
                                confirmed += 1;
                            }
                            Ok(()) => removed.push(id),
                            Err(error) if error.downcast_ref::<tonic::Status>().is_some_and(|s|
                                matches!(s.code(), tonic::Code::DataLoss | tonic::Code::FailedPrecondition | tonic::Code::NotFound)
                            ) => tracing::warn!(%operation, %media, %id, %error, "storage fragment cleanup will retry"),
                            Err(error) => return Err(error),
                        }
                    }
                    Ok(())
                }.await;
                if let Err(error) = &outcome {
                    tracing::warn!(%operation, %media, %error, "storage fragment cleanup will retry");
                }
                let complete = confirmed + removed.len() == expected;
                if !removed.is_empty() {
                    self.payloads.removed(operation, &removed).await?;
                }
                Ok::<_, anyhow::Error>(complete)
            }
        }).buffer_unordered(4);
        futures_util::pin_mut!(groups);
        let mut complete = true;
        while let Some(result) = groups.next().await {
            complete &= result?;
        }
        Ok(complete && self.payloads.collection_complete(operation).await?)
    }

    fn sign(
        &self,
        snapshot: &Snapshot,
        target: &Target,
        action: Action,
        previous: Option<&Grant>,
    ) -> Result<Destination> {
        self.sign_until(snapshot, target, action, previous, i64::MAX)
    }

    fn sign_until(
        &self,
        snapshot: &Snapshot,
        target: &Target,
        action: Action,
        previous: Option<&Grant>,
        limit: i64,
    ) -> Result<Destination> {
        let run = target.run.context("storage node is offline")?;
        let now = chrono::Utc::now().timestamp();
        let expires = (now + 60)
            .min(target.expires / 1_000_000)
            .min(limit / 1_000_000);
        ensure!(
            expires > now + 5 && target.credential.is_some(),
            "storage node lease is expiring"
        );
        let manifest = &snapshot.cluster.manifest;
        let mut revision = manifest.revision as u64;
        if let Action::Read { receipt, .. } | Action::Check { receipt } = &action
            && previous.is_none()
        {
            let member = manifest
                .members
                .iter()
                .find(|m| m.media_id == target.device.media_id)
                .context("storage member is missing")?;
            ensure!(member.state != "paused", "storage member is paused");
            // An unrelated topology edit must not interrupt reads from the last acknowledged layout.
            if let Some(announced) = &target.device.announcement.manifest {
                ensure!(
                    announced.takeover_epoch == manifest.takeover_epoch
                        && announced.deployment_id == manifest.deployment_id,
                    "storage read membership is stale"
                );
                revision =
                    revision.min((announced.revision as u64).max(receipt.header.layout_revision));
            }
        }
        let grant = Grant {
            id: previous.map_or_else(Uuid::now_v7, |grant| grant.id),
            deployment: manifest.deployment_id,
            node: target.device.node_id,
            media: target.device.media_id,
            boot: run.boot,
            fence: run.fence,
            cluster: manifest.cluster_id,
            takeover_epoch: manifest.takeover_epoch,
            manifest_revision: previous.map_or(revision, |grant| grant.manifest_revision),
            issued: now,
            expires,
            action,
        };
        if let Some(previous) = previous {
            previous.renewal(&grant)?;
        }
        Ok(Destination {
            url: target.device.announcement.topology.url.clone(),
            authorization: SignedGrant::sign(grant, &self.secrets.credential_key, manifest)?,
        })
    }

    pub async fn renew(&self, signed: &SignedGrant) -> Result<SignedGrant> {
        self.renew_until(signed, i64::MAX).await
    }

    async fn renew_until(&self, signed: &SignedGrant, expires: i64) -> Result<SignedGrant> {
        let grant = &signed.grant;
        ensure!(
            matches!(grant.action, Action::Read { .. })
                || grant.expires > chrono::Utc::now().timestamp(),
            "storage authority expired"
        );
        let snapshot = self
            .snapshot_since(grant.cluster, grant.manifest_revision)
            .await?;
        signed.verify(&snapshot.cluster.manifest)?;
        if let Action::Stat {
            header,
            verify: true,
        } = &grant.action
        {
            let window = self
                .payloads
                .backup_read_window(header.operation, header.sequence, until())
                .await?;
            ensure!(
                window.repair_candidates.contains(header),
                "repair candidate is no longer pending"
            );
            let target = snapshot
                .targets
                .iter()
                .find(|t| t.device.media_id == grant.media)
                .context("candidate storage is unavailable")?;
            return Ok(self
                .sign_until(
                    &snapshot,
                    target,
                    grant.action.clone(),
                    Some(grant),
                    expires,
                )?
                .authorization);
        }
        let (header, writing) = match &grant.action {
            Action::Write { header } => (header, true),
            Action::Read { receipt, .. } | Action::Check { receipt } => (&receipt.header, false),
            _ => anyhow::bail!("this storage action cannot be renewed"),
        };
        let archived = if writing {
            None
        } else {
            self.payloads
                .resume_repair(header.fragment, until())
                .await?
        };
        let rows = if let Some(archived) = archived {
            vec![archived]
        } else if writing {
            self.payloads
                .write_window(header.operation, header.sequence, 1, until())
                .await?
        } else {
            self.payloads
                .resume_read(header.operation, header.sequence, 1, until())
                .await?
        };
        ensure!(
            rows.len() <= BATCH_LIMIT,
            "storage mapping exceeds its window"
        );
        let mapping = rows
            .iter()
            .find(|mapping| mapping.header.fragment == header.fragment)
            .context("storage fragment is no longer protected")?;
        let mut actual: Header = mapping.header.clone();
        if writing && header.digest == [0; 32] {
            actual.digest = [0; 32];
        }
        ensure!(actual == *header, "storage renewal changed its fragment");
        if let Action::Read { receipt, .. } | Action::Check { receipt } = &grant.action {
            ensure!(
                mapping.receipt.as_ref() == Some(receipt),
                "storage receipt was replaced"
            );
        }
        let target = snapshot
            .targets
            .iter()
            .find(|target| target.device.media_id == grant.media)
            .context("storage target is unavailable")?;
        Ok(self
            .sign_until(
                &snapshot,
                target,
                grant.action.clone(),
                Some(grant),
                expires,
            )?
            .authorization)
    }
}

fn unwritable_backup(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::FailedPrecondition
        && status.message() == crate::model::storage_transfer::UNWRITABLE_BACKUP_FRAGMENT
}

fn confirmed_copy_failure(error: &anyhow::Error) -> bool {
    if matches!(error.downcast_ref::<BackupIo>(), Some(BackupIo::Target)) {
        error
            .downcast_ref::<tonic::Status>()
            .is_some_and(unwritable_backup)
    } else {
        super::replication::fragment_loss(error)
    }
}

fn copied(result: Result<()>, last_failure: &mut Option<anyhow::Error>) -> Result<bool> {
    let Err(error) = result else { return Ok(true) };
    // Recheck the destination on the next attempt before sending bytes from another source.
    if matches!(error.downcast_ref::<BackupIo>(), Some(BackupIo::Target)) {
        return Err(error);
    }
    // A missing alternate cannot settle a transfer whose outcome is still unknown.
    if last_failure.is_none() || !confirmed_copy_failure(&error) {
        *last_failure = Some(error);
    }
    Ok(false)
}

pub(super) fn missing_backup_evidence(error: &anyhow::Error) -> bool {
    error.downcast_ref::<tonic::Status>().is_some_and(|s| {
        s.code() == tonic::Code::FailedPrecondition
            && s.message() == crate::model::storage_transfer::MISSING_BACKUP_EVIDENCE
    })
}

pub(super) fn unusable_backup_evidence(error: &anyhow::Error) -> bool {
    use crate::model::storage_transfer::{
        INVALID_BACKUP_EVIDENCE, MISSING_BACKUP_EVIDENCE, UNWRITABLE_BACKUP_EVIDENCE,
    };
    error.downcast_ref::<tonic::Status>().is_some_and(|s| {
        s.code() == tonic::Code::FailedPrecondition
            && matches!(
                s.message(),
                INVALID_BACKUP_EVIDENCE | MISSING_BACKUP_EVIDENCE | UNWRITABLE_BACKUP_EVIDENCE
            )
    })
}

fn backup_primary_source(candidate: &Receipt, expected: &Receipt) -> bool {
    let a = &candidate.header;
    let b = &expected.header;
    a.operation == b.operation
        && a.namespace == b.namespace
        && a.cluster == b.cluster
        && a.area == b.area
        && a.payload == b.payload
        && a.sequence == b.sequence
        && a.offset == b.offset
        && a.length == b.length
        && a.total == b.total
        && a.layout == b.layout
        && a.shard_bytes == b.shard_bytes
        && if a.shard == b.shard {
            a.digest == b.digest && candidate.root == expected.root
        } else {
            b.layout.parity_shards > 0 && a.shard < b.layout.data_shards + b.layout.parity_shards
        }
}

struct DiscardRenewal<'a> {
    control: &'a Control,
    item: crate::model::storage_backup::Discard,
    slot: Uuid,
    media: Uuid,
    expires: std::sync::atomic::AtomicI64,
}

#[async_trait::async_trait]
impl super::transport::Renewal for DiscardRenewal<'_> {
    async fn renew(&self, signed: &SignedGrant) -> Result<SignedGrant> {
        use std::sync::atomic::Ordering;
        let g = &signed.grant;
        let snap = self
            .control
            .snapshot_since(self.item.receipt.header.cluster, g.manifest_revision)
            .await?;
        signed.verify(&snap.cluster.manifest)?;
        ensure!(
            g.media == self.media
                && g.expires > chrono::Utc::now().timestamp()
                && matches!(&g.action, Action::BackupCheck { receipt, verify_since: None, .. } if receipt == &self.item.receipt),
            "verification grant differs from the active backup discard"
        );
        let mut item = self.item.clone();
        item.expires = self.expires.load(Ordering::Relaxed);
        let expires = self
            .control
            .payloads
            .renew_discard_witness(&item, self.slot, self.media)
            .await?;
        self.expires.store(expires, Ordering::Relaxed);
        let target = snap
            .targets
            .iter()
            .find(|t| t.device.media_id == self.media)
            .context("backup witness is offline")?;
        Ok(self
            .control
            .sign_until(&snap, target, g.action.clone(), Some(g), expires)?
            .authorization)
    }
}

struct MoveRenewal {
    token: Option<Uuid>,
    read_media: Uuid,
    retained_slot: Option<Uuid>,
    control: Arc<Control>,
    job: crate::model::storage_cluster::MemberMove,
    receipt: crate::model::storage_payload::Receipt,
}
impl MoveRenewal {
    async fn lease(&self) -> Result<i64> {
        let expires = until();
        if let Some(token) = self.token {
            ensure!(
                self.control
                    .clusters
                    .renew_move_copy(self.job.id, token)
                    .await?,
                "backup move ownership expired"
            );
        }
        let live = if let Some(slot) = self.retained_slot {
            self.control
                .clusters
                .retained_backups(self.job.id, slot, &self.receipt, Some(self.read_media))
                .await?
                .contains(&self.read_media)
        } else {
            self.control
                .clusters
                .move_live(self.job.id, self.job.source, self.job.target)
                .await?
        };
        ensure!(live, "backup move lease is no longer active");
        Ok(expires)
    }
}

#[async_trait::async_trait]
impl super::transport::Renewal for MoveRenewal {
    async fn report_damage(
        &self,
        report: &crate::model::storage_transfer::ReadDamage,
    ) -> Result<()> {
        self.control.read_damage(report).await
    }
    async fn renew(&self, signed: &SignedGrant) -> Result<SignedGrant> {
        let g = &signed.grant;
        let snap = self.control.snapshot(self.job.cluster).await?;
        signed.verify(&snap.cluster.manifest)?;
        let expires = self.lease().await?;
        if let Action::Read {
            receipt,
            offset: 0,
            length,
        } = &g.action
        {
            ensure!(
                backup_primary_source(receipt, &self.receipt)
                    && *length == receipt.header.shard_bytes,
                "primary source differs from the backup being moved"
            );
            // An unused primary grant may age out while earlier shards are streaming.
            // Reopen only against the live move, current mapping and storage session.
            return self.control.renew_until(signed, expires).await;
        }
        ensure!(
            g.expires > chrono::Utc::now().timestamp(),
            "backup move grant expired"
        );
        ensure!(
            matches!(&g.action,Action::BackupRead{receipt,offset:0,length} if g.media==self.read_media && receipt==&self.receipt && *length==receipt.header.shard_bytes)
                || matches!(&g.action,Action::Backup{header,..} if g.media==self.job.target && *header==self.receipt.header)
                || matches!(&g.action,Action::BackupCheck{receipt,verify_since:None,..} if g.media==self.job.target && receipt==&self.receipt),
            "backup grant differs from the active move"
        );
        let target = snap
            .targets
            .iter()
            .find(|t| t.device.media_id == g.media)
            .context("backup move member is offline")?;
        Ok(self
            .control
            .sign_until(&snap, target, g.action.clone(), Some(g), expires)?
            .authorization)
    }
}

#[async_trait::async_trait]
impl super::transport::Renewal for Control {
    async fn report_damage(
        &self,
        report: &crate::model::storage_transfer::ReadDamage,
    ) -> Result<()> {
        self.read_damage(report).await
    }
    async fn renew(&self, grant: &SignedGrant) -> Result<SignedGrant> {
        Control::renew(self, grant).await
    }
}
