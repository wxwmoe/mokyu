use super::{NodeContext, reads, resources::Grant};
use crate::{model::node_work as work, rpc::wire};
use anyhow::{Context, Result, ensure};
use object_store::{ObjectStoreExt, path::Path};
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;
use uuid::Uuid;

mod sweep;

pub(crate) struct Worker {
    node: Arc<NodeContext>,
    cache: reads::Cache,
    reader: super::body::Reader,
    writes: super::writes::Writes,
}

impl Worker {
    pub(crate) fn new(node: Arc<NodeContext>) -> Result<Self> {
        let mut reads = reads::Reads::new(node.clone())?;
        reads.reader.background = true;
        let mut reader = super::body::Reader::new(&node)?;
        reader.background = true;
        Ok(Self {
            writes: super::writes::Writes::new(Arc::new(reads))?,
            reader,
            cache: reads::Cache::for_node(&node),
            node,
        })
    }

    #[cfg(test)]
    pub(crate) async fn block_reads(&self) -> Result<tokio::sync::OwnedSemaphorePermit> {
        let count = self
            .node
            .budget
            .get()
            .context("node budget missing")?
            .storage_read_slots;
        Ok(self
            .reader
            .io
            .clone()
            .acquire_many_owned(count as u32)
            .await?)
    }

    // Limit how long continuous foreground traffic can defer one upload.
    async fn upload_turn(
        &self,
        mut started: u64,
        state: &mut tokio::sync::watch::Receiver<super::State>,
    ) -> Result<Option<u64>> {
        let deadline = Instant::now() + Duration::from_secs(25);
        loop {
            tokio::select! {
                _ = self.node.relay_upload_turn.notified() => return Ok(None),
                _ = tokio::time::sleep_until(deadline) => return Ok(None),
                _ = tokio::time::sleep(Duration::from_millis(750)) => {
                    let (current, active) = self.node.statistics.data_activity();
                    if active == 0 && current == started {
                        return Ok(Some(current));
                    }
                    if self.writes.upload_cache_near_limit() {
                        return Ok(None);
                    }
                    started = current;
                }
                changed = state.changed() => {
                    changed?;
                    let current = state.borrow_and_update();
                    if current.phase != super::Phase::Ready {
                        return Ok(None);
                    }
                }
            }
        }
    }

    async fn drain(
        &self,
        class: u32,
        state: &mut tokio::sync::watch::Receiver<super::State>,
    ) -> Result<()> {
        let snapshot = self.node.background_snapshot()?;
        let pace = class == 2
            && state.borrow().deployment_mode.as_deref() == Some("single_control")
            && matches!(self.node.client.identity.role.as_str(), "data" | "node");
        let mut quiet = None;
        let mut follow_cleanup = false;
        let mut completion = None;
        let mut fills = Vec::new();
        let mut previous = Vec::<Arc<Grant>>::new();
        let mut upload_resources = None;
        loop {
            let mut maximum = work::MAX_ITEMS;
            let cleanup_turn = std::mem::take(&mut follow_cleanup);
            let pressure = pace && self.writes.upload_cache_near_limit();
            if pace && !cleanup_turn {
                let (started, active) = self.node.statistics.data_activity();
                if active != 0 || quiet != Some(started) {
                    upload_resources.take();
                    if !pressure && previous.is_empty() {
                        quiet = self.upload_turn(started, state).await?;
                        snapshot.lease.check()?;
                    } else if !pressure {
                        // Settle the completed work before yielding to foreground requests.
                        maximum = 0;
                    }
                }
            }
            if class == 2 && maximum != 0 && upload_resources.is_none() {
                // A full pending cache must be able to drain while foreground PUTs use their slots.
                let spare = if pressure {
                    self.writes.spare_upload_memory()
                } else {
                    None
                };
                if previous.is_empty() {
                    let memory = Arc::new(match spare {
                        Some(permit) => permit,
                        None => self.writes.slots.clone().acquire_owned().await?,
                    });
                    let io = Arc::new(self.writes.io.clone().acquire_owned().await?);
                    upload_resources = Some((memory, io));
                } else if let Some(memory) =
                    spare.or_else(|| self.writes.slots.clone().try_acquire_owned().ok())
                    && let Ok(io) = self.writes.io.clone().try_acquire_owned()
                {
                    upload_resources = Some((Arc::new(memory), Arc::new(io)));
                } else {
                    // Release completed backend work before waiting for new local capacity.
                    maximum = 0;
                }
            }
            #[cfg(feature = "fault-injection")]
            if class == 2 && completion.is_none() && maximum != 0 {
                crate::faults::point("node-cache-before-claim").await;
            }
            let held = self.cache.snapshot();
            let operation = Uuid::now_v7();
            let offer = if class == 2 && maximum != 0 && !self.node.stopping() {
                self.node.offer_cached_upload().await
            } else {
                None
            };
            let input = wire::WorkRequest {
                cached_upload: offer
                    .as_ref()
                    .map(|(value, _)| serde_json::to_vec(value))
                    .transpose()?,
                transfer_memory_mib: self
                    .node
                    .budget
                    .get()
                    .map(|budget| budget.pack_memory_units),
                run: Some(snapshot.lease.run.clone()),
                operation_id: operation.to_string(),
                completion_json: completion
                    .take()
                    .map(|value: work::Completion| serde_json::to_vec(&value))
                    .transpose()?,
                class,
                max_items: maximum as u32,
                cached: reads::cached(&held),
            };
            let (reply, started) = loop {
                snapshot.lease.check()?;
                for grant in &previous {
                    grant.check()?;
                }
                let started = Instant::now();
                match self.node.client.exchange_work(input.clone()).await {
                    Ok(reply) => break (reply, started),
                    Err(error) if crate::rpc::client::retryable(&error) => {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                    Err(error) => return Err(error.into()),
                }
            };
            previous.clear();
            ensure!(
                reply.operation_id == operation.to_string(),
                "work identity differs"
            );
            snapshot.lease.check()?;
            let materials = self.cache.apply(
                self.node.client.identity.deployment_id,
                held,
                reply.materials,
            )?;
            crate::storage::cache::publish_fills(std::mem::take(&mut fills));
            if let Some((offer, _)) = &offer {
                if reply.revisit_cache {
                    let wake = self.node.upload_work.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_secs(3)).await;
                        wake.notify_one();
                    });
                } else if reply.plan_json.is_none()
                    && self.reader.files.forget_upload_offer(offer.location)
                {
                    // Several completed files can share a single wakeup. Skip stale offers.
                    upload_resources.take();
                    continue;
                }
            }
            let Some(json) = reply.plan_json else {
                if maximum == 0 || reply.check_again {
                    // One control-only cleanup can share the current upload turn.
                    follow_cleanup = pace && maximum != 0 && reply.check_again && !cleanup_turn;
                    upload_resources.take();
                    continue;
                }
                return Ok(());
            };
            let plan: work::Plan = serde_json::from_slice(&json)?;
            let conversion_slot = match &plan {
                work::Plan::ConvertRaw {
                    storage,
                    sealed: false,
                    ..
                } if materials
                    .get(&(wire::MaterialType::Storage as i32, storage.to_string()))
                    .is_some_and(|material| material.balanced_uploads) =>
                {
                    upload_resources.take().map(|(slot, _)| slot)
                }
                _ => None,
            };
            if !matches!(plan, work::Plan::UploadRaw { .. }) {
                upload_resources.take();
            }
            let grants = self
                .node
                .resources
                .adopt(&snapshot.lease, &reply.grants, started)?;
            ensure!(
                grants.len() == 1
                    && grants[0].reference.r#type == wire::GrantType::TaskWork as i32
                    && grants[0].storage == plan.storage(),
                "work protection is missing"
            );
            let future = async {
                if let work::Plan::Mirror { .. } = &plan {
                    let assignment = serde_json::from_slice(
                        reply
                            .external_connection_json
                            .as_deref()
                            .context("origin assignment missing")?,
                    )?;
                    let outcome = self.writes.mirror(operation, &assignment).await?;
                    return Ok(work::Completion {
                        operation,
                        outcomes: vec![outcome],
                    });
                }
                if let work::Plan::ExternalTest(test) = &plan {
                    let connection = serde_json::from_slice(
                        reply
                            .external_connection_json
                            .as_deref()
                            .context("external connection missing")?,
                    )?;
                    let _io = self.reader.io.clone().acquire_owned().await?;
                    let report =
                        crate::storage::external_test::execute(test.clone(), &connection).await?;
                    return Ok(work::Completion {
                        operation,
                        outcomes: vec![work::Outcome::ExternalTest(report)],
                    });
                }
                if let work::Plan::ExternalTransfer(transfer) = &plan {
                    let connections =
                        serde_json::from_slice::<Vec<crate::model::external::Snapshot>>(
                            reply
                                .external_connection_json
                                .as_deref()
                                .context("external connections missing")?,
                        )?;
                    let outcome = match self
                        .writes
                        .external_transfer(operation, transfer, &connections)
                        .await
                    {
                        Ok(outcome) => work::Outcome::ExternalTransfer(outcome),
                        Err(error)
                            if error.downcast_ref::<s3s::S3Error>().is_some_and(|error| {
                                matches!(
                                    error.code(),
                                    s3s::S3ErrorCode::AccessDenied
                                        | s3s::S3ErrorCode::InvalidAccessKeyId
                                        | s3s::S3ErrorCode::SignatureDoesNotMatch
                                        | s3s::S3ErrorCode::NotImplemented
                                )
                            }) || error.downcast_ref::<tonic::Status>().is_some_and(
                                |status| status.code() == tonic::Code::PermissionDenied,
                            ) =>
                        {
                            work::Outcome::Retry
                        }
                        Err(error) => return Err(error),
                    };
                    return Ok(work::Completion {
                        operation,
                        outcomes: vec![outcome],
                    });
                }
                let authority = crate::storage::native::store::Authority::Work {
                    client: self.node.client.clone(),
                    run: snapshot.lease.clone(),
                    grants: grants.clone(),
                    operation,
                };
                let region = self.node.config.instance.region.clone();
                let resolve =
                    |id| reads::backend(&materials, id)?.scoped(authority.clone(), region.clone());
                let backend = resolve(plan.storage().context("work storage missing")?)?;
                let outcomes = match plan {
                    work::Plan::Replicate(plan) => {
                        let result = async {
                            let _io = self.reader.acquire(&self.reader.io, 1).await?;
                            let _write = self.writes.io.clone().acquire_owned().await?;
                            let _memory = self.reader.work_memory(1024 * 1024).await?;
                            let native = backend
                                .store
                                .native
                                .as_ref()
                                .context("replica backend is not native")?;
                            Arc::new(crate::storage::native::replication::Worker::Remote {
                                client: self.node.client.clone(),
                                run: snapshot.lease.run.clone(),
                                work: operation,
                            })
                            .execute(&native.pool, &plan)
                            .await
                        }
                        .await;
                        if let Err(error) = &result {
                            tracing::debug!(%error, "native replication postponed");
                        }
                        vec![result.map(|_| work::Outcome::Replicated).or_else(retry)?]
                    }
                    work::Plan::Mirror { .. }
                    | work::Plan::ExternalTest(_)
                    | work::Plan::ExternalTransfer(_) => unreachable!(),
                    work::Plan::UploadRaw { storage, items } => {
                        #[cfg(feature = "fault-injection")]
                        crate::faults::point("node-cache-before-upload").await;
                        ensure!(
                            !items.is_empty() && items.len() <= work::MAX_ITEMS,
                            "invalid cache upload batch"
                        );
                        let (memory, io) = upload_resources
                            .as_ref()
                            .context("cache upload resources missing")?
                            .clone();
                        let mut outcomes = Vec::with_capacity(items.len());
                        for item in items {
                            if item.original_node.is_some() {
                                tracing::info!(target: "mokyu::s3::upload", source=%item.source.location_id, task=%item.task, "claimed cached upload");
                            }
                            ensure!(
                                item.source.storage_id == storage,
                                "cache upload storage differs"
                            );
                            snapshot.lease.check()?;
                            for grant in &grants {
                                grant.check()?;
                            }
                            let upload = self.writes.flush_raw(
                                &backend,
                                &item,
                                operation,
                                &snapshot.lease.run,
                                memory.clone(),
                                io.clone(),
                                grants.clone(),
                            );
                            let result = crate::storage::relay::cache::SOURCE
                                .scope(
                                    crate::storage::relay::cache::Context::pending(&item.source),
                                    upload,
                                )
                                .await;
                            let outcome = result.or_else(retry)?;
                            if item.original_node.is_some()
                                && matches!(
                                    outcome,
                                    work::Outcome::Uploaded | work::Outcome::CacheLost
                                )
                            {
                                self.reader
                                    .files
                                    .forget_upload_offer(item.source.location_id);
                            }
                            let handoff = matches!(outcome, work::Outcome::HandedOff);
                            outcomes.push(outcome);
                            if handoff && self.node.stopping() {
                                break;
                            }
                        }
                        outcomes
                    }
                    work::Plan::ConvertRaw {
                        original_node,
                        source,
                        write,
                        etag,
                        checksums,
                        sealed,
                        part,
                        ..
                    } => {
                        let result = if sealed {
                            Ok(())
                        } else {
                            if original_node.is_some() {
                                ensure!(
                                    offer.as_ref().is_some_and(|(file, _)| {
                                        file.source == source.id
                                            && file.location == source.location_id
                                            && source.digest.as_deref() == Some(&file.digest[..])
                                    }),
                                    "conversion source differs from the cached file"
                                );
                                self.reader.files.forget_upload_offer(source.location_id);
                                tracing::debug!(source=%source.id, "converting cached source");
                            }
                            Box::pin(self.writes.convert(
                                write,
                                original_node.is_some(),
                                source,
                                etag,
                                checksums,
                                part,
                                conversion_slot,
                            ))
                            .await
                        };
                        if let Err(error) = &result {
                            tracing::debug!(%error, "raw conversion postponed");
                        }
                        vec![result.map(|_| work::Outcome::Converted).or_else(retry)?]
                    }
                    work::Plan::Migrate {
                        write,
                        size,
                        sealed,
                        ..
                    } => {
                        let result = if sealed {
                            Ok(())
                        } else {
                            Box::pin(self.writes.migrate(write, size)).await
                        };
                        if let Err(error) = &result {
                            tracing::debug!(%error, "storage migration postponed");
                        }
                        vec![result.map(|_| work::Outcome::Migrated).or_else(retry)?]
                    }
                    work::Plan::ScanTransfer(plan) => {
                        let result = self.reader.scan_transfer(&backend, &plan).await;
                        #[cfg(feature = "fault-injection")]
                        crate::faults::point("node-transfer-scanned").await;
                        vec![result.map(work::Outcome::Scanned).or_else(retry)?]
                    }
                    work::Plan::Tier { work, .. } => {
                        let performed = async {
                            fn site<'a>(
                                b: &'a super::body::Backend,
                                s: &crate::model::PhysicalSource,
                            ) -> Result<crate::storage::tiering::Site<'a>>
                            {
                                crate::storage::tiering::Site::new(
                                    s,
                                    b.store.backend.clone(),
                                    b.store.streaming.as_ref(),
                                    b.store.multipart.as_deref(),
                                    b.store.native.as_deref(),
                                )
                            }
                            let source = resolve(work.source().storage()?)?;
                            let target =
                                work.target().map(|v| resolve(v.storage()?)).transpose()?;
                            let memory = self.reader.work_memory(work.memory()?).await?;
                            let _io = self.reader.acquire(&self.reader.io, 1).await?;
                            source.store.verify().await?;
                            if let Some(b) = &target {
                                b.store.verify().await?;
                            }
                            crate::storage::tiering::execute(
                                &work,
                                site(&source, work.source())?,
                                target
                                    .as_ref()
                                    .zip(work.target())
                                    .map(|(b, v)| site(b, v))
                                    .transpose()?,
                                Arc::new(reads::keys(&materials)?),
                                self.reader.pool.clone(),
                                self.reader.cpu.clone(),
                                memory,
                            )
                            .await
                        }
                        .await;
                        #[cfg(feature = "fault-injection")]
                        {
                            if let Ok(outcome) = &performed {
                                outcome.boundary().await;
                            }
                            crate::faults::point("tier-before-receipt").await;
                        }
                        if let Err(error) = &performed {
                            tracing::debug!(%error,"tier work postponed");
                        }
                        vec![
                            performed
                                .map(|result| work::Outcome::Tier(Box::new(result)))
                                .or_else(retry)?,
                        ]
                    }
                    work::Plan::RawTransfer { transfer, .. } => {
                        let source = resolve(transfer.input.storage()?)?;
                        let keys = Arc::new(reads::keys(&materials)?);
                        let result = self
                            .reader
                            .copy_raw_transfer(source, backend, keys, &transfer, |progress| {
                                let lease = &snapshot.lease;
                                let grants = &grants;
                                let client = &self.node.client;
                                async move {
                                    let input = wire::TransferCheckpointRequest {
                                        run: Some(lease.run.clone()),
                                        operation_id: operation.to_string(),
                                        progress_json: serde_json::to_vec(&progress)?,
                                    };
                                    loop {
                                        lease.check()?;
                                        for grant in grants {
                                            grant.check()?;
                                        }
                                        match client.checkpoint_transfer(input.clone()).await {
                                            Ok(_) => return Ok(()),
                                            Err(error) if crate::rpc::client::retryable(&error) => {
                                                tokio::time::sleep(Duration::from_secs(1)).await
                                            }
                                            Err(error) => return Err(error.into()),
                                        }
                                    }
                                }
                            })
                            .await;
                        vec![match result {
                            Ok((digest, candidates)) => {
                                fills.extend(candidates);
                                work::Outcome::Transferred { digest }
                            }
                            Err(error) => retry(error)?,
                        }]
                    }
                    work::Plan::CopyTransfer {
                        transfer, batch, ..
                    } => {
                        let source = resolve(transfer.input.storage()?)?;
                        let keys = Arc::new(reads::keys(&materials)?);
                        let result = self
                            .reader
                            .copy_transfer(source, backend, keys, &transfer, *batch)
                            .await;
                        #[cfg(feature = "fault-injection")]
                        crate::faults::point("node-transfer-written").await;
                        vec![match result {
                            Ok((encoded, candidates)) => {
                                fills.extend(candidates);
                                work::Outcome::Packed(encoded)
                            }
                            Err(error) => retry(error)?,
                        }]
                    }
                    work::Plan::HashRaw { storage, items } => {
                        ensure!(items.len() <= work::MAX_ITEMS, "invalid raw hash batch");
                        let count = items.len();
                        let hashing = async {
                            let mut outcomes = Vec::with_capacity(count);
                            for item in items {
                                ensure!(item.source.storage_id == storage, "raw storage differs");
                                snapshot.lease.check()?;
                                for grant in &grants {
                                    grant.check()?;
                                }
                                let (outcome, candidates) =
                                    self.reader.hash_raw(&backend, item).await.or_else(
                                        |error| retry(error).map(|outcome| (outcome, Vec::new())),
                                    )?;
                                fills.extend(candidates);
                                outcomes.push(outcome);
                            }
                            #[cfg(feature = "fault-injection")]
                            crate::faults::point("node-raw-hashed").await;
                            Ok::<_, anyhow::Error>(outcomes)
                        };
                        hashing
                            .await
                            .or_else(|error| retry(error).map(|value| vec![value; count]))?
                    }
                    work::Plan::Collect {
                        items,
                        delete_before,
                        ..
                    } => {
                        ensure!(items.len() <= work::MAX_ITEMS, "invalid work size");
                        let _io = self.reader.acquire(&self.reader.io, 1).await?;
                        if !items.is_empty() {
                            backend.store.ensure_verified().await?;
                        }
                        let mut outcomes = Vec::with_capacity(items.len());
                        let mut items = items.into_iter().peekable();
                        let check = || -> Result<()> {
                            snapshot.lease.check()?;
                            for grant in &grants {
                                grant.check()?;
                            }
                            Ok(())
                        };
                        while let Some(item) = items.next() {
                            check()?;
                            let known_chunk_or_pack = |item: &work::Deletion| {
                                !item.inspect_age
                                    && matches!(
                                        item.source,
                                        work::Physical::Chunk | work::Physical::Pack
                                    )
                            };
                            if let Some(remote) = &backend.store.streaming
                                && known_chunk_or_pack(&item)
                            {
                                let path = |x: &work::Deletion| {
                                    if x.source.packed() {
                                        crate::storage::location::Layout::S3.pack(x.location)
                                    } else {
                                        crate::storage::location::Layout::S3.chunk(x.location)
                                    }
                                };
                                let mut paths = vec![path(&item)];
                                while paths.len() < crate::storage::DELETE_BATCH {
                                    let Some(next) = items.next_if(&known_chunk_or_pack) else {
                                        break;
                                    };
                                    paths.push(path(&next));
                                }
                                let mut operation = self.node.io.delete.begin();
                                let results = remote.delete_files(&paths, &check).await.unwrap_or_else(|error| {
                                    tracing::debug!(%error, "physical deletion will be retried");
                                    vec![false; paths.len()]
                                });
                                operation.finish(results.contains(&false));
                                for deleted in results {
                                    if deleted {
                                        #[cfg(feature = "fault-injection")]
                                        crate::faults::point("node-reclaimed-storage").await;
                                        outcomes.push(work::Outcome::Deleted { stored_at: None });
                                    } else {
                                        outcomes.push(work::Outcome::Retry);
                                    }
                                }
                                continue;
                            }
                            if let work::Physical::Native { operation } = item.source {
                                let native = backend
                                    .store
                                    .native
                                    .as_ref()
                                    .context("cleanup backend is not native")?;
                                let result = native.reclaim_blocks(operation).await;
                                outcomes.push(match result {
                                    Ok(true) => work::Outcome::Deleted { stored_at: None },
                                    Ok(false) => work::Outcome::Retry,
                                    Err(error) => retry(error)?,
                                });
                                continue;
                            }
                            let path = match &item.source {
                                work::Physical::Chunk => {
                                    crate::storage::location::Layout::S3.chunk(item.location)
                                }
                                work::Physical::Pack => {
                                    crate::storage::location::Layout::S3.pack(item.location)
                                }
                                work::Physical::Raw { .. } => {
                                    crate::storage::raw::remote_path(item.location)
                                }
                                work::Physical::Staging { key } => {
                                    ensure!(
                                        crate::storage::is_fragment_key(key),
                                        "invalid staging key"
                                    );
                                    Path::parse(key)?
                                }
                                work::Physical::Native { .. } => unreachable!(),
                            };
                            let result: Result<work::Outcome> = async {
                                let stored_at = if item.inspect_age {
                                    match backend.store.backend.head(&path).await {
                                        Ok(meta) if meta.last_modified > delete_before => {
                                            return Ok(work::Outcome::Retained {
                                                stored_at: meta.last_modified,
                                            });
                                        }
                                        Ok(meta) => Some(meta.last_modified),
                                        Err(object_store::Error::NotFound { .. }) => None,
                                        Err(error) => return Err(error.into()),
                                    }
                                } else {
                                    None
                                };
                                if let work::Physical::Raw { upload } = &item.source
                                    && backend.store.native.is_none()
                                {
                                    backend
                                        .store
                                        .streaming
                                        .as_ref()
                                        .context("S3 streaming backend is missing")?
                                        .abort_pending_multipart(
                                            &path,
                                            backend
                                                .store
                                                .multipart
                                                .as_deref()
                                                .context("S3 multipart backend is missing")?,
                                            upload.as_deref(),
                                        )
                                        .await?;
                                }
                                if let Some(remote) = &backend.store.streaming
                                    && matches!(
                                        item.source,
                                        work::Physical::Chunk | work::Physical::Pack
                                    )
                                {
                                    let mut operation = self.node.io.delete.begin();
                                    let result = remote
                                        .delete_files(std::slice::from_ref(&path), &check)
                                        .await;
                                    let deleted = result.as_deref().is_ok_and(|a| a == [true]);
                                    operation.finish(!deleted);
                                    if !deleted {
                                        return Ok(work::Outcome::Retry);
                                    }
                                    #[cfg(feature = "fault-injection")]
                                    crate::faults::point("node-reclaimed-storage").await;
                                    return Ok(work::Outcome::Deleted { stored_at });
                                }
                                match backend.store.backend.delete(&path).await {
                                    Ok(()) | Err(object_store::Error::NotFound { .. }) => {
                                        #[cfg(feature = "fault-injection")]
                                        crate::faults::point("node-reclaimed-storage").await;
                                        Ok(work::Outcome::Deleted { stored_at })
                                    }
                                    Err(error) => Err(error.into()),
                                }
                            }
                            .await;
                            outcomes.push(result.unwrap_or(work::Outcome::Retry));
                        }
                        outcomes
                    }
                    work::Plan::Inspect {
                        snapshot,
                        members,
                        inspect,
                        location,
                        ..
                    } => {
                        ensure!(
                            location == snapshot.location(),
                            "inspection identity differs"
                        );
                        vec![if inspect {
                            let (result, candidates) = self
                                .reader
                                .inspect(
                                    &materials,
                                    Arc::new(reads::keys(&materials)?),
                                    *snapshot,
                                    members,
                                    crate::worker::integrity::Mode::Full,
                                    None,
                                )
                                .await?;
                            fills.extend(candidates);
                            match &result {
                                work::Outcome::Inspected { code: Some(code) }
                                    if !crate::model::source::quarantine_code(code) =>
                                {
                                    work::Outcome::Retry
                                }
                                _ => result,
                            }
                        } else {
                            work::Outcome::Inspected { code: None }
                        }]
                    }
                    work::Plan::Audit { mode, items, .. } => {
                        ensure!(
                            items.len() <= work::MAX_ITEMS
                                && mode != crate::worker::integrity::Mode::Metadata,
                            "invalid inspection plan"
                        );
                        let keys = Arc::new(reads::keys(&materials)?);
                        let count = items.len();
                        let timeout = Duration::from_secs(crate::config::seconds(
                            &backend.profile.integrity_batch_timeout,
                        )?);
                        let checking = async {
                            let mut outcomes = Vec::with_capacity(items.len());
                            for item in items {
                                snapshot.lease.check()?;
                                for grant in &grants {
                                    grant.check()?;
                                }
                                let outcome = if let Some(previous) = item.previous {
                                    previous
                                } else {
                                    let source =
                                        item.snapshot.context("inspection source is missing")?;
                                    ensure!(
                                        source.location() == item.location,
                                        "inspection identity differs"
                                    );
                                    if matches!(&source.physical, crate::model::PhysicalSource::Raw(r) if r.quarantine_code.is_some())
                                    {
                                        work::Outcome::Inspected {
                                            code: Some("source_unavailable".into()),
                                        }
                                    } else {
                                        let (outcome, candidates) = self
                                            .reader
                                            .inspect(
                                                &materials,
                                                keys.clone(),
                                                *source,
                                                item.members,
                                                mode,
                                                item.raw_pages.then_some((
                                                    &self.node,
                                                    &snapshot.lease.run,
                                                    operation,
                                                )),
                                            )
                                            .await?;
                                        fills.extend(candidates);
                                        outcome
                                    }
                                };
                                if matches!(outcome, work::Outcome::Retry) {
                                    return Ok::<_, anyhow::Error>(vec![
                                        work::Outcome::Retry;
                                        count
                                    ]);
                                }
                                outcomes.push(outcome);
                            }
                            Ok(outcomes)
                        };
                        match tokio::time::timeout(timeout, checking).await {
                            Ok(result) => result?,
                            Err(_) => vec![work::Outcome::Retry; count],
                        }
                    }
                    work::Plan::Pack { batch, .. } => {
                        let keys = Arc::new(reads::keys(&materials)?);
                        let encoding = async {
                            let (result, candidates) = self
                                .reader
                                .pack(
                                    backend,
                                    &materials,
                                    keys,
                                    *batch,
                                    authority.clone(),
                                    region.clone(),
                                )
                                .await?;
                            fills.extend(candidates);
                            #[cfg(feature = "fault-injection")]
                            crate::faults::point("node-pack-stored").await;
                            Ok::<_, anyhow::Error>(work::Outcome::Packed(result))
                        };
                        vec![encoding.await.or_else(retry)?]
                    }
                    work::Plan::Rewrite { items, .. } => {
                        ensure!(items.len() <= work::MAX_ITEMS, "invalid rewrite size");
                        let keys = Arc::new(reads::keys(&materials)?);
                        let count = items.len();
                        let encoding = async {
                            let mut outcomes = Vec::with_capacity(count);
                            for item in items {
                                snapshot.lease.check()?;
                                for grant in &grants {
                                    grant.check()?;
                                }
                                let (outcome, candidates) = self
                                    .reader
                                    .rewrite(
                                        backend.clone(),
                                        resolve(
                                            item.storage()
                                                .context("rewrite source storage missing")?,
                                        )?,
                                        keys.clone(),
                                        item,
                                    )
                                    .await?;
                                fills.extend(candidates);
                                outcomes.push(outcome);
                            }
                            #[cfg(feature = "fault-injection")]
                            crate::faults::point("node-rewrite-stored").await;
                            Ok::<_, anyhow::Error>(outcomes)
                        };
                        encoding
                            .await
                            .or_else(|error| retry(error).map(|value| vec![value; count]))?
                    }
                    work::Plan::SweepScan {
                        after,
                        limit,
                        bytes,
                        ..
                    } => {
                        vec![
                            self.scan(backend, after, limit, bytes)
                                .await
                                .or_else(retry)?,
                        ]
                    }
                    work::Plan::SweepDelete { before, items, .. } => {
                        let count = items.len();
                        self.prune(backend, before, items)
                            .await
                            .or_else(|error| retry(error).map(|value| vec![value; count]))?
                    }
                };
                if outcomes
                    .iter()
                    .any(|outcome| matches!(outcome, work::Outcome::Retry))
                {
                    fills.clear();
                }
                Ok::<_, anyhow::Error>(work::Completion {
                    operation,
                    outcomes,
                })
            };
            tokio::pin!(future);
            let mut events = self.node.subscribe();
            completion = Some(loop {
                snapshot.lease.check()?;
                for grant in &grants {
                    grant.check()?;
                }
                let deadline = grants
                    .iter()
                    .map(|grant| grant.deadline())
                    .fold(snapshot.lease.deadline(), std::cmp::min);
                tokio::select! {
                    biased;
                    _=events.changed()=>{},
                    _=tokio::time::sleep_until(deadline)=>{},
                    value=&mut future=>break value?,
                }
            });
            previous = grants.clone();
        }
    }

    pub(crate) async fn run(self) -> Result<()> {
        tokio::try_join!(self.run_class(0), self.run_class(1), self.run_class(2))?;
        Ok(())
    }

    async fn run_class(&self, class: u32) -> Result<()> {
        let mut events = self.node.subscribe();
        let mut local_upload = false;
        loop {
            let state = events.borrow_and_update().clone();
            if state.phase == super::Phase::Stopped {
                return Ok(());
            }
            if (state.work_pending || local_upload)
                && let Err(error) = crate::storage::resource_gate::PRIORITY
                    .scope(
                        if class == 2 {
                            crate::storage::resource_gate::UPLOAD
                        } else {
                            crate::storage::resource_gate::MAINTENANCE
                        },
                        self.drain(class, &mut events),
                    )
                    .await
            {
                tracing::debug!(%error,class,"background work postponed");
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
            local_upload = tokio::select! {
                changed = events.changed() => {
                    if changed.is_err() { return Ok(()); }
                    false
                }
                _ = self.node.upload_work.notified(), if class == 2 => true,
            };
        }
    }
}

pub(super) fn busy(error: &anyhow::Error) -> bool {
    error
        .chain()
        .any(|cause| cause.is::<tokio::sync::TryAcquireError>())
}

fn retry(error: anyhow::Error) -> Result<work::Outcome> {
    if busy(&error) {
        Err(error)
    } else {
        tracing::debug!(%error, "background work postponed");
        Ok(work::Outcome::Retry)
    }
}
