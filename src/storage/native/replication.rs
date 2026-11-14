use super::transport::{Pool, Renewal};
use crate::{
    model::{
        storage_native::Fill,
        storage_transfer::{Action, Completion, Destination, SignedGrant},
    },
    rpc::{client::Client, wire},
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub work: Uuid,
    pub action: Operation,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Operation {
    Window,
    Earlier {
        candidate: Uuid,
        before: Uuid,
    },
    Peers {
        target: Uuid,
        shard: u16,
        before: Uuid,
    },
    Checked {
        damaged: bool,
    },
    BackupFailure {
        check: SignedGrant,
        evidence: bool,
    },
    Derived {
        proof: crate::model::storage_repair::ShardProof,
    },
    Accept {
        receipts: Vec<Completion>,
    },
    Renew {
        grant: SignedGrant,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Reply {
    MoreEvidence,
    Peers {
        sources: Vec<Destination>,
        before: Option<Uuid>,
    },
    Derive {
        header: crate::content::fragment::Header,
        sources: Vec<Destination>,
        rate: u64,
    },
    Check {
        target: Destination,
    },
    Window {
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        check_existing: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retained_before: Option<Uuid>,
        sources: Vec<Destination>,
        targets: Vec<Destination>,
        #[serde(default)]
        rate: u64,
    },
    Accepted,
    Renewed {
        grant: SignedGrant,
    },
}

pub(crate) enum Worker {
    Remote {
        client: Arc<Client>,
        run: wire::Run,
        work: Uuid,
    },
    Local {
        control: Arc<super::control::Control>,
        plan: Fill,
    },
}

impl Worker {
    async fn request(&self, action: Operation) -> Result<Reply> {
        match self {
            Self::Local { control, plan } => control.replicate(plan, action, i64::MAX).await,
            Self::Remote { client, run, work } => {
                let reply = client
                    .storage_replicate(wire::NativeMaintenanceRequest {
                        run: Some(run.clone()),
                        input_json: serde_json::to_vec(&Request {
                            work: *work,
                            action,
                        })?,
                    })
                    .await?;
                Ok(serde_json::from_slice(&reply.result_json)?)
            }
        }
    }

    async fn peer_page(
        &self,
        header: &crate::content::fragment::Header,
        shard: u16,
        before: Uuid,
    ) -> Result<(Vec<Destination>, Option<Uuid>)> {
        let Reply::Peers {
            sources,
            before: next,
        } = self
            .request(Operation::Peers {
                target: header.fragment,
                shard,
                before,
            })
            .await?
        else {
            anyhow::bail!("missing retained peer page");
        };
        validate_sources(header, &sources)?;
        ensure!(
            sources.len() <= 32 && next.is_none_or(|v| v < before),
            "invalid retained peer page"
        );
        let mut previous = before;
        for grant in &sources {
            let (receipt, _, _) = grant
                .authorization
                .grant
                .action
                .read_range()
                .context("retained peer requires a read")?;
            ensure!(
                receipt.header.shard == shard && receipt.header.fragment < previous,
                "retained peer changed its slot or cursor"
            );
            previous = receipt.header.fragment;
        }
        Ok((sources, next))
    }

    async fn recheck_backup(&self, pool: &Pool, plan: &Fill, target: Destination) -> Result<Reply> {
        let Action::BackupCheck {
            receipt,
            verify_since: Some(_),
            ..
        } = &target.authorization.grant.action
        else {
            anyhow::bail!("backup check requires a stored receipt");
        };
        let h = &receipt.header;
        ensure!(
            plan.backup.is_some()
                && plan.repair.is_none()
                && h.operation == plan.operation
                && h.namespace == plan.storage
                && h.sequence == plan.sequence
                && h.shard == plan.shard,
            "backup check differs from its task"
        );
        match pool.check_fragment(&target, self).await {
            Ok(proof) => {
                let result = self
                    .request(Operation::Accept {
                        receipts: vec![proof],
                    })
                    .await?;
                ensure!(
                    matches!(result, Reply::Accepted),
                    "backup check receipt was not accepted"
                );
                Ok(result)
            }
            Err(error) => {
                let evidence = super::control::unusable_backup_evidence(&error);
                if !evidence && !fragment_loss(&error) {
                    return Err(error);
                }
                let reply = self
                    .request(Operation::BackupFailure {
                        check: target.authorization,
                        evidence,
                    })
                    .await?;
                if evidence && !super::control::missing_backup_evidence(&error) {
                    return Err(error);
                }
                Ok(reply)
            }
        }
    }

    pub async fn execute(self: Arc<Self>, pool: &Pool, plan: &Fill) -> Result<()> {
        let reply = loop {
            let mut reply = self.request(Operation::Window).await?;
            if plan.backup.is_some()
                && let Reply::Check { target } = reply
            {
                reply = self.recheck_backup(pool, plan, target).await?;
                if matches!(reply, Reply::Accepted) {
                    return Ok(());
                }
            }
            if !matches!(reply, Reply::MoreEvidence) {
                break reply;
            }
        };
        let reply = if let Reply::Check { target } = reply {
            let Action::Read {
                receipt,
                offset: 0,
                length,
            } = &target.authorization.grant.action
            else {
                anyhow::bail!("repair check is not a full read");
            };
            ensure!(
                *length == receipt.header.shard_bytes
                    && receipt.header.operation == plan.operation
                    && receipt.header.namespace == plan.storage
                    && receipt.header.sequence == plan.sequence
                    && Some(receipt.header.fragment) == plan.repair,
                "repair check differs from its task"
            );
            let expected = receipt.header.digest;
            let checked: Result<()> = async {
                use futures_util::TryStreamExt;
                let mut body = pool.read(target, self.clone()).await?;
                let mut hash = blake3::Hasher::new();
                while let Some(bytes) = body.try_next().await? {
                    hash.update(&bytes);
                }
                ensure!(
                    hash.finalize().as_bytes() == &expected,
                    tonic::Status::data_loss("fragment checksum mismatch")
                );
                Ok(())
            }
            .await;
            let damaged = match checked {
                Ok(()) => false,
                Err(error)
                    if error.downcast_ref::<tonic::Status>().is_some_and(|status| {
                        matches!(status.code(), tonic::Code::NotFound | tonic::Code::DataLoss)
                    }) =>
                {
                    true
                }
                Err(error) => return Err(error),
            };
            self.request(Operation::Checked { damaged }).await?
        } else {
            reply
        };
        let mut buffered = None;
        let reply = if let Reply::Derive {
            header,
            sources,
            rate,
        } = reply
        {
            use crate::content::fragment;
            use futures_util::TryStreamExt;
            header.validate()?;
            ensure!(
                Some(header.fragment) == plan.repair
                    && header.operation == plan.operation
                    && header.namespace == plan.storage
                    && header.sequence == plan.sequence
                    && header.layout.parity_shards > 0,
                "reconstruction differs from its task"
            );
            validate_sources(&header, &sources)?;
            // Each Merkle leaf covers one complete verification unit.
            let mut stream = paced_frames(
                reconstructed(
                    &header,
                    &sources,
                    pool,
                    self.clone(),
                    Some(self.clone()),
                    None,
                )?,
                rate,
                fragment::UNIT,
            );
            let mut hash = blake3::Hasher::new();
            let mut leaves = Vec::with_capacity(header.leaves());
            // Retain at most one stripe. Larger repairs replay the verified sources for the write.
            let mut cache = (header.shard_bytes <= u64::from(header.layout.stripe_bytes))
                .then(|| Vec::with_capacity(header.shard_bytes as usize));
            while let Some(unit) = stream.try_next().await? {
                hash.update(&unit);
                leaves.push(fragment::leaf(leaves.len(), &unit));
                if let Some(bytes) = &mut cache {
                    bytes.extend_from_slice(&unit);
                }
            }
            if leaves.is_empty() {
                leaves.push(fragment::leaf(0, &[]));
            }
            let proof = crate::model::storage_repair::ShardProof {
                digest: *hash.finalize().as_bytes(),
                root: fragment::tree(&header, &leaves)?[0],
            };
            buffered = cache.map(|bytes| (header.shard, proof.digest, bytes::Bytes::from(bytes)));
            self.request(Operation::Derived { proof }).await?
        } else {
            reply
        };
        let Reply::Window {
            check_existing,
            retained_before,
            sources,
            targets,
            rate,
        } = reply
        else {
            anyhow::bail!("native replication window missing");
        };
        ensure!(
            sources.len() <= crate::model::storage_cluster::MEMBER_LIMIT
                && targets.len() <= crate::model::storage_cluster::MEMBER_LIMIT,
            "native replication window exceeds its limit"
        );
        for mut target in targets {
            let Some(header) = target.authorization.grant.action.write_header().cloned() else {
                anyhow::bail!("native replication destination is not writable");
            };
            ensure!(
                header.operation == plan.operation
                    && header.namespace == plan.storage
                    && header.sequence == plan.sequence,
                "native replication target differs from its plan"
            );
            validate_sources(&header, &sources)?;
            let mut completed = if check_existing {
                ensure!(
                    plan.repair.is_some()
                        && matches!(target.authorization.grant.action, Action::Repair { .. }),
                    "candidate verification requires a primary repair grant"
                );
                match pool.recover_candidate(&target, self.as_ref()).await {
                    Ok(proof) => Some(proof),
                    Err(error) if fragment_loss(&error) => None,
                    Err(error) => return Err(error),
                }
            } else {
                None
            };
            let mut failure = anyhow::anyhow!("native replication has no readable source");
            if let Some((shard, digest, bytes)) = buffered.take() {
                use futures_util::StreamExt;
                ensure!(
                    header.shard == shard && header.digest == digest,
                    "derived shard changed before writing"
                );
                let body = futures_util::stream::once(async { Ok(bytes) }).boxed();
                completed = Some(
                    pool.write(target.clone(), paced(body, rate), self.as_ref())
                        .await?,
                );
            }
            let mut cursor = retained_before;
            let mut older: Option<Vec<Destination>> = None;
            while completed.is_none() {
                for source in older.as_deref().unwrap_or(&sources) {
                    let (receipt, _, _) = source
                        .authorization
                        .grant
                        .action
                        .read_range()
                        .context("native replication source is not readable")?;
                    if completed.is_some() {
                        break;
                    }
                    if receipt.header.shard != header.shard {
                        continue;
                    }
                    let result = async {
                        let body = pool.read(source.clone(), self.clone()).await?;
                        pool.copy_from_storage(target.clone(), paced(body, rate), self.as_ref())
                            .await
                    }
                    .await;
                    match result {
                        Ok(value) => {
                            completed = Some(value);
                            break;
                        }
                        Err(error) => failure = error,
                    }
                }
                let Some(before) = cursor.filter(|_| completed.is_none()) else {
                    break;
                };
                ensure!(
                    plan.repair.is_some(),
                    "only primary repairs can continue through retained shards"
                );
                let Reply::Window {
                    sources: page,
                    targets: next,
                    retained_before,
                    ..
                } = self
                    .request(Operation::Earlier {
                        candidate: header.fragment,
                        before,
                    })
                    .await?
                else {
                    anyhow::bail!("retained repair page is missing")
                };
                let [destination] = next.as_slice() else {
                    anyhow::bail!("retained repair target is missing")
                };
                ensure!(
                    destination.authorization.grant.action.write_header() == Some(&header)
                        && retained_before.is_none_or(|id| id < before),
                    "retained repair page changed its target or cursor"
                );
                validate_sources(&header, &page)?;
                target = destination.clone();
                older = Some(page);
                cursor = retained_before;
            }
            if completed.is_none() && header.layout.parity_shards > 0 {
                let body = reconstructed(
                    &header,
                    &sources,
                    pool,
                    self.clone(),
                    plan.repair.is_some().then(|| self.clone()),
                    None,
                )?;
                completed = Some(
                    pool.copy_from_storage(target.clone(), paced(body, rate), self.as_ref())
                        .await?,
                );
            }
            let receipt = completed.ok_or(failure)?;
            #[cfg(feature = "fault-injection")]
            if plan.repair.is_some() {
                crate::faults::point("storage-repair-written").await;
            }
            ensure!(
                matches!(
                    self.request(Operation::Accept {
                        receipts: vec![receipt]
                    })
                    .await?,
                    Reply::Accepted
                ),
                "native replication receipt was not accepted"
            );
            #[cfg(feature = "fault-injection")]
            if plan.repair.is_some() {
                crate::faults::point("storage-repair-installed").await;
            }
        }
        Ok(())
    }
}

fn validate_sources(
    header: &crate::content::fragment::Header,
    sources: &[Destination],
) -> Result<()> {
    ensure!(
        sources.len() <= crate::model::storage_cluster::MEMBER_LIMIT,
        "too many repair sources"
    );
    for source in sources {
        let (r, offset, length) = source
            .authorization
            .grant
            .action
            .read_range()
            .context("native replication source is not readable")?;
        let h = &r.header;
        ensure!(
            h.operation == header.operation
                && h.namespace == header.namespace
                && h.sequence == header.sequence
                && h.payload == header.payload
                && h.offset == header.offset
                && h.length == header.length
                && h.layout == header.layout
                && offset == 0
                && length == h.shard_bytes
                && (h.layout.parity_shards == 0 || h.shard_bytes == header.shard_bytes),
            "native replication source differs from its target"
        );
    }
    Ok(())
}

pub(super) fn reconstructed<'a>(
    header: &crate::content::fragment::Header,
    sources: &[Destination],
    pool: &'a Pool,
    renewal: Arc<dyn Renewal>,
    history: Option<Arc<Worker>>,
    inventory: Option<(
        &'a super::control::Control,
        &'a super::control::BackupSources,
    )>,
) -> Result<futures_util::stream::BoxStream<'a, Result<bytes::Bytes>>> {
    let mut unused: Vec<_> = sources
        .iter()
        .filter_map(|source| {
            let (r, _, _) = source.authorization.grant.action.read_range()?;
            (r.header.shard != header.shard)
                .then_some((usize::from(r.header.shard), source.clone()))
        })
        .collect();
    let header = header.clone();
    let size = header.shard_bytes;
    let code = crate::content::erasure::codec(&header.layout)?;
    let count = usize::from(header.layout.data_shards + header.layout.parity_shards);
    let wanted = usize::from(header.shard);
    let data = usize::from(header.layout.data_shards);
    let mut uncertain = vec![false; count];
    let body = async_stream::try_stream! {
        let mut streams: Vec<RepairSource> = Vec::new();
        let mut cursors = vec![history.as_ref().map(|_| Uuid::from_u128(u128::MAX)); count];
        cursors[wanted] = None;
        let mut offset = 0;
        loop {
            let len = (size - offset).min(crate::content::fragment::UNIT as u64) as usize;
            let last = size - offset == len as u64;
            let mut shards = vec![None; count];
            let chunks = futures_util::future::join_all(streams.iter_mut().map(|s| s.take(len, last))).await;
            let mut chunks = chunks.into_iter();
            streams.retain(|source| match chunks.next().unwrap() {
                Ok(bytes) => { shards[source.index] = Some(bytes); true }
                Err(error) => { uncertain[source.index] |= !fragment_loss(&error); false }
            });
            while streams.len() < data {
                if let Some(at) = unused.iter().position(|(index, _)| shards[*index].is_none()) {
                    let (index, grant) = unused.remove(at);
                    match RepairSource::open(index, grant, pool, &renewal, offset, len, last).await {
                        Ok((source, bytes)) => { shards[index] = Some(bytes); streams.push(source); }
                        Err(error) => uncertain[index] |= !fragment_loss(&error),
                    }
                    continue;
                }

                let next = cursors.iter().enumerate()
                    .find_map(|(i, cursor)| cursor.filter(|_| shards[i].is_none()).map(|id| (i, id)));
                let (index, before) = match next {
                    Some(value) => value,
                    None => {
                        let mut possible = uncertain.clone();
                        for (i, bytes) in shards.iter().enumerate() {
                            possible[i] |= bytes.is_some();
                        }
                        let may_recover = match inventory {
                            Some((control, sources)) => control.backup_may_recover(pool, &header, sources, possible).await?,
                            None => true,
                        };
                        Err(if may_recover {
                            tonic::Status::unavailable("too few verified repair sources")
                        } else {
                            tonic::Status::data_loss("too few intact shards to reconstruct the fragment")
                        })?
                    }
                };
                let (page, next) = history.as_ref().context("missing repair history")?.peer_page(&header, index as u16, before).await?;
                cursors[index] = next;
                let page_len = page.len();
                for (i, grant) in page.into_iter().enumerate() {
                    let fragment = grant.authorization.grant.action.read_range().unwrap().0.header.fragment;
                    match RepairSource::open(index, grant, pool, &renewal, offset, len, last).await {
                        Ok((source, bytes)) => {
                            // Return to this page only if the chosen stream fails in a later unit.
                            if i + 1 < page_len { cursors[index] = Some(fragment); }
                            shards[index] = Some(bytes);
                            streams.push(source);
                            break;
                        }
                        Err(error) => uncertain[index] |= !fragment_loss(&error),
                    }
                }
            }
            if len != 0 {
                if wanted < data {
                    code.reconstruct_data(&mut shards)?;
                } else {
                    code.reconstruct(&mut shards)?;
                }
                yield bytes::Bytes::from(shards[wanted].take().context("missing repaired shard")?);
                offset += len as u64;
            }
            if last { break; }
        }
    };
    Ok(Box::pin(body))
}

pub(super) fn fragment_loss(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<tonic::Status>()
        .is_some_and(|s| matches!(s.code(), tonic::Code::DataLoss | tonic::Code::NotFound))
}

struct RepairSource {
    index: usize,
    stream: futures_util::stream::BoxStream<'static, Result<bytes::Bytes>>,
    pending: bytes::Bytes,
}

impl RepairSource {
    async fn open(
        index: usize,
        grant: Destination,
        pool: &Pool,
        renewal: &Arc<dyn Renewal>,
        mut offset: u64,
        len: usize,
        last: bool,
    ) -> Result<(Self, Vec<u8>)> {
        let stream = pool.read(grant, renewal.clone()).await?;
        let mut source = Self {
            index,
            stream,
            pending: bytes::Bytes::new(),
        };
        while offset > 0 {
            let n = offset.min(crate::content::fragment::UNIT as u64);
            source.take(n as usize, false).await?;
            offset -= n;
        }
        let bytes = source.take(len, last).await?;
        Ok((source, bytes))
    }
    async fn take(&mut self, len: usize, last: bool) -> Result<Vec<u8>> {
        use futures_util::TryStreamExt;
        let mut out = Vec::with_capacity(len);
        while out.len() < len {
            if self.pending.is_empty() {
                self.pending = self
                    .stream
                    .try_next()
                    .await?
                    .context("truncated repair source")?;
            }
            out.extend_from_slice(
                &self
                    .pending
                    .split_to((len - out.len()).min(self.pending.len())),
            );
        }
        if last {
            // Validate this peer's completion while another shard can still replace it.
            ensure!(
                self.pending.is_empty() && self.stream.try_next().await?.is_none(),
                "invalid repair source length"
            );
        }
        Ok(out)
    }
}

pub(super) fn paced<'a>(
    body: futures_util::stream::BoxStream<'a, Result<bytes::Bytes>>,
    rate: u64,
) -> futures_util::stream::BoxStream<'a, Result<bytes::Bytes>> {
    // Send at most one second of payload per frame, even at the lowest rate.
    let frame = rate.clamp(1, crate::content::fragment::UNIT as u64) as usize;
    paced_frames(body, rate, frame)
}

fn paced_frames<'a>(
    body: futures_util::stream::BoxStream<'a, Result<bytes::Bytes>>,
    rate: u64,
    frame: usize,
) -> futures_util::stream::BoxStream<'a, Result<bytes::Bytes>> {
    use futures_util::{StreamExt, TryStreamExt};
    if rate == 0 {
        return body;
    }
    let started = tokio::time::Instant::now();
    async_stream::try_stream! {
        let mut source = body;
        let mut sent = 0u64;
        while let Some(mut bytes) = source.try_next().await? {
            while !bytes.is_empty() {
                let part = bytes.split_to(frame.min(bytes.len()));
                sent += part.len() as u64;
                let elapsed = std::time::Duration::from_secs_f64(sent as f64 / rate as f64);
                tokio::time::sleep_until(started + elapsed).await;
                yield part;
            }
        }
    }
    .boxed()
}

#[cfg(test)]
#[tokio::test]
async fn low_rates_deliver_payload_before_a_full_frame_is_due() -> Result<()> {
    use bytes::Bytes;
    use futures_util::{StreamExt, TryStreamExt};
    use tokio::time::{Duration, timeout};
    let source = futures_util::stream::iter([Ok(Bytes::from_static(b"abc"))]).boxed();
    let mut body = paced(source, 1);
    let start = tokio::time::Instant::now();
    let mut received = Vec::new();
    for _ in 0..3 {
        let part = timeout(Duration::from_secs(2), body.try_next())
            .await??
            .unwrap();
        assert_eq!(part.len(), 1);
        received.extend_from_slice(&part);
    }
    assert_eq!(received, b"abc");
    assert!(start.elapsed() >= Duration::from_secs(3));
    assert!(body.try_next().await?.is_none());
    Ok(())
}

#[async_trait::async_trait]
impl Renewal for Worker {
    async fn report_damage(
        &self,
        report: &crate::model::storage_transfer::ReadDamage,
    ) -> Result<()> {
        match self {
            Self::Local { control, .. } => control.read_damage(report).await,
            Self::Remote { client, run, .. } => {
                client.report_storage_damage(run.clone(), report).await
            }
        }
    }
    async fn renew(&self, grant: &SignedGrant) -> Result<SignedGrant> {
        let Reply::Renewed { grant: next } = self
            .request(Operation::Renew {
                grant: grant.clone(),
            })
            .await?
        else {
            anyhow::bail!("native replication renewal missing");
        };
        grant.grant.renewal(&next.grant)?;
        Ok(next)
    }
}
