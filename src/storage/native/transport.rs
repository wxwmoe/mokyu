use crate::{
    content::fragment::UNIT,
    model::storage_transfer::{
        Action, Completion, Destination, FragmentState, GRANT_LIMIT, SignedGrant, SignedReceipt,
    },
    rpc::{
        transport::{
            channel::Receiver,
            peers::{Contacts, Routes},
        },
        wire::{self, NodeMethod::*},
    },
};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures_util::{StreamExt, stream::BoxStream};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::Instant,
};

#[async_trait::async_trait]
pub(crate) trait Renewal: Send + Sync {
    async fn renew(&self, grant: &SignedGrant) -> Result<SignedGrant>;
    async fn report_damage(
        &self,
        _report: &crate::model::storage_transfer::ReadDamage,
    ) -> Result<()> {
        Ok(())
    }
}

pub(crate) struct Pool {
    contacts: Arc<Contacts>,
    timeout: Duration,
}

pub(crate) enum Inventory {
    Fragments(crate::model::storage_recovery::InventoryPage),
    Evidence(crate::model::storage_recovery::EvidencePage),
}

impl Pool {
    pub async fn inventory(
        &self,
        target: Destination,
        renewal: Arc<dyn Renewal>,
    ) -> Result<BoxStream<'static, Result<Inventory>>> {
        let fragments = matches!(target.authorization.grant.action, Action::Scan { .. });
        ensure!(
            fragments
                || matches!(
                    target.authorization.grant.action,
                    Action::History { .. } | Action::Layouts | Action::Namespaces
                ),
            "inventory plan required"
        );
        let (guard, stopped) = oneshot::channel();
        let client = self.client(&target);
        let input = read_requests(target.authorization, renewal, stopped)?;
        let mut output = client
            .responses::<_, wire::StorageOutput>(StorageNodeInventory, input)
            .await?;
        Ok(Box::pin(async_stream::try_stream! {
            let _guard = guard;
            let mut number = 0u64;
            let mut complete = false;
            let mut prefix = 0;
            while let Some(message) = output.message().await? {
                (!complete && message.data.is_empty() && message.page_json.len() <= 1024 * 1024)
                    .then_some(()).context("invalid storage inventory page")?;
                let page = if fragments {
                    let page: crate::model::storage_recovery::InventoryPage = serde_json::from_slice(&message.page_json)?;
                    (page.number == number && page.complete == message.complete && page.entries.len() <= 128
                        && page.restart_prefix >= prefix && page.restart_prefix < 4096)
                        .then_some(()).context("storage inventory page is out of sequence")?;
                    prefix = page.restart_prefix;
                    Inventory::Fragments(page)
                } else {
                    let page: crate::model::storage_recovery::EvidencePage = serde_json::from_slice(&message.page_json)?;
                    (page.number == number && page.complete == message.complete && page.entries.len() <= 4)
                        .then_some(()).context("storage evidence page is out of sequence")?;
                    Inventory::Evidence(page)
                };
                complete = message.complete;
                number = number.checked_add(1).context("storage inventory page overflow")?;
                yield page;
            }
            complete.then_some(()).context("storage inventory ended without completion")?;
        }))
    }

    pub async fn layouts(
        &self,
        url: &str,
        node: uuid::Uuid,
        run: crate::model::session::Run,
        manifest: &crate::model::storage_cluster::Manifest,
    ) -> Result<BoxStream<'static, Result<crate::model::storage_recovery::EvidencePage>>> {
        let request = wire::StorageInspect {
            run: Some(wire::Run {
                boot_id: run.boot.to_string(),
                fence: run.fence.to_string(),
            }),
            manifest: manifest.digest()?,
        };
        let mut output = self
            .peer(node, url)
            .responses::<_, wire::StorageOutput>(
                StorageNodeLayouts,
                futures_util::stream::once(async move { request }),
            )
            .await?;
        Ok(Box::pin(async_stream::try_stream! {
            let mut number = 0;
            let mut complete = false;
            while let Some(message) = output.message().await? {
                (!complete && message.data.is_empty() && message.page_json.len() <= 1024 * 1024)
                    .then_some(()).context("invalid storage layout page")?;
                let page: crate::model::storage_recovery::EvidencePage = serde_json::from_slice(&message.page_json)?;
                (page.number == number && page.complete == message.complete && page.entries.len() <= 4)
                    .then_some(()).context("storage layout page is out of sequence")?;
                complete = page.complete;
                number = number.checked_add(1).context("storage layout page overflow")?;
                yield page;
            }
            complete.then_some(()).context("storage layout inspection ended without completion")?;
        }))
    }

    pub fn new(timeout: Duration) -> Self {
        Self {
            contacts: Arc::default(),
            timeout,
        }
    }
    pub(crate) fn bind(&self, routes: Routes) {
        self.contacts.bind(routes);
    }
    pub(crate) fn routed(timeout: Duration, routes: Routes) -> Self {
        let pool = Self::new(timeout);
        pool.bind(routes);
        pool
    }
    fn peer(&self, node: uuid::Uuid, url: &str) -> super::wire::Client {
        super::wire::Client {
            contacts: self.contacts.clone(),
            node,
            url: url.to_owned(),
            timeout: self.timeout,
        }
    }
    fn client(&self, target: &Destination) -> super::wire::Client {
        self.peer(target.authorization.grant.node, &target.url)
    }

    pub async fn write(
        &self,
        target: Destination,
        body: BoxStream<'_, Result<Bytes>>,
        renewal: &dyn Renewal,
    ) -> Result<Completion> {
        Ok(self
            .write_many(vec![target], body, renewal, false)
            .await?
            .remove(0))
    }

    pub(super) async fn copy_from_storage(
        &self,
        target: Destination,
        body: BoxStream<'_, Result<Bytes>>,
        renewal: &dyn Renewal,
    ) -> Result<Completion> {
        Ok(self
            .write_many(vec![target], body, renewal, true)
            .await?
            .remove(0))
    }

    pub async fn forward(
        &self,
        targets: Vec<Destination>,
        body: BoxStream<'_, Result<Bytes>>,
        renewal: &dyn Renewal,
    ) -> Result<Vec<Completion>> {
        ensure!(
            (2..=crate::model::storage_cluster::Layout::PLAN_MEMBERS).contains(&targets.len()),
            "invalid number of forwarding destinations"
        );
        self.write_many(targets, body, renewal, false).await
    }

    async fn write_many(
        &self,
        mut targets: Vec<Destination>,
        mut body: BoxStream<'_, Result<Bytes>>,
        renewal: &dyn Renewal,
        storage_source: bool,
    ) -> Result<Vec<Completion>> {
        let target = &targets[0];
        let Some(header) = target.authorization.grant.action.write_header() else {
            anyhow::bail!("write plan required");
        };
        let expected = header.clone();
        let forwarding = targets.len() > 1;
        let client = self.client(target);
        let ranges =
            if !forwarding && matches!(target.authorization.grant.action, Action::Write { .. }) {
                let result = client
                    .command(
                        StorageNodeRanges,
                        wire::StorageRequest {
                            grant_json: serde_json::to_vec(&target.authorization)?,
                        },
                    )
                    .await?;
                let ranges: crate::model::storage_transfer::PresentRanges =
                    serde_json::from_slice(&result.result_json)?;
                ranges.validate(&expected)?;
                ranges
            } else {
                Default::default()
            };
        let (send, receive) = mpsc::channel(2);
        let progress = Arc::new(Mutex::new(Some(Instant::now())));
        let last_frame = progress.clone();
        let input = futures_util::stream::unfold(receive, |mut receive| async move {
            receive.recv().await.map(|value| (value, receive))
        })
        .inspect(
            move |(frame, _): &(
                wire::StorageInput,
                Option<crate::rpc::transport::records::Mark>,
            )| {
                if (!frame.data.is_empty() || frame.complete || frame.reuse.is_some())
                    && let Some(last) = last_frame.lock().unwrap().as_mut()
                {
                    *last = Instant::now();
                }
            },
        );
        let request = Box::pin(async {
            let response = client
                .write(
                    if forwarding {
                        StorageNodeForward
                    } else {
                        StorageNodeWrite
                    },
                    input,
                )
                .await?;
            Ok::<Vec<SignedReceipt>, anyhow::Error>(if forwarding {
                serde_json::from_slice(&response.result_json)?
            } else {
                vec![serde_json::from_slice(&response.result_json)?]
            })
        });
        let mut striped = (!forwarding
            && matches!(target.authorization.grant.action, Action::Write { .. })
            && expected.shard_bytes > 2 * crate::model::storage_transfer::RESUME_UNIT as u64
            && super::range_writer::SPLIT
                .try_with(|active| *active)
                .unwrap_or(false))
        .then(|| super::range_writer::Ranges::new(client.clone()));
        let feed = Box::pin(async {
            send.send((write_message(&targets)?, None))
                .await
                .context("storage writer stopped")?;
            let mut renew_at = Instant::now() + Duration::from_secs(20);
            let mut digest = blake3::Hasher::new();
            let mut sent = 0u64;
            let mut held = Vec::new();
            loop {
                // A storage read has a per-frame deadline and may try multiple peers for one unit.
                // Destination backpressure and the final receipt keep their own idle deadline.
                if storage_source {
                    *progress.lock().unwrap() = None;
                }
                let next = tokio::select! {
                    value = body.next() => Some(value),
                    _ = tokio::time::sleep_until(renew_at) => None,
                };
                if storage_source {
                    *progress.lock().unwrap() = Some(Instant::now());
                }
                let Some(next) = next else {
                    refresh(&mut targets, renewal, &send).await?;
                    renew_at = Instant::now() + Duration::from_secs(20);
                    continue;
                };
                let Some(bytes) = next else {
                    break;
                };
                let bytes = bytes?;
                for bytes in bytes.chunks(UNIT) {
                    if Instant::now() >= renew_at {
                        refresh(&mut targets, renewal, &send).await?;
                        renew_at = Instant::now() + Duration::from_secs(20);
                    }
                    let end = sent
                        .checked_add(bytes.len() as u64)
                        .context("storage write length overflow")?;
                    ensure!(
                        end <= expected.shard_bytes,
                        "storage write exceeds its plan"
                    );
                    digest.update(bytes);
                    let mut remaining = bytes;
                    while !remaining.is_empty() {
                        use crate::model::storage_transfer::RESUME_UNIT;
                        if sent >= ranges.bytes {
                            if let Some(striped) = &mut striped {
                                striped
                                    .push(
                                        &expected,
                                        &targets[0].authorization,
                                        sent,
                                        remaining,
                                        &send,
                                    )
                                    .await?;
                            } else {
                                let mark = crate::content::codec::transport::Members::find(
                                    &expected, sent, remaining,
                                );
                                send.send((
                                    wire::StorageInput {
                                        data: remaining.to_vec(),
                                        ..Default::default()
                                    },
                                    mark,
                                ))
                                .await
                                .context("storage writer stopped")?;
                            }
                            sent += remaining.len() as u64;
                            break;
                        }
                        let index = sent / RESUME_UNIT as u64;
                        let base = index * RESUME_UNIT as u64;
                        let boundary = (base + RESUME_UNIT as u64).min(ranges.bytes);
                        let take = remaining.len().min((boundary - sent) as usize);
                        held.extend_from_slice(&remaining[..take]);
                        remaining = &remaining[take..];
                        sent += take as u64;
                        if sent == boundary {
                            let hash = blake3::hash(&held);
                            if hash.to_hex().as_str() == ranges.hashes[index as usize] {
                                let reuse = wire::StorageRangeRef {
                                    ticket: vec![],
                                    offset: base,
                                    length: held.len() as u32,
                                    digest: hash.as_bytes().to_vec(),
                                };
                                send.send((
                                    wire::StorageInput {
                                        reuse: Some(reuse),
                                        ..Default::default()
                                    },
                                    None,
                                ))
                                .await
                                .context("storage writer stopped")?;
                            } else {
                                for part in held.chunks(UNIT) {
                                    send.send((
                                        wire::StorageInput {
                                            data: part.to_vec(),
                                            ..Default::default()
                                        },
                                        None,
                                    ))
                                    .await
                                    .context("storage writer stopped")?;
                                }
                            }
                            held.clear();
                        }
                    }
                }
            }
            if let Some(striped) = &mut striped {
                striped.finish(&targets[0].authorization, &send).await?;
            }
            ensure!(
                sent == expected.shard_bytes,
                "storage write ended before its planned length"
            );
            send.send((
                wire::StorageInput {
                    reuse: None,
                    grant_json: vec![],
                    data: vec![],
                    complete: true,
                },
                None,
            ))
            .await
            .context("storage writer stopped")?;
            Ok::<_, anyhow::Error>(*digest.finalize().as_bytes())
        });
        let (receipts, digest) = tokio::select! {
            result = async { tokio::try_join!(request, feed) } => result?,
            _ = write_stalled(&progress, self.timeout) => {
                return Err(tonic::Status::deadline_exceeded("storage write made no progress").into());
            }
        };
        ensure!(
            receipts.len() == targets.len(),
            "storage forwarding omitted a receipt"
        );
        targets
            .into_iter()
            .zip(receipts)
            .map(|(target, receipt)| {
                let signed = target.authorization;
                let Some(header) = signed.grant.action.write_header() else {
                    anyhow::bail!("write plan required");
                };
                let mut expected = header.clone();
                ensure!(
                    expected.digest == [0; 32] || expected.digest == digest,
                    "storage write checksum differs from its plan"
                );
                expected.digest = digest;
                receipt.receipt.validate()?;
                ensure!(
                    receipt.grant == signed.grant.id && receipt.receipt.header == expected,
                    "storage receipt differs from the submitted bytes"
                );
                Ok(Completion {
                    authorization: signed,
                    receipt,
                })
            })
            .collect()
    }

    pub fn read(
        &self,
        target: Destination,
        renewal: Arc<dyn Renewal>,
    ) -> futures_util::future::BoxFuture<'static, Result<BoxStream<'static, Result<Bytes>>>> {
        let client = self.client(&target);
        let idle = self.timeout;
        Box::pin(async move {
            let mut signed = target.authorization;
            let Some((_, _, length)) = signed.grant.action.read_range() else {
                anyhow::bail!("read plan required");
            };
            if signed.grant.expires <= chrono::Utc::now().timestamp() + 5 {
                let next = renewal.renew(&signed).await?;
                signed.grant.renewal(&next.grant)?;
                signed = next;
            }
            let (guard, stopped) = oneshot::channel();
            let input = read_requests(signed.clone(), renewal.clone(), stopped)?;
            let output = match client
                .responses::<_, wire::StorageOutput>(StorageNodeRead, input)
                .await
            {
                Ok(response) => response,
                Err(status) => return Err(report_failure(&signed, &renewal, status).await.into()),
            };
            Ok(read_body(output, length, guard, signed, renewal, idle))
        })
    }

    pub async fn state(&self, target: &Destination) -> Result<FragmentState> {
        let (Action::Stat {
            header,
            verify: false,
        }
        | Action::BackupStat { header }) = &target.authorization.grant.action
        else {
            anyhow::bail!("state plan required");
        };
        let reply = self
            .client(target)
            .command(
                StorageNodeState,
                wire::StorageRequest {
                    grant_json: serde_json::to_vec(&target.authorization)?,
                },
            )
            .await?;
        let state: FragmentState = serde_json::from_slice(&reply.result_json)?;
        state.validate(header)?;
        Ok(state)
    }

    pub async fn probe_candidate(
        &self,
        target: &Destination,
        renewal: &dyn Renewal,
    ) -> Result<FragmentState> {
        let Action::Stat {
            header,
            verify: true,
        } = &target.authorization.grant.action
        else {
            anyhow::bail!("candidate probe grant required");
        };
        let (_, bytes) = self.verify(target, header, renewal).await?;
        let state: FragmentState = serde_json::from_slice(&bytes)?;
        state.validate(header)?;
        Ok(state)
    }

    pub async fn recover_candidate(
        &self,
        target: &Destination,
        renewal: &dyn Renewal,
    ) -> Result<Completion> {
        let Action::Repair { header, .. } = &target.authorization.grant.action else {
            anyhow::bail!("candidate repair grant required");
        };
        let (authorization, bytes) = self.verify(target, header, renewal).await?;
        let receipt: SignedReceipt = serde_json::from_slice(&bytes)?;
        receipt.receipt.validate()?;
        ensure!(
            receipt.grant == authorization.grant.id && &receipt.receipt.header == header,
            "verified repair candidate differs from its grant"
        );
        Ok(Completion {
            authorization,
            receipt,
        })
    }

    async fn verify(
        &self,
        target: &Destination,
        header: &crate::content::fragment::Header,
        renewal: &dyn Renewal,
    ) -> Result<(SignedGrant, Vec<u8>)> {
        let mut signed = target.authorization.clone();
        let (send, receiver) = mpsc::channel(2);
        send.send(message(&signed)?).await?;
        let input = futures_util::stream::unfold(receiver, |mut rx| async move {
            rx.recv().await.map(|frame| (frame, rx))
        });
        let stalled = || tonic::Status::deadline_exceeded("storage verification made no progress");
        let mut output = tokio::time::timeout(
            self.timeout,
            self.client(target)
                .responses::<_, wire::StorageVerification>(StorageNodeVerify, input),
        )
        .await
        .map_err(|_| stalled())??;
        let next_renewal = |grant: &SignedGrant| {
            let remaining = (grant.grant.expires - chrono::Utc::now().timestamp()).max(1) as u64;
            Instant::now() + Duration::from_millis((remaining * 500).min(20_000))
        };
        let mut renew_at = next_renewal(&signed);
        let mut idle = Instant::now() + self.timeout;
        let mut units = 0;
        // Both the final file and the part can be reopened once after a disk read error.
        let limit = header.leaves() as u64 * 4;
        loop {
            tokio::select! {
                _ = tokio::time::sleep_until(idle) => return Err(stalled().into()),
                frame = output.message() => {
                    let frame = frame?.context("storage verification ended without a result")?;
                    ensure!((units..=limit).contains(&frame.verified_units),
                        "invalid storage verification progress");
                    if !frame.result_json.is_empty() {
                        ensure!(frame.result_json.len() <= GRANT_LIMIT, "verification result exceeds its bound");
                        return Ok((signed, frame.result_json));
                    }
                    ensure!(frame.verified_units > units, "storage verification repeated its progress");
                    units = frame.verified_units;
                    idle = Instant::now() + self.timeout;
                }
                _ = tokio::time::sleep_until(renew_at) => {
                    let next = tokio::time::timeout_at(idle, renewal.renew(&signed)).await.map_err(|_| stalled())??;
                    signed.grant.renewal(&next.grant)?;
                    tokio::time::timeout_at(idle, send.send(message(&next)?)).await.map_err(|_| stalled())??;
                    signed = next;
                    renew_at = next_renewal(&signed);
                }
            }
        }
    }

    pub async fn check_fragment(
        &self,
        target: &Destination,
        renewal: &dyn Renewal,
    ) -> Result<Completion> {
        let (Action::Check { receipt: expected }
        | Action::BackupCheck {
            receipt: expected, ..
        }) = &target.authorization.grant.action
        else {
            anyhow::bail!("fragment verification grant required");
        };
        let (authorization, bytes) = self.verify(target, &expected.header, renewal).await?;
        let receipt: SignedReceipt = serde_json::from_slice(&bytes)?;
        ensure!(
            receipt.grant == authorization.grant.id && &receipt.receipt == expected,
            "stored fragment differs from its verification grant"
        );
        Ok(Completion {
            authorization,
            receipt,
        })
    }

    pub async fn publish(&self, target: &Destination) -> Result<()> {
        let Action::Publish { proof, .. } = &target.authorization.grant.action else {
            anyhow::bail!("publication plan required");
        };
        let reply = self
            .client(target)
            .command(
                StorageNodePublish,
                wire::StorageRequest {
                    grant_json: serde_json::to_vec(&target.authorization)?,
                },
            )
            .await?;
        let link: crate::model::storage_recovery::Link =
            serde_json::from_slice(&reply.result_json)?;
        ensure!(
            link == proof.link()?,
            "storage acknowledged another publication"
        );
        Ok(())
    }

    pub async fn remove(&self, target: &Destination) -> Result<()> {
        ensure!(
            matches!(
                target.authorization.grant.action,
                Action::Remove { .. }
                    | Action::QuarantineCandidate { .. }
                    | Action::BackupRemove { .. }
                    | Action::DiscardPartialBackup { .. }
                    | Action::Discard { .. }
            ),
            "remove plan required"
        );
        self.client(target)
            .command(
                StorageNodeRemove,
                wire::StorageRequest {
                    grant_json: serde_json::to_vec(&target.authorization)?,
                },
            )
            .await?;
        Ok(())
    }
}

async fn write_stalled(progress: &Mutex<Option<Instant>>, idle: Duration) {
    loop {
        let deadline = progress.lock().unwrap().unwrap_or_else(Instant::now) + idle;
        if deadline <= Instant::now() {
            return;
        }
        tokio::time::sleep_until(deadline).await;
    }
}

fn message(grant: &SignedGrant) -> Result<wire::StorageInput> {
    Ok(wire::StorageInput {
        reuse: None,
        grant_json: serde_json::to_vec(grant)?,
        data: vec![],
        complete: false,
    })
}

async fn refresh(
    targets: &mut [Destination],
    renewal: &dyn Renewal,
    sender: &mpsc::Sender<(
        wire::StorageInput,
        Option<crate::rpc::transport::records::Mark>,
    )>,
) -> Result<()> {
    for target in targets.iter_mut() {
        let next = renewal.renew(&target.authorization).await?;
        target.authorization.grant.renewal(&next.grant)?;
        target.authorization = next;
    }
    sender
        .send((write_message(targets)?, None))
        .await
        .context("storage writer stopped")?;
    Ok(())
}

fn write_message(targets: &[Destination]) -> Result<wire::StorageInput> {
    if targets.len() == 1 {
        return message(&targets[0].authorization);
    }
    let grant_json = serde_json::to_vec(targets)?;
    ensure!(
        grant_json.len() <= GRANT_LIMIT,
        "forwarding plan exceeds its bound"
    );
    Ok(wire::StorageInput {
        reuse: None,
        grant_json,
        data: vec![],
        complete: false,
    })
}

fn read_requests(
    mut signed: SignedGrant,
    renewal: Arc<dyn Renewal>,
    mut stopped: oneshot::Receiver<()>,
) -> Result<BoxStream<'static, wire::StorageInput>> {
    let first = message(&signed)?;
    Ok(Box::pin(async_stream::stream! {
        yield first;
        loop {
            tokio::select! {
                _ = &mut stopped => break,
                _ = tokio::time::sleep(Duration::from_secs(20)) => (),
            }
            let next = tokio::select! {
                _ = &mut stopped => break,
                next = renewal.renew(&signed) => next,
            };
            let Ok(next) = next else { break; };
            if signed.grant.renewal(&next.grant).is_err() { break; }
            signed = next;
            let Ok(next) = message(&signed) else { break; };
            yield next;
        }
    }))
}

pub(super) fn confirmed_damage(
    signed: &SignedGrant,
    status: &tonic::Status,
) -> Option<crate::model::storage_transfer::ReadDamage> {
    if !matches!(status.code(), tonic::Code::DataLoss | tonic::Code::NotFound)
        || !matches!(
            signed.grant.action,
            Action::Read { .. } | Action::Check { .. }
        )
    {
        return None;
    }
    Some(crate::model::storage_transfer::ReadDamage {
        authorization: signed.clone(),
        tag: status.details().try_into().ok()?,
    })
}

async fn report_failure(
    signed: &SignedGrant,
    renewal: &Arc<dyn Renewal>,
    status: tonic::Status,
) -> tonic::Status {
    if let Some(report) = confirmed_damage(signed, &status) {
        let renewal = renewal.clone();
        // A caller switching to a faster mirror must not cancel an observed integrity failure.
        let _ = tokio::spawn(async move {
            for delay in [0, 200, 1000] {
                if delay != 0 { tokio::time::sleep(Duration::from_millis(delay)).await; }
                match renewal.report_damage(&report).await {
                    Ok(()) => return,
                    Err(error) => tracing::warn!(%error, grant = %report.authorization.grant.id, "could not record storage read failure"),
                }
            }
        }).await;
    }
    status
}

fn read_body(
    mut output: Receiver<wire::StorageOutput>,
    length: u64,
    guard: oneshot::Sender<()>,
    signed: SignedGrant,
    renewal: Arc<dyn Renewal>,
    idle: Duration,
) -> BoxStream<'static, Result<Bytes>> {
    Box::pin(async_stream::try_stream! {
        let _guard = guard;
        let mut received = 0u64;
        let mut complete = false;
        loop {
            let message = match tokio::time::timeout(idle, output.message()).await
                .map_err(|_| tonic::Status::deadline_exceeded("storage read made no progress"))? {
                Ok(Some(message)) => message,
                Ok(None) => break,
                Err(status) => Err(report_failure(&signed, &renewal, status).await)?,
            };
            (!complete && message.page_json.is_empty() && message.data.len() <= UNIT)
                .then_some(()).context("invalid storage read frame")?;
            if message.complete {
                (message.data.is_empty() && received == length).then_some(())
                    .context("storage read ended before its planned length")?;
                complete = true;
            } else {
                (!message.data.is_empty()).then_some(()).context("empty storage read frame")?;
                received = received.checked_add(message.data.len() as u64).context("storage read length overflow")?;
                (received <= length).then_some(()).context("storage read exceeds its plan")?;
                yield Bytes::from(message.data);
            }
        }
        complete.then_some(()).context("storage read has no completion frame")?;
    })
}
