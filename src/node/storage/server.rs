use super::{
    Node, forward, fragments,
    transfer::{self, Authorization, Cancel},
};
use crate::model::storage_transfer::{Action, SignedReceipt};
use crate::rpc::{
    transport::{channel, control, message, peers::Routes, pool::Call},
    wire,
};
use anyhow::Result;
use futures_util::{StreamExt, TryStreamExt};
use std::{pin::Pin, sync::Arc, time::Duration};
use tokio::sync::{Semaphore, mpsc};
use tonic::{Request, Response, Status};

#[cfg(test)]
#[path = "../../../tests/storage/native_transport.rs"]
pub(crate) mod tests;

pub(crate) struct Service {
    node: Arc<Node>,
    requests: Arc<Semaphore>,
    reads: Arc<Semaphore>,
    forwarding: crate::storage::native::transport::Pool,
    ranges: Arc<super::ranges::Staging>,
}

async fn verification(
    node: &Node,
    auth: &Arc<Authorization>,
    progress: Arc<std::sync::atomic::AtomicU64>,
) -> Result<Vec<u8>, Status> {
    let grant = auth.value();
    let verified = match &grant.action {
        Action::BackupCheck {
            receipt, evidence, ..
        } => Some((receipt, evidence.as_ref())),
        Action::Check { receipt } => Some((receipt, None)),
        _ => None,
    };
    let receipt = if let Some((receipt, evidence)) = verified {
        let verify = async || {
            if let Some(link) = evidence {
                super::recovery::verify_backup(
                    &node.files,
                    receipt.header.namespace,
                    link.clone(),
                    auth.checking(),
                )
                .await?;
            }
            fragments::verify_fragment(
                &node.files,
                receipt.clone(),
                Some(progress.clone()),
                auth.checking(),
            )
            .await
        };
        match verify().await {
            Err(error) if transfer::disk_read_error(&error) => {
                tokio::time::sleep(Duration::from_millis(250)).await;
                verify().await
            }
            result => result,
        }
        .map_err(|error| transfer::read_error(auth, error))?
    } else {
        let (header, mode) = match grant.action {
            Action::Stat {
                header,
                verify: true,
            } => (header, fragments::Inspection::Verify),
            Action::Repair { header, .. } => (header, fragments::Inspection::Recover),
            _ => {
                return Err(Status::permission_denied(
                    "a verification grant is required",
                ));
            }
        };
        let result = fragments::inspect(&node.files, header, mode, Some(progress), auth.checking())
            .await
            .map_err(transfer::error);
        if mode == fragments::Inspection::Verify {
            let state = match result {
                Err(e) if e.code() == tonic::Code::DataLoss => fragments::State::Damaged,
                Err(e) if e.code() == tonic::Code::NotFound => fragments::State::Missing,
                value => value?,
            };
            return serde_json::to_vec(&state)
                .map_err(|_| Status::internal("encode verification state"));
        }
        match result? {
            fragments::State::Complete(receipt) => receipt,
            _ => return Err(Status::not_found("no complete repair candidate")),
        }
    };
    auth.check().map_err(transfer::error)?;
    serde_json::to_vec(&node.receipt(grant.id, receipt).map_err(transfer::error)?)
        .map_err(|_| Status::internal("encode verification receipt"))
}

struct Writing(Arc<Node>, uuid::Uuid);

impl Drop for Writing {
    fn drop(&mut self) {
        let mut active = self.0.active_writes.lock().unwrap();
        if let Some(index) = active.iter().position(|id| *id == self.1) {
            active.swap_remove(index);
        }
    }
}

impl Service {
    async fn write(
        &self,
        request: Request<channel::Receiver<wire::StorageInput>>,
    ) -> Result<Response<wire::StorageResult>, Status> {
        let permit = self.node.writes.clone().try_acquire_owned().map_err(|_| {
            Status::resource_exhausted(crate::model::storage_transfer::BUSY_STORAGE_WRITE)
        })?;
        let peer = request
            .extensions()
            .get::<crate::cluster::certificate::Certificate>()
            .ok_or_else(|| Status::unauthenticated("missing node identity"))?
            .claims
            .node_id;
        let mut input = request.into_inner();
        let auth = transfer::first(self.node.clone(), &mut input, permit)
            .await
            .map_err(transfer::error)?;
        let _cancel = Cancel(auth.clone());
        let grant = auth.value();
        let Some(header) = grant.action.write_header().cloned() else {
            return Err(Status::permission_denied("a write grant is required"));
        };
        self.node
            .active_writes
            .lock()
            .unwrap()
            .push(header.fragment);
        let _writing = Writing(self.node.clone(), header.fragment);
        let (sender, receiver) = mpsc::channel(2);
        let receipt = async {
            let writing = fragments::write_fragment(
                &self.node.files,
                header,
                receiver,
                auth.checking(),
                matches!(grant.action, Action::Repair { .. }),
            );
            let feeding = transfer::feed(input, auth.clone(), sender, &self.ranges, peer);
            tokio::pin!(writing, feeding);
            // Keep the disk error when a failed writer closes the input channel first.
            tokio::select! {
                written = &mut writing => {
                    let receipt = written?;
                    feeding.await?;
                    Ok::<_, anyhow::Error>(receipt)
                }
                fed = &mut feeding => {
                    let receipt = writing.await?;
                    fed?;
                    Ok(receipt)
                }
            }
        }
        .await
        .map_err(|error| {
            if matches!(grant.action, Action::Backup { .. }) && transfer::unwritable_disk(&error) {
                Status::failed_precondition(
                    crate::model::storage_transfer::UNWRITABLE_BACKUP_FRAGMENT,
                )
            } else {
                transfer::error(error)
            }
        })?;
        #[cfg(feature = "fault-injection")]
        if matches!(grant.action, Action::Backup { .. }) {
            crate::faults::point("storage-backup-before-receipt").await;
        }
        result_json(
            &self
                .node
                .receipt(grant.id, receipt)
                .map_err(transfer::error)?,
        )
    }

    async fn forward(
        &self,
        request: Request<channel::Receiver<wire::StorageInput>>,
    ) -> Result<Response<wire::StorageResult>, Status> {
        let permit = self.node.writes.clone().try_acquire_owned().map_err(|_| {
            Status::resource_exhausted(crate::model::storage_transfer::BUSY_STORAGE_WRITE)
        })?;
        let mut input = request.into_inner();
        let first = transfer::next(&mut input).await.map_err(transfer::error)?;
        if !first.data.is_empty() || first.complete {
            return Err(Status::invalid_argument(
                "forwarding must begin with a plan",
            ));
        }
        let targets = forward::plan(&self.node, &first.grant_json).map_err(transfer::error)?;
        let auth = Authorization::open(
            self.node.clone(),
            &serde_json::to_vec(&targets[0].authorization)
                .map_err(|_| Status::internal("cannot encode forwarding grant"))?,
            permit,
        )
        .map_err(transfer::error)?;
        let _cancel = Cancel(auth.clone());
        let grant = auth.value();
        let Action::Write { header } = &grant.action else {
            return Err(Status::permission_denied(
                "forwarding requires a write grant",
            ));
        };
        self.node
            .active_writes
            .lock()
            .unwrap()
            .push(header.fragment);
        let _writing = Writing(self.node.clone(), header.fragment);
        let (local, mut remote) =
            forward::write(&self.node, &self.forwarding, input, auth, targets)
                .await
                .map_err(transfer::error)?;
        remote.insert(
            0,
            self.node
                .receipt(grant.id, local)
                .map_err(transfer::error)?,
        );
        result_json(&remote)
    }

    async fn read(
        &self,
        request: Request<channel::Receiver<wire::StorageInput>>,
    ) -> Result<Response<transfer::Output>, Status> {
        let permit = self
            .reads
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("storage read capacity is full"))?;
        let mut input = request.into_inner();
        let auth = transfer::first(self.node.clone(), &mut input, permit)
            .await
            .map_err(transfer::error)?;
        transfer::read(self.node.clone(), input, auth)
            .await
            .map(Response::new)
            .map_err(transfer::error)
    }

    async fn state(
        &self,
        request: Request<wire::StorageRequest>,
    ) -> Result<Response<wire::StorageResult>, Status> {
        let auth = self.authorize(request.into_inner())?;
        let _cancel = Cancel(auth.clone());
        let grant = auth.value();
        let (Action::Stat {
            header,
            verify: false,
        }
        | Action::BackupStat { header }) = grant.action
        else {
            return Err(Status::permission_denied("a state grant is required"));
        };
        let result = fragments::inspect(
            &self.node.files,
            header,
            fragments::Inspection::Stat,
            None,
            auth.checking(),
        )
        .await
        .map_err(transfer::error)?;
        result_json(&result)
    }

    async fn verify(
        &self,
        request: Request<channel::Receiver<wire::StorageInput>>,
    ) -> Result<
        Response<
            Pin<
                Box<
                    dyn futures_util::Stream<Item = Result<wire::StorageVerification, Status>>
                        + Send,
                >,
            >,
        >,
        Status,
    > {
        use std::sync::atomic::{AtomicU64, Ordering};
        let permit = self
            .requests
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("storage control capacity is full"))?;
        let mut input = request.into_inner();
        let auth = transfer::first(self.node.clone(), &mut input, permit)
            .await
            .map_err(transfer::error)?;
        let node = self.node.clone();
        let renewal = transfer::renewing(input, auth.clone());
        let stream = async_stream::try_stream! {
            let _renewal = renewal;
            let progress = Arc::new(AtomicU64::new(0));
            let verify = verification(&node, &auth, progress.clone());
            tokio::pin!(verify);
            let mut sample = tokio::time::interval(Duration::from_millis(250));
            sample.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut last = 0;
            let bytes = loop {
                let units = tokio::select! {
                    biased;
                    result = &mut verify => break result,
                    _ = sample.tick() => progress.load(Ordering::Relaxed),
                };
                auth.check().map_err(transfer::error)?;
                if units > last {
                    last = units;
                    yield wire::StorageVerification { verified_units: units, result_json: vec![] };
                }
            }?;
            auth.check().map_err(transfer::error)?;
            yield wire::StorageVerification { verified_units: progress.load(Ordering::Relaxed), result_json: bytes };
        };
        Ok(Response::new(Box::pin(stream)))
    }

    async fn remove(
        &self,
        request: Request<wire::StorageRequest>,
    ) -> Result<Response<wire::StorageResult>, Status> {
        let auth = self.authorize(request.into_inner())?;
        let _cancel = Cancel(auth.clone());
        let removed = match auth.value().action {
            Action::BackupRemove {
                receipt,
                quarantine: true,
            }
            | Action::Remove {
                receipt,
                quarantine: true,
            }
            | Action::QuarantineCandidate { receipt } => {
                fragments::retire(&self.node.files, receipt, auth.checking()).await
            }
            Action::Remove { receipt, .. } | Action::BackupRemove { receipt, .. } => {
                fragments::remove(&self.node.files, receipt, auth.checking()).await
            }
            Action::DiscardPartialBackup { header } => {
                fragments::discard_partial_backup(&self.node.files, header, auth.checking()).await
            }
            Action::Discard { header } => {
                fragments::discard(&self.node.files, header, auth.checking()).await
            }
            _ => return Err(Status::permission_denied("a remove grant is required")),
        }
        .map_err(transfer::error)?;
        result_json(&serde_json::json!({ "removed": removed }))
    }

    async fn publish(
        &self,
        request: Request<wire::StorageRequest>,
    ) -> Result<Response<wire::StorageResult>, Status> {
        let auth = self.authorize(request.into_inner())?;
        let _cancel = Cancel(auth.clone());
        let Action::Publish {
            proof,
            manifest: history,
        } = auth.value().action
        else {
            return Err(Status::permission_denied("a publication grant is required"));
        };
        let manifest = self
            .node
            .files
            .manifest
            .read()
            .unwrap()
            .clone()
            .ok_or_else(|| Status::failed_precondition("storage membership is missing"))?;
        let link = super::recovery::commit_historical(
            &self.node.files,
            proof,
            manifest,
            history,
            auth.checking(),
        )
        .await
        .map_err(transfer::error)?;
        result_json(&link)
    }

    async fn inventory(
        &self,
        request: Request<channel::Receiver<wire::StorageInput>>,
    ) -> Result<Response<transfer::Output>, Status> {
        let permit = self
            .requests
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("storage control capacity is full"))?;
        let mut input = request.into_inner();
        let auth = transfer::first(self.node.clone(), &mut input, permit)
            .await
            .map_err(transfer::error)?;
        transfer::inventory(self.node.clone(), input, auth)
            .await
            .map(Response::new)
            .map_err(transfer::error)
    }

    async fn inspect(
        &self,
        request: Request<wire::StorageInspect>,
    ) -> Result<Response<wire::StorageInspection>, Status> {
        let _permit = self
            .requests
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("storage inspection capacity is full"))?;
        self.inspect_authorize(&request).await?;
        Ok(Response::new(wire::StorageInspection { identity_json: serde_json::to_vec(&serde_json::json!({
            "node_id": self.node.client.identity.node_id, "media": self.node.files.media,
            "manifest": *self.node.files.manifest.read().unwrap(), "capacity": self.node.files.capacity(self.node.boot).map_err(|_| Status::internal("storage capacity is unavailable"))?
        })).map_err(|_| Status::internal("encode storage inspection"))? }))
    }

    async fn layouts(
        &self,
        request: Request<wire::StorageInspect>,
    ) -> Result<Response<transfer::Output>, Status> {
        let permit = self
            .requests
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("storage control capacity is full"))?;
        self.inspect_authorize(&request).await?;
        let request = request.into_inner();
        let run = request
            .run
            .ok_or_else(|| Status::invalid_argument("storage run is required"))?;
        transfer::layouts(self.node.clone(), permit, run, request.manifest)
            .await
            .map(Response::new)
            .map_err(transfer::error)
    }
}

fn result_json(value: &impl serde::Serialize) -> Result<Response<wire::StorageResult>, Status> {
    let result_json =
        serde_json::to_vec(value).map_err(|_| Status::internal("encode storage result"))?;
    Ok(Response::new(wire::StorageResult { result_json }))
}

impl Node {
    fn receipt(
        &self,
        grant: uuid::Uuid,
        receipt: crate::model::storage_payload::Receipt,
    ) -> Result<SignedReceipt> {
        let capacity = self.files.capacity(self.boot)?;
        if capacity.writable() <= crate::content::fragment::UNIT as u64 {
            self.report_now.notify_one();
        }
        let accounting = capacity
            .accounting
            .ok_or_else(|| Status::unavailable("storage accounting is not ready"))?;
        SignedReceipt::seal(grant, receipt, accounting, &self.client.identity.credential)
    }
}

impl Service {
    async fn inspect_authorize<T>(&self, request: &Request<T>) -> Result<(), Status> {
        let certificate = request
            .extensions()
            .get::<crate::cluster::certificate::Certificate>()
            .filter(|peer| matches!(peer.claims.role.as_str(), "control" | "single_control"))
            .ok_or_else(|| {
                Status::permission_denied("storage inspection requires an active control")
            })?;
        let client = &self.node.client;
        let controls = client
            .discovery
            .controls(&client.file, false)
            .await
            .map_err(|_| Status::unavailable("current control announcement unavailable"))?;
        if !controls
            .iter()
            .any(|endpoint| &endpoint.certificate == certificate)
        {
            return Err(Status::permission_denied(
                "storage inspection requires an active control",
            ));
        }
        if !self.node.ready() {
            return Err(Status::failed_precondition(
                "storage has no active control session",
            ));
        }
        Ok(())
    }

    async fn ranges(
        &self,
        request: Request<wire::StorageRequest>,
    ) -> Result<Response<wire::StorageResult>, Status> {
        let auth = self.authorize(request.into_inner())?;
        let action = auth.value().action;
        let Action::Write { header } = action else {
            return Err(Status::permission_denied(
                "available ranges require a write grant",
            ));
        };
        let ranges = fragments::ranges(&self.node.files, header, auth.checking())
            .await
            .map_err(transfer::error)?;
        result_json(&ranges)
    }

    fn authorize(&self, request: wire::StorageRequest) -> Result<Arc<Authorization>, Status> {
        let permit = self
            .requests
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("storage control capacity is full"))?;
        Authorization::open(self.node.clone(), &request.grant_json, permit).map_err(transfer::error)
    }
}

impl Service {
    pub(super) fn new(node: Arc<Node>) -> Arc<Self> {
        Arc::new(Self {
            requests: Arc::new(Semaphore::new(node.budget.storage_control_slots)),
            reads: Arc::new(Semaphore::new(node.budget.storage_read_slots)),
            ranges: super::ranges::Staging::new(&node.budget),
            forwarding: crate::storage::native::transport::Pool::routed(
                Duration::from_secs(300),
                Routes::Node(Arc::downgrade(&node.client)),
            ),
            node,
        })
    }

    pub(crate) async fn handle(&self, method: wire::NodeMethod, call: Call) {
        use wire::NodeMethod::*;
        let (mut read, mut write) = tokio::io::split(call.stream);
        let result = async {
            if call.lane != crate::storage::native::wire::lane(method) {
                return Err(Status::permission_denied(
                    "storage connection class mismatch",
                ));
            }
            macro_rules! one {
                () => {{
                    let input = tokio::time::timeout(
                        Duration::from_secs(15),
                        control::input(&mut read, crate::model::storage_transfer::GRANT_LIMIT),
                    )
                    .await
                    .map_err(|_| Status::deadline_exceeded("storage request timed out"))??;
                    let mut request = Request::new(input);
                    request.extensions_mut().insert(call.peer.clone());
                    request
                }};
            }
            macro_rules! many {
                () => {
                    Request::new(channel::receive(
                        read,
                        crate::model::storage_transfer::GRANT_LIMIT,
                    ))
                };
            }
            macro_rules! send {
                ($value:expr) => {
                    tokio::time::timeout(
                        Duration::from_secs(60),
                        message::send_message(&mut write, &$value, 1024 * 1024),
                    )
                    .await
                    .map_err(|_| Status::deadline_exceeded("storage reply timed out"))?
                    .map_err(|_| Status::unavailable("storage connection interrupted"))?
                };
            }
            macro_rules! unary {
                ($call:expr) => {{
                    message::accept(&mut write).await?;
                    let reply = $call.await?.into_inner();
                    send!(reply);
                }};
            }
            macro_rules! stream {
                ($call:expr) => {{
                    let mut output = $call.await?.into_inner();
                    message::accept(&mut write).await?;
                    while let Some(item) = output.try_next().await? {
                        send!(item);
                    }
                }};
            }
            match method {
                StorageNodeStageRange => {
                    let slot = self.ranges.reserve()?;
                    let piece: wire::StorageRangePiece = tokio::time::timeout(
                        Duration::from_secs(30),
                        control::input(
                            &mut read,
                            crate::model::storage_transfer::RESUME_UNIT
                                + crate::model::storage_transfer::GRANT_LIMIT,
                        ),
                    )
                    .await
                    .map_err(|_| Status::deadline_exceeded("range upload timed out"))??;
                    let auth = super::transfer::Authorization::open(
                        self.node.clone(),
                        &piece.grant_json,
                        slot,
                    )
                    .map_err(transfer::error)?;
                    let ticket = self.ranges.insert(call.peer.claims.node_id, auth, piece)?;
                    message::accept(&mut write).await?;
                    send!(wire::StorageResult {
                        result_json: ticket.as_bytes().to_vec()
                    });
                }
                StorageNodeWrite => {
                    let mut req = many!();
                    req.extensions_mut().insert(call.peer.clone());
                    unary!(self.write(req));
                }
                StorageNodeForward => unary!(self.forward(many!())),
                StorageNodeRead => stream!(self.read(many!())),
                StorageNodeVerify => stream!(self.verify(many!())),
                StorageNodeInventory => stream!(self.inventory(many!())),
                StorageNodeRanges => unary!(self.ranges(one!())),
                StorageNodeState => unary!(self.state(one!())),
                StorageNodeRemove => unary!(self.remove(one!())),
                StorageNodePublish => unary!(self.publish(one!())),
                StorageNodeInspect => unary!(self.inspect(one!())),
                StorageNodeLayouts => stream!(self.layouts(one!())),
                _ => return Err(Status::unimplemented("unknown storage method")),
            }
            message::finish(&mut write)
                .await
                .map_err(|_| Status::unavailable("storage connection interrupted"))
        }
        .await;
        if let Err(status) = result {
            let _ = message::status(&mut write, &status).await;
        }
    }
}
