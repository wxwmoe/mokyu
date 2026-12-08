use super::{MESSAGE_LIMIT, PROTOCOL, SESSION_LIMIT, wire};
use crate::{
    app::App,
    cluster::NodeState,
    model::{self, session},
};
use anyhow::Context as _;
use std::{pin::Pin, sync::Arc, time::Duration};
use tonic::{Request, Response, Status};
use uuid::Uuid;
use wire::{
    node_control_server::NodeControl, node_multipart_server::NodeMultipart,
    node_objects_server::NodeObjects, node_reads_server::NodeReads,
    node_storage_server::NodeStorage, node_work_server::NodeWork, node_writes_server::NodeWrites,
    storage_control_server::StorageControl,
};

#[derive(Clone)]
struct Service {
    app: Arc<App>,
}

fn identity<T>(request: &Request<T>) -> Result<NodeState, Status> {
    request
        .extensions()
        .get::<NodeState>()
        .cloned()
        .ok_or_else(|| Status::unauthenticated("node identity is required"))
}

pub(crate) async fn native(
    app: Arc<App>,
    claims: &crate::cluster::certificate::Claims,
    method: wire::NodeMethod,
    mut stream: super::transport::connection::Stream,
) {
    use super::transport::{channel, message};
    use tokio::io::AsyncReadExt;
    let prepare = async {
        let permit = app
            .control_admission
            .enter()
            .ok_or_else(|| Status::unavailable("control is preparing to go offline"))?;
        let node = app
            .node_sessions
            .transport_identity(claims, &app.secrets.credential_key)
            .await
            .map_err(|_| Status::permission_denied("node identity is inactive"))?;
        if !matches!(
            node.role.as_str(),
            "data" | "worker" | "node" | "storage" | "relay"
        ) || (node.role == "storage" && !method.admits_storage())
            || (node.role == "relay" && !method.admits_relay())
        {
            return Err(Status::permission_denied(
                "role cannot use this control method",
            ));
        }
        Ok((permit, node))
    };
    let (_permit, node) = match tokio::time::timeout(Duration::from_secs(5), prepare)
        .await
        .unwrap_or_else(|_| Err(Status::deadline_exceeded("control admission timed out")))
    {
        Ok(value) => value,
        Err(status) => {
            let _ = message::status(&mut stream, &status).await;
            return;
        }
    };
    let service = Service { app };
    if method == wire::NodeMethod::NodeSessionsNodeSession {
        let (rx, mut tx) = tokio::io::split(stream);
        let mut request = Request::new(channel::receive(rx, SESSION_LIMIT));
        request.extensions_mut().insert(node);
        let run = async {
            use futures_util::StreamExt;
            let mut replies = service.node_session(request).await?.into_inner();
            while let Some(reply) = replies.next().await {
                message::send_message(&mut tx, &reply?, SESSION_LIMIT)
                    .await
                    .map_err(|_| Status::unavailable("node disconnected"))?;
            }
            message::finish(&mut tx)
                .await
                .map_err(|_| Status::unavailable("node disconnected"))
        };
        if let Err(error) = run.await {
            let _ = message::status(&mut tx, &error).await;
        }
        return;
    }
    let handle = async {
        let flags = stream.read_u8().await.map_err(message::io)?;
        if flags > 1 || flags == 1 && method != wire::NodeMethod::NodeStorageAdvanceWindow {
            return Err(Status::invalid_argument("invalid control options"));
        }
        macro_rules! invoke {
            ($name:ident) => {{
                let mut request = Request::new(
                    super::transport::control::input(&mut stream, method.input_limit()).await?,
                );
                request.extensions_mut().insert(node);
                request.extensions_mut().insert(Coalesce(flags == 1));
                let reply = service.$name(request).await?.into_inner();
                message::send_message(&mut stream, &reply, MESSAGE_LIMIT)
                    .await
                    .map_err(|_| Status::unavailable("node disconnected"))?;
                message::finish(&mut stream)
                    .await
                    .map_err(|_| Status::unavailable("node disconnected"))
            }};
        }
        wire::dispatch_control_unary!(method, invoke)
    };
    let result = tokio::time::timeout(Duration::from_secs(15), handle)
        .await
        .unwrap_or_else(|_| Err(Status::deadline_exceeded("control request timed out")));
    if let Err(error) = result {
        let _ = message::status(&mut stream, &error).await;
    }
}

#[derive(Clone, Copy)]
struct Coalesce(bool);

#[tonic::async_trait]
impl StorageControl for Service {
    async fn sample(
        &self,
        request: Request<wire::StorageSample>,
    ) -> Result<Response<wire::StorageSampleReply>, Status> {
        let node = identity(&request)?;
        let input = request.into_inner();
        let run = super::read::run(input.run.clone())?;
        let sample = serde_json::from_slice(&input.sample_json)
            .map_err(|_| Status::invalid_argument("invalid storage sample"))?;
        let announce = bounded(self.app.storage_clusters.sample_capacity(
            &node,
            &self.app.secrets.credential_key,
            run,
            sample,
        ))
        .await?;
        let report_accepted = if input.report_json.is_empty() {
            false
        } else {
            let (_, report, interval) = super::session::report(wire::NodeReportRequest {
                run: input.run,
                report_json: input.report_json,
                sample_interval_seconds: 0,
            })?;
            bounded(self.app.node_sessions.report_session(
                &node,
                &self.app.secrets.credential_key,
                run,
                &report,
                interval,
            ))
            .await?
        };
        Ok(Response::new(wire::StorageSampleReply {
            announce,
            report_accepted,
        }))
    }

    async fn announce(
        &self,
        request: Request<wire::StorageAnnouncement>,
    ) -> Result<Response<wire::StorageRegistration>, Status> {
        let node = identity(&request)?;
        if node.role != "storage" {
            return Err(Status::permission_denied("storage identity is required"));
        }
        let input = request.into_inner();
        let run = super::read::run(input.run)?;
        let announcement: model::storage_cluster::Announcement =
            serde_json::from_slice(&input.announcement_json)
                .map_err(|_| Status::invalid_argument("invalid storage announcement"))?;
        announcement
            .validate()
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let registration = bounded(self.app.storage_clusters.announce_at(
            &node,
            &self.app.secrets.credential_key,
            run,
            announcement,
            (input.sampled_us != 0).then_some(input.sampled_us),
        ))
        .await?;
        Ok(Response::new(wire::StorageRegistration {
            supports_samples: true,
            registration_json: serde_json::to_vec(&registration)
                .map_err(|_| Status::internal("encode storage registration"))?,
        }))
    }
}

#[tonic::async_trait]
impl NodeStorage for Service {
    async fn report_read_damage(
        &self,
        request: Request<wire::NativeMaintenanceRequest>,
    ) -> Result<Response<wire::StorageResult>, Status> {
        let node = identity(&request)?;
        let input = request.into_inner();
        let run = super::read::run(input.run)?;
        let report = serde_json::from_slice(&input.input_json)
            .map_err(|_| Status::invalid_argument("invalid storage read failure"))?;
        bounded(
            self.app
                .node_sessions
                .sync_node(&node, &self.app.secrets.credential_key, run),
        )
        .await?;
        bounded(self.app.native_storage.read_damage(&report)).await?;
        Ok(Response::new(wire::StorageResult {
            result_json: vec![],
        }))
    }

    async fn replicate(
        &self,
        request: Request<wire::NativeMaintenanceRequest>,
    ) -> Result<Response<wire::StorageResult>, Status> {
        let node = identity(&request)?;
        let input = request.into_inner();
        let run = super::read::run(input.run)?;
        let input = serde_json::from_slice(&input.input_json)
            .map_err(|_| Status::invalid_argument("invalid native replication request"))?;
        let result = bounded(self.app.native_storage.node_replicate(&node, run, input)).await?;
        Ok(Response::new(wire::StorageResult {
            result_json: serde_json::to_vec(&result)
                .map_err(|_| Status::internal("encode native replication result"))?,
        }))
    }

    async fn maintain(
        &self,
        request: Request<wire::NativeMaintenanceRequest>,
    ) -> Result<Response<wire::StorageResult>, Status> {
        let node = identity(&request)?;
        let input = request.into_inner();
        let run = super::read::run(input.run)?;
        let input = serde_json::from_slice(&input.input_json)
            .map_err(|_| Status::invalid_argument("invalid native maintenance request"))?;
        let result = bounded(async {
            let result = self
                .app
                .native_storage
                .node_maintenance(&node, run, &input)
                .await?;
            if let crate::model::storage_native::access::MaintenanceAction::Collect { payload } =
                input.action
            {
                let backend = self.app.storage.store_backend(input.storage)?;
                let native = backend
                    .native
                    .as_ref()
                    .context("cleanup backend is not native")?;
                anyhow::ensure!(
                    native.reclaim_blocks(payload).await?,
                    crate::model::Error::OperationAborted
                );
            }
            Ok(result)
        })
        .await?;
        Ok(Response::new(wire::StorageResult {
            result_json: serde_json::to_vec(&result)
                .map_err(|_| Status::internal("encode native maintenance result"))?,
        }))
    }

    async fn prepare_upload(
        &self,
        request: Request<wire::NativeUploadRequest>,
    ) -> Result<Response<wire::NativePrepared>, Status> {
        let node = identity(&request)?;
        let input = request.into_inner();
        let run = super::read::run(input.run)?;
        let upload = serde_json::from_slice(&input.input_json)
            .map_err(|_| Status::invalid_argument("invalid native upload request"))?;
        let (intent, expires) = bounded(self.app.native_storage.node_upload(
            &node,
            run,
            &upload,
            input.region.as_deref(),
        ))
        .await?;
        let window_json = if input.first_window {
            let first = bounded(self.app.native_storage.write_window_until(
                intent.operation,
                0,
                1,
                expires,
            ))
            .await?;
            serde_json::to_vec(&first)
                .map_err(|_| Status::internal("encode native write window"))?
        } else {
            Vec::new()
        };
        Ok(Response::new(wire::NativePrepared {
            window_json,
            result_json: serde_json::to_vec(&intent)
                .map_err(|_| Status::internal("encode native write intent"))?,
        }))
    }

    async fn write_window(
        &self,
        request: Request<wire::NativeWriteWindow>,
    ) -> Result<Response<wire::StorageResult>, Status> {
        let node = identity(&request)?;
        let input = request.into_inner();
        let run = super::read::run(input.run)?;
        let operation = super::uuid(&input.operation_id)?;
        let upload = serde_json::from_slice(&input.input_json)
            .map_err(|_| Status::invalid_argument("invalid native upload request"))?;
        let plan = bounded(self.app.native_storage.node_write_window(
            &node,
            run,
            &upload,
            operation,
            input.sequence,
            1,
            0,
        ))
        .await?;
        Ok(Response::new(wire::StorageResult {
            result_json: serde_json::to_vec(&plan)
                .map_err(|_| Status::internal("encode native write window"))?,
        }))
    }

    async fn advance_window(
        &self,
        request: Request<wire::NativeAdvance>,
    ) -> Result<Response<wire::NativeAdvanced>, Status> {
        let node = identity(&request)?;
        let wide = request.extensions().get::<Coalesce>().is_some_and(|c| c.0);
        let input = request.into_inner();
        let next = input
            .next
            .ok_or_else(|| Status::invalid_argument("missing next window"))?;
        let run = super::read::run(next.run)?;
        let operation = super::uuid(&next.operation_id)?;
        let upload = serde_json::from_slice(&next.input_json)
            .map_err(|_| Status::invalid_argument("invalid native upload request"))?;
        let completed: Vec<model::storage_transfer::Completion> =
            serde_json::from_slice(&input.receipts_json)
                .map_err(|_| Status::invalid_argument("invalid native receipts"))?;
        let previous = next
            .sequence
            .checked_sub(1)
            .ok_or_else(|| Status::invalid_argument("invalid next sequence"))?;
        if completed.is_empty()
            || !completed
                .iter()
                .any(|c| c.receipt.receipt.header.sequence == previous)
            || completed
                .iter()
                .any(|c| c.receipt.receipt.header.sequence > previous)
        {
            return Err(Status::invalid_argument(
                "receipts do not precede the next window",
            ));
        }
        bounded(
            self.app
                .native_storage
                .node_accept(&node, run, &upload, operation, &completed),
        )
        .await?;
        #[cfg(feature = "fault-injection")]
        crate::faults::point("native-window-accepted").await;
        let next = bounded(self.app.native_storage.node_write_window(
            &node,
            run,
            &upload,
            operation,
            next.sequence,
            if wide { input.desired } else { 1 },
            input.sequence_ms,
        ))
        .await;
        // The previous transaction is durable even when allocation must be retried.
        let window_json = match next {
            Ok(plan) => {
                serde_json::to_vec(&plan).map_err(|_| Status::internal("encode next window"))?
            }
            Err(_) => Vec::new(),
        };
        Ok(Response::new(wire::NativeAdvanced {
            accepted_through: previous,
            window_json,
        }))
    }

    async fn accept_upload(
        &self,
        request: Request<wire::NativeUploadResult>,
    ) -> Result<Response<wire::StorageResult>, Status> {
        let node = identity(&request)?;
        let input = request.into_inner();
        let run = super::read::run(input.run)?;
        let operation = super::uuid(&input.operation_id)?;
        let upload = serde_json::from_slice(&input.input_json)
            .map_err(|_| Status::invalid_argument("invalid native upload request"))?;
        let completed: Vec<_> = serde_json::from_slice(&input.receipts_json)
            .map_err(|_| Status::invalid_argument("invalid native upload receipts"))?;
        bounded(
            self.app
                .native_storage
                .node_accept(&node, run, &upload, operation, &completed),
        )
        .await?;
        Ok(Response::new(wire::StorageResult {
            result_json: Vec::new(),
        }))
    }

    async fn renew_upload(
        &self,
        request: Request<wire::NativeReadRenewal>,
    ) -> Result<Response<wire::StorageRequest>, Status> {
        let node = identity(&request)?;
        let input = request.into_inner();
        let run = super::read::run(input.run)?;
        let access = serde_json::from_slice(&input.access_json)
            .map_err(|_| Status::invalid_argument("invalid native upload access"))?;
        let grant = serde_json::from_slice(&input.grant_json)
            .map_err(|_| Status::invalid_argument("invalid storage authority"))?;
        let grant = bounded(
            self.app
                .native_storage
                .renew_write(&node, run, &access, &grant),
        )
        .await?;
        Ok(Response::new(wire::StorageRequest {
            grant_json: serde_json::to_vec(&grant)
                .map_err(|_| Status::internal("encode storage authority"))?,
        }))
    }

    async fn read(
        &self,
        request: Request<wire::NativeReadRequest>,
    ) -> Result<Response<wire::NativeReadReply>, Status> {
        let node = identity(&request)?;
        let input = request.into_inner();
        let run = super::read::run(input.run)?;
        let mut request: crate::model::storage_native::access::ReadRequest =
            serde_json::from_slice(&input.request_json)
                .map_err(|_| Status::invalid_argument("invalid native read request"))?;
        request.first = input
            .first_window_json
            .as_deref()
            .map(serde_json::from_slice)
            .transpose()
            .map_err(|_| Status::invalid_argument("invalid first read window"))?;
        let plan = bounded(self.app.native_storage.node_read(&node, run, &request)).await?;
        Ok(Response::new(wire::NativeReadReply {
            plan_json: serde_json::to_vec(&plan)
                .map_err(|_| Status::internal("encode native read plan"))?,
        }))
    }

    async fn renew_read(
        &self,
        request: Request<wire::NativeReadRenewal>,
    ) -> Result<Response<wire::StorageRequest>, Status> {
        let node = identity(&request)?;
        let input = request.into_inner();
        let run = super::read::run(input.run)?;
        let access = serde_json::from_slice(&input.access_json)
            .map_err(|_| Status::invalid_argument("invalid native read access"))?;
        let grant = serde_json::from_slice(&input.grant_json)
            .map_err(|_| Status::invalid_argument("invalid storage authority"))?;
        let grant = bounded(
            self.app
                .native_storage
                .renew_read(&node, run, &access, &grant),
        )
        .await?;
        Ok(Response::new(wire::StorageRequest {
            grant_json: serde_json::to_vec(&grant)
                .map_err(|_| Status::internal("encode storage authority"))?,
        }))
    }
}

pub(super) fn failure(error: anyhow::Error) -> Status {
    use model::Error;
    tracing::debug!(?error, "node operation failed");
    let mut status = match model::error(&error) {
        Some(Error::NodeAuthentication) => {
            Status::unauthenticated("invalid node identity or credential")
        }
        Some(Error::NodeInactive) => Status::permission_denied("node or deployment is inactive"),
        Some(Error::NodeConflict) => Status::aborted("node is owned by another boot or session"),
        Some(Error::NodeExpired) => Status::failed_precondition("node run is expired or retired"),
        Some(Error::SourceUnavailable) => {
            Status::failed_precondition("read source or payload revision is unavailable")
        }
        Some(Error::NodeSourcePending) => {
            let mut status = Status::failed_precondition("node read source is not shared yet");
            status
                .metadata_mut()
                .insert("mokyu-retryable", "source-pending".parse().unwrap());
            status
        }
        Some(Error::NodeLimit) => {
            Status::resource_exhausted("node boot history is full; rotate its credential")
        }
        Some(Error::NodeReadLimit) => {
            Status::resource_exhausted("node read exceeds its resource or message budget")
        }
        Some(Error::NodeWriteLimit) => Status::resource_exhausted("node write capacity is full"),
        Some(Error::NodeWorkLimit) => {
            Status::resource_exhausted("node work exceeds its resource or message budget")
        }
        Some(reason @ (Error::NodeWriteBusy | Error::ChunkBusy | Error::StorageCopiesPending)) => {
            let mut status = Status::resource_exhausted(reason.to_string());
            status
                .metadata_mut()
                .insert("mokyu-retryable", "write-capacity".parse().unwrap());
            status
        }
        Some(Error::NodeOperationExpired) => {
            Status::failed_precondition("node operation is outside its admission window")
        }
        Some(Error::NodeOperationConflict) => {
            Status::already_exists("node operation parameters changed")
        }
        Some(Error::NodeOperationMissing) => Status::not_found("node operation was not found"),
        Some(Error::StorageObjectMissing) => {
            let mut status = Status::not_found("native storage object was not found");
            status
                .metadata_mut()
                .insert("mokyu-storage", "object-missing".parse().unwrap());
            status
        }
        Some(Error::RedundancyBacklog) => {
            Status::resource_exhausted("redundancy pending key limit reached")
        }
        Some(Error::QuotaExceeded) => Status::resource_exhausted("storage quota exceeded"),
        Some(Error::OperationAborted) => Status::aborted("operation was aborted"),
        Some(Error::NodeReadBusy) => {
            let mut status = Status::resource_exhausted("node read capacity is busy");
            status
                .metadata_mut()
                .insert("mokyu-retryable", "read-capacity".parse().unwrap());
            status
        }
        _ if error.downcast_ref::<s3s::S3Error>().is_some() => {
            let code = error.downcast_ref::<s3s::S3Error>().unwrap().code();
            match code {
                s3s::S3ErrorCode::AccessDenied => Status::permission_denied("access denied"),
                s3s::S3ErrorCode::NoSuchBucket => Status::not_found("bucket was not found"),
                s3s::S3ErrorCode::NoSuchKey => Status::not_found("object was not found"),
                s3s::S3ErrorCode::NoSuchUpload => Status::not_found("upload was not found"),
                s3s::S3ErrorCode::NotImplemented => {
                    Status::unimplemented("operation is unsupported")
                }
                s3s::S3ErrorCode::ServiceUnavailable => {
                    Status::unavailable("storage is temporarily unavailable")
                }
                s3s::S3ErrorCode::SlowDown => Status::resource_exhausted("write admission is busy"),
                s3s::S3ErrorCode::InvalidBucketState => {
                    Status::failed_precondition("bucket cannot accept writes")
                }
                s3s::S3ErrorCode::OperationAborted => Status::aborted("operation was aborted"),
                s3s::S3ErrorCode::PreconditionFailed => {
                    Status::failed_precondition("write condition failed")
                }
                s3s::S3ErrorCode::IncompleteBody => {
                    Status::failed_precondition("write body is incomplete")
                }
                s3s::S3ErrorCode::InvalidArgument
                | s3s::S3ErrorCode::InvalidRequest
                | s3s::S3ErrorCode::EntityTooLarge
                | s3s::S3ErrorCode::EntityTooSmall
                | s3s::S3ErrorCode::InvalidPart
                | s3s::S3ErrorCode::InvalidPartOrder
                | s3s::S3ErrorCode::BadDigest => Status::invalid_argument("invalid node request"),
                _ => Status::unavailable("control operation is unavailable"),
            }
        }
        _ if error
            .downcast_ref::<sqlx::Error>()
            .and_then(sqlx::Error::as_database_error)
            .and_then(|error| error.code())
            .is_some_and(|code| matches!(code.as_ref(), "55P03" | "57014")) =>
        {
            Status::resource_exhausted("control database is busy")
        }
        _ => {
            let database_code = error
                .downcast_ref::<sqlx::Error>()
                .and_then(sqlx::Error::as_database_error)
                .and_then(|error| error.code());
            let column = match error.downcast_ref::<sqlx::Error>() {
                Some(sqlx::Error::ColumnDecode { index, .. }) => Some(index.as_str()),
                _ => None,
            };
            tracing::warn!(?database_code, column, "node RPC database operation failed");
            Status::unavailable("control operation is unavailable")
        }
    };
    let business = match model::error(&error) {
        Some(Error::RedundancyBacklog) => Some("SlowDown"),
        Some(Error::QuotaExceeded) => Some("QuotaExceeded"),
        Some(Error::OperationAborted) => Some("OperationAborted"),
        _ => error
            .downcast_ref::<s3s::S3Error>()
            .and_then(|error| match error.code() {
                s3s::S3ErrorCode::AccessDenied => Some("AccessDenied"),
                s3s::S3ErrorCode::NoSuchBucket => Some("NoSuchBucket"),
                s3s::S3ErrorCode::NoSuchKey => Some("NoSuchKey"),
                s3s::S3ErrorCode::InvalidBucketState => Some("InvalidBucketState"),
                s3s::S3ErrorCode::OperationAborted => Some("OperationAborted"),
                s3s::S3ErrorCode::PreconditionFailed => Some("PreconditionFailed"),
                s3s::S3ErrorCode::IncompleteBody => Some("IncompleteBody"),
                s3s::S3ErrorCode::NoSuchUpload => Some("NoSuchUpload"),
                s3s::S3ErrorCode::NotImplemented => Some("NotImplemented"),
                s3s::S3ErrorCode::ServiceUnavailable => Some("ServiceUnavailable"),
                s3s::S3ErrorCode::SlowDown => Some("SlowDown"),
                s3s::S3ErrorCode::InvalidArgument => Some("InvalidArgument"),
                s3s::S3ErrorCode::InvalidRequest => Some("InvalidRequest"),
                s3s::S3ErrorCode::EntityTooLarge => Some("EntityTooLarge"),
                s3s::S3ErrorCode::EntityTooSmall => Some("EntityTooSmall"),
                s3s::S3ErrorCode::InvalidPart => Some("InvalidPart"),
                s3s::S3ErrorCode::InvalidPartOrder => Some("InvalidPartOrder"),
                s3s::S3ErrorCode::BadDigest => Some("BadDigest"),
                _ => None,
            }),
    };
    if let Some(code) = business {
        status
            .metadata_mut()
            .insert("mokyu-s3-code", code.parse().unwrap());
    }
    status
}

#[tonic::async_trait]
impl NodeObjects for Service {
    async fn change_objects(
        &self,
        request: Request<wire::ChangeObjectsRequest>,
    ) -> Result<Response<wire::ChangeObjectsReply>, Status> {
        let node = data_identity(&request)?;
        let input = super::object::change(request.into_inner())?;
        let outcome = bounded(self.app.node_requests.change_objects(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        self.app.wake_gc.notify_one();
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-objects-changed").await;
        Ok(Response::new(super::object::reply(outcome)))
    }
}

#[tonic::async_trait]
impl NodeWrites for Service {
    async fn stage_raw_pages(
        &self,
        request: Request<wire::StageNativePagesRequest>,
    ) -> Result<Response<wire::NativeFinishReply>, Status> {
        let node = write_identity(&request)?;
        let input = super::native::pages(request.into_inner())?;
        bounded(self.app.node_writes.stage_raw_pages(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        Ok(Response::new(wire::NativeFinishReply {}))
    }
    async fn check_raw_files(
        &self,
        request: Request<wire::LocalFilesRequest>,
    ) -> Result<Response<wire::FilesReply>, Status> {
        let node = data_identity(&request)?;
        let input = super::native::inventory(write_request(request)?)?;
        let reply = bounded(self.app.node_writes.check_raw_files(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        Ok(Response::new(wire::FilesReply {
            files_json: serde_json::to_vec(&reply)
                .map_err(|_| Status::internal("encode raw files"))?,
        }))
    }
    async fn prepare_local_part(
        &self,
        request: Request<wire::PrepareLocalPartRequest>,
    ) -> Result<Response<wire::WriteReply>, Status> {
        let node = data_identity(&request)?;
        let input = super::native::local(write_request(request)?)?;
        let reply = bounded(self.app.node_writes.prepare_local_part(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        Ok(Response::new(super::write::reply(reply)?))
    }
    async fn prepare_tail(
        &self,
        request: Request<wire::PrepareTailRequest>,
    ) -> Result<Response<wire::PreparedTail>, Status> {
        let node = data_identity(&request)?;
        let input = super::write::prepare_tail(write_request(request)?)?;
        let reply = bounded(self.app.node_writes.prepare_tail(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-tail-prepared").await;
        Ok(Response::new(super::write::tail(reply)))
    }
    async fn commit_tail(
        &self,
        request: Request<wire::WriteRequest>,
    ) -> Result<Response<wire::PreparedTail>, Status> {
        let node = data_identity(&request)?;
        let input = super::write::lookup(write_request(request)?)?;
        let reply = bounded(self.app.node_writes.commit_tail(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-tail-committed").await;
        Ok(Response::new(super::write::tail(reply)))
    }
    async fn prepare_raw(
        &self,
        request: Request<wire::PrepareRawRequest>,
    ) -> Result<Response<wire::PreparedRaw>, Status> {
        let node = write_identity(&request)?;
        let input = super::write::prepare_raw(request.into_inner())?;
        let reply = bounded(self.app.node_writes.prepare_raw(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-raw-prepared").await;
        Ok(Response::new(super::write::raw(reply)))
    }

    async fn commit_raw(
        &self,
        request: Request<wire::CommitRawRequest>,
    ) -> Result<Response<wire::PreparedRaw>, Status> {
        let node = write_identity(&request)?;
        let input = super::write::commit_raw(write_request(request)?)?;
        let reply = bounded(self.app.node_writes.commit_raw(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-raw-committed").await;
        Ok(Response::new(super::write::raw(reply)))
    }
    async fn prepare_chunks(
        &self,
        request: Request<wire::PrepareChunksRequest>,
    ) -> Result<Response<wire::PreparedChunks>, Status> {
        let node = write_identity(&request)?;
        let input = super::write::prepare(write_request(request)?)?;
        let writes = &self.app.node_writes;
        let assembly =
            bounded(writes.prepare_chunks(&node, &self.app.secrets.credential_key, input.clone()))
                .await?;
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-chunks-allocated").await;
        if !assembly.committed {
            if let Some(source) = assembly
                .items
                .iter()
                .find_map(|item| item.repair_sources.first())
            {
                self.app
                    .storage
                    .verify_repair_namespace(source)
                    .await
                    .map_err(failure)?;
            }
        }
        let mut nonces = Vec::new();
        if !assembly.ready && !assembly.committed {
            let mut seen = std::collections::HashSet::new();
            for item in assembly.items.iter().filter(|item| !item.reused) {
                let chunk = &item.chunk;
                if chunk.algorithm != "none" && seen.insert(chunk.uuid) {
                    let value = self
                        .app
                        .storage
                        .encoding_nonce(
                            &chunk.algorithm,
                            chunk.block_key_id,
                            chunk.created_at,
                            crate::content::nonce::CHUNK,
                        )
                        .await
                        .map_err(failure)?
                        .ok_or_else(|| Status::internal("missing reserved nonce"))?;
                    nonces.push(model::node_chunk::Nonce {
                        chunk: chunk.uuid,
                        value,
                    });
                }
            }
        }
        let reply =
            bounded(writes.activate_chunks(&node, &self.app.secrets.credential_key, input, nonces))
                .await?;
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-chunks-prepared").await;
        Ok(Response::new(super::write::prepared(reply)?))
    }

    async fn commit_chunks(
        &self,
        request: Request<wire::CommitChunksRequest>,
    ) -> Result<Response<wire::WriteBatchReply>, Status> {
        let node = write_identity(&request)?;
        let mut input = super::write::commit(write_request(request)?)?;
        let batch_id = input.batch as u64;
        let writes = &self.app.node_writes;
        let key = &self.app.secrets.credential_key;
        let step = bounded(writes.commit_chunk_batch(&node, key, &mut input, &[])).await?;
        let end = match step {
            model::node_chunk::CommitStep::Complete(end) => end,
            model::node_chunk::CommitStep::Verify(repairs) => {
                #[cfg(feature = "fault-injection")]
                crate::faults::point("repair-stored").await;
                let mut verified = Vec::with_capacity(repairs.len());
                for repair in &repairs {
                    self.app
                        .storage
                        .verify_chunk(&repair.chunk)
                        .await
                        .map_err(failure)?;
                    verified.push(repair.chunk.encoding_id);
                }
                self.app
                    .storage
                    .verify_repair_namespace(&repairs[0].sources[0])
                    .await
                    .map_err(failure)?;
                #[cfg(feature = "fault-injection")]
                crate::faults::point("repair-before-commit").await;
                bounded(writes.commit_chunk_batch(&node, key, &mut input, &verified))
                    .await?
                    .end()
                    .map_err(failure)?
            }
        };
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-chunks-committed").await;
        Ok(Response::new(wire::WriteBatchReply {
            batch_id,
            end: end as u64,
        }))
    }

    async fn copy_references(
        &self,
        request: Request<wire::CopyReferencesRequest>,
    ) -> Result<Response<wire::WriteBatchReply>, Status> {
        let node = data_identity(&request)?;
        let input = super::write::copy(write_request(request)?)?;
        let batch_id = input.batch as u64;
        let end = bounded(self.app.node_writes.copy_write_references(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-references-copied").await;
        Ok(Response::new(wire::WriteBatchReply {
            batch_id,
            end: end as u64,
        }))
    }

    async fn publish_write(
        &self,
        request: Request<wire::PublishWriteRequest>,
    ) -> Result<Response<wire::WriteReply>, Status> {
        let node = write_identity(&request)?;
        // A copied object can retain up to 10,000 decimal i64 part boundaries.
        if prost::Message::encoded_len(request.get_ref())
            > model::node_write::REQUEST_LIMIT + 10_000 * 20
        {
            return Err(Status::resource_exhausted(
                "publication exceeds message budget",
            ));
        }
        let request = request.into_inner();
        let source = request
            .raw_source_id
            .as_deref()
            .map(super::uuid)
            .transpose()?;
        let input = super::write::publish(request)?;
        let writes = &self.app.node_writes;
        let key = &self.app.secrets.credential_key;
        let reply = match source {
            Some(source) => bounded(writes.publish_raw(&node, key, input, source)).await?,
            None => bounded(writes.publish_write(&node, key, input)).await?,
        };
        self.app.wake_gc.notify_one();
        self.app.wake_raw_uploads.notify_one();
        self.app.wake_tasks.notify_one();
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-write-published").await;
        Ok(Response::new(super::write::reply(reply)?))
    }

    async fn begin_write(
        &self,
        request: Request<wire::BeginWriteRequest>,
    ) -> Result<Response<wire::WriteReply>, Status> {
        let node = data_identity(&request)?;
        let input = super::write::begin(write_request(request)?)?;
        let reply = bounded(self.app.node_writes.begin_write(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-write-opened").await;
        Ok(Response::new(super::write::reply(reply)?))
    }

    async fn write_status(
        &self,
        request: Request<wire::WriteRequest>,
    ) -> Result<Response<wire::WriteReply>, Status> {
        let reply = self.write_lookup(request, false).await?;
        #[cfg(feature = "fault-injection")]
        if crate::faults::requested("node-write-status-contended") {
            crate::faults::point("node-write-status-contended").await;
            return Err(failure(model::Error::OperationAborted.into()));
        }
        Ok(reply)
    }

    async fn abort_write(
        &self,
        request: Request<wire::WriteRequest>,
    ) -> Result<Response<wire::WriteReply>, Status> {
        self.write_lookup(request, true).await
    }
}

fn write_identity<T>(request: &Request<T>) -> Result<NodeState, Status> {
    let node = request
        .extensions()
        .get::<NodeState>()
        .cloned()
        .ok_or_else(|| Status::unauthenticated("node identity is required"))?;
    if !matches!(node.role.as_str(), "data" | "worker" | "node") {
        return Err(Status::permission_denied(
            "request requires a data, worker or node node",
        ));
    }
    Ok(node)
}

fn write_request<T: prost::Message>(request: Request<T>) -> Result<T, Status> {
    if request.get_ref().encoded_len() > model::node_write::REQUEST_LIMIT {
        return Err(Status::resource_exhausted(
            "node write exceeds message budget",
        ));
    }
    Ok(request.into_inner())
}

fn data_identity<T>(request: &Request<T>) -> Result<NodeState, Status> {
    let node = write_identity(request)?;
    if !matches!(node.role.as_str(), "data" | "node") {
        return Err(Status::permission_denied("request requires a data node"));
    }
    Ok(node)
}

impl Service {
    async fn write_lookup(
        &self,
        request: Request<wire::WriteRequest>,
        abort: bool,
    ) -> Result<Response<wire::WriteReply>, Status> {
        let node = write_identity(&request)?;
        let input = super::write::lookup(request.into_inner())?;
        let reply = bounded(self.app.node_writes.write_status(
            &node,
            &self.app.secrets.credential_key,
            input,
            abort,
        ))
        .await?;
        Ok(Response::new(super::write::reply(reply)?))
    }
}

#[tonic::async_trait]
impl NodeReads for Service {
    async fn report_origin(
        &self,
        request: Request<wire::OriginReport>,
    ) -> Result<Response<wire::OriginReported>, Status> {
        let node = identity(&request)?;
        if !matches!(node.role.as_str(), "data" | "node") {
            return Err(Status::permission_denied(
                "origin reports require a data node",
            ));
        }
        let input = request.into_inner();
        bounded(self.app.node_reads.report_origin(
            &node,
            &self.app.secrets.credential_key,
            super::read::run(input.run)?,
            crate::model::task::Execution {
                id: super::uuid(&input.task_id)?,
                token: super::uuid(&input.token)?,
            },
            input.bytes,
            input.conflict,
        ))
        .await?;
        Ok(Response::new(wire::OriginReported {}))
    }
    async fn mirror_read(
        &self,
        request: Request<wire::ReadRequest>,
    ) -> Result<Response<wire::ReadReply>, Status> {
        let node = identity(&request)?;
        if !matches!(node.role.as_str(), "data" | "node") {
            return Err(Status::permission_denied(
                "origin reads require a data node",
            ));
        }
        let input = super::read::query(request.into_inner())?;
        let reply = bounded(self.app.node_reads.mirror_read(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        self.app.work_queued();
        Ok(Response::new(super::read::reply(reply)))
    }
    async fn report_read(
        &self,
        request: Request<wire::ReadReportRequest>,
    ) -> Result<Response<wire::ReadReportReply>, Status> {
        let node = request
            .extensions()
            .get::<NodeState>()
            .cloned()
            .ok_or_else(|| Status::unauthenticated("node identity is required"))?;
        if !matches!(node.role.as_str(), "data" | "worker" | "node") {
            return Err(Status::permission_denied(
                "read reports require a node identity",
            ));
        }
        let input = super::read::report(request.into_inner())?;
        let (tasks, queued) = bounded(self.app.node_reads.report_read(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        if queued {
            self.app.work_queued();
        }
        Ok(Response::new(wire::ReadReportReply {
            task_ids: tasks.into_iter().map(|id| id.to_string()).collect(),
        }))
    }
    async fn open_read(
        &self,
        request: Request<wire::ReadRequest>,
    ) -> Result<Response<wire::ReadReply>, Status> {
        let node = request
            .extensions()
            .get::<NodeState>()
            .cloned()
            .ok_or_else(|| Status::unauthenticated("node identity is required"))?;
        if !matches!(node.role.as_str(), "data" | "node") {
            return Err(Status::permission_denied(
                "object reads require a data node",
            ));
        }
        let input = super::read::query(request.into_inner())?;
        let limit = input.max_bytes;
        let reply = bounded(self.app.node_reads.open_read(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-read-opened").await;
        let reply = super::read::reply(reply);
        if prost::Message::encoded_len(&reply) > limit {
            return Err(Status::resource_exhausted(
                "read reply exceeds message budget",
            ));
        }
        Ok(Response::new(reply))
    }

    async fn refresh_reads(
        &self,
        request: Request<wire::RefreshReadsRequest>,
    ) -> Result<Response<wire::RefreshReadsReply>, Status> {
        let node = request
            .extensions()
            .get::<NodeState>()
            .cloned()
            .ok_or_else(|| Status::unauthenticated("node identity is required"))?;
        let input = super::read::refresh(request.into_inner())?;
        let reply = bounded(self.app.node_reads.refresh_reads(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        let reply = wire::RefreshReadsReply {
            reads: reply.reads.into_iter().map(super::read::reply).collect(),
            materials: reply
                .materials
                .into_iter()
                .map(super::read::material)
                .collect(),
        };
        if prost::Message::encoded_len(&reply) > model::node_read::TARGET_BYTES {
            return Err(Status::resource_exhausted(
                "refresh reply exceeds message budget",
            ));
        }
        Ok(Response::new(reply))
    }

    async fn renew_pending(
        &self,
        request: Request<wire::PendingRenewal>,
    ) -> Result<Response<wire::PendingPermit>, Status> {
        let node = request
            .extensions()
            .get::<NodeState>()
            .cloned()
            .ok_or_else(|| Status::unauthenticated("missing node identity"))?;
        if !matches!(node.role.as_str(), "data" | "node" | "worker") {
            return Err(Status::permission_denied("a read-capable node is required"));
        }
        let r = request.into_inner();
        let uuid = |s: &str| {
            uuid::Uuid::parse_str(s)
                .map_err(|_| Status::invalid_argument("invalid pending source identity"))
        };
        let end = r
            .offset
            .checked_add(r.length)
            .filter(|v| *v > r.offset)
            .ok_or_else(|| Status::invalid_argument("invalid pending range"))?;
        let permit = bounded(self.app.node_reads.renew_pending(
            &node,
            &self.app.secrets.credential_key,
            super::read::run(r.run)?,
            uuid(&r.lease)?,
            uuid(&r.window)?,
            r.window_start,
            uuid(&r.source)?,
            r.offset..end,
        ))
        .await?;
        Ok(Response::new(wire::PendingPermit { permit }))
    }

    async fn read_window(
        &self,
        request: Request<wire::ReadWindowRequest>,
    ) -> Result<Response<wire::ReadReply>, Status> {
        let node = request
            .extensions()
            .get::<NodeState>()
            .cloned()
            .ok_or_else(|| Status::unauthenticated("node identity is required"))?;
        if !matches!(node.role.as_str(), "data" | "worker" | "node") {
            return Err(Status::permission_denied(
                "protected reads require a node identity",
            ));
        }
        let input = super::read::window(request.into_inner())?;
        input
            .cursor
            .stream
            .validate(self.app.config.database.backend)
            .map_err(|_| Status::invalid_argument("invalid stream identity"))?;
        let limit = input.max_bytes;
        let reply = bounded(self.app.node_reads.read_window(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        let reply = super::read::reply(reply);
        if prost::Message::encoded_len(&reply) > limit {
            return Err(Status::resource_exhausted(
                "read reply exceeds message budget",
            ));
        }
        Ok(Response::new(reply))
    }
}

async fn bounded<T>(
    future: impl std::future::Future<Output = anyhow::Result<T>>,
) -> Result<T, Status> {
    tokio::time::timeout(Duration::from_secs(15), future)
        .await
        .map_err(|_| Status::deadline_exceeded("control operation timed out"))?
        .map_err(failure)
}

fn state(snapshot: &session::Snapshot) -> wire::NodeState {
    wire::NodeState {
        deployment_mode: snapshot.mode.clone(),
        mode_revision: snapshot.mode_revision as u64,
        handoff_revision: snapshot.handoff_revision as u64,
        storage_closed: snapshot.storage_closed,
        maintenance: snapshot.maintenance,
        native_pending: snapshot.native_pending,
        work_pending: snapshot.work_pending,
        pending_uploads: snapshot.pending_uploads.max(0) as u64,
        draining: snapshot.draining,
        revisions: snapshot
            .settings
            .iter()
            .filter_map(|(name, _, revision)| {
                Some(wire::Revision {
                    section: super::section(name)? as i32,
                    revision: *revision as u64,
                })
            })
            .collect(),
    }
}

#[tonic::async_trait]
impl NodeControl for Service {
    async fn resolve_peer(
        &self,
        request: Request<wire::PeerQuery>,
    ) -> Result<Response<wire::PeerReply>, Status> {
        let caller = identity(&request)?;
        let input = request.into_inner();
        let id = Uuid::parse_str(&input.node_id)
            .map_err(|_| Status::invalid_argument("invalid peer identity"))?;
        if caller.role == "relay" && input.certificate_json.is_empty() {
            return Err(Status::permission_denied(
                "relays validate presented identities",
            ));
        }
        if !input.certificate_json.is_empty() {
            let certificate: crate::cluster::certificate::Certificate =
                serde_json::from_slice(&input.certificate_json)
                    .map_err(|_| Status::invalid_argument("invalid peer certificate"))?;
            if certificate.claims.node_id != id
                || certificate.claims.deployment_id != caller.deployment_id
            {
                return Err(Status::permission_denied("peer identity mismatch"));
            }
            self.app
                .node_sessions
                .transport_identity(&certificate.claims, &self.app.secrets.credential_key)
                .await
                .map_err(|_| Status::permission_denied("peer identity is inactive"))?;
            return Ok(Response::new(wire::PeerReply {
                endpoint_json: vec![],
            }));
        }
        let endpoint = self
            .app
            .node_sessions
            .node_endpoint(id)
            .await
            .map_err(|_| Status::unavailable("peer directory unavailable"))?
            .ok_or_else(|| Status::not_found("peer has no current endpoint"))?;
        Ok(Response::new(wire::PeerReply {
            endpoint_json: serde_json::to_vec(&endpoint)
                .map_err(|_| Status::internal("invalid node directory record"))?,
        }))
    }

    async fn authorize_relay(
        &self,
        request: Request<wire::RelayRequest>,
    ) -> Result<Response<wire::RelayReply>, Status> {
        let node = request
            .extensions()
            .get::<NodeState>()
            .cloned()
            .ok_or_else(|| Status::unauthenticated("node identity required"))?;
        if !matches!(node.role.as_str(), "data" | "node") {
            return Err(Status::permission_denied("role cannot send S3 transfers"));
        }
        let request = request.into_inner();
        if request.claim.len() > 16 * 1024 {
            return Err(Status::resource_exhausted("relay request is too large"));
        }
        let run = super::read::run(request.run)?;
        let app = &self.app;
        let snapshot = bounded(app.node_sessions.sync_node(
            &node,
            &app.secrets.credential_key,
            run,
        ))
        .await?;
        if snapshot.maintenance || snapshot.storage_closed {
            return Err(Status::failed_precondition("S3 writes are unavailable"));
        }
        let claim = serde_json::from_slice(&request.claim)
            .map_err(|_| Status::invalid_argument("invalid relay operation"))?;
        let grant = bounded(crate::storage::relay::issue(
            app.storage_records.as_ref(),
            app.storage_profiles.as_ref(),
            app.node_sessions.as_ref(),
            app.node_writes.as_ref(),
            app.raw.as_ref(),
            &app.secrets.credential_key,
            node.deployment_id,
            node.node_id,
            claim,
        ))
        .await?;
        Ok(Response::new(wire::RelayReply {
            grant: serde_json::to_vec(&grant)
                .map_err(|_| Status::internal("could not encode relay grant"))?,
        }))
    }
    async fn probe(
        &self,
        request: Request<wire::LatencyProbe>,
    ) -> Result<Response<wire::LatencyReply>, Status> {
        let node = identity(&request)?;
        let ticket = &request.get_ref().ticket;
        let period = chrono::Utc::now().timestamp().div_euclid(60);
        if ticket.len() != 32
            || ![period, period - 1].into_iter().any(|slot| {
                let expected = super::latency::probe_token(
                    &self.app.secrets.credential_key.material,
                    &node,
                    slot,
                );
                aws_lc_rs::constant_time::verify_slices_are_equal(ticket, expected.as_bytes())
                    .is_ok()
            })
        {
            return Err(Status::unauthenticated("invalid latency probe"));
        }
        Ok(Response::new(wire::LatencyReply {}))
    }

    async fn close_node(
        &self,
        request: Request<wire::CloseNodeRequest>,
    ) -> Result<Response<wire::CloseNodeReply>, Status> {
        if prost::Message::encoded_len(request.get_ref()) > 1024 {
            return Err(Status::invalid_argument("invalid node close"));
        }
        let node = request
            .extensions()
            .get::<NodeState>()
            .cloned()
            .ok_or_else(|| Status::unauthenticated("node identity is required"))?;
        let run = super::read::run(request.into_inner().run)?;
        bounded(
            self.app
                .node_sessions
                .close_session(&node, &self.app.secrets.credential_key, run),
        )
        .await?;
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-session-closed").await;
        Ok(Response::new(wire::CloseNodeReply {}))
    }

    async fn report_node(
        &self,
        request: Request<wire::NodeReportRequest>,
    ) -> Result<Response<wire::NodeReportReply>, Status> {
        let node = request
            .extensions()
            .get::<NodeState>()
            .cloned()
            .ok_or_else(|| Status::unauthenticated("node identity is required"))?;
        let (run, report, sample) = super::session::report(request.into_inner())?;
        let accepted = bounded(self.app.node_sessions.report_session(
            &node,
            &self.app.secrets.credential_key,
            run,
            &report,
            sample,
        ))
        .await?;
        Ok(Response::new(wire::NodeReportReply { accepted }))
    }

    async fn prepare_request(
        &self,
        request: Request<wire::PrepareRequestInput>,
    ) -> Result<Response<wire::RequestReply>, Status> {
        let node = data_identity(&request)?;
        let input =
            super::request::prepare(request.into_inner(), &self.app.config.requests.s3_region)?;
        let reply = bounded(self.app.node_requests.prepare_request(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        Ok(Response::new(super::request::reply(reply)?))
    }
    async fn report_observations(
        &self,
        request: Request<wire::ObservationRequest>,
    ) -> Result<Response<wire::ObservationReply>, Status> {
        let node = request
            .extensions()
            .get::<NodeState>()
            .cloned()
            .ok_or_else(|| Status::unauthenticated("node identity is required"))?;
        if !matches!(node.role.as_str(), "data" | "node") {
            return Err(Status::permission_denied(
                "read observations require a data node",
            ));
        }
        let input = super::read::observations(request.into_inner())?;
        if let Some(access) = &input.access {
            access
                .validate_ids(self.app.config.database.backend)
                .map_err(|_| Status::invalid_argument("invalid access observation identity"))?;
        }
        for item in &input.compression {
            item.stream
                .validate(self.app.config.database.backend)
                .map_err(|_| Status::invalid_argument("invalid stream identity"))?;
        }
        let compression_written = tokio::time::timeout(
            Duration::from_secs(2),
            bounded(self.app.node_reads.report_observations(
                &node,
                &self.app.secrets.credential_key,
                input,
            )),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("observation transaction timed out"))??;
        Ok(Response::new(wire::ObservationReply {
            compression_written,
            collect_demand: self.app.storage.access.collecting(),
        }))
    }

    async fn sync_node(
        &self,
        request: Request<wire::SyncRequest>,
    ) -> Result<Response<wire::SyncReply>, Status> {
        if prost::Message::encoded_len(request.get_ref()) > 1024 {
            return Err(Status::resource_exhausted(
                "settings request exceeds message budget",
            ));
        }
        let node = request
            .extensions()
            .get::<NodeState>()
            .cloned()
            .ok_or_else(|| Status::unauthenticated("node identity is required"))?;
        let input = request.into_inner();
        let run = input
            .run
            .ok_or_else(|| Status::invalid_argument("node run is required"))?;
        let run = session::Run {
            boot: super::uuid(&run.boot_id)?,
            fence: super::uuid(&run.fence)?,
        };
        if input.cached.len() > session::SECTIONS.len() {
            return Err(Status::invalid_argument("too many cached settings"));
        }
        let mut cached = std::collections::HashMap::new();
        for revision in input.cached {
            if wire::Section::try_from(revision.section)
                .ok()
                .is_none_or(|section| section == wire::Section::Unspecified)
                || revision.revision == 0
                || revision.revision > i64::MAX as u64
                || cached.insert(revision.section, revision.revision).is_some()
            {
                return Err(Status::invalid_argument("invalid cached settings"));
            }
        }
        let registry = &self.app.node_sessions;
        let snapshot =
            bounded(registry.sync_node(&node, &self.app.secrets.credential_key, run)).await?;
        let settings = snapshot
            .settings
            .iter()
            .filter_map(|(name, value, revision)| {
                let section = super::section(name)? as i32;
                if cached.get(&section) == Some(&(*revision as u64)) {
                    return None;
                }
                Some(serde_json::to_vec(value).map(|json| wire::Settings {
                    version: Some(wire::Revision {
                        section,
                        revision: *revision as u64,
                    }),
                    json,
                }))
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| Status::internal("invalid runtime settings"))?;
        Ok(Response::new(wire::SyncReply {
            valid_for_ms: snapshot.valid_for_ms as u64,
            state: Some(state(&snapshot)),
            settings,
        }))
    }
}

type SessionReplies =
    Pin<Box<dyn futures_util::Stream<Item = Result<wire::SessionReply, Status>> + Send>>;
impl Service {
    async fn node_session(
        &self,
        request: Request<super::transport::channel::Receiver<wire::SessionRequest>>,
    ) -> Result<Response<SessionReplies>, Status> {
        let node = request
            .extensions()
            .get::<NodeState>()
            .cloned()
            .ok_or_else(|| Status::unauthenticated("node identity is required"))?;
        let mut incoming = request.into_inner();
        let first = tokio::time::timeout(Duration::from_secs(5), incoming.message())
            .await
            .map_err(|_| Status::deadline_exceeded("node hello timed out"))??;
        let Some(wire::SessionRequest {
            message: Some(wire::session_request::Message::Hello(hello)),
        }) = first
        else {
            return Err(Status::invalid_argument(
                "first session message must be Hello",
            ));
        };
        if hello.protocol != PROTOCOL {
            return Err(Status::unimplemented("unsupported node protocol"));
        }
        if let Some(region) = &hello.region {
            crate::config::storage::label(region, "region")
                .map_err(|_| Status::invalid_argument("invalid node region"))?;
        }
        if !(500..=5000).contains(&hello.probe_interval_ms) {
            return Err(Status::invalid_argument("invalid node probe interval"));
        }
        let local = hello.region.is_some() && hello.region == self.app.config.instance.region;
        let probe_interval_ms = hello.probe_interval_ms.max(if local { 500 } else { 1000 });
        if hello.previous_epoch > i64::MAX as u64 {
            return Err(Status::invalid_argument("invalid node epoch"));
        }
        let open = session::Open {
            boot: super::uuid(&hello.boot_id)?,
            connection: super::uuid(&hello.connection_id)?,
            previous_epoch: hello.previous_epoch as i64,
        };
        let app = self.app.clone();
        let endpoint = match (hello.node_url.as_deref(), hello.region.as_deref()) {
            (Some(url), Some(region)) if matches!(node.role.as_str(), "node" | "data") => {
                crate::cluster::directory::address(url)
                    .map_err(|_| Status::invalid_argument("invalid node address"))?;
                if bounded(app.node_sessions.node_endpoint(node.node_id))
                    .await?
                    .is_some_and(|e| e.url != url)
                {
                    return Err(Status::permission_denied(
                        "node address differs from its registration",
                    ));
                }
                Some(session::Advertisement { url, region })
            }
            _ => None,
        };
        let snapshot = bounded(app.node_sessions.open_advertised_session(
            &node,
            &app.secrets.credential_key,
            open,
            endpoint,
        ))
        .await?;
        let consumer = crate::model::notification::Consumer {
            node: node.node_id,
            generation: open.connection,
        };
        let mut notifications = app
            .notifications
            .subscribe(consumer, &node.role)
            .map_err(|_| Status::resource_exhausted("notification session limit reached"))?;
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-session-opened").await;
        let control_id = app
            .node
            .get()
            .ok_or_else(|| Status::unavailable("control identity is unavailable"))?
            .node_id
            .to_string();
        let mut handoff = app.control_admission.subscribe();
        let stream = async_stream::try_stream! {
            let probe_ticket = || super::latency::probe_token(&app.secrets.credential_key.material, &node, chrono::Utc::now().timestamp().div_euclid(60)).as_bytes().to_vec();
            let run = snapshot.run;
            let epoch = snapshot.epoch;
            yield wire::SessionReply { message: Some(wire::session_reply::Message::Welcome(wire::Welcome {
                run: Some(wire::Run { boot_id: run.boot.to_string(), fence: run.fence.to_string() }),
                probe_interval_ms, epoch: epoch as u64, valid_for_ms: snapshot.valid_for_ms as u64, state: Some(state(&snapshot)), control_id, region: app.config.instance.region.clone(), probe_ticket:probe_ticket(), control_time_us:chrono::Utc::now().timestamp_micros(),
            })) };
            let mut hints = crate::cluster::notifications::Hints::default();
            let mut schedule = super::notifications::HintSchedule::default();
            let mut policy = super::latency::Policy::initial(hello.region.as_deref(), app.config.instance.region.as_deref());
            let mut deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            let mut outstanding = std::collections::HashMap::new();
            let mut last_ping = 0;
            loop {
                let due = schedule.deadline(&hints, policy, tokio::time::Instant::now());
                let receipt_deadline = outstanding.values().copied().min().unwrap_or(deadline);
                let next = tokio::select! {
                    biased;
                    _ = async { let _ = handoff.wait_for(|closed| *closed).await; } => Err(Status::unavailable("control is preparing to go offline")),
                    _ = tokio::time::sleep_until(deadline) => Err(Status::deadline_exceeded("node heartbeat timed out")),
                    _ = tokio::time::sleep_until(receipt_deadline), if !outstanding.is_empty() => Err(Status::deadline_exceeded("node notification receipt timed out")),
                    next = incoming.message() => next,
                    batch = notifications.receiver.recv() => {
                        if let Some(batch) = batch {
                            for delivery in &batch.deliveries {
                                outstanding.entry(delivery.id).or_insert_with(|| tokio::time::Instant::now() + Duration::from_secs(30));
                            }
                            if outstanding.len() > 1024 {
                                Err(Status::resource_exhausted("node notification receipt backlog"))
                            } else {
                                yield wire::SessionReply { message: Some(wire::session_reply::Message::Notice(super::notifications::notice(&batch.deliveries))) };
                                continue;
                            }
                        } else {
                            Err(Status::unavailable("notification session replaced"))
                        }
                    }
                    _ = notifications.resets.changed() => {
                        notifications.resets.borrow_and_update();
                        yield wire::SessionReply { message: Some(wire::session_reply::Message::Notice(wire::Notice { reset: true, ..Default::default() })) };
                        continue;
                    }
                    _ = tokio::time::sleep_until(due.unwrap_or(deadline)), if due.is_some() => {
                        let notice = schedule.take(&hints, policy, tokio::time::Instant::now());
                        if notice.work_available {
                            app.notifications.work_notice();
                            tracing::trace!(target:"mokyu::rpc::timing", node=%node.node_id, ?policy, "work notice sent");
                        }
                        yield wire::SessionReply { message: Some(wire::session_reply::Message::Notice(notice)) };
                        continue;
                    }
                    _ = notifications.hints.changed() => {
                        hints = notifications.hints.borrow_and_update().clone();
                        continue;
                    }
                }?;
                let Some(next) = next else { break; };
                deadline = tokio::time::Instant::now() + Duration::from_secs(30);
                if let Some(wire::session_request::Message::Ping(ping)) = next.message.as_ref() {
                    if ping.nonce == 0 || ping.nonce <= last_ping { Err(Status::invalid_argument("invalid ping sequence"))?; }
                    last_ping = ping.nonce;
                    yield wire::SessionReply { message:Some(wire::session_reply::Message::Pong(wire::Pong { nonce:ping.nonce })) };
                    continue;
                }
                if let Some(wire::session_request::Message::Receipt(receipt)) = next.message.as_ref() {
                    let ids = super::notifications::receipt(receipt.clone())?;
                    #[cfg(feature = "fault-injection")]
                    crate::faults::point("notification-receipt").await;
                    let count = bounded(app.notices.acknowledge_notifications(consumer, &ids)).await?;
                    app.notifications.applied(count);
                    for id in ids { outstanding.remove(&id); }
                    continue;
                }
                let Some(wire::session_request::Message::Pulse(pulse)) = next.message else {
                    Err(Status::invalid_argument("session expects Pulse"))?;
                    unreachable!();
                };
                if pulse.sequence == 0 || pulse.sequence > i64::MAX as u64 {
                    Err(Status::invalid_argument("invalid heartbeat sequence"))?;
                }
                if !pulse.applied.is_empty() {
                    let ids = super::notifications::receipt(wire::Receipt { applied:pulse.applied })?;
                    #[cfg(feature = "fault-injection")]
                    crate::faults::point("notification-receipt").await;
                    let count = bounded(app.notices.acknowledge_notifications(consumer,&ids)).await?;
                    app.notifications.applied(count);
                    for id in ids { outstanding.remove(&id); }
                }
                let resources = super::read::keep_alive(pulse.renew, pulse.release)?;
                if !pulse.renew_run {
                    if pulse.draining { Err(Status::invalid_argument("draining requires run renewal"))?; }
                    let (remaining,grants) = bounded(app.node_sessions.maintain_session(&node,&app.secrets.credential_key,run,epoch,pulse.sequence as i64,resources)).await?;
                    yield wire::SessionReply { message:Some(wire::session_reply::Message::Pulse(wire::PulseReply { sequence:pulse.sequence, valid_for_ms:remaining as u64, state:None, probe_ticket:probe_ticket(), grants:grants.into_iter().map(super::read::grant_result).collect() })) };
                    continue;
                }
                let snapshot = bounded(app.node_sessions.pulse_session(&node, &app.secrets.credential_key, run, epoch, pulse.sequence as i64, pulse.draining, resources)).await?;
                policy = super::latency::Policy::from_code(pulse.latency_policy);
                yield wire::SessionReply { message: Some(wire::session_reply::Message::Pulse(wire::PulseReply {
                    sequence: pulse.sequence, valid_for_ms: snapshot.valid_for_ms as u64, state: Some(state(&snapshot)), probe_ticket:probe_ticket(),
                    grants: snapshot.grants.into_iter().map(super::read::grant_result).collect(),
                })) };
            }
        };
        Ok(Response::new(Box::pin(stream)))
    }
}

#[tonic::async_trait]
impl NodeMultipart for Service {
    async fn stage_native_pages(
        &self,
        request: Request<wire::StageNativePagesRequest>,
    ) -> Result<Response<wire::NativeFinishReply>, Status> {
        let node = data_identity(&request)?;
        let input = super::native::pages(request.into_inner())?;
        bounded(self.app.node_writes.stage_native_pages(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        Ok(Response::new(wire::NativeFinishReply {}))
    }
    async fn adopt_native_complete(
        &self,
        request: Request<wire::AdoptNativeRequest>,
    ) -> Result<Response<wire::WriteReply>, Status> {
        let node = data_identity(&request)?;
        let input = super::native::adopt(request.into_inner())?;
        let reply = bounded(self.app.node_writes.adopt_native_complete(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        Ok(Response::new(super::write::reply(reply)?))
    }
    async fn prepare_native_complete(
        &self,
        request: Request<wire::NativeCompleteRequest>,
    ) -> Result<Response<wire::NativeCompleteReply>, Status> {
        let node = data_identity(&request)?;
        let input = super::native::complete(request.into_inner())?;
        let reply = bounded(self.app.node_writes.prepare_native_complete(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        Ok(Response::new(super::native::prepared(reply)?))
    }
    async fn check_local_files(
        &self,
        request: Request<wire::LocalFilesRequest>,
    ) -> Result<Response<wire::FilesReply>, Status> {
        let node = data_identity(&request)?;
        let input = super::native::inventory(request.into_inner())?;
        let reply = bounded(self.app.node_writes.check_local_files(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        Ok(Response::new(wire::FilesReply {
            files_json: serde_json::to_vec(&reply)
                .map_err(|_| Status::internal("encode local files"))?,
        }))
    }
    async fn finish_native(
        &self,
        request: Request<wire::NativeFinishRequest>,
    ) -> Result<Response<wire::NativeFinishReply>, Status> {
        let node = data_identity(&request)?;
        let input = super::native::finish(request.into_inner())?;
        bounded(
            self.app
                .node_writes
                .finish_native(&node, &self.app.secrets.credential_key, input),
        )
        .await?;
        Ok(Response::new(wire::NativeFinishReply {}))
    }
    async fn claim_native(
        &self,
        request: Request<wire::NativeClaimRequest>,
    ) -> Result<Response<wire::NativeWorkReply>, Status> {
        let node = data_identity(&request)?;
        let input = super::native::claim(request.into_inner())?;
        let reply = bounded(self.app.node_writes.claim_native(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        Ok(Response::new(super::native::reply(reply)?))
    }
    async fn complete_status(
        &self,
        request: Request<wire::CompleteStatusRequest>,
    ) -> Result<Response<wire::CompleteState>, Status> {
        let node = data_identity(&request)?;
        let input = super::multipart::status(request.into_inner())?;
        let (phase, summary) = bounded(self.app.node_writes.completion_status(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        let phase = match phase {
            model::node_write::Phase::Published => wire::WritePhase::WritePublished,
            model::node_write::Phase::Busy => wire::WritePhase::WriteBusy,
            model::node_write::Phase::Preparing => wire::WritePhase::WritePreparing,
            _ => wire::WritePhase::WriteExpired,
        } as i32;
        Ok(Response::new(wire::CompleteState {
            phase,
            summary_json: serde_json::to_vec(&summary)
                .map_err(|_| Status::internal("invalid completion result"))?,
        }))
    }
    async fn begin_complete(
        &self,
        request: Request<wire::BeginCompleteRequest>,
    ) -> Result<Response<wire::WriteReply>, Status> {
        let node = data_identity(&request)?;
        let input = super::multipart::begin_complete(request.into_inner())?;
        let reply = bounded(self.app.node_writes.begin_write(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-completion-started").await;
        Ok(Response::new(super::write::reply(reply)?))
    }

    async fn read_complete(
        &self,
        request: Request<wire::ReadCompleteRequest>,
    ) -> Result<Response<wire::CompleteSources>, Status> {
        let node = data_identity(&request)?;
        let input = super::multipart::sources(request.into_inner())?;
        let reply = bounded(self.app.node_writes.complete_sources(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        Ok(Response::new(super::multipart::source_batch(reply)?))
    }

    async fn create_multipart(
        &self,
        request: Request<wire::CreateMultipartRequest>,
    ) -> Result<Response<wire::MultipartReply>, Status> {
        let node = data_identity(&request)?;
        let input = super::multipart::create(request.into_inner())?;
        let reply = bounded(self.app.node_requests.multipart_operation(
            &node,
            &self.app.secrets.credential_key,
            input,
            self.app.config.uploads.max_active_uploads,
        ))
        .await?;
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-multipart-changed").await;
        Ok(Response::new(super::multipart::reply(reply)))
    }

    async fn abort_multipart(
        &self,
        request: Request<wire::AbortMultipartRequest>,
    ) -> Result<Response<wire::MultipartReply>, Status> {
        let node = data_identity(&request)?;
        let input = super::multipart::abort(request.into_inner())?;
        let reply = bounded(self.app.node_requests.multipart_operation(
            &node,
            &self.app.secrets.credential_key,
            input,
            None,
        ))
        .await?;
        self.app.wake_gc.notify_one();
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-multipart-changed").await;
        Ok(Response::new(super::multipart::reply(reply)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn business_failures_preserve_codes_without_marking_control_unavailable() {
        for (error, code, business) in [
            (
                s3s::s3_error!(EntityTooLarge).into(),
                tonic::Code::InvalidArgument,
                "EntityTooLarge",
            ),
            (
                model::Error::QuotaExceeded.into(),
                tonic::Code::ResourceExhausted,
                "QuotaExceeded",
            ),
            (
                model::Error::OperationAborted.into(),
                tonic::Code::Aborted,
                "OperationAborted",
            ),
            (
                s3s::s3_error!(AccessDenied).into(),
                tonic::Code::PermissionDenied,
                "AccessDenied",
            ),
            (
                s3s::s3_error!(NoSuchBucket).into(),
                tonic::Code::NotFound,
                "NoSuchBucket",
            ),
            (
                s3s::s3_error!(NoSuchKey).into(),
                tonic::Code::NotFound,
                "NoSuchKey",
            ),
            (
                s3s::s3_error!(NotImplemented).into(),
                tonic::Code::Unimplemented,
                "NotImplemented",
            ),
        ] {
            let status = failure(error);
            assert_eq!(status.code(), code);
            assert_eq!(status.metadata().get("mokyu-s3-code").unwrap(), business);
            let wrapped = object_store::Error::Generic {
                store: "Mokyu",
                source: Box::new(status.clone()),
            };
            assert_eq!(
                crate::node::delivery::error(wrapped.into()).code().as_str(),
                business
            );
            let wrapped = object_store::Error::Generic {
                store: "Mokyu",
                source: Box::new(status),
            };
            assert_eq!(
                crate::app::internal(wrapped.into()).code().as_str(),
                business
            );
        }
        let status = failure(model::Error::NodeWriteLimit.into());
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert!(status.metadata().get("mokyu-s3-code").is_none());
    }
}

#[tonic::async_trait]
impl NodeWork for Service {
    async fn progress_mirror(
        &self,
        request: Request<wire::MirrorProgress>,
    ) -> Result<Response<wire::TransferCheckpointReply>, Status> {
        let node = identity(&request)?;
        let input = request.into_inner();
        bounded(self.app.node_work.progress_mirror(
            &node,
            &self.app.secrets.credential_key,
            super::read::run(input.run)?,
            super::uuid(&input.operation_id)?,
            input.bytes,
            input.publishing,
        ))
        .await?;
        Ok(Response::new(wire::TransferCheckpointReply {}))
    }
    async fn begin_mirror(
        &self,
        request: Request<wire::BeginMirrorRequest>,
    ) -> Result<Response<wire::WriteReply>, Status> {
        let node = identity(&request)?;
        let input = request.into_inner();
        if prost::Message::encoded_len(&input) > super::read::REQUEST_LIMIT {
            return Err(Status::resource_exhausted(
                "origin write request exceeds message budget",
            ));
        }
        let value = serde_json::from_slice(&input.input_json)
            .map_err(|_| Status::invalid_argument("invalid origin write"))?;
        let value = bounded(self.app.node_work.begin_mirror(
            &node,
            &self.app.secrets.credential_key,
            super::read::run(input.run)?,
            super::uuid(&input.work_id)?,
            super::uuid(&input.operation_id)?,
            value,
            super::read::cached(input.cached)?,
        ))
        .await?;
        Ok(Response::new(super::write::reply(value)?))
    }
    async fn checkpoint_raw_pages(
        &self,
        request: Request<wire::RawPagesCheckpoint>,
    ) -> Result<Response<wire::TransferCheckpointReply>, Status> {
        let node = identity(&request)?;
        let input = request.into_inner();
        let group = match input.group {
            Some(index) => {
                let group = crate::content::raw_pages::Group {
                    index: index
                        .try_into()
                        .map_err(|_| Status::invalid_argument("invalid page index"))?,
                    hashes: input.hashes,
                };
                group
                    .validate()
                    .map_err(|_| Status::invalid_argument("invalid page hashes"))?;
                Some(group)
            }
            None if input.hashes.is_empty() => None,
            _ => return Err(Status::invalid_argument("unexpected page hashes")),
        };
        let input = model::node_work::RawPages {
            run: super::read::run(input.run)?,
            operation: super::uuid(&input.operation_id)?,
            source: super::uuid(&input.source_id)?,
            group,
        };
        bounded(self.app.node_work.checkpoint_raw_pages(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        Ok(Response::new(wire::TransferCheckpointReply {}))
    }
    async fn checkpoint_upload(
        &self,
        request: Request<wire::TransferCheckpointRequest>,
    ) -> Result<Response<wire::UploadCheckpointReply>, Status> {
        let node = data_identity(&request)?;
        let input = request.into_inner();
        if prost::Message::encoded_len(&input) > 8192 {
            return Err(Status::resource_exhausted(
                "upload checkpoint exceeds message budget",
            ));
        }
        let progress: model::node_work::UploadProgress =
            serde_json::from_slice(&input.progress_json)
                .map_err(|_| Status::invalid_argument("invalid upload checkpoint"))?;
        let handoff = bounded(self.app.node_work.checkpoint_upload(
            &node,
            &self.app.secrets.credential_key,
            super::read::run(input.run)?,
            super::uuid(&input.operation_id)?,
            &progress,
        ))
        .await?;
        Ok(Response::new(wire::UploadCheckpointReply { handoff }))
    }
    async fn checkpoint_transfer(
        &self,
        request: Request<wire::TransferCheckpointRequest>,
    ) -> Result<Response<wire::TransferCheckpointReply>, Status> {
        let node = identity(&request)?;
        let input = request.into_inner();
        if prost::Message::encoded_len(&input) > super::read::REQUEST_LIMIT {
            return Err(Status::resource_exhausted(
                "transfer checkpoint exceeds message budget",
            ));
        }
        let progress: model::transfer::RawProgress =
            serde_json::from_slice(&input.progress_json)
                .map_err(|_| Status::invalid_argument("invalid transfer checkpoint"))?;
        progress
            .validate()
            .map_err(|_| Status::invalid_argument("invalid transfer checkpoint"))?;
        bounded(self.app.node_work.checkpoint_transfer(
            &node,
            &self.app.secrets.credential_key,
            super::read::run(input.run)?,
            super::uuid(&input.operation_id)?,
            &progress,
        ))
        .await?;
        Ok(Response::new(wire::TransferCheckpointReply {}))
    }
    async fn read_migration(
        &self,
        request: Request<wire::ReadMigrationRequest>,
    ) -> Result<Response<wire::ReadReply>, Status> {
        let node = identity(&request)?;
        let input = request.into_inner();
        if prost::Message::encoded_len(&input) > super::read::REQUEST_LIMIT {
            return Err(Status::resource_exhausted(
                "migration read request exceeds message budget",
            ));
        }
        let input = model::node_work::ReadMigration {
            run: super::read::run(input.run)?,
            operation: super::uuid(&input.operation_id)?,
            cached: super::read::cached(input.cached)?,
        };
        let value = bounded(self.app.node_work.read_migration(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        let reply = super::read::reply(value);
        if prost::Message::encoded_len(&reply) > super::MESSAGE_LIMIT {
            return Err(Status::resource_exhausted(
                "migration read exceeds message budget",
            ));
        }
        Ok(Response::new(reply))
    }
    async fn read_transfer(
        &self,
        request: Request<wire::ReadTransferRequest>,
    ) -> Result<Response<wire::ReadTransferReply>, Status> {
        let node = identity(&request)?;
        let input = request.into_inner();
        if prost::Message::encoded_len(&input) > super::read::REQUEST_LIMIT {
            return Err(Status::resource_exhausted(
                "transfer read request exceeds message budget",
            ));
        }
        let input = model::node_work::ReadTransfer {
            run: super::read::run(input.run)?,
            operation: super::uuid(&input.operation_id)?,
            read: super::uuid(&input.read_id)?,
            offset: input.offset,
            length: input.length,
            cached: super::read::cached(input.cached)?,
        };
        let (value, raw) = bounded(self.app.node_work.read_transfer(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        let reply = wire::ReadTransferReply {
            read: Some(super::read::reply(value)),
            raw_json: raw
                .as_ref()
                .map(serde_json::to_vec)
                .transpose()
                .map_err(|error| failure(error.into()))?
                .unwrap_or_default(),
        };
        if prost::Message::encoded_len(&reply) > super::MESSAGE_LIMIT {
            return Err(Status::resource_exhausted(
                "transfer read exceeds message budget",
            ));
        }
        Ok(Response::new(reply))
    }
    async fn exchange(
        &self,
        request: Request<wire::WorkRequest>,
    ) -> Result<Response<wire::WorkReply>, Status> {
        let node = identity(&request)?;
        let mut input = super::work::exchange(request.into_inner())?;
        // Remote collection shares the local readers' and writers' publication boundary.
        let _coord = if input.class == 0 && input.max_items > 0 {
            Some(self.app.coord.lock().await)
        } else {
            None
        };
        let claiming = input.max_items > 0;
        input.protected = self.app.active.lock().unwrap().keys().copied().collect();
        let value = bounded(self.app.node_work.exchange_work(
            &node,
            &self.app.secrets.credential_key,
            input,
        ))
        .await?;
        if claiming && value.plan.is_none() {
            self.app.notifications.empty_claim();
        }
        tracing::trace!(target:"mokyu::rpc::timing", node=%node.node_id, operation=%value.operation, assigned=value.plan.is_some(), "work exchange completed");
        if value.wake_shared {
            self.app.work_queued();
        }
        if let Some(owner) = value.wake_owner {
            self.app
                .notifications
                .hint(&model::notification::Signal::OwnerReady(owner));
        }
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-work-exchanged").await;
        Ok(Response::new(super::work::reply(value)?))
    }
}
