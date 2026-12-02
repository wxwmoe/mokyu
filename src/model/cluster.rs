use crate::model::Id;
use crate::{authorization::Principal, cluster::NodeState, content::codec::Key};
use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::Serialize;
use utoipa::ToSchema;
use uuid::Uuid;

#[async_trait]
pub(crate) trait NodeSessions: Send + Sync {
    async fn request_rekey(
        &self,
        principal: &Principal,
        node: Uuid,
        generation: i64,
    ) -> Result<super::node_rotation::Rotation>;
    async fn advance_rekey(
        &self,
        claims: &crate::cluster::certificate::Claims,
        change: super::node_rotation::Change<'_>,
        key: &Key,
    ) -> Result<Option<super::node_rotation::Rotation>>;
    async fn pin_node_key(&self, state: &NodeState, key: &Key, public: &str) -> Result<()>;
    async fn control_directory(&self) -> Result<Vec<(i64, Option<String>)>>;
    async fn directory_revision(&self) -> Result<i64>;
    async fn node_endpoint(&self, id: Uuid) -> Result<Option<crate::cluster::directory::Endpoint>>;
    async fn announce_node_endpoint(
        &self,
        state: &NodeState,
        key: &Key,
        endpoint: &crate::cluster::directory::Endpoint,
    ) -> Result<()>;
    async fn transport_identity(
        &self,
        claims: &crate::cluster::certificate::Claims,
        key: &Key,
    ) -> Result<NodeState>;
    async fn control_handoff(
        &self,
        state: &NodeState,
        key: &Key,
    ) -> Result<Option<super::node::HandoffRow>>;
    async fn handoff(
        &self,
        principal: &Principal,
        node: Uuid,
        input: Option<super::node::HandoffInput>,
    ) -> Result<super::node::Handoff>;
    async fn provision_node(
        &self,
        principal: &Principal,
        name: &str,
        role: &str,
        key: &Key,
    ) -> Result<NodeState>;
    async fn rotate_node(&self, principal: &Principal, name: &str, key: &Key) -> Result<NodeState>;
    async fn close_session(
        &self,
        node: &NodeState,
        key: &Key,
        run: super::session::Run,
    ) -> Result<()>;
    async fn report_session(
        &self,
        node: &NodeState,
        key: &Key,
        run: super::session::Run,
        report: &super::node::NodeReport,
        sample_interval: u64,
    ) -> Result<bool>;
    async fn relay_peers(
        &self,
        region: &str,
        sender: Uuid,
    ) -> Result<Vec<super::session::RelayPeer>>;
    #[cfg(test)]
    async fn open_session(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::session::Open,
    ) -> Result<super::session::Snapshot> {
        self.open_advertised_session(node, key, input, None).await
    }
    async fn open_advertised_session(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::session::Open,
        endpoint: Option<super::session::Advertisement<'_>>,
    ) -> Result<super::session::Snapshot>;
    async fn sync_node(
        &self,
        node: &NodeState,
        key: &Key,
        run: super::session::Run,
    ) -> Result<super::session::Snapshot>;
    async fn pulse_session(
        &self,
        node: &NodeState,
        key: &Key,
        run: super::session::Run,
        epoch: i64,
        sequence: i64,
        draining: bool,
        resources: super::node_read::KeepAlive,
    ) -> Result<super::session::Snapshot>;
    async fn maintain_session(
        &self,
        node: &NodeState,
        key: &Key,
        run: super::session::Run,
        epoch: i64,
        sequence: i64,
        resources: super::node_read::KeepAlive,
    ) -> Result<(i64, Vec<super::node_read::GrantResult>)>;
    async fn release(&self, name: &str) -> Result<()>;
    async fn register(
        &self,
        name: &str,
        role: &str,
        credential: String,
        key: &Key,
    ) -> Result<Option<NodeState>>;
    async fn heartbeat(&self, state: &NodeState, role: &str, key: &Key) -> Result<()>;
}

#[async_trait]
pub(crate) trait NodeWork: Send + Sync {
    async fn progress_mirror(
        &self,
        node: &NodeState,
        key: &Key,
        run: super::session::Run,
        operation: Uuid,
        bytes: u64,
        publishing: bool,
    ) -> Result<()>;
    async fn begin_mirror(
        &self,
        node: &NodeState,
        key: &Key,
        run: super::session::Run,
        work: Uuid,
        operation: Uuid,
        input: super::mirroring::Begin,
        cached: Vec<super::node_read::Version>,
    ) -> Result<super::node_write::Reply>;
    async fn read_transfer(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_work::ReadTransfer,
    ) -> Result<(
        super::node_read::Reply,
        Option<super::replication::external::RawRead>,
    )>;
    async fn checkpoint_upload(
        &self,
        node: &NodeState,
        key: &Key,
        run: super::session::Run,
        operation: Uuid,
        progress: &super::node_work::UploadProgress,
    ) -> Result<bool>;
    async fn checkpoint_transfer(
        &self,
        node: &NodeState,
        key: &Key,
        run: super::session::Run,
        operation: Uuid,
        progress: &super::transfer::RawProgress,
    ) -> Result<()>;
    async fn checkpoint_raw_pages(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_work::RawPages,
    ) -> Result<()>;
    async fn read_migration(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_work::ReadMigration,
    ) -> Result<super::node_read::Reply>;
    async fn recover_work(&self) -> Result<super::node_work::RecoveredTargets>;
    async fn exchange_work(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_work::Exchange,
    ) -> Result<super::node_work::Reply>;
}

#[async_trait]
pub(crate) trait NodeNotices: Send + Sync {
    async fn control_consumer(
        &self,
        consumer: super::notification::Consumer,
        activate: bool,
    ) -> Result<()>;
    async fn claim_notifications(
        &self,
        consumers: &[super::notification::Consumer],
    ) -> Result<Vec<super::notification::Delivery>>;
    async fn acknowledge_notifications(
        &self,
        consumer: super::notification::Consumer,
        ids: &[Uuid],
    ) -> Result<u64>;
    async fn maintain_notifications(&self) -> Result<bool>;
}

#[async_trait]
pub(crate) trait NodeRequests: Send + Sync {
    async fn multipart_operation(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_multipart::Request,
        max_active: Option<i64>,
    ) -> Result<super::node_multipart::Outcome>;
    async fn change_objects(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_object::Request,
    ) -> Result<super::node_object::Outcome>;
    async fn prepare_request(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_request::Prepare,
    ) -> Result<super::node_request::Reply>;
}

#[async_trait]
pub(crate) trait NodeReads: Send + Sync {
    async fn renew_pending(
        &self,
        state: &NodeState,
        key: &Key,
        run: super::session::Run,
        lease: Uuid,
        window: Uuid,
        start: i64,
        file: Uuid,
        range: std::ops::Range<u64>,
    ) -> Result<Vec<u8>>;
    async fn embedded_source(
        &self,
        state: &NodeState,
        key: &Key,
        stream: Id,
        revision: Option<i64>,
        span: std::ops::Range<i64>,
        location: Uuid,
    ) -> Result<Option<crate::cluster::pending::Permit>>;

    async fn report_origin(
        &self,
        node: &NodeState,
        key: &Key,
        run: super::session::Run,
        task: super::task::Execution,
        bytes: u64,
        conflict: bool,
    ) -> Result<()>;
    async fn mirror_read(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_read::Query,
    ) -> Result<super::node_read::Reply>;
    async fn report_observations(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_observation::Batch,
    ) -> Result<Vec<bool>>;
    async fn report_read(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_read::Report,
    ) -> Result<(Vec<Uuid>, bool)>;
    async fn open_read(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_read::Query,
    ) -> Result<super::node_read::Reply>;
    async fn refresh_reads(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_refresh::Request,
    ) -> Result<super::node_refresh::Reply>;
    fn refresh_status(&self) -> serde_json::Value;
    async fn read_window(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_read::Window,
    ) -> Result<super::node_read::Reply>;
}

#[async_trait]
pub(crate) trait StagingStore: Send + Sync {
    async fn claim_staging(&self, storage: Uuid, key: &str, bytes: u64, limit: u64) -> Result<()>;
    async fn release_staging(&self, storage: Uuid, key: &str) -> Result<()>;
    async fn defer_staging(&self, storage: Uuid, key: &str) -> Result<()>;
    async fn stale_staging(&self, storage: Option<Uuid>) -> Result<Vec<(Uuid, String)>>;
}

#[async_trait]
pub(crate) trait StoragePermits: Send + Sync {
    async fn acquire_storage_permit(
        &self,
        storage: Uuid,
        direction: &str,
        limit: i32,
        holder: Uuid,
    ) -> Result<Option<Uuid>>;
    async fn renew_storage_permit(&self, token: Uuid) -> Result<bool>;
    async fn release_storage_permit(&self, token: Uuid) -> Result<()>;
}

#[async_trait]
pub(crate) trait RemoteParts: Send + Sync {
    async fn remote_source_id(&self, upload: Uuid, stream: Id, token: Uuid) -> Result<Id>;
    async fn remote_upload(&self, upload: Uuid) -> Result<Option<super::multipart::RemoteUpload>>;
    async fn begin_remote(
        &self,
        upload: Uuid,
        storage: Uuid,
        revision: i64,
        node: super::raw::Processor<'_>,
    ) -> Result<super::multipart::RemoteUpload>;
    async fn claim_remote(
        &self,
        upload: Uuid,
        token: Uuid,
        node: super::raw::Processor<'_>,
    ) -> Result<bool>;
    async fn initialized_remote(
        &self,
        upload: Uuid,
        token: Uuid,
        upstream: Option<&str>,
        node: super::raw::Processor<'_>,
    ) -> Result<bool>;
    async fn commit_remote_part(&self, input: super::multipart::RemoteCommit<'_>) -> Result<()>;
    async fn claim_remote_part(
        &self,
        token: Uuid,
        node: super::raw::Processor<'_>,
        stream: Option<Id>,
    ) -> Result<Option<super::multipart::RemotePart>>;
    async fn renew_remote_part(
        &self,
        work: &super::multipart::RemotePart,
        node: super::raw::Processor<'_>,
    ) -> Result<bool>;
    async fn finish_remote_part(
        &self,
        work: &super::multipart::RemotePart,
        etag: &str,
        node: super::raw::Processor<'_>,
    ) -> Result<bool>;
    async fn retry_remote_part(
        &self,
        work: &super::multipart::RemotePart,
        error: &str,
    ) -> Result<()>;
    async fn remote_parts(
        &self,
        upload: Uuid,
        streams: &[Id],
    ) -> Result<Vec<(Id, i32, Option<String>)>>;
    async fn freeze_remote(
        &self,
        upload: Uuid,
        token: Uuid,
        hash: &str,
    ) -> Result<super::multipart::RemoteUpload>;
    async fn resend_remote(&self, upload: Uuid, token: Uuid, streams: &[Id]) -> Result<()>;
    async fn adopt_remote(&self, input: super::multipart::RemoteOutput<'_>) -> Result<Id>;
    async fn remote_charges(&self, node: Uuid, after: Id) -> Result<Vec<(Id, Uuid, i64)>>;
    async fn claim_remote_cleanup(
        &self,
        token: Uuid,
        node: super::raw::Processor<'_>,
    ) -> Result<Option<super::multipart::RemoteUpload>>;
    async fn clean_remote(&self, upload: Uuid, token: Uuid) -> Result<()>;
}

#[async_trait]
pub(crate) trait NativeParts: Send + Sync {
    async fn prepare_local_part(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_native::LocalPart,
    ) -> Result<super::node_write::Reply>;
    async fn claim_native(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_native::Claim,
    ) -> Result<super::node_native::Reply>;
    async fn finish_native(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_native::Finish,
    ) -> Result<()>;
    async fn check_local_files(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_native::Inventory,
    ) -> Result<Vec<super::node_raw::File>>;
    async fn prepare_native_complete(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_native::Complete,
    ) -> Result<super::node_native::PreparedCompletion>;
    async fn stage_native_pages(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_native::Pages,
    ) -> Result<()>;
    async fn adopt_native_complete(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_native::Adopt,
    ) -> Result<super::node_write::Reply>;
}

#[async_trait]
pub(crate) trait NodeWrites: NativeParts + RemoteParts + Send + Sync {
    async fn stage_raw_pages(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_native::Pages,
    ) -> Result<()>;
    async fn check_raw_files(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_native::Inventory,
    ) -> Result<Vec<super::node_raw::File>>;
    async fn prepare_tail(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_tail::Prepare,
    ) -> Result<super::node_tail::Prepared>;
    async fn commit_tail(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_write::Lookup,
    ) -> Result<super::node_tail::Prepared>;
    async fn completion_status(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_complete::Lookup,
    ) -> Result<(super::node_write::Phase, super::node_complete::Summary)>;
    async fn complete_sources(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_complete::Sources,
    ) -> Result<super::node_complete::SourceBatch>;
    async fn prepare_chunks(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_chunk::Prepare,
    ) -> Result<super::node_chunk::Assembly>;
    async fn activate_chunks(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_chunk::Prepare,
        nonces: Vec<super::node_chunk::Nonce>,
    ) -> Result<super::node_chunk::Prepared>;
    async fn commit_chunk_batch(
        &self,
        node: &NodeState,
        key: &Key,
        input: &mut super::node_chunk::Commit,
        verified: &[super::Id],
    ) -> Result<super::node_chunk::CommitStep>;
    #[cfg(test)]
    async fn commit_chunks(
        &self,
        node: &NodeState,
        key: &Key,
        mut input: super::node_chunk::Commit,
    ) -> Result<i64> {
        self.commit_chunk_batch(node, key, &mut input, &[])
            .await?
            .end()
    }
    async fn copy_write_references(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_write::CopyBatch,
    ) -> Result<i64>;
    async fn begin_write(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_write::Begin,
    ) -> Result<super::node_write::Reply>;
    async fn write_status(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_write::Lookup,
        abort: bool,
    ) -> Result<super::node_write::Reply>;
    async fn publish_write(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_write::Publish,
    ) -> Result<super::node_write::Reply>;
    async fn prune_write_receipts(&self, _limit: i64) -> Result<u64> {
        Ok(0)
    }
    async fn publish_raw(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_write::Publish,
        source: Uuid,
    ) -> Result<super::node_write::Reply> {
        let raw = super::node_raw::Commit {
            run: input.run,
            operation: input.operation,
            source,
        };
        self.commit_raw(node, key, raw).await?;
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-raw-committed").await;
        self.publish_write(node, key, input).await
    }
    async fn prepare_raw(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_raw::Prepare,
    ) -> Result<super::node_raw::Prepared>;
    async fn commit_raw(
        &self,
        node: &NodeState,
        key: &Key,
        input: super::node_raw::Commit,
    ) -> Result<super::node_raw::Prepared>;
}

#[async_trait]
pub(crate) trait NodeInventory: Send + Sync {
    async fn begin_report(
        &self,
        state: &NodeState,
        role: &str,
        key: &Key,
        boot: Uuid,
        started: DateTime<Utc>,
    ) -> Result<()>;
    async fn status(&self) -> Result<ClusterStatus>;
    async fn nodes(
        &self,
        filter: &super::node::NodeFilter,
        desired: &serde_json::Value,
    ) -> Result<super::node::NodePage>;
    async fn node(&self, id: Uuid, desired: &serde_json::Value) -> Result<Option<NodeView>>;
    async fn node_counts(&self, desired: &serde_json::Value)
    -> Result<Vec<super::node::NodeCount>>;
    async fn setting_counts(
        &self,
        desired: &serde_json::Value,
    ) -> Result<Vec<super::node::SettingCount>>;
    async fn node_report(&self, id: Uuid) -> Result<Option<super::node::SavedReport>>;
    async fn node_tasks(&self, id: Uuid) -> Result<Vec<super::metrics::WorkSummary>>;
    async fn sample_node_runtime(
        &self,
        state: &NodeState,
        role: &str,
        key: &Key,
        sample: &super::metrics::NodeSample,
    ) -> Result<bool>;
    async fn aggregate_runtime(&self, interval: u64, retention: u64) -> Result<()>;
    async fn cluster_runtime(
        &self,
        query: &super::metrics::RuntimeQuery,
    ) -> Result<Vec<super::metrics::ClusterRuntimePoint>>;
    async fn node_runtime(
        &self,
        id: Uuid,
        query: &super::metrics::RuntimeQuery,
    ) -> Result<Vec<super::metrics::NodeRuntimePoint>>;
    async fn report(
        &self,
        state: &NodeState,
        role: &str,
        key: &Key,
        report: &super::node::NodeReport,
    ) -> Result<bool>;
}

#[async_trait]
pub(crate) trait ClusterStore:
    NodeInventory
    + NodeSessions
    + NodeWork
    + NodeNotices
    + NodeRequests
    + NodeReads
    + NodeWrites
    + StagingStore
{
    async fn notification_changes(&self) -> Result<Box<dyn NotificationChanges>>;
    async fn task_targets(&self, tasks: &[Uuid]) -> Result<Vec<Option<Uuid>>>;
    async fn pending_read(&self, streams: &[Id], node: Uuid) -> Result<bool>;
    async fn prioritize_uploads(&self, streams: &[Id]) -> Result<()>;

    async fn claim_task(
        &self,
        input: super::TaskClaim<'_>,
        node: &NodeState,
        role: &str,
        key: &Key,
    ) -> Result<Option<Uuid>>;
    async fn recover_tasks(&self) -> Result<u64>;
    async fn renew_task(&self, id: Uuid, token: Uuid) -> Result<bool>;
    async fn start_usage(&self, node: Option<Uuid>) -> Result<serde_json::Value>;
    async fn complete_usage(&self, task: super::task::Execution) -> Result<bool>;
    async fn acquire_integrity_rate(
        &self,
        storage: Uuid,
        rates: &[(&str, f64, f64)],
    ) -> Result<bool>;
    async fn current_stream(
        &self,
        bucket: Uuid,
        key: &str,
        ttl_seconds: i64,
    ) -> Result<(crate::app::StoredStream, Uuid)>;
    async fn read_page(
        &self,
        stream: Id,
        lease: Uuid,
        from: i64,
        until: i64,
    ) -> Result<Vec<super::ReadExtent>>;
    async fn create_stream(&self, input: super::StreamCreate, ttl_seconds: i64) -> Result<Id>;
    async fn renew_read(&self, id: Uuid, ttl_seconds: i64) -> Result<()>;
    async fn release_read(&self, id: Uuid) -> Result<()>;
    async fn renew_write(&self, stream: Id, ttl_seconds: i64) -> Result<()>;
    async fn expire_stream_leases(&self) -> Result<()>;
    async fn mode(&self) -> Result<String>;
    async fn recover(&self, name: &str, role: &str) -> Result<()>;
    async fn credential(&self, id: Uuid) -> Result<Option<(String, Vec<u8>)>>;
    async fn leader(&self, key: i64) -> Result<Option<Box<dyn Leader>>>;
    async fn maintenance_state(&self) -> Result<(serde_json::Value, DateTime<Utc>)>;
}
#[async_trait::async_trait]
pub(crate) trait NotificationChanges: Send {
    async fn next(&mut self) -> Result<super::notification::Signal>;
}
#[async_trait]
pub(crate) trait Leader: Send {
    async fn finish(self: Box<Self>) -> Result<()>;
}
#[derive(Serialize, ToSchema)]
pub(crate) struct ClusterStatus {
    pub(crate) mode: String,
    pub(crate) mode_revision: i64,
    pub(crate) remote_nodes: i64,
    pub(crate) ready_data: i64,
    pub(crate) ready_workers: i64,
    pub(crate) remote_work: bool,
    pub(crate) enabled_nodes: i64,
    pub(crate) local_storages: i64,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct NodeView {
    pub(crate) id: Uuid,
    pub(crate) name: String,
    pub(crate) role: String,
    pub(crate) enabled: bool,
    pub(crate) last_seen_at: Option<DateTime<Utc>>,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) contact: String,
    pub(crate) work: String,
    pub(crate) configuration: String,
    pub(crate) settings: serde_json::Value,
    pub(crate) sampled_at: Option<DateTime<Utc>>,
    pub(crate) received_at: Option<DateTime<Utc>>,
    pub(crate) report_fresh: bool,
}
