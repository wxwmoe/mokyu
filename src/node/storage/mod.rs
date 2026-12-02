mod files;
mod forward;
mod fragments;
pub(crate) mod frozen;
mod inventory;
mod ranges;
pub(crate) mod readonly;
mod recovery;
pub(crate) mod server;
mod transfer;

#[cfg(test)]
pub(crate) mod recovery_tests;

#[cfg(test)]
pub(crate) use server::tests::TestNode;

use crate::{
    config::{Budget, node::NodeConfig},
    model::{
        node::NodeReport,
        storage_cluster::{Announcement, CapacitySample, Registration, Topology, WriteLoad},
    },
    rpc::{
        client::{Client, Session},
        wire,
    },
};
use anyhow::{Context, Result, ensure};
use axum::{Json, Router, extract::State};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{Semaphore, watch},
    time::Instant,
};
use tonic::{Code, Status};
use uuid::Uuid;

struct Connection {
    phase: &'static str,
    run: Option<wire::Run>,
    deadline: Instant,
    mode: Option<String>,
    mode_revision: u64,
    maintenance: bool,
    draining: bool,
    handoff_revision: u64,
    storage_closed: bool,
    error: Option<String>,
    peer: Option<String>,
    control_id: Option<Uuid>,
    epoch: u64,
}

pub(super) struct Node {
    config: NodeConfig,
    budget: Budget,
    client: Arc<Client>,
    files: files::Files,
    boot: Uuid,
    started: chrono::DateTime<chrono::Utc>,
    connection: Mutex<Connection>,
    writes: Arc<Semaphore>,
    active_writes: Mutex<Vec<Uuid>>,
    streams: std::sync::atomic::AtomicUsize,
    report_now: tokio::sync::Notify,
    backup_reads: std::sync::atomic::AtomicU64,
}

impl Node {
    fn write_load(&self) -> WriteLoad {
        let active = self.active_writes.lock().unwrap().clone();
        let slots = self.budget.storage_upload_slots as u32;
        WriteLoad {
            slots,
            admitting: slots
                .saturating_sub(self.writes.available_permits() as u32)
                .saturating_sub(active.len() as u32),
            active,
        }
    }

    fn ready(&self) -> bool {
        let state = self.connection.lock().unwrap();
        state.phase == "registered" && state.deadline > Instant::now()
    }

    fn status(&self) -> Result<Value> {
        let state = self.connection.lock().unwrap();
        let manifest = self.files.manifest.read().unwrap();
        let ready = state.phase == "registered" && state.deadline > Instant::now();
        let pending = self.files.pending.read().unwrap();
        let foreign = manifest
            .iter()
            .chain(pending.iter())
            .any(|head| head.deployment_id != self.client.identity.deployment_id);
        Ok(json!({
            "version": env!("CARGO_PKG_VERSION"), "role": "storage", "ready": ready,
            "phase": if state.deadline <= Instant::now() && state.phase == "registered" { "recovering" } else { state.phase },
            "deployment_mode": state.mode, "deployment_mode_revision": state.mode_revision,
            "node_id": self.client.identity.node_id, "media_id": self.files.media.media_id,
            "boot_id": self.boot, "started_at": self.started, "resources": self.budget,
            "region": self.config.instance.region, "node_url": self.config.instance.node_url,
            "storage_group": self.config.instance.storage_group, "storage_purpose": self.config.instance.storage_purpose.as_deref().unwrap_or("primary"),
            "backup_reads": self.backup_reads.load(std::sync::atomic::Ordering::Relaxed),
            "data_directory": self.files.capacity(self.boot)?, "write_load": self.write_load(), "maintenance": state.maintenance, "draining": state.draining,
            "handoff_revision":state.handoff_revision,"handoff_reconciled":true,"storage_admission_closed":state.storage_closed,"storage_streams":self.streams.load(std::sync::atomic::Ordering::Acquire),
            "work": if foreign { "recovery" } else if ready { "normal" } else { "starting" },
            "cluster_id": manifest.as_ref().map(|m| m.cluster_id), "cluster_revision": manifest.as_ref().map(|m| m.revision),
            "recovery_pending": foreign, "control": { "url": self.config.instance.control_url, "peer": state.peer, "id": state.control_id, "epoch": state.epoch, "last_error": state.error },
            "pending_cluster_revision": pending.as_ref().map(|head| head.revision),
            "rpc": self.client.statistics(), "db_pool_size": 0,
        }))
    }

    async fn announce(&self, run: wire::Run, sampled_us: i64) -> Result<bool, Status> {
        let instance = &self.config.instance;
        let input = Announcement {
            media: self.files.media.clone(),
            capacity: self
                .files
                .capacity(self.boot)
                .map_err(|_| Status::internal("cannot inspect storage capacity"))?,
            load: Some(self.write_load()),
            topology: Topology {
                url: instance.node_url.clone().unwrap(),
                region: instance.region.clone(),
                storage_group: instance.storage_group.clone().unwrap(),
                purpose: instance
                    .storage_purpose
                    .clone()
                    .unwrap_or_else(|| "primary".into()),
            },
            manifest: self.files.manifest.read().unwrap().clone(),
            pending_manifest: self.files.pending.read().unwrap().clone(),
            history_after: self
                .files
                .history
                .lock()
                .unwrap()
                .as_ref()
                .map_or(0, |record| record.revision),
        };
        let reply = self
            .client
            .announce_storage(wire::StorageAnnouncement {
                run: Some(run),
                sampled_us,
                announcement_json: serde_json::to_vec(&input)
                    .map_err(|_| Status::internal("encode storage announcement"))?,
            })
            .await?;
        let supports = reply.supports_samples;
        let reply: Registration = serde_json::from_slice(&reply.registration_json)
            .map_err(|_| Status::data_loss("invalid storage registration"))?;
        self.files
            .apply(reply, self.client.identity.deployment_id)
            .await
            .map_err(|error| {
                tracing::warn!(%error, "storage membership could not be persisted");
                Status::failed_precondition("cannot persist storage membership")
            })?;
        Ok(supports)
    }

    fn sample(&self, issued: i64) -> Result<CapacitySample, Status> {
        Ok(CapacitySample {
            media: self.files.media.media_id,
            observed_us: issued,
            revision: self
                .files
                .manifest
                .read()
                .unwrap()
                .as_ref()
                .map(|head| head.revision),
            pending: self
                .files
                .pending
                .read()
                .unwrap()
                .as_ref()
                .map(|head| head.revision),
            history_after: self
                .files
                .history
                .lock()
                .unwrap()
                .as_ref()
                .map_or(0, |head| head.revision),
            capacity: self
                .files
                .capacity(self.boot)
                .map_err(|_| Status::internal("cannot inspect storage capacity"))?,
            load: self.write_load(),
        })
    }

    async fn reporting<T>(
        &self,
        attempt: impl std::future::Future<Output = Result<T, Status>>,
    ) -> Result<Option<T>, Status> {
        let error = match tokio::time::timeout(Duration::from_secs(3), attempt).await {
            Ok(Ok(value)) => return Ok(Some(value)),
            Ok(Err(e)) if !crate::rpc::client::retryable(&e) => return Err(e),
            Ok(Err(e)) => e,
            Err(_) => Status::deadline_exceeded("storage report timed out"),
        };
        self.connection.lock().unwrap().error = Some(format!("{:?}", error.code()));
        Ok(None)
    }

    async fn connected(
        &self,
        session: &mut Session,
        report_sequence: &mut i64,
    ) -> Result<(), Status> {
        // Storage has no logical object cache, but must acknowledge invalidation notices.
        session.on_notice = Some(Arc::new(|_, _| {}));
        let run = session
            .welcome
            .run
            .clone()
            .ok_or_else(|| Status::data_loss("control omitted storage run"))?;
        {
            let mut current = self.connection.lock().unwrap();
            current.run = Some(run.clone());
            current.deadline = session.valid_until;
            current.peer = Some(session.address.clone());
            current.control_id = Uuid::parse_str(&session.welcome.control_id).ok();
            current.epoch = session.welcome.epoch;
        }
        let start = Instant::now();
        let mut heartbeat = start;
        let mut capacity = start;
        let mut telemetry = start;
        let mut sequence = 0u64;
        let mut full = true;
        let mut supports = true;
        let mut send_metadata = true;
        let mut urgent = false;
        loop {
            let now = Instant::now();
            if now >= heartbeat {
                sequence = sequence
                    .checked_add(1)
                    .ok_or_else(|| Status::data_loss("storage heartbeat sequence exhausted"))?;
                let state = session.pulse(sequence, false).await?;
                if !matches!(state.deployment_mode.as_str(), "single_control" | "cluster") {
                    return Err(Status::permission_denied(
                        "storage requires a clustered deployment",
                    ));
                }
                let mut current = self.connection.lock().unwrap();
                urgent |= current.storage_closed != state.storage_closed
                    || current.handoff_revision != state.handoff_revision
                    || current.draining != state.draining;
                current.deadline = session.valid_until;
                current.mode = Some(state.deployment_mode);
                current.mode_revision = state.mode_revision;
                current.maintenance = state.maintenance;
                current.draining = state.draining;
                current.handoff_revision = state.handoff_revision;
                current.storage_closed = state.storage_closed;
                heartbeat = now + Duration::from_secs(10);
            }
            let now = Instant::now();
            let issued = if session.welcome.control_time_us > 0 {
                session
                    .welcome
                    .control_time_us
                    .saturating_add(start.elapsed().as_micros() as i64)
                    .saturating_sub(250_000)
            } else {
                0
            };
            let report_due = now >= telemetry || urgent;
            let bundle =
                supports && !full && session.policy() == crate::rpc::latency::Policy::Coalesced;
            // Meet the report deadline even when the two monotonic timers drift apart.
            let capacity_due = now >= capacity || urgent || (bundle && report_due);
            let mut sent_report = false;
            if capacity_due {
                capacity = now + Duration::from_secs(2);
            }
            if capacity_due && (full || !supports) {
                if let Some(available) = session
                    .during(self.reporting(self.announce(run.clone(), issued)))
                    .await?
                {
                    supports = available;
                    full = false;
                    capacity = now + Duration::from_secs(5);
                    let mut current = self.connection.lock().unwrap();
                    current.phase = "registered";
                    current.error = None;
                }
            } else if capacity_due {
                let sample = self.sample(issued)?;
                let entry = if bundle
                    && (report_due
                        || telemetry.saturating_duration_since(now) <= Duration::from_secs(1))
                {
                    Some(self.runtime_report(&run, report_sequence, send_metadata)?)
                } else {
                    None
                };
                let bundled = entry.filter(|r| r.report_json.len() < crate::rpc::REPORT_LIMIT / 2);
                let bundled_report = bundled.is_some();
                let request = wire::StorageSample {
                    run: Some(run.clone()),
                    sample_json: serde_json::to_vec(&sample)
                        .map_err(|_| Status::internal("encode storage sample"))?,
                    report_json: bundled.map_or_else(Vec::new, |r| r.report_json),
                };
                match session
                    .during(self.reporting(self.client.sample_storage(request)))
                    .await
                {
                    Ok(Some(reply)) => {
                        self.connection.lock().unwrap().error = None;
                        full = reply.announce;
                        capacity = if full {
                            Instant::now()
                        } else {
                            now + Duration::from_secs(5)
                        };
                        if bundled_report && reply.report_accepted {
                            send_metadata = false;
                            sent_report = true;
                            telemetry = now + Duration::from_secs(10);
                        }
                    }
                    Ok(None) => {}
                    Err(e) if e.code() == Code::Unimplemented => {
                        full = true;
                        capacity = Instant::now();
                    }
                    Err(e) => return Err(e),
                }
            }
            if report_due && !sent_report {
                let report = self.runtime_report(&run, report_sequence, send_metadata)?;
                telemetry = match session
                    .during(self.reporting(self.client.report(report)))
                    .await?
                {
                    Some(accepted) => {
                        send_metadata &= !accepted;
                        now + Duration::from_secs(10)
                    }
                    None => now + Duration::from_secs(2),
                };
            }
            urgent = false;
            let next = heartbeat.min(capacity).min(telemetry);
            tokio::select! {
                _=tokio::time::sleep_until(next)=>{},
                _=tokio::time::sleep_until(session.io_deadline())=>session.service_io().await?,
                _=self.report_now.notified()=>{urgent=true;},
                notice=session.notified()=>{notice?;},
            }
            if session.take_state_change() {
                heartbeat = Instant::now();
            }
        }
    }

    fn runtime_report(
        &self,
        run: &wire::Run,
        sequence: &mut i64,
        metadata: bool,
    ) -> Result<wire::NodeReportRequest, Status> {
        *sequence = sequence
            .checked_add(1)
            .ok_or_else(|| Status::data_loss("storage report sequence exhausted"))?;
        let report = NodeReport {
            boot_id: self.boot,
            sequence: *sequence,
            sampled_at: chrono::Utc::now(),
            metadata: if metadata {
                Some(
                    self.metadata()
                        .map_err(|_| Status::internal("cannot report storage configuration"))?,
                )
            } else {
                None
            },
            status: self
                .status()
                .map_err(|_| Status::internal("cannot report storage status"))?,
        };
        Ok(wire::NodeReportRequest {
            run: Some(run.clone()),
            report_json: serde_json::to_vec(&report)
                .map_err(|_| Status::internal("encode storage report"))?,
            sample_interval_seconds: 0,
        })
    }

    async fn drive(&self) -> Result<()> {
        let mut connection = Uuid::new_v4();
        let mut acknowledged = None;
        let mut epoch = 0;
        let mut report_sequence = 0;
        let mut handoff = None;
        loop {
            let opened = if let Some(session) = handoff.take() {
                Ok(session)
            } else {
                self.connection.lock().unwrap().phase = "connecting";
                self.client
                    .reopen_session(self.boot, connection, epoch, acknowledged)
                    .await
            };
            let outcome = match opened {
                Ok(mut session) => {
                    epoch = session.welcome.epoch;
                    acknowledged = Some(session.connection_id);
                    connection = Uuid::new_v4();
                    let route = session.link.clone();
                    tokio::select! {
                        biased;
                        next = self.client.follow_session(route,self.boot,connection,epoch) => {
                            match next { Ok(replacement) => {handoff = Some(replacement); continue;} Err(error) => Err(error) }
                        }
                        result = self.connected(&mut session, &mut report_sequence) => result,
                    }
                }
                Err(error) => Err(error),
            };
            let error = outcome.unwrap_err();
            let permanent = matches!(
                error.code(),
                Code::Unauthenticated
                    | Code::PermissionDenied
                    | Code::InvalidArgument
                    | Code::Unimplemented
                    | Code::DataLoss
            );
            {
                let mut state = self.connection.lock().unwrap();
                state.phase = if permanent { "fenced" } else { "recovering" };
                state.error = Some(format!("{:?}", error.code()));
            }
            if permanent {
                anyhow::bail!("storage registration rejected: {:?}", error.code());
            }
            tracing::warn!(code=?error.code(), reason=error.message(), "storage control connection recovering");
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }

    fn metadata(&self) -> Result<Value> {
        let mut instance = crate::control::service::instance_config(&self.config.instance)?;
        instance.as_object_mut().unwrap().retain(|name, _| {
            matches!(
                name.as_str(),
                "name"
                    | "region"
                    | "control_url"
                    | "node_url"
                    | "listen_node"
                    | "listen_mgmt"
                    | "storage_group"
                    | "storage_purpose"
                    | "data_path"
                    | "data_limit"
                    | "min_free_space"
                    | "request_connections"
                    | "cpu_jobs"
                    | "stream_memory_budget"
                    | "storage_read_slots"
                    | "storage_upload_slots"
                    | "storage_control_slots"
            )
        });
        let fields: Vec<_> = instance
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, value)| {
                let key = format!("instance.{name}");
                let configured = self.config.configured_fields.contains(&key);
                crate::model::runtime::ConfigField {
                    key,
                    value: value
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| value.to_string()),
                    value_state: None,
                    origin: "config".into(),
                    value_mode: if configured { "set" } else { "default" }.into(),
                    restart: true,
                }
            })
            .collect();
        Ok(
            json!({"format": crate::model::node::REPORT_FORMAT, "fields": fields, "loaded": {}, "revisions": {}}),
        )
    }
}

pub(crate) async fn run(config: NodeConfig, budget: Budget) -> Result<()> {
    let lock = Arc::new(crate::runtime::lock_directory(&config.instance.data_path)?);
    let identity =
        crate::cluster::identity::read_identity(&config.instance.data_path.join("node.json"))
            .await?
            .context("node.json is required; provision storage on control first")?;
    ensure!(
        identity.certificate.claims.role == "storage",
        "node identity does not match storage role"
    );
    let files = files::Files::open(&config.instance, &budget, lock).await?;
    let client = Client::new(
        config.instance.control_url.as_deref().unwrap(),
        &config.instance.data_path,
        identity.clone(),
        config.instance.hosts.clone(),
    )?
    .with_region(config.instance.region.clone());
    let node = Arc::new(Node {
        config,
        writes: Arc::new(Semaphore::new(budget.storage_upload_slots)),
        active_writes: Mutex::new(Vec::new()),
        backup_reads: Default::default(),
        streams: Default::default(),
        report_now: Default::default(),
        budget,
        client: Arc::new(client),
        files,
        boot: Uuid::new_v4(),
        started: chrono::Utc::now(),
        connection: Mutex::new(Connection {
            phase: "connecting",
            run: None,
            deadline: Instant::now(),
            mode: None,
            mode_revision: 0,
            maintenance: true,
            draining: false,
            handoff_revision: 0,
            storage_closed: false,
            error: None,
            peer: None,
            control_id: None,
            epoch: 0,
        }),
    });
    let local = TcpListener::bind(&node.config.instance.listen_mgmt)
        .await
        .context("storage status listener")?;
    let (stopping, _) = watch::channel(false);
    let router = Router::new()
        .route("/status", axum::routing::get(status))
        .route("/api/v1/cli", axum::routing::post(command))
        .with_state(node.clone());
    let services = crate::runtime::listeners::serve_http(
        local,
        router,
        Arc::new(Semaphore::new(4)),
        4,
        stopping.subscribe(),
    );
    let physical = server::Service::new(node.clone());
    let driver = async {
        if let Err(error) = node.drive().await {
            tracing::warn!(%error, "storage remains available for local diagnostics");
        }
        std::future::pending::<()>().await;
    };
    tokio::pin!(services, driver);
    let (pool, incoming) =
        crate::rpc::transport::pool::Pool::new(&node.budget, &node.config.instance.hosts, false);
    node.client
        .node_pool
        .set(pool.clone())
        .map_err(|_| anyhow::anyhow!("node transport already active"))?;
    let outcome = tokio::select! {
        value = &mut services => value,
        _ = &mut driver => unreachable!(),
        result = crate::rpc::transport::participant::run(&node.config.instance, identity, pool, incoming, &node.budget,node.client.clone(),crate::rpc::transport::participant::Services::Storage(physical)) => result,
        _ = crate::runtime::roles::shutdown_signal() => Ok(()),
    };
    stopping.send_replace(true);
    let run = {
        let mut state = node.connection.lock().unwrap();
        state.phase = "stopped";
        state.run.clone()
    };
    if let Some(run) = run {
        let _ = tokio::time::timeout(Duration::from_secs(5), node.client.close(run)).await;
    }
    outcome
}

async fn status(State(node): State<Arc<Node>>) -> Result<Json<Value>, crate::http::HttpError> {
    Ok(Json(node.status()?))
}

async fn command(
    State(node): State<Arc<Node>>,
    Json(command): Json<crate::cli::Command>,
) -> Result<Json<Value>, crate::http::HttpError> {
    let crate::cli::Command::Status { ready } = command else {
        return Err(anyhow::anyhow!(
            "only status is available on storage; send management commands to control"
        )
        .into());
    };
    if ready && !node.ready() {
        return Err(anyhow::anyhow!("storage is not registered").into());
    }
    Ok(Json(json!({"ok": true, "result": node.status()?})))
}
