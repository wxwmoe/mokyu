use super::{Backend, queries::node_registry as q};
use crate::{
    authorization::Principal,
    cluster::{NodeState, credential_binding},
    content::codec::{Key, protect},
    model::{
        Error,
        cluster::NodeSessions,
        node::NodeReport,
        node_read::{GrantResult, KeepAlive},
        session::{self, Open, Run, Snapshot},
    },
};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::types::Json;
use uuid::Uuid;

#[derive(sqlx::FromRow)]
pub(super) struct Node {
    id: Uuid,
    role: String,
    enabled: bool,
    credential_generation: i64,
    credential_encrypted: Option<Vec<u8>>,
    deployment_id: Uuid,
    run_state: Option<Json<Lease>>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Lease {
    control: i64,
    boot: Uuid,
    fence: Uuid,
    epoch: i64,
    connection: Uuid,
    sequence: i64,
    expires: DateTime<Utc>,
    draining: bool,
    closed: bool,
    report_sequence: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    access: Option<AccessReceipt>,
}

#[derive(Clone, Serialize, Deserialize)]
struct AccessReceipt {
    sequence: i64,
    hash: [u8; 32],
    received: DateTime<Utc>,
}

impl Lease {
    pub(super) fn accepts_work(&self, control: i64) -> bool {
        !self.draining && self.storage_run(control).is_some()
    }
    pub(super) fn storage_run(&self, control: i64) -> Option<(Run, i64)> {
        (!self.closed && self.control == control && self.expires > Utc::now()).then_some((
            Run {
                boot: self.boot,
                fence: self.fence,
            },
            self.expires.timestamp_micros(),
        ))
    }
}

pub(super) async fn observations(
    b: &Backend,
    state: &NodeState,
    key: &Key,
    input: crate::model::node_observation::Batch,
) -> Result<Vec<bool>> {
    input.validate()?;
    ensure!(
        matches!(state.role.as_str(), "data" | "node"),
        Error::NodeAuthentication
    );
    let mut tx = q::begin(b).await?;
    let mut lease = require(
        authenticated(&mut tx, state, key).await?,
        q::epoch(b)?,
        input.run,
    )?;
    if !input.compression.is_empty() || !input.credentials.is_empty() {
        ensure!(
            !lease.draining && !q::mode().fetch_one(&mut *tx).await?.0,
            Error::NodeInactive
        );
    }
    if let Some(access) = input.access {
        access.validate_ids(super::queries::read_grants::DATABASE)?;
        let hash = *blake3::hash(&serde_json::to_vec(&access)?).as_bytes();
        let sequence = access.sequence;
        let now = Utc::now();
        if let Some(old) = &lease.access
            && old.sequence >= sequence
        {
            ensure!(
                old.sequence != sequence || old.hash == hash,
                Error::OperationAborted
            );
        } else {
            access.validate_hours(now)?;
            let stale = super::queries::read_grants::access_interval(&mut tx).await?;
            let gap = lease.access.as_ref().is_none_or(|old| {
                old.sequence + 1 != sequence || (now - old.received).num_seconds() > stale as i64
            });
            let mut pending = access.pending();
            pending.dropped |= gap;
            super::transactions::persist_node_access(&mut tx, &pending, stale as f64).await?;
            lease.access = Some(AccessReceipt {
                sequence,
                hash,
                received: now,
            });
            q::save(state.node_id, &lease).execute(&mut *tx).await?;
        }
    }
    let mut written = Vec::with_capacity(input.compression.len());
    for item in input.compression {
        item.stream
            .validate(super::queries::read_grants::DATABASE)?;
        written.push(
            super::queries::learn_compression(item)
                .execute(&mut *tx)
                .await?
                .rows_affected()
                > 0,
        );
    }
    if !input.credentials.is_empty() {
        super::queries::read_grants::touch_credentials(&mut tx, &input.credentials).await?;
    }
    validate_run(&mut tx, state, input.run).await?;
    tx.commit().await?;
    Ok(written)
}

impl Node {
    fn authenticate(&self, state: &NodeState, key: &Key) -> Result<()> {
        ensure!(self.enabled, Error::NodeInactive);
        ensure!(self.id == state.node_id, Error::NodeAuthentication);
        state.authenticate(
            &self.role,
            self.credential_generation,
            self.deployment_id,
            self.credential_encrypted.as_deref(),
            key,
        )
    }
}

pub(super) async fn authenticated(
    tx: &mut q::Tx<'_>,
    state: &NodeState,
    key: &Key,
) -> Result<Node> {
    let row = q::node(state.node_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(Error::NodeAuthentication)?;
    row.authenticate(state, key)?;
    Ok(row)
}

fn require(row: Node, control: i64, run: Run) -> Result<Lease> {
    let lease = row.run_state.ok_or(Error::NodeExpired)?.0;
    ensure!(
        lease.control == control
            && !lease.closed
            && lease.boot == run.boot
            && lease.fence == run.fence
            && lease.expires > Utc::now(),
        Error::NodeExpired
    );
    Ok(lease)
}

pub(super) async fn validate_run(tx: &mut q::Tx<'_>, state: &NodeState, run: Run) -> Result<()> {
    let row = q::node(state.node_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(Error::NodeExpired)?;
    ensure!(
        row.enabled
            && row.credential_generation == state.credential_generation
            && row.role == state.role,
        Error::NodeExpired
    );
    let control = super::queries::read_grants::epoch()
        .fetch_one(&mut **tx)
        .await?;
    require(row, control, run)?;
    Ok(())
}

pub(super) async fn require_work(
    backend: &Backend,
    tx: &mut q::Tx<'_>,
    state: &NodeState,
    key: &Key,
    run: Run,
) -> Result<bool> {
    let lease = require(
        authenticated(tx, state, key).await?,
        q::epoch(backend)?,
        run,
    )?;
    Ok(!lease.draining
        && !super::queries::node_handoff::gate(state.node_id)
            .fetch_one(&mut **tx)
            .await?)
}

fn valid_name(name: &str) -> Result<()> {
    ensure!(
        (1..=128).contains(&name.len())
            && name.trim() == name
            && !name.chars().any(char::is_control)
            && !name.contains('/'),
        s3s::s3_error!(InvalidArgument, "node name must contain 1..128 safe bytes")
    );
    Ok(())
}

async fn identity(
    tx: &mut q::Tx<'_>,
    row: Option<Node>,
    name: &str,
    role: &str,
    secret: String,
    key: &Key,
) -> Result<NodeState> {
    let (id, generation) = match &row {
        Some(row) => (
            row.id,
            row.credential_generation
                .checked_add(1)
                .context("node generation exhausted")?,
        ),
        None => (Uuid::new_v4(), 1),
    };
    let deployment = q::deployment().fetch_one(&mut **tx).await?;
    let encrypted = protect(secret.as_bytes(), key, credential_binding(id).as_bytes())?;
    if row.is_some() {
        super::queries::work::expire_node(id)
            .execute(&mut **tx)
            .await?;
        super::queries::work::requeue(tx).await?;
        q::rotate(id, generation, &encrypted)
            .execute(&mut **tx)
            .await?;
        q::forget_boots(id).execute(&mut **tx).await?;
    } else {
        q::insert(id, name, role, &encrypted)
            .execute(&mut **tx)
            .await?;
    }
    Ok(NodeState {
        format: 1,
        deployment_id: deployment,
        node_id: id,
        role: role.into(),
        credential_generation: generation,
        credential: secret,
    })
}

async fn snapshot(tx: &mut q::Tx<'_>, lease: &Lease, node: Uuid) -> Result<Snapshot> {
    let handoff = super::queries::node_handoff::row(node)
        .fetch_optional(&mut **tx)
        .await?;
    let (maintenance, mode, mode_revision, work_pending) = q::mode().fetch_one(&mut **tx).await?;
    let work_pending = work_pending
        || (!maintenance
            && super::queries::node_files::pending(node)
                .fetch_one(&mut **tx)
                .await?);
    let settings = q::settings().fetch_all(&mut **tx).await?;
    Ok(Snapshot {
        mode,
        mode_revision,
        run: Run {
            boot: lease.boot,
            fence: lease.fence,
        },
        epoch: lease.epoch,
        valid_for_ms: (lease.expires - Utc::now()).num_milliseconds().max(0),
        maintenance,
        draining: lease.draining || handoff.as_ref().is_some_and(|row| row.state != "serving"),
        storage_closed: if let Some(h) = &handoff {
            if matches!(h.state.as_str(), "offline_ready" | "resuming") {
                true
            } else if h.state == "preparing"
                && super::queries::node_handoff::row_storage(node)
                    .fetch_one(&mut **tx)
                    .await?
            {
                super::node_handoff::storage(tx, node).await?.empty()
            } else {
                false
            }
        } else {
            false
        },
        handoff_revision: handoff.map_or(0, |row| row.revision),
        settings,
        grants: Vec::new(),
        native_pending: false,
        work_pending,
        pending_uploads: 0,
    })
}

#[async_trait::async_trait]
impl NodeSessions for Backend {
    async fn request_rekey(
        &self,
        principal: &Principal,
        node: Uuid,
        generation: i64,
    ) -> Result<crate::model::node_rotation::Rotation> {
        super::node_rotation::request(self, principal, node, generation).await
    }
    async fn advance_rekey(
        &self,
        claims: &crate::cluster::certificate::Claims,
        change: crate::model::node_rotation::Change<'_>,
        key: &crate::content::codec::Key,
    ) -> Result<Option<crate::model::node_rotation::Rotation>> {
        super::node_rotation::advance(self, claims, change, key).await
    }
    async fn pin_node_key(&self, state: &NodeState, key: &Key, public: &str) -> Result<()> {
        let mut tx = q::begin(self).await?;
        authenticated(&mut tx, state, key).await?;
        let pin = q::node_key(state.node_id).fetch_one(&mut *tx).await?;
        if pin.0 == Some(state.credential_generation) {
            ensure!(pin.1.as_deref() == Some(public), Error::NodeAuthentication);
        } else {
            q::set_node_key(state.node_id, state.credential_generation, public)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }
    async fn control_directory(&self) -> Result<Vec<(i64, Option<String>)>> {
        q::directory_rows(self).await
    }
    async fn directory_revision(&self) -> Result<i64> {
        q::directory_revision(self).await
    }
    async fn node_endpoint(&self, id: Uuid) -> Result<Option<crate::cluster::directory::Endpoint>> {
        q::registered_endpoint(self, id).await
    }
    async fn announce_node_endpoint(
        &self,
        state: &NodeState,
        key: &Key,
        endpoint: &crate::cluster::directory::Endpoint,
    ) -> Result<()> {
        let mut tx = q::begin(self).await?;
        authenticated(&mut tx, state, key).await?;
        let claims = &endpoint.certificate.claims;
        ensure!(
            claims.node_id == state.node_id
                && claims.credential_generation == state.credential_generation
                && claims.deployment_id == state.deployment_id
                && claims.role == state.role,
            Error::NodeAuthentication
        );
        q::publish_endpoint(
            state.node_id,
            state.credential_generation,
            &serde_json::to_string(endpoint)?,
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }
    async fn transport_identity(
        &self,
        claims: &crate::cluster::certificate::Claims,
        key: &Key,
    ) -> Result<NodeState> {
        let mut tx = q::begin(self).await?;
        let row = q::node(claims.node_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(Error::NodeAuthentication)?;
        ensure!(row.enabled, Error::NodeInactive);
        let pin = q::node_key(claims.node_id).fetch_one(&mut *tx).await?;
        ensure!(
            pin.0 == Some(claims.credential_generation)
                && pin.1.as_ref() == Some(&claims.public_key),
            Error::NodeAuthentication
        );
        anyhow::ensure!(
            !super::queries::node_rotation::fenced(claims.node_id, claims.credential_generation)
                .fetch_one(&mut *tx)
                .await?,
            crate::model::Error::NodeInactive
        );
        let state = crate::cluster::identity::authorized_state(
            claims,
            &row.role,
            row.credential_generation,
            row.deployment_id,
            row.credential_encrypted.as_deref(),
            key,
        )?;
        tx.commit().await?;
        Ok(state)
    }
    async fn control_handoff(
        &self,
        state: &NodeState,
        key: &Key,
    ) -> Result<Option<crate::model::node::HandoffRow>> {
        ensure!(state.role == "control", Error::NodeAuthentication);
        let mut tx = q::begin(self).await?;
        authenticated(&mut tx, state, key).await?;
        let row = super::queries::node_handoff::row(state.node_id)
            .fetch_optional(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(row)
    }
    async fn handoff(
        &self,
        principal: &Principal,
        node: Uuid,
        input: Option<crate::model::node::HandoffInput>,
    ) -> Result<crate::model::node::Handoff> {
        super::node_handoff::manage(self, principal, node, input).await
    }
    async fn register(
        &self,
        name: &str,
        role: &str,
        credential: String,
        key: &Key,
    ) -> Result<Option<NodeState>> {
        ensure!(role == "control", Error::NodeAuthentication);
        valid_name(name)?;
        let mut tx = q::begin(self).await?;
        if q::embedded().fetch_optional(&mut *tx).await?.is_some() {
            return Ok(None);
        }
        let row = q::named(name).fetch_optional(&mut *tx).await?;
        if row.as_ref().is_some_and(|r| r.role != role || r.enabled) {
            return Ok(None);
        }
        let state = identity(&mut tx, row, name, role, credential, key).await?;
        tx.commit().await?;
        Ok(Some(state))
    }
    async fn heartbeat(&self, state: &NodeState, role: &str, key: &Key) -> Result<()> {
        ensure!(
            role == "control" && state.role == role,
            Error::NodeAuthentication
        );
        let mut tx = q::begin(self).await?;
        authenticated(&mut tx, state, key).await?;
        q::seen(state.node_id).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }
    async fn provision_node(
        &self,
        principal: &Principal,
        name: &str,
        role: &str,
        key: &Key,
    ) -> Result<NodeState> {
        ensure!(
            matches!(principal, Principal::Local),
            s3s::s3_error!(AccessDenied)
        );
        ensure!(
            matches!(role, "data" | "worker" | "node" | "storage" | "relay"),
            s3s::s3_error!(InvalidArgument)
        );
        valid_name(name)?;
        let mut tx = q::begin(self).await?;
        ensure!(
            q::named(name).fetch_optional(&mut *tx).await?.is_none(),
            s3s::s3_error!(InvalidRequest, "node name is already registered")
        );
        let state = identity(
            &mut tx,
            None,
            name,
            role,
            crate::cluster::identity::credential()?,
            key,
        )
        .await?;
        tx.commit().await?;
        Ok(state)
    }
    async fn rotate_node(&self, principal: &Principal, name: &str, key: &Key) -> Result<NodeState> {
        ensure!(
            matches!(principal, Principal::Local),
            s3s::s3_error!(AccessDenied)
        );
        let mut tx = q::begin(self).await?;
        let row = q::named(name)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(Error::NodeInactive)?;
        ensure!(row.role != "control", Error::NodeAuthentication);
        let role = row.role.clone();
        super::queries::notices::remove(row.id)
            .execute(&mut *tx)
            .await?;
        let state = identity(
            &mut tx,
            Some(row),
            name,
            &role,
            crate::cluster::identity::credential()?,
            key,
        )
        .await?;
        tx.commit().await?;
        Ok(state)
    }
    async fn release(&self, name: &str) -> Result<()> {
        let mut tx = q::membership(self, None, true).await?;
        let row = q::named(name)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(Error::NodeInactive)?;
        ensure!(row.enabled && row.role != "control", Error::NodeInactive);
        ensure!(
            !super::queries::storage_cluster::member_node(row.id)
                .fetch_one(&mut *tx)
                .await?,
            "remove storage membership before releasing its node identity"
        );
        let pending = super::queries::node_handoff::counts(&mut tx, row.id).await?;
        ensure!(pending.empty(), pending);
        super::queries::work::drop_node_lanes(row.id)
            .execute(&mut *tx)
            .await?;
        super::queries::work::expire_node(row.id)
            .execute(&mut *tx)
            .await?;
        super::queries::work::requeue(&mut tx).await?;
        super::queries::notices::remove(row.id)
            .execute(&mut *tx)
            .await?;
        q::release(row.id).execute(&mut *tx).await?;
        if matches!(row.role.as_str(), "node" | "worker") {
            q::release_handoff().execute(&mut *tx).await?;
            super::queries::work::return_hashes()
                .execute(&mut *tx)
                .await?;
            super::queries::work::retire_hashes()
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }
    async fn relay_peers(&self, region: &str, sender: Uuid) -> Result<Vec<session::RelayPeer>> {
        use futures_util::TryStreamExt;
        let epoch = q::epoch(self)?;
        let mut tx = q::begin(self).await?;
        let mut rows = q::relay_peers(region, sender).fetch(&mut *tx);
        let mut peers = Vec::new();
        while let Some((id, url, credential, Json(lease))) = rows.try_next().await? {
            if lease.accepts_work(epoch) {
                peers.push(session::RelayPeer {
                    id,
                    url,
                    credential,
                    boot: lease.boot,
                    fence: lease.fence,
                    epoch: lease.epoch,
                });
                if peers.len() == 16 {
                    break;
                }
            }
        }
        drop(rows);
        tx.commit().await?;
        Ok(peers)
    }

    async fn open_advertised_session(
        &self,
        state: &NodeState,
        key: &Key,
        input: Open,
        endpoint: Option<session::Advertisement<'_>>,
    ) -> Result<Snapshot> {
        ensure!(
            !input.boot.is_nil()
                && !input.connection.is_nil()
                && input.previous_epoch >= 0
                && state.role != "control",
            Error::NodeAuthentication
        );
        let mut tx = q::begin(self).await?;
        let row = authenticated(&mut tx, state, key).await?;
        let control = q::epoch(self)?;
        let now = Utc::now();
        let previous = row.run_state.map(|r| r.0);
        let mut fence = Uuid::new_v4();
        let mut epoch = 1;
        let mut draining = false;
        let mut report_sequence = 0;
        if let Some(old) = &previous {
            epoch = old.epoch.checked_add(1).ok_or(Error::NodeLimit)?;
            if old.boot == input.boot {
                ensure!(!old.closed, Error::NodeExpired);
                ensure!(
                    old.connection == input.connection || old.epoch == input.previous_epoch,
                    Error::NodeConflict
                );
                if old.control == control && old.expires > now {
                    fence = old.fence;
                }
                draining = old.draining;
                report_sequence = old.report_sequence;
            } else {
                ensure!(old.closed || old.expires <= now, Error::NodeConflict);
                ensure!(input.previous_epoch == 0, Error::NodeConflict);
            }
        } else {
            ensure!(input.previous_epoch == 0, Error::NodeConflict);
        }
        if previous.as_ref().is_none_or(|old| old.boot != input.boot) {
            ensure!(
                !q::known(state.node_id, input.boot)
                    .fetch_one(&mut *tx)
                    .await?,
                Error::NodeExpired
            );
            ensure!(
                q::boot_count(state.node_id).fetch_one(&mut *tx).await? < session::BOOT_LIMIT,
                Error::NodeLimit
            );
            q::remember(state.node_id, input.boot)
                .execute(&mut *tx)
                .await?;
            q::clear_report(state.node_id).execute(&mut *tx).await?;
        }
        if previous.as_ref().is_some_and(|old| old.fence != fence) {
            super::queries::work::expire_node(state.node_id)
                .execute(&mut *tx)
                .await?;
            super::queries::work::requeue(&mut tx).await?;
        }
        q::advertise(state.node_id, endpoint)
            .execute(&mut *tx)
            .await?;
        let lease = Lease {
            control,
            boot: input.boot,
            fence,
            epoch,
            access: previous
                .as_ref()
                .filter(|old| old.boot == input.boot)
                .and_then(|old| old.access.clone()),
            connection: input.connection,
            sequence: 0,
            expires: now + chrono::Duration::seconds(session::LEASE_SECONDS),
            draining,
            closed: false,
            report_sequence,
        };
        if previous.as_ref().is_none_or(|old| old.boot != input.boot) {
            let starting = serde_json::json!({"boot_id":input.boot,"sequence":0,"started_at":now,"status":{"work":"starting"},"metadata":{}});
            q::save_report(state.node_id, &lease, &starting)
                .execute(&mut *tx)
                .await?;
        } else {
            q::save(state.node_id, &lease).execute(&mut *tx).await?;
        }
        let consumer = crate::model::notification::Consumer {
            node: state.node_id,
            generation: input.connection,
        };
        super::queries::notices::membership(&mut tx).await?;
        super::queries::notices::activate(consumer, &state.role)
            .execute(&mut *tx)
            .await?;
        super::queries::notices::retire_previous(consumer)
            .execute(&mut *tx)
            .await?;
        let reply = snapshot(&mut tx, &lease, state.node_id).await?;
        tx.commit().await?;
        Ok(reply)
    }
    async fn sync_node(&self, state: &NodeState, key: &Key, run: Run) -> Result<Snapshot> {
        let mut tx = q::begin(self).await?;
        let lease = require(
            authenticated(&mut tx, state, key).await?,
            q::epoch(self)?,
            run,
        )?;
        let reply = snapshot(&mut tx, &lease, state.node_id).await?;
        tx.commit().await?;
        Ok(reply)
    }
    async fn close_session(&self, state: &NodeState, key: &Key, run: Run) -> Result<()> {
        let mut tx = q::begin(self).await?;
        let row = authenticated(&mut tx, state, key).await?;
        let mut lease = row.run_state.ok_or(Error::NodeExpired)?.0;
        ensure!(
            lease.control == q::epoch(self)? && lease.boot == run.boot && lease.fence == run.fence,
            Error::NodeExpired
        );
        super::queries::notices::remove(state.node_id)
            .execute(&mut *tx)
            .await?;
        lease.closed = true;
        lease.expires = Utc::now();
        q::save(state.node_id, &lease).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }
    async fn report_session(
        &self,
        state: &NodeState,
        key: &Key,
        run: Run,
        report: &NodeReport,
        interval: u64,
    ) -> Result<bool> {
        report.validate()?;
        ensure!(report.boot_id == run.boot, Error::NodeConflict);
        let mut tx = q::membership(self, report.worker_revision(&state.role), false).await?;
        let mut lease = require(
            authenticated(&mut tx, state, key).await?,
            q::epoch(self)?,
            run,
        )?;
        if report.sequence <= lease.report_sequence {
            return Ok(false);
        }
        lease.report_sequence = report.sequence;
        super::node_handoff::observed(&mut tx, state.node_id, report).await?;

        let previous = q::report(state.node_id).fetch_one(&mut *tx).await?;
        let value = super::node_inventory::merge(
            report,
            previous,
            super::queries::pack_work::clock(&mut tx).await?,
        )?;
        q::save_report(state.node_id, &lease, &value)
            .execute(&mut *tx)
            .await?;
        if interval > 0 && report.status.get("runtime").is_some() {
            super::node_inventory::record_sample(
                &mut tx,
                state.node_id,
                &crate::model::metrics::NodeSample::from_report(report, interval)?,
            )
            .await?;
        }
        tx.commit().await?;
        Ok(true)
    }
    async fn pulse_session(
        &self,
        state: &NodeState,
        key: &Key,
        run: Run,
        epoch: i64,
        sequence: i64,
        draining: bool,
        resources: KeepAlive,
    ) -> Result<Snapshot> {
        let mut tx = q::begin(self).await?;
        let mut lease = require(
            authenticated(&mut tx, state, key).await?,
            q::epoch(self)?,
            run,
        )?;
        ensure!(
            lease.epoch == epoch && sequence > lease.sequence,
            Error::NodeConflict
        );
        lease.sequence = sequence;
        lease.draining = draining;
        lease.expires = Utc::now() + chrono::Duration::seconds(session::LEASE_SECONDS);
        q::save(state.node_id, &lease).execute(&mut *tx).await?;
        super::queries::notices::renew(crate::model::notification::Consumer {
            node: state.node_id,
            generation: lease.connection,
        })
        .execute(&mut *tx)
        .await?;
        let mut reply = snapshot(&mut tx, &lease, state.node_id).await?;
        reply.grants = super::node_work::grants(&mut tx, state.node_id, run, resources).await?;
        tx.commit().await?;
        Ok(reply)
    }
    async fn maintain_session(
        &self,
        state: &NodeState,
        key: &Key,
        run: Run,
        epoch: i64,
        sequence: i64,
        resources: KeepAlive,
    ) -> Result<(i64, Vec<GrantResult>)> {
        let mut tx = q::begin(self).await?;
        let mut lease = require(
            authenticated(&mut tx, state, key).await?,
            q::epoch(self)?,
            run,
        )?;
        ensure!(
            lease.epoch == epoch && sequence > lease.sequence,
            Error::NodeConflict
        );
        lease.sequence = sequence;
        q::save(state.node_id, &lease).execute(&mut *tx).await?;
        let granted = super::node_work::grants(&mut tx, state.node_id, run, resources).await?;
        tx.commit().await?;
        Ok((
            (lease.expires - Utc::now()).num_milliseconds().max(0),
            granted,
        ))
    }
}
