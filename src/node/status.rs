use super::{NodeContext, Phase};
use crate::http::errors::HttpError;
use axum::{Json, Router, extract::State};
use serde_json::{Value, json};
use std::sync::Arc;

impl NodeContext {
    pub(crate) fn ready(&self) -> bool {
        self.serving.load(std::sync::atomic::Ordering::Acquire)
            && self.current.borrow().phase == Phase::Ready
            && self.snapshot().is_ok()
    }

    pub(crate) async fn status(&self) -> Value {
        let state = self.current.borrow().clone();
        let runtime = self.statistics.runtime();
        let body = self.body.lock().unwrap().clone();
        let foreground = self.foreground.lock().unwrap().upgrade();
        let backend = self.io.snapshot();
        let mut cache = match &body {
            Some(body) => body.files.snapshot().await,
            None => Value::Null,
        };
        if cache.is_object() {
            cache["backend_read_bytes"] = backend["read"]["bytes"].clone();
            cache["backend_write_bytes"] = backend["write"]["bytes"].clone();
        }
        let work = if state.draining {
            "restricted"
        } else if state.maintenance {
            "maintenance"
        } else if state.phase == Phase::Recovering {
            "recovery"
        } else if self.ready() {
            "normal"
        } else {
            "starting"
        };
        let mut view = json!({
            "version": env!("CARGO_PKG_VERSION"), "role": self.client.identity.role,
            "region": self.config.instance.region,
            "deployment_mode": state.deployment_mode, "deployment_mode_revision": state.mode_revision, "ready": self.ready(), "phase": state.phase,
            "maintenance": state.maintenance, "draining": state.draining,
            "handoff_revision": state.handoff_revision,
            "handoff_reconciled": matches!(self.client.identity.role.as_str(),"worker" | "relay") || self.handoff_checked.load(std::sync::atomic::Ordering::Acquire) == state.handoff_revision,
            "node_id": self.client.identity.node_id, "boot_id": self.boot,
            "runtime": runtime, "resources": self.budget.get(),
            "image_processing": self.budget.get().map(|b| crate::processing::image::job::capacity(b.pack_memory_units)),
            "process_memory": crate::status::stats::process_memory().await,
            "db_pool_size": 0, "db_pool_idle": 0, "active_grants": self.resources.active(),
            "pending_uploads": state.pending_uploads,
            "work": work, "cache": cache,
            "data_directory": body.as_ref().map(|body| body.files.disk.snapshot()),
            "io": {"backend": backend, "cache_lookups": cache["lookups"],
                "diagnostics": body.as_ref().map(|body| body.diagnostics.snapshot())},
            "response_cache": foreground.as_ref().map(|reads| reads.bodies.snapshot()),
            "public_read_cache": foreground.as_ref().map(|reads| reads.public.snapshot()),
            "cors_cache": foreground.as_ref().map(|reads| reads.cors.snapshot()),
            "read_checks": foreground.as_ref().map(|reads| reads.checks.snapshot()),
            "compression": self.observations.compression.snapshot(),
            "access": self.access.snapshot(),
            "rpc": self.client.statistics(),
            "configuration": state.snapshot.as_ref().map(|snapshot| snapshot.settings.view()),
            "control": {"url": self.config.instance.control_url, "peer": state.peer,
                "id": state.control_id, "epoch": state.epoch, "last_error": state.last_error}
        });
        if self.client.identity.role == "relay" {
            view["relay_tunnels"] = json!(
                self.relay_tunnels
                    .load(std::sync::atomic::Ordering::Acquire)
            );
        }
        view
    }
}

pub(crate) fn router(node: Arc<NodeContext>) -> Router {
    Router::new()
        .route("/status", axum::routing::get(status))
        .route("/api/v1/cli", axum::routing::post(command))
        .with_state(node)
        .layer(axum::middleware::from_fn(
            crate::http::transport::router_request,
        ))
}

async fn status(State(node): State<Arc<NodeContext>>) -> Json<Value> {
    Json(node.status().await)
}

async fn command(
    State(node): State<Arc<NodeContext>>,
    Json(command): Json<crate::cli::Command>,
) -> Result<Json<Value>, HttpError> {
    let crate::cli::Command::Status { ready } = command else {
        return Err(anyhow::anyhow!(
            "only status is available on a node; send management commands to control"
        )
        .into());
    };
    if ready && !node.ready() {
        return Err(anyhow::anyhow!("node is not ready").into());
    }
    Ok(Json(json!({"ok": true, "result": node.status().await})))
}
