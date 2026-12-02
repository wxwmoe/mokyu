use super::Identity;
use crate::{app::App, http::HttpError};
use anyhow::Result;
use axum::{
    Json,
    extract::{Extension, Path, Query, State},
    http::HeaderMap,
};
use serde::Deserialize;
use std::sync::Arc;
use utoipa::ToSchema;

pub(crate) use crate::model::cluster::ClusterStatus;
use crate::model::node::{
    ClusterOverview, Handoff, HandoffInput, NodeConfig, NodeFilter, NodePage, NodeStatus,
    SettingCount,
};
use serde_json::{Value, json};
use uuid::Uuid;

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ModeInput {
    #[schema(example = "cluster")]
    mode: String,
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReleaseInput {
    #[serde(default)]
    confirm: bool,
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct RecoverInput {
    #[serde(default)]
    confirm: bool,
}

async fn admin(actor: &Identity, app: &App) -> Result<(), HttpError> {
    actor.recent(app).await?;
    read_admin(actor, app).await
}

async fn read_admin(actor: &Identity, app: &App) -> Result<(), HttpError> {
    app.authorization
        .admin(&actor.principal)
        .await?
        .finish()
        .await?;
    Ok(())
}

pub(crate) async fn overview(app: &App) -> Result<ClusterOverview> {
    let desired = crate::model::node::desired(app).await?;
    let cluster = &app.node_inventory;
    let nodes = cluster.node_counts(&desired).await?;
    let mut ready_controls = 0;
    let mut ready_relays = 0;
    for row in &nodes {
        if row.contact == "online" && row.work == "normal" {
            match row.role.as_str() {
                "control" => ready_controls += row.count.parse::<i64>()?,
                "relay" => ready_relays += row.count.parse::<i64>()?,
                _ => {}
            }
        }
    }
    Ok(ClusterOverview {
        deployment: cluster.status().await?,
        ready_controls,
        ready_relays,
        nodes,
        settings: cluster.setting_counts(&desired).await?,
        observed_at: chrono::Utc::now(),
    })
}

#[utoipa::path(get, operation_id = "cluster_status", path = "/api/v1/cluster/status", responses((status = 200, body = ClusterOverview), (status = 501, body = crate::control::contract::ErrorBody)))]
pub(crate) async fn status(
    State(app): State<Arc<App>>,
    Extension(actor): Extension<Identity>,
) -> Result<Json<ClusterOverview>, HttpError> {
    read_admin(&actor, &app).await?;
    Ok(Json(overview(&app).await?))
}

#[utoipa::path(post, operation_id = "cluster_mode", path = "/api/v1/cluster/mode", request_body = ModeInput, responses((status = 200, body = ClusterOverview), (status = 501, body = crate::control::contract::ErrorBody)))]
pub(crate) async fn mode(
    State(app): State<Arc<App>>,
    Extension(actor): Extension<Identity>,
    Json(input): Json<ModeInput>,
) -> Result<Json<ClusterOverview>, HttpError> {
    app.change_mode(&actor.principal, &input.mode).await?;
    status(State(app), Extension(actor)).await
}

#[utoipa::path(get, operation_id = "cluster_nodes", path = "/api/v1/cluster/nodes", params(NodeFilter), responses((status = 200, body = NodePage), (status = 501, body = crate::control::contract::ErrorBody)))]
pub(crate) async fn nodes(
    State(app): State<Arc<App>>,
    Extension(actor): Extension<Identity>,
    Query(filter): Query<NodeFilter>,
) -> Result<Json<NodePage>, HttpError> {
    read_admin(&actor, &app).await?;
    filter
        .cursor()
        .map_err(|_| s3s::s3_error!(InvalidArgument))?;
    let desired = crate::model::node::desired(&app).await?;
    Ok(Json(app.node_inventory.nodes(&filter, &desired).await?))
}

#[derive(serde::Serialize, ToSchema)]
pub(crate) struct ClusterSettings {
    sections: Vec<SettingCount>,
    nodes: NodePage,
}
#[utoipa::path(get, operation_id = "cluster_settings", path = "/api/v1/cluster/settings", params(NodeFilter), responses((status=200,body=ClusterSettings)))]
pub(crate) async fn settings(
    State(app): State<Arc<App>>,
    Extension(actor): Extension<Identity>,
    Query(filter): Query<NodeFilter>,
) -> Result<Json<ClusterSettings>, HttpError> {
    read_admin(&actor, &app).await?;
    filter
        .cursor()
        .map_err(|_| s3s::s3_error!(InvalidArgument))?;
    let desired = crate::model::node::desired(&app).await?;
    Ok(Json(ClusterSettings {
        sections: app.node_inventory.setting_counts(&desired).await?,
        nodes: app.node_inventory.nodes(&filter, &desired).await?,
    }))
}
#[utoipa::path(get, operation_id = "cluster_node_status", path = "/api/v1/cluster/nodes/{id}/status", params(("id"=Uuid,Path)), responses((status=200,body=NodeStatus)))]
pub(crate) async fn node_status(
    State(app): State<Arc<App>>,
    Extension(actor): Extension<Identity>,
    Path(id): Path<Uuid>,
) -> Result<Json<NodeStatus>, HttpError> {
    read_admin(&actor, &app).await?;
    let desired = crate::model::node::desired(&app).await?;
    let cluster = &app.node_inventory;
    let node = cluster
        .node(id, &desired)
        .await?
        .ok_or_else(|| s3s::s3_error!(NoSuchKey))?;
    let report = cluster.node_report(id).await?;
    let mut tasks = cluster.node_tasks(id).await?;
    let more_tasks = tasks.len() > 20;
    tasks.truncate(20);
    let handoff = if node.enabled
        && (matches!(
            node.role.as_str(),
            "data" | "worker" | "node" | "storage" | "relay"
        ) || node.role == "control" && app.deployment_mode() == "cluster")
    {
        Some(
            app.node_sessions
                .handoff(&actor.principal, id, None)
                .await?,
        )
    } else {
        None
    };
    Ok(Json(NodeStatus {
        node,
        handoff,
        boot_id: report.as_ref().map(|r| r.boot_id),
        started_at: report.as_ref().map(|r| r.started_at),
        connection: report.as_ref().and_then(|report| {
            serde_json::from_value(json!({
                "phase": report.status["phase"], "control": report.status["control"],
                "rpc": report.status["rpc"]["summary"]
            }))
            .ok()
        }),
        transport: report
            .as_ref()
            .and_then(|r| serde_json::from_value(r.status["rpc"]["transport"].clone()).ok()),
        status: report.map(|r| r.status),
        tasks,
        more_tasks,
    }))
}
pub(super) async fn handoff(
    app: &App,
    principal: &crate::authorization::Principal,
    id: Uuid,
    input: Option<HandoffInput>,
) -> Result<Handoff> {
    let changed = input.is_some();
    let view = app.node_sessions.handoff(principal, id, input).await?;
    if changed {
        use crate::model::notification::Signal;
        app.directory.changed.notify_one();
        app.notifications.hint(&Signal::State);
        app.notifications.hint(&Signal::OwnerReady(id));
    }
    Ok(view)
}

#[utoipa::path(post, operation_id = "cluster_node_handoff", path = "/api/v1/cluster/nodes/{id}/handoff", params(("id"=Uuid,Path)), request_body=HandoffInput, responses((status=200,body=Handoff),(status=409,body=crate::control::contract::ErrorBody)))]
pub(crate) async fn node_handoff(
    State(app): State<Arc<App>>,
    Extension(actor): Extension<Identity>,
    Path(id): Path<Uuid>,
    Json(input): Json<HandoffInput>,
) -> Result<Json<Handoff>, HttpError> {
    admin(&actor, &app).await?;
    Ok(Json(
        handoff(&app, &actor.principal, id, Some(input)).await?,
    ))
}

#[utoipa::path(get, operation_id = "cluster_node_config", path = "/api/v1/cluster/nodes/{id}/config", params(("id"=Uuid,Path)), responses((status=200,body=NodeConfig)))]
pub(crate) async fn node_config(
    State(app): State<Arc<App>>,
    Extension(actor): Extension<Identity>,
    Path(id): Path<Uuid>,
) -> Result<Json<NodeConfig>, HttpError> {
    read_admin(&actor, &app).await?;
    let desired = crate::model::node::desired(&app).await?;
    let cluster = &app.node_inventory;
    let node = cluster
        .node(id, &desired)
        .await?
        .ok_or_else(|| s3s::s3_error!(NoSuchKey))?;
    let report = cluster.node_report(id).await?;
    let loaded_at = report.as_ref().map(|r| r.started_at);
    let metadata = report.map(|r| r.metadata).unwrap_or(Value::Null);
    let fields = if metadata["format"] == crate::model::node::REPORT_FORMAT {
        serde_json::from_value(metadata["fields"].clone())?
    } else {
        Vec::new()
    };
    Ok(Json(NodeConfig {
        node,
        loaded_at,
        fields,
        revisions: metadata.get("revisions").cloned().unwrap_or(json!({})),
    }))
}

#[utoipa::path(get, operation_id="cluster_node_runtime", path="/api/v1/cluster/nodes/{id}/runtime", params(("id"=Uuid,Path),crate::model::metrics::RuntimeQuery), responses((status=200,body=crate::model::metrics::NodeRuntime)))]
pub(crate) async fn node_runtime(
    State(app): State<Arc<App>>,
    Extension(actor): Extension<Identity>,
    Path(id): Path<Uuid>,
    Query(query): Query<crate::model::metrics::RuntimeQuery>,
) -> Result<Json<crate::model::metrics::NodeRuntime>, HttpError> {
    read_admin(&actor, &app).await?;
    query
        .validate()
        .map_err(|_| s3s::s3_error!(InvalidArgument))?;
    let cluster = &app.node_inventory;
    if cluster
        .node(id, &crate::model::node::desired(&app).await?)
        .await?
        .is_none()
    {
        return Err(s3s::s3_error!(NoSuchKey).into());
    }
    Ok(Json(crate::model::metrics::NodeRuntime {
        history: cluster.node_runtime(id, &query).await?,
    }))
}

#[utoipa::path(post, operation_id = "cluster_release", path = "/api/v1/cluster/nodes/{name}/release", params(("name" = String, Path)), request_body = ReleaseInput, responses((status = 200), (status = 501, body = crate::control::contract::ErrorBody)))]
pub(crate) async fn release(
    State(app): State<Arc<App>>,
    Extension(actor): Extension<Identity>,
    Path(name): Path<String>,
    Json(input): Json<ReleaseInput>,
) -> Result<Json<serde_json::Value>, HttpError> {
    admin(&actor, &app).await?;
    if app.deployment_mode() == "single_control" {
        return Err(s3s::s3_error!(AccessDenied, "release nodes using the local CLI").into());
    }
    if !input.confirm {
        return Err(anyhow::anyhow!("release requires confirm=true").into());
    }
    app.node_sessions.release(&name).await?;
    app.directory.changed.notify_one();
    Ok(Json(serde_json::json!({"released": name})))
}

#[utoipa::path(
    post,
    operation_id = "cluster_recover",
    path = "/api/v1/cluster/recover",
    request_body = RecoverInput,
    responses((status = 200, body = ClusterStatus), (status = 403, body = crate::control::contract::ErrorBody), (status = 501, body = crate::control::contract::ErrorBody))
)]
pub(crate) async fn recover(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Json(input): Json<RecoverInput>,
) -> Result<Json<ClusterStatus>, HttpError> {
    if !input.confirm {
        return Err(anyhow::anyhow!("recovery requires confirm=true").into());
    }
    let key = headers
        .get("x-mokyu-deployment-key")
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| crate::http::unauthorized())?;
    crate::cluster::verify_deployment_key(&app, key).map_err(HttpError::from)?;
    crate::cluster::recover(&app).await?;
    Ok(Json(app.node_inventory.status().await?))
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct CreateNodeInput {
    name: String,
    #[schema(example = "data", pattern = "^(data|worker|node|storage|relay)$")]
    role: String,
}

#[utoipa::path(post, operation_id = "cluster_create_node", path = "/api/v1/cluster/nodes", request_body = CreateNodeInput, responses((status = 200, body = crate::cluster::IdentityFile)))]
pub(crate) async fn create_node(
    State(app): State<Arc<App>>,
    Extension(actor): Extension<Identity>,
    Json(input): Json<CreateNodeInput>,
) -> Result<Json<crate::cluster::IdentityFile>, HttpError> {
    admin(&actor, &app).await?;
    Ok(Json(
        crate::cluster::IdentityFile::provision(
            app.as_ref(),
            app.cluster()?
                .provision_node(
                    &actor.principal,
                    &input.name,
                    &input.role,
                    &app.secrets.credential_key,
                )
                .await?,
        )
        .await?,
    ))
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Rekey {
    generation: i64,
}

#[utoipa::path(post, operation_id = "cluster_rekey_node", path = "/api/v1/cluster/nodes/{id}/key-rotation", params(("id" = Uuid, Path)), request_body = Rekey, responses((status = 200, body = crate::model::node_rotation::Rotation)))]
pub(crate) async fn rekey_node(
    State(app): State<Arc<App>>,
    Extension(actor): Extension<Identity>,
    Path(id): Path<Uuid>,
    Json(input): Json<Rekey>,
) -> Result<Json<crate::model::node_rotation::Rotation>, HttpError> {
    admin(&actor, &app).await?;
    Ok(Json(
        app.cluster()?
            .request_rekey(&actor.principal, id, input.generation)
            .await?,
    ))
}

#[utoipa::path(post, operation_id = "cluster_rotate_node", path = "/api/v1/cluster/nodes/{name}/credentials", params(("name" = String, Path)), request_body = ReleaseInput, responses((status = 200, body = crate::cluster::IdentityFile)))]
pub(crate) async fn rotate_node(
    State(app): State<Arc<App>>,
    Extension(actor): Extension<Identity>,
    Path(name): Path<String>,
    Json(input): Json<ReleaseInput>,
) -> Result<Json<crate::cluster::IdentityFile>, HttpError> {
    admin(&actor, &app).await?;
    if !input.confirm {
        return Err(s3s::s3_error!(
            InvalidArgument,
            "node credential rotation requires confirm=true"
        )
        .into());
    }
    Ok(Json(
        crate::cluster::IdentityFile::provision(
            app.as_ref(),
            app.cluster()?
                .rotate_node(&actor.principal, &name, &app.secrets.credential_key)
                .await?,
        )
        .await?,
    ))
}
