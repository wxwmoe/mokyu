use super::{
    args::Command,
    listeners::{build_s3, serve_router, serve_s3},
    shutdown::drain,
};
use crate::{
    app, cluster, control, http,
    status::{access, stats},
    worker::{lifecycle, maintenance},
};
use anyhow::{Context, Result};
use std::sync::Arc;
use tokio::{net::TcpListener, sync::Semaphore};

#[derive(Clone, Copy)]
pub(super) enum Role {
    Single,
    Control,
    Relay,
    Worker,
    Data,
    Node,
    Storage,
}
impl Role {
    pub(super) fn title(self) -> &'static str {
        match self {
            Self::Single => "single",
            Self::Control => "control",
            Self::Relay => "relay",
            Self::Worker => "worker",
            Self::Data => "data",
            Self::Node => "node",
            Self::Storage => "storage",
        }
    }
    pub(super) fn uses_storage(self) -> bool {
        !matches!(self, Self::Control | Self::Relay)
    }
    pub(super) fn maintenance(self, command: Option<&Command>) -> bool {
        match command {
            Some(Command::Control { maintenance })
            | Some(Command::Worker { maintenance })
            | Some(Command::Data { maintenance })
            | Some(Command::Node { maintenance }) => *maintenance,
            _ => false,
        }
    }
}

pub(super) async fn run_role(app: Arc<app::App>, role: Role) -> Result<()> {
    match role {
        Role::Single => run_single(app).await,
        Role::Control => run_control(app).await,
        Role::Worker | Role::Data | Role::Node | Role::Storage | Role::Relay => {
            anyhow::bail!("node roles require the API runtime")
        }
    }
}

async fn run_single(app: Arc<app::App>) -> Result<()> {
    if app.config.instance.testing {
        return run_testing(app).await;
    }
    if app.mode_mismatch().await? || app.recovery_required() {
        return run_single_mismatch(app).await;
    }
    let s3_listener = TcpListener::bind(&app.config.instance.listen_s3)
        .await
        .context("S3 listener")?;
    let web_listener = TcpListener::bind(&app.config.instance.listen_web)
        .await
        .context("public listener")?;
    let mgmt_listener = TcpListener::bind(&app.config.instance.listen_mgmt)
        .await
        .context("management listener")?;
    let connections = Arc::new(Semaphore::new(app.budget.request_connections));
    let s3 = build_s3(app.clone())?;
    let background = super::shutdown::background(app.clone());
    tokio::pin!(background);
    tokio::select! {
        result = &mut background => { result?; anyhow::bail!("storage workers stopped"); },
        result = serve_s3(s3_listener, s3, connections.clone(), app.clone()) => result?,
        result = serve_router(web_listener, http::public_router(app.clone()), connections.clone(), app.clone()) => result?,
        result = serve_router(mgmt_listener, control::router(app.clone()), connections.clone(), app.clone()) => result?,
        result = crate::worker::scheduler::prune_write_receipts(&app), if app.deployment_mode() == "single_control" && app.config.database.backend == crate::config::DatabaseType::Postgres => result?,
        result = crate::worker::scheduler::recover_remote(app.clone()), if app.deployment_mode() == "single_control" => result?,
        result = crate::rpc::transport::control::serve(app.clone()), if app.deployment_mode() == "single_control" => result?,
        result = cluster::report::run(app.clone(), false), if app.deployment_mode() == "single_control" => result?,
        result = cluster::report::aggregate(app.clone()), if app.deployment_mode() == "single_control" => result?,
        result = app.storage.native_control.maintain_cluster(&app), if app.deployment_mode() == "single_control" => result?,
        result = cluster::notifications::run(app.clone()), if app.deployment_mode() == "single_control" => result?,
        result = lifecycle::run(app.clone()) => result?,
        result = crate::worker::journal::run(app.clone()) => result?,
        result = maintenance::run(app.clone()) => result?,
        result = stats::run(app.clone()) => result?,
        result = control::insights::runtime_loop(app.clone()) => result?,
        result = access::run(app.clone()) => result?,
        _ = shutdown_signal() => tracing::info!(role="single", "stopping listeners; draining active operations"),
    }
    drain(app, background).await
}

async fn run_testing(app: Arc<app::App>) -> Result<()> {
    let s3 = TcpListener::bind(&app.config.instance.listen_s3)
        .await
        .context("S3 listener")?;
    let cli = TcpListener::bind(&app.config.instance.listen_mgmt)
        .await
        .context("testing CLI listener")?;
    let connections = Arc::new(Semaphore::new(app.budget.request_connections));
    let background = async {
        tokio::select! {
            result = crate::worker::scheduler::run(app.clone()) => result,
            result = crate::worker::sync::run(app.clone()) => result,
            result = app.storage.watch_write_backlog() => result,
            result = lifecycle::run(app.clone()) => result,
        }
    };
    tokio::pin!(background);
    tokio::select! {
        result = &mut background => { result?; anyhow::bail!("testing storage workers stopped"); },
        result = serve_s3(s3, build_s3(app.clone())?, connections.clone(), app.clone()) => result?,
        result = serve_router(cli, control::testing_router(app.clone()), connections, app.clone()) => result?,
        _ = shutdown_signal() => (),
    }
    drain(app.clone(), background).await
}

async fn run_control(app: Arc<app::App>) -> Result<()> {
    if app.mode_mismatch().await? || app.recovery_required() {
        return run_control_restricted(app).await;
    }
    cluster::handoff::refresh(&app).await?;
    let mgmt_listener = TcpListener::bind(&app.config.instance.listen_mgmt)
        .await
        .context("management listener")?;
    let connections = Arc::new(Semaphore::new(app.budget.request_connections));
    tokio::select! {
        result = crate::rpc::transport::control::serve(app.clone()) => result?,
        result = cluster::report::run(app.clone(), false) => result?,
        result = cluster::control_loop(app.clone()) => result?,
        result = crate::worker::scheduler::prune_write_receipts(&app) => result?,
        result = cluster::notifications::run(app.clone()) => result?,
        result = cluster::report::aggregate(app.clone()) => result?,
        result = app.storage.native_control.maintain_cluster(&app) => result?,
        result = access::run(app.clone()) => result?,
        result = crate::worker::scheduler::run(app.clone()) => result?,
        result = serve_router(mgmt_listener, control::router(app.clone()), connections, app.clone()) => result?,
        result = crate::worker::journal::run(app.clone()) => result?,
        result = maintenance::run(app.clone()) => result?,
        result = stats::run(app.clone()) => result?,
        _ = shutdown_signal() => tracing::info!(role="control", "stopping listeners; draining active operations"),
    }
    drain(app, std::future::pending()).await
}

async fn run_control_restricted(app: Arc<app::App>) -> Result<()> {
    let mgmt_listener = TcpListener::bind(&app.config.instance.listen_mgmt)
        .await
        .context("management listener")?;
    let connections = Arc::new(Semaphore::new(app.budget.request_connections));
    tokio::select! {
        result = cluster::report::run(app.clone(), true) => result?,
        result = cluster::status::restricted_loop(app.clone()) => result?,
        result = serve_router(mgmt_listener, control::router(app.clone()), connections, app.clone()) => result?,
        _ = shutdown_signal() => tracing::info!(role="control", "stopping restricted listener"),
    }
    Ok(())
}

async fn run_single_mismatch(app: Arc<app::App>) -> Result<()> {
    let s3_listener = TcpListener::bind(&app.config.instance.listen_s3)
        .await
        .context("S3 listener")?;
    let web_listener = TcpListener::bind(&app.config.instance.listen_web)
        .await
        .context("public listener")?;
    let mgmt_listener = TcpListener::bind(&app.config.instance.listen_mgmt)
        .await
        .context("management listener")?;
    let connections = Arc::new(Semaphore::new(app.budget.request_connections));
    let s3 = build_s3(app.clone())?;
    tokio::select! {
        result = serve_s3(s3_listener, s3, connections.clone(), app.clone()) => result?,
        result = serve_router(web_listener, control::router(app.clone()), connections.clone(), app.clone()) => result?,
        result = serve_router(mgmt_listener, control::router(app.clone()), connections, app.clone()) => result?,
        _ = shutdown_signal() => tracing::info!(role="single", "stopping mismatch listeners"),
    }
    Ok(())
}

pub(crate) async fn shutdown_signal() {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("SIGTERM handler");
    let mut reload = super::RELOAD.subscribe();
    tokio::select! { _=term.recv()=>{}, _=tokio::signal::ctrl_c()=>{}, _=reload.wait_for(|pending| *pending)=>{} }
}
