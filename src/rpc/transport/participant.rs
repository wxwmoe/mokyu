use super::{
    control, message, noise,
    pool::{Call, Incoming, Pool},
};
use crate::{
    cluster::{
        IdentityFile,
        directory::{self, Discovery},
    },
    config::{Budget, Instance},
    rpc::wire,
};
use anyhow::{Context, Result, ensure};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::JoinSet,
};
use tonic::Status;

pub(crate) async fn run(
    instance: &Instance,
    file: IdentityFile,
    pool: Arc<Pool>,
    mut calls: Incoming,
    budget: &Budget,
    discovery: Arc<Discovery>,
) -> Result<()> {
    let monitor = super::rotation::monitor(
        instance,
        file.clone(),
        None,
        Some(pool.clone()),
        Some(discovery.as_ref()),
    );
    tokio::pin!(monitor);
    let file = Arc::new(file);
    let listener = if file.certificate.claims.role == "worker" {
        None
    } else {
        let listener = TcpListener::bind(directory::listen(instance)?)
            .await
            .context("node listener")?;
        super::tcp::prefer_bbr(&listener);
        Some(listener)
    };
    let permits = Arc::new(Semaphore::new(budget.request_connections));
    let mut maintenance = tokio::time::interval(Duration::from_secs(2));
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
            result = &mut monitor => return result,
            _ = maintenance.tick() => pool.maintain(),
            Some(call) = calls.control.recv() => { tasks.spawn(dispatch(call)); }
            Some(call) = calls.data.recv() => { tasks.spawn(dispatch(call)); }
            socket = async { listener.as_ref().unwrap().accept().await }, if listener.is_some() => {
                let (socket,_) = socket?;
                let Ok(permit) = permits.clone().try_acquire_owned() else { continue; };
                let (file, discovery,pool) = (file.clone(),discovery.clone(),pool.clone());
                tasks.spawn(async move {
                    let _permit = permit;
                    if let Err(error) = accept(socket,&file,&discovery,&pool).await {
                        tracing::debug!(%error,"node connection refused");
                    }
                });
            }
            _ = tasks.join_next(), if !tasks.is_empty() => {}
        }
    }
}

async fn accept(
    socket: TcpStream,
    file: &IdentityFile,
    discovery: &Discovery,
    pool: &Arc<Pool>,
) -> Result<()> {
    let link = noise::accept(socket, file).await?;
    ensure!(
        link.pooled && matches!(link.peer.claims.role.as_str(), "control" | "single_control"),
        "expected an authorized control"
    );
    let controls = discovery.controls(file, false).await?;
    ensure!(
        controls.iter().any(|e| e.certificate == link.peer),
        "control is absent from the current announcement"
    );
    pool.attach(link, file, false, 1).await?;
    Ok(())
}

pub(crate) async fn dispatch(mut call: Call) {
    let handle = async {
        let number = call.stream.read_u16().await.map_err(message::io)?;
        if i32::from(number) != wire::NodeMethod::NodeTransportEcho as i32 {
            return Err(Status::unimplemented("unsupported node call"));
        }
        echo(&mut call.stream).await
    };
    let result = tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .unwrap_or_else(|_| Err(Status::deadline_exceeded("node request timed out")));
    if let Err(error) = result {
        let _ = message::status(&mut call.stream, &error).await;
    }
}

pub(super) async fn echo(stream: &mut super::connection::Stream) -> Result<(), Status> {
    let probe: wire::NodeEcho = control::input(stream, 16).await?;
    message::send_message(stream, &probe, 16)
        .await
        .map_err(|_| Status::unavailable("node disconnected"))?;
    message::finish(stream)
        .await
        .map_err(|_| Status::unavailable("node disconnected"))
}
