use super::{
    control, message, noise,
    pool::{Call, Incoming, Pool},
};
use crate::{
    cluster::{IdentityFile, directory},
    config::{Budget, Instance},
    rpc::{client::Client, wire},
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

#[derive(Clone)]
pub(crate) enum Services {
    None,
    Relay(Arc<super::relay::Relay>),
    Storage(Arc<crate::node::storage::server::Service>),
    Data {
        relay: Arc<crate::storage::relay::receiver::Receiver>,
        pending: Arc<crate::cluster::pending::io::Serving>,
        node: Arc<crate::node::NodeContext>,
    },
}

pub(crate) async fn run(
    instance: &Instance,
    file: IdentityFile,
    pool: Arc<Pool>,
    mut calls: Incoming,
    budget: &Budget,
    client: Arc<Client>,
    services: Services,
) -> Result<()> {
    let monitor = super::rotation::monitor(
        instance,
        file.clone(),
        None,
        Some(pool.clone()),
        Some(client.discovery.as_ref()),
    );
    tokio::pin!(monitor);
    let hosts = instance.hosts.watch();
    tokio::pin!(hosts);
    let directory = client
        .discovery
        .follow(&file, &pool, instance.region.as_deref());
    tokio::pin!(directory);
    let file = Arc::new(file.clone());
    let listener = if file.certificate.claims.role == "worker" && instance.listen_node.is_none() {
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
            _ = &mut hosts => unreachable!(),
            _ = &mut directory => unreachable!(),
            _ = maintenance.tick() => pool.maintain(),
            Some(call) = calls.control.recv() => { tasks.spawn(handle(services.clone(),call)); }
            Some(call) = calls.data.recv() => { tasks.spawn(handle(services.clone(),call)); }
            socket = async { listener.as_ref().unwrap().accept().await }, if listener.is_some() => {
                let (socket,_) = socket?;
                let Ok(permit) = permits.clone().try_acquire_owned() else { continue; };
                let (file,client,pool,services) = (file.clone(),client.clone(),pool.clone(),services.clone());
                tasks.spawn(async move {
                    let _permit = permit;
                    if let Err(error) = accept(socket,&file,&client,&pool,&services).await {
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
    client: &Client,
    pool: &Arc<Pool>,
    services: &Services,
) -> Result<()> {
    let link = noise::accept(socket, file).await?;
    if !link.pooled
        && let Services::Relay(relay) = services
    {
        ensure!(
            link.lane == noise::Lane::Control,
            "directory lookup requires the control lane"
        );
        let caller = link.peer.clone();
        let (_connection, mut incoming) = super::connection::Connection::start(link, false, 1);
        if let Ok(Some(mut stream)) =
            tokio::time::timeout(Duration::from_secs(5), incoming.recv()).await
        {
            tokio::time::timeout(Duration::from_secs(10), async {
                let method = control::read_method(&mut stream).await?;
                ensure!(
                    method == wire::NodeMethod::NodeIdentityDirectory,
                    "unsupported standalone relay call"
                );
                relay.directory(&caller, method, &mut stream).await?;
                anyhow::Ok(())
            })
            .await??;
        }
        return Ok(());
    }
    ensure!(link.pooled, "native session required");
    if matches!(link.peer.claims.role.as_str(), "control" | "single_control") {
        let controls = client.discovery.controls(file, false).await?;
        ensure!(
            controls.iter().any(|e| e.certificate == link.peer),
            "control is absent from the current announcement"
        );
    } else {
        client
            .resolve_peer(link.peer.claims.node_id, Some(&link.peer))
            .await?;
    }
    pool.attach(link, file, false, 1).await?;
    Ok(())
}

#[cfg(test)]
pub(crate) async fn dispatch(call: Call) {
    handle(Services::None, call).await
}

pub(crate) async fn handle(services: Services, mut call: Call) {
    use wire::NodeMethod;
    let Ok(Ok(number)) = tokio::time::timeout(Duration::from_secs(5), call.stream.read_u16()).await
    else {
        return;
    };
    let method = NodeMethod::try_from(i32::from(number)).ok();
    let result = match (services, method) {
        (Services::Relay(relay), Some(NodeMethod::NodeIdentityTunnel)) => {
            return relay.serve(call).await;
        }
        (
            Services::Relay(relay),
            Some(method @ (NodeMethod::NodeIdentityDirectory | NodeMethod::NodeIdentityFollow)),
        ) if call.lane == noise::Lane::Control => {
            relay.directory(&call.peer, method, &mut call.stream).await
        }
        (_, Some(NodeMethod::NodeTransportEcho)) => {
            tokio::time::timeout(Duration::from_secs(10), echo(&mut call.stream))
                .await
                .unwrap_or_else(|_| Err(Status::deadline_exceeded("node echo timed out")))
        }
        (Services::Data { pending, node, .. }, Some(NodeMethod::NodeTransportReadPending)) => {
            let peer = call.peer.clone();
            return pending
                .serve(call, crate::cluster::pending::io::node_admits(&node, peer))
                .await;
        }
        (Services::Storage(service), Some(method)) if number >> 8 == 0x0a => {
            return service.handle(method, call).await;
        }
        (
            Services::Data { relay: service, .. },
            Some(
                method @ (NodeMethod::NodeTransportReserveRelay
                | NodeMethod::NodeTransportTransferRelay),
            ),
        ) => return service.serve(method, call).await,
        _ => Err(Status::unimplemented("unsupported node call")),
    };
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
