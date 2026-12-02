use super::{
    connection::{Connection, Stream},
    message,
    noise::{self, Lane},
};
use crate::{
    app::App,
    cluster::{
        IdentityFile,
        directory::{self, Endpoint},
    },
    rpc::wire,
};
use anyhow::{Context as _, Result};
use prost::Message;
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::JoinSet,
};
use tonic::Status;

pub(crate) async fn unary<I, O>(
    connection: &Connection,
    method: wire::NodeMethod,
    input: &I,
) -> Result<O, Status>
where
    I: Message,
    O: Message + Default,
{
    call(connection, method, input, None).await
}

pub(crate) async fn call<I: Message, O: Message + Default>(
    connection: &Connection,
    method: wire::NodeMethod,
    input: &I,
    flags: Option<u8>,
) -> Result<O, Status> {
    let call = async {
        let mut stream = connection.open().await?;
        stream.write_u16(method as u16).await.map_err(message::io)?;
        if let Some(flags) = flags {
            stream.write_u8(flags).await.map_err(message::io)?;
        }
        message::send_message(&mut stream, input, crate::rpc::MESSAGE_LIMIT)
            .await
            .map_err(|_| Status::unavailable("could not send node request"))?;
        message::finish(&mut stream)
            .await
            .map_err(|_| Status::unavailable("node request interrupted"))?;
        let value = message::receive::<_, O>(&mut stream, crate::rpc::MESSAGE_LIMIT)
            .await?
            .ok_or_else(|| Status::data_loss("node reply is empty"))?;
        if message::receive::<_, O>(&mut stream, crate::rpc::MESSAGE_LIMIT)
            .await?
            .is_some()
        {
            return Err(Status::data_loss("duplicate unary node reply"));
        }
        Ok(value)
    };
    tokio::time::timeout(Duration::from_secs(15), call)
        .await
        .map_err(|_| Status::deadline_exceeded("node call timed out"))?
}

pub(crate) async fn input<T: Message + Default>(
    stream: &mut (impl tokio::io::AsyncRead + Unpin),
    limit: usize,
) -> Result<T, Status> {
    let input = message::receive::<_, T>(stream, limit)
        .await?
        .ok_or_else(|| Status::invalid_argument("missing node request"))?;
    if message::receive::<_, T>(stream, limit).await?.is_some() {
        return Err(Status::invalid_argument("multiple unary request messages"));
    }
    Ok(input)
}

pub(crate) async fn serve(app: Arc<App>) -> Result<()> {
    let local = Arc::new(
        crate::cluster::identity::read_identity(&app.config.instance.data_path.join("node.json"))
            .await?
            .context("control node identity is missing")?,
    );
    let state = local.state()?;
    let bind = directory::listen(&app.config.instance)?;
    let listener = TcpListener::bind(bind).await.context("node listener")?;
    let endpoint = Endpoint {
        certificate: local.certificate.clone(),
        url: app
            .config
            .instance
            .node_url
            .clone()
            .context("control node_url is required")?,
        region: app.config.instance.region.clone(),
    };
    endpoint.validate(&local.authority, state.deployment_id)?;
    app.node_sessions
        .announce_node_endpoint(&state, &app.secrets.credential_key, &endpoint)
        .await?;
    super::tcp::prefer_bbr(&listener);
    let (pool, mut calls) = super::pool::Pool::new(&app.budget, &app.config.instance.hosts, true);
    app.node_transport
        .set(pool.clone())
        .map_err(|_| anyhow::anyhow!("node transport already active"))?;
    app.storage
        .native_control
        .peers
        .set(super::peers::Local {
            file: (*local).clone(),
            pool: pool.clone(),
            nodes: app.node_sessions.clone(),
        })
        .map_err(|_| anyhow::anyhow!("local node routes already active"))?;
    let mut maintenance = tokio::time::interval(Duration::from_secs(2));
    let loopback = super::rotation::loopback(&app.config.instance, &local)?;
    let monitor = super::rotation::monitor(
        &app.config.instance,
        (*local).clone(),
        Some(loopback),
        None,
        None,
    );
    tokio::pin!(monitor);
    let hosts = app.config.instance.hosts.watch();
    tokio::pin!(hosts);
    let publisher = app.directory.run(&app);
    tokio::pin!(publisher);
    let limits = Arc::new(Semaphore::new(app.budget.request_connections));
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
            result = &mut monitor => return result,
            _ = &mut hosts => unreachable!(),
            _ = &mut publisher => unreachable!(),
            _ = maintenance.tick() => pool.maintain(),
            Some(call) = calls.control.recv() => { tasks.spawn(serve_call(app.clone(), local.clone(), call)); }
            Some(call) = calls.data.recv() => { tasks.spawn(serve_call(app.clone(), local.clone(), call)); }
            result = listener.accept() => {
                let (socket, _) = result?;
                let Ok(slot) = limits.clone().try_acquire_owned() else { continue; };
                let (app, local) = (app.clone(), local.clone());
                tasks.spawn(async move {
                    let _slot = slot;
                    if let Err(error) = incoming(app, socket, local).await {
                        tracing::debug!(%error, "node connection ended");
                    }
                });
            }
            _ = tasks.join_next(), if !tasks.is_empty() => {}
        }
    }
}

pub(super) async fn incoming(
    app: Arc<App>,
    socket: TcpStream,
    local: Arc<IdentityFile>,
) -> Result<()> {
    let link = noise::accept(socket, &local).await?;
    let certificate = link.peer.clone();
    if app
        .node_sessions
        .transport_identity(&certificate.claims, &app.secrets.credential_key)
        .await
        .is_err()
    {
        app.node_sessions
            .advance_rekey(
                &certificate.claims,
                crate::model::node_rotation::Change::Inspect(None),
                &app.secrets.credential_key,
            )
            .await?;
    }
    if link.pooled {
        app.node_sessions
            .transport_identity(&certificate.claims, &app.secrets.credential_key)
            .await?;
        let pool = app
            .node_transport
            .get()
            .context("control transport is unavailable")?;
        pool.attach(link, &local, false, 1).await?;
        return Ok(());
    }
    let lane = link.lane;
    let (_keep, mut streams) = Connection::start(link, false, 16);
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
            incoming = streams.recv() => {
                let Some(mut stream) = incoming else { return Ok(()); };
                let (app, local, certificate) = (app.clone(), local.clone(), certificate.clone());
                tasks.spawn(async move {
                    let call = async { let method=read_method(&mut stream).await?; handle_identity(&app, &local, certificate, lane, false,method, &mut stream).await };
                    let result = tokio::time::timeout(Duration::from_secs(10), call).await
                        .unwrap_or_else(|_| Err(Status::deadline_exceeded("node request timed out")));
                    if let Err(status) = result { let _ = message::status(&mut stream, &status).await; }
                });
            }
            _ = tasks.join_next(), if !tasks.is_empty() => {}
        }
    }
}

async fn serve_call(app: Arc<App>, local: Arc<IdentityFile>, mut call: super::pool::Call) {
    let method =
        match tokio::time::timeout(Duration::from_secs(5), read_method(&mut call.stream)).await {
            Ok(Ok(method)) => method,
            Ok(Err(error)) => {
                let _ = message::status(&mut call.stream, &error).await;
                return;
            }
            Err(_) => return,
        };
    if method == wire::NodeMethod::NodeTransportReadPending
        && app.deployment_mode() == "single_control"
    {
        let peer = call.peer.claims.clone();
        let service = crate::cluster::pending::io::Serving::new(
            (*local).clone(),
            app.config.instance.data_path.clone(),
            app.reads.clone(),
        );
        return service
            .serve(call, async {
                app.node_sessions
                    .transport_identity(&peer, &app.secrets.credential_key)
                    .await
                    .map_err(|_| Status::permission_denied("node identity is no longer active"))?;
                Ok(())
            })
            .await;
    }
    if call.lane == Lane::Control && method == wire::NodeMethod::NodeIdentityFollow {
        if let Err(error) = follow(&app, &call.peer.claims, &mut call.stream).await {
            let _ = message::status(&mut call.stream, &error).await;
        }
        return;
    }
    if method == wire::NodeMethod::NodeIdentityForward {
        return super::relay::forward(app, local, call).await;
    }
    if call.lane == Lane::Control && (1..=9).contains(&((method as u16) >> 8)) {
        return crate::rpc::server::native(app, &call.peer.claims, method, call.stream).await;
    }
    let result = tokio::time::timeout(
        Duration::from_secs(15),
        handle_identity(
            &app,
            &local,
            call.peer,
            call.lane,
            true,
            method,
            &mut call.stream,
        ),
    )
    .await
    .unwrap_or_else(|_| Err(Status::deadline_exceeded("node request timed out")));
    if let Err(error) = result {
        let _ = message::status(&mut call.stream, &error).await;
    }
}

pub(super) async fn read_method(stream: &mut Stream) -> Result<wire::NodeMethod, Status> {
    let number = stream.read_u16().await.map_err(message::io)?;
    wire::NodeMethod::try_from(i32::from(number))
        .map_err(|_| Status::unimplemented("unknown node method"))
}

async fn follow(
    app: &App,
    peer: &crate::cluster::certificate::Claims,
    stream: &mut Stream,
) -> Result<(), Status> {
    let cursor = directory_cursor(stream).await?;
    follow_updates(
        app.directory.updates.subscribe(),
        cursor,
        stream,
        || async {
            app.node_sessions
                .transport_identity(peer, &app.secrets.credential_key)
                .await
                .map(|_| ())
                .map_err(|_| Status::permission_denied("directory subscription revoked"))
        },
    )
    .await
}

pub(super) async fn directory_cursor(stream: &mut Stream) -> Result<wire::DirectoryCursor, Status> {
    tokio::time::timeout(Duration::from_secs(10), message::receive(stream, 64))
        .await
        .map_err(|_| Status::deadline_exceeded("directory acknowledgement timed out"))??
        .ok_or_else(|| Status::cancelled("directory subscriber disconnected"))
}

pub(super) async fn follow_updates<F: Future<Output = Result<(), Status>>>(
    mut updates: tokio::sync::watch::Receiver<Option<Arc<directory::Announcement>>>,
    mut cursor: wire::DirectoryCursor,
    stream: &mut Stream,
    authorize: impl Fn() -> F,
) -> Result<(), Status> {
    let mut previous = None;
    loop {
        let state = updates.borrow_and_update().clone();
        if let Some(a) = state
            && (a.directory.revision > cursor.revision
                || (a.directory.revision == cursor.revision
                    && a.directory.expires_at > cursor.expires_at))
            && a.directory.expires_at > chrono::Utc::now().timestamp()
        {
            authorize().await?;
            send_directory(stream, &a, previous.as_deref()).await?;
            cursor = directory_cursor(stream).await?;
            if cursor.revision != a.directory.revision
                || cursor.expires_at != a.directory.expires_at
            {
                return Err(Status::failed_precondition(
                    "directory acknowledgement differs from the published revision",
                ));
            }
            previous = Some(a);
        }
        tokio::select! {
            changed = updates.changed() => changed.map_err(|_| Status::unavailable("directory publisher stopped"))?,
            incoming = message::receive::<_,wire::DirectoryCursor>(stream,64) => {
                if incoming?.is_some() { return Err(Status::invalid_argument("unsolicited directory acknowledgement")); }
                return Ok(());
            }
        }
    }
}

pub(super) async fn send_directory(
    stream: &mut Stream,
    announcement: &directory::Announcement,
    previous: Option<&directory::Announcement>,
) -> Result<(), Status> {
    let (bytes, delta) = directory::update_bytes(announcement, previous)
        .map_err(|_| Status::internal("cannot encode node directory"))?;
    if bytes.len() > directory::MAX_BYTES {
        return Err(Status::resource_exhausted("node directory is too large"));
    }
    let pages = bytes.chunks(directory::PAGE_BYTES);
    let total = pages.len();
    tokio::time::timeout(Duration::from_secs(5), async {
        for (index, payload) in pages.enumerate() {
            let frame = wire::DirectoryFrame {
                payload: payload.to_vec(),
                page: index as u32,
                more: index + 1 < total,
                delta,
            };
            message::send_message(stream, &frame, directory::PAGE_BYTES + 32).await?;
        }
        anyhow::Ok(())
    })
    .await
    .map_err(|_| Status::deadline_exceeded("directory reader is slow"))?
    .map_err(|_| Status::unavailable("could not send node directory"))
}

pub(super) async fn handle_identity(
    app: &App,
    local: &IdentityFile,
    certificate: crate::cluster::certificate::Certificate,
    lane: Lane,
    pooled: bool,
    method: wire::NodeMethod,
    stream: &mut Stream,
) -> Result<(), Status> {
    if pooled && method == wire::NodeMethod::NodeTransportEcho {
        return super::participant::echo(stream).await;
    }
    if lane != Lane::Control {
        return Err(Status::permission_denied(
            "identity requires a control connection",
        ));
    }
    if matches!(
        method,
        wire::NodeMethod::NodeIdentityRotation | wire::NodeMethod::NodeIdentityConfirm
    ) {
        let reply = super::rotation::handle(app, &certificate.claims, method, stream).await?;
        message::send_message(stream, &reply, 4096)
            .await
            .map_err(|_| Status::unavailable("node disconnected"))?;
        return message::finish(stream)
            .await
            .map_err(|_| Status::unavailable("node disconnected"));
    }
    let node = app
        .node_sessions
        .transport_identity(&certificate.claims, &app.secrets.credential_key)
        .await
        .map_err(|_| Status::permission_denied("node identity is inactive"))?;
    if method == wire::NodeMethod::NodeIdentityDirectory {
        let _: wire::DirectoryCursor = input(stream, 64).await?;
        let current = directory::current(app)
            .await
            .map_err(|_| Status::unavailable("node directory is unavailable"))?;
        send_directory(stream, &current, None).await?;
        return message::finish(stream)
            .await
            .map_err(|_| Status::unavailable("node disconnected"));
    }
    if method == wire::NodeMethod::NodeIdentitySeed {
        let _: wire::DirectoryCursor = input(stream, 64).await?;
        if node.role != "relay" {
            return Err(Status::permission_denied("relay identity required"));
        }
        let seed = directory::current(app)
            .await
            .and_then(|a| a.into_seed(&app.secrets.credential_key))
            .map_err(|_| Status::unavailable("control seed is unavailable"))?;
        let signed = wire::SignedSeed {
            announcement: serde_json::to_vec(&seed)
                .map_err(|_| Status::internal("cannot encode control seed"))?,
        };
        message::send_message(stream, &signed, 128 * 1024 + 16)
            .await
            .map_err(|_| Status::unavailable("seed reader closed"))?;
        return message::finish(stream)
            .await
            .map_err(|_| Status::unavailable("seed reader disconnected"));
    }
    if method != wire::NodeMethod::NodeIdentityRegister {
        return Err(Status::unimplemented("unsupported node identity call"));
    }
    let request: wire::NodeRegistration = input(stream, 4096).await?;
    if let Some(url) = request.url {
        let endpoint = Endpoint {
            certificate,
            url,
            region: request.region,
        };
        endpoint
            .validate(&local.authority, node.deployment_id)
            .map_err(|_| Status::invalid_argument("invalid node endpoint"))?;
        app.node_sessions
            .announce_node_endpoint(&node, &app.secrets.credential_key, &endpoint)
            .await
            .map_err(|_| Status::permission_denied("node registration refused"))?;
        app.directory.changed.notify_one();
    } else if node.role != "worker" {
        return Err(Status::invalid_argument(
            "this role requires a node endpoint",
        ));
    }
    let result = wire::NodeRegistrationReply {
        control_id: local.certificate.claims.node_id.to_string(),
        region: app.config.instance.region.clone(),
    };
    message::send_message(stream, &result, 4096)
        .await
        .map_err(|_| Status::unavailable("node disconnected"))?;
    message::finish(stream)
        .await
        .map_err(|_| Status::unavailable("node disconnected"))
}

pub(crate) async fn dial(
    hosts: &crate::cluster::hosts::Hosts,
    local: &IdentityFile,
    endpoint: &Endpoint,
    lane: Lane,
) -> Result<(Connection, tokio::sync::mpsc::Receiver<Stream>)> {
    let (host, port) = directory::address(&endpoint.url)?;
    let (tcp, _) = tokio::time::timeout(Duration::from_secs(5), hosts.dial(&host, port))
        .await
        .context("node connection timed out")??;
    let link = noise::connect(tcp, local, &endpoint.certificate, lane).await?;
    Ok(Connection::start(link, true, 16))
}
