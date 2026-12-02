use super::{
    connection::{Connection, Stream},
    control, message,
    noise::{self, Lane},
    pool::Call,
};
use crate::{
    app::App,
    cluster::{
        IdentityFile,
        certificate::Certificate,
        directory::{Announcement, Discovery, Endpoint},
    },
    rpc::{client::Client, wire},
};
use std::{collections::HashSet, sync::Arc, time::Duration};
use tokio::{io::AsyncWriteExt, sync::Mutex, task::JoinSet, time::timeout};
use tonic::Status;
use uuid::Uuid;

const SETUP: Duration = Duration::from_secs(5);

async fn route(stream: &mut Stream) -> Result<(Uuid, u32), Status> {
    let route: wire::RelayRoute = message::receive(stream, 64)
        .await?
        .ok_or_else(|| Status::invalid_argument("missing relay route"))?;
    Ok((crate::rpc::uuid(&route.node_id)?, route.probe_interval_ms))
}

async fn identify(stream: &mut Stream, id: Uuid, probe_interval_ms: u32) -> Result<(), Status> {
    message::send_message(
        stream,
        &wire::RelayRoute {
            node_id: id.to_string(),
            probe_interval_ms,
        },
        64,
    )
    .await
    .map_err(|_| Status::unavailable("relay channel closed"))
}

async fn open(
    connection: &Connection,
    method: wire::NodeMethod,
    id: Uuid,
    probe_interval_ms: u32,
) -> Result<(Stream, Uuid, u32), Status> {
    let mut channel = connection.open().await?;
    channel
        .write_u16(method as u16)
        .await
        .map_err(message::io)?;
    identify(&mut channel, id, probe_interval_ms).await?;
    let (executor, interval) = route(&mut channel).await?;
    Ok((channel, executor, interval))
}

pub(crate) struct Tunnel {
    pub(crate) executor: Endpoint,
    pub(crate) connection: Connection,
    pub(crate) ingress: Connection,
    pub(crate) interval: Duration,
}

pub(crate) async fn connect(
    local: &IdentityFile,
    directory: &Discovery,
    ingress: &Connection,
    probe_interval_ms: u32,
) -> Result<Tunnel, Status> {
    timeout(SETUP, async {
        let (channel, id, interval) = open(
            ingress,
            wire::NodeMethod::NodeIdentityTunnel,
            local.certificate.claims.node_id,
            probe_interval_ms,
        )
        .await?;
        if !(probe_interval_ms..=5000).contains(&interval) {
            return Err(Status::data_loss("invalid relay probe interval"));
        }
        let executor = directory
            .controls(local, false)
            .await
            .map_err(|_| Status::unavailable("control directory expired"))?
            .into_iter()
            .find(|e| e.certificate.claims.node_id == id && e.certificate.claims.role == "control")
            .ok_or_else(|| {
                Status::permission_denied("route does not lead to an authorized full control")
            })?;
        let link = noise::inner(channel, local, Some(&executor.certificate))
            .await
            .map_err(|_| Status::unavailable("could not authenticate the executing control"))?;
        let (connection, _incoming) = Connection::start(link, true, 16);
        Ok(Tunnel {
            executor,
            connection,
            ingress: ingress.clone(),
            interval: Duration::from_millis(u64::from(interval)),
        })
    })
    .await
    .map_err(|_| Status::deadline_exceeded("relay handshake timed out"))?
}

pub(crate) struct Relay {
    pub(super) client: Arc<Client>,
    local: std::sync::Weak<crate::node::NodeContext>,
    seed: Mutex<Option<Announcement>>,
}

impl Relay {
    pub(crate) fn new(node: &Arc<crate::node::NodeContext>) -> Arc<Self> {
        Arc::new(Self {
            client: node.client.clone(),
            local: Arc::downgrade(node),
            seed: Default::default(),
        })
    }

    pub(crate) async fn seed(&self) -> Result<Announcement, Status> {
        self.local
            .upgrade()
            .ok_or_else(|| Status::unavailable("relay stopped"))?
            .snapshot()?;
        let mut cached = self.seed.lock().await;
        let now = chrono::Utc::now().timestamp();
        if let Some(seed) = cached.as_ref()
            && seed.directory.expires_at > now
            && seed.directory.revision == *self.client.discovery.revision.borrow()
        {
            return Ok(seed.clone());
        }
        let (_, upstream) = self.client.upstream(&HashSet::new()).await?;
        let reply: wire::SignedSeed = control::unary(
            &upstream,
            wire::NodeMethod::NodeIdentitySeed,
            &wire::DirectoryCursor::default(),
        )
        .await?;
        let seed: Announcement = serde_json::from_slice(&reply.announcement)
            .map_err(|_| Status::data_loss("invalid control seed"))?;
        seed.validate(
            &self.client.file.authority,
            self.client.identity.deployment_id,
            now,
            None,
        )
        .map_err(|_| Status::permission_denied("invalid control seed signature"))?;
        if !seed.directory.seed
            || seed.directory.revision < *self.client.discovery.revision.borrow()
        {
            return Err(Status::unavailable("control seed is stale"));
        }
        *cached = Some(seed.clone());
        Ok(seed)
    }

    pub(super) async fn directory(
        &self,
        caller: &Certificate,
        method: wire::NodeMethod,
        stream: &mut Stream,
    ) -> Result<(), Status> {
        if method == wire::NodeMethod::NodeIdentityFollow {
            let cursor = control::directory_cursor(stream).await?;
            return control::follow_updates(
                self.client.discovery.latest.subscribe(),
                cursor,
                stream,
                || async {
                    self.client
                        .resolve_peer(caller.claims.node_id, Some(caller))
                        .await
                        .map(|_| ())
                },
            )
            .await;
        }
        let _: wire::DirectoryCursor = timeout(SETUP, control::input(stream, 64))
            .await
            .map_err(|_| Status::deadline_exceeded("directory request timed out"))??;
        self.client
            .resolve_peer(caller.claims.node_id, Some(caller))
            .await?;
        let a = self
            .client
            .discovery
            .latest
            .borrow()
            .clone()
            .filter(|a| a.directory.expires_at > chrono::Utc::now().timestamp())
            .ok_or_else(|| Status::unavailable("relay directory is unavailable"))?;
        control::send_directory(stream, &a, None).await?;
        message::finish(stream)
            .await
            .map_err(|_| Status::unavailable("directory reader disconnected"))
    }

    pub(super) async fn serve(&self, mut call: Call) {
        let Some(node) = self.local.upgrade() else {
            return;
        };
        struct Tunnel<'a>(&'a std::sync::atomic::AtomicUsize);
        impl Drop for Tunnel<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
            }
        }
        node.relay_tunnels
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        let _active = Tunnel(&node.relay_tunnels);
        let result = async {
            node.snapshot()?;
            if call.lane != Lane::Control
                || !matches!(
                    call.peer.claims.role.as_str(),
                    "data" | "worker" | "node" | "storage"
                )
            {
                return Err(Status::permission_denied(
                    "only application nodes can use a relay route",
                ));
            }
            let downstream = call.peer.claims.node_id;
            let (upper, executor, interval) = timeout(SETUP, async {
                let (caller, requested) = route(&mut call.stream).await?;
                if caller != downstream {
                    return Err(Status::permission_denied("relay caller identity mismatch"));
                }
                if !(500..=5000).contains(&requested) {
                    return Err(Status::invalid_argument("invalid relay probe interval"));
                }
                let mut tried = HashSet::new();
                loop {
                    let (executor, upstream) = self.client.upstream(&tried).await?;
                    let id = executor.certificate.claims.node_id;
                    match open(
                        &upstream,
                        wire::NodeMethod::NodeIdentityForward,
                        downstream,
                        0,
                    )
                    .await
                    {
                        Ok((s, confirmed, 0)) if confirmed == id => break Ok((s, id, requested)),
                        Ok(_) => {
                            return Err(Status::unauthenticated(
                                "relay executor identity mismatch",
                            ));
                        }
                        Err(_) if tried.len() < 2 => {
                            tried.insert(id);
                        }
                        Err(_) => {
                            return Err(Status::unavailable(
                                "no executing control accepted the relay route",
                            ));
                        }
                    }
                }
            })
            .await
            .map_err(|_| Status::unavailable("relay upstream did not accept the route"))??;
            identify(&mut call.stream, executor, interval).await?;
            Ok::<_, Status>(upper)
        }
        .await;
        match result {
            Ok(mut upper) => {
                let _ = tokio::io::copy_bidirectional_with_sizes(
                    &mut call.stream,
                    &mut upper,
                    32 * 1024,
                    32 * 1024,
                )
                .await;
            }
            Err(status) => {
                let _ = message::status(&mut call.stream, &status).await;
            }
        }
    }
}

pub(super) async fn forward(app: Arc<App>, local: Arc<IdentityFile>, mut call: Call) {
    let setup = timeout(SETUP, async {
        if call.lane != Lane::Control || call.peer.claims.role != "relay" {
            return Err(Status::permission_denied(
                "forwarding requires a relay identity",
            ));
        }
        let registered = app
            .node_sessions
            .node_endpoint(call.peer.claims.node_id)
            .await
            .map_err(|_| Status::unavailable("relay directory is unavailable"))?;
        if !registered.is_some_and(|endpoint| endpoint.certificate == call.peer) {
            return Err(Status::permission_denied("relay is inactive"));
        }
        let (caller, _) = route(&mut call.stream).await?;
        identify(&mut call.stream, local.certificate.claims.node_id, 0).await?;
        Ok::<_, Status>(caller)
    })
    .await;
    let caller = match setup {
        Ok(Ok(id)) => id,
        Ok(Err(status)) => {
            let _ = message::status(&mut call.stream, &status).await;
            return;
        }
        Err(_) => return,
    };
    let Ok(link) = noise::inner(call.stream, &local, None).await else {
        return;
    };
    let cert = link.peer.clone();
    if link.lane != Lane::Control
        || link.pooled
        || cert.claims.node_id != caller
        || !matches!(
            cert.claims.role.as_str(),
            "node" | "data" | "worker" | "storage"
        )
        || app
            .node_sessions
            .transport_identity(&cert.claims, &app.secrets.credential_key)
            .await
            .is_err()
    {
        return;
    }
    let Some(pool) = app.node_transport.get() else {
        return;
    };
    let (_connection, mut incoming) =
        Connection::with_budget(link, false, 16, pool.control_streams(), None);
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
            next=incoming.recv() => {
                let Some(mut stream)=next else {break};
                let (app,local,cert)=(app.clone(),local.clone(),cert.clone());
                tasks.spawn(async move {
                    let Ok(Ok(method)) = timeout(SETUP,control::read_method(&mut stream)).await else {return};
                    if (1..=9).contains(&((method as u16)>>8)) {
                        crate::rpc::server::native(app,&cert.claims,method,stream).await;
                    } else if method == wire::NodeMethod::NodeTransportEcho {
                        let _ = timeout(SETUP,super::participant::echo(&mut stream)).await;
                    } else if method == wire::NodeMethod::NodeIdentityRegister {
                        let result = timeout(SETUP,control::handle_identity(&app,&local,cert,Lane::Control,false,method,&mut stream)).await;
                        if let Ok(Err(status))=result {let _=message::status(&mut stream,&status).await;}
                    } else {
                        let _=message::status(&mut stream,&Status::permission_denied("method is outside the relay route")).await;
                    }
                });
            }
            _=tasks.join_next(), if !tasks.is_empty()=>{}
        }
    }
}
