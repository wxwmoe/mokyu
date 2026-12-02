use super::*;
use crate::{
    cluster::{
        certificate,
        directory::{Announcement, Directory},
        identity::credential,
    },
    content::codec::Key,
};
use std::{path::PathBuf, sync::RwLock};
use tokio::net::TcpListener;
use tonic::Code;

#[path = "reads.rs"]
mod reads;
#[path = "session.rs"]
mod session;
#[path = "work.rs"]
mod work;

#[path = "routing.rs"]
mod regional;

#[path = "rotation.rs"]
mod rotation;

async fn fixture_identity(
    path: impl AsRef<std::path::Path>,
) -> Result<crate::cluster::IdentityFile> {
    crate::cluster::identity::read_identity(path.as_ref())
        .await?
        .context("node identity fixture is missing")
}

struct Controls {
    key: Key,
    clients: Mutex<Vec<(std::sync::Weak<Discovery>, IdentityFile)>>,
    members: Vec<Endpoint>,
    visible: Arc<RwLock<(i64, Vec<usize>)>>,
    path: tempfile::TempDir,
    origin: String,
    task: tokio::task::JoinHandle<()>,
}

impl Controls {
    async fn new() -> Result<Self> {
        let url = crate::cluster::directory::origin(&std::env::var("MOKYU_TEST_CONTROL_URL")?)?;
        let announcement: Announcement = serde_json::from_slice(
            &reqwest::Client::builder()
                .no_proxy()
                .build()?
                .get(url)
                .send()
                .await?
                .error_for_status()?
                .bytes()
                .await?,
        )?;
        let (_, secrets, _) = crate::config::Config::load(std::path::Path::new(&std::env::var(
            "MOKYU_TEST_CONTROL_CONFIG",
        )?))?;
        Self::serve(announcement.directory.controls, secrets.credential_key).await
    }

    async fn serve(mut members: Vec<Endpoint>, key: Key) -> Result<Self> {
        members.sort_by_key(|p| p.certificate.claims.node_id);
        let deployment = members[0].certificate.claims.deployment_id;
        let signer = Arc::new(certificate::signer(&key, deployment)?);
        let visible = Arc::new(RwLock::new((1, (0..members.len()).collect::<Vec<_>>())));
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let origin = format!("http://{}", listener.local_addr()?);
        let (set, all) = (visible.clone(), members.clone());
        let router = axum::Router::new().route(
            crate::cluster::directory::PATH,
            axum::routing::get(move || {
                let (signer, set, all) = (signer.clone(), set.clone(), all.clone());
                async move {
                    let (revision, ordered) = set.read().unwrap().clone();
                    if ordered.is_empty() {
                        return Err(axum::http::StatusCode::SERVICE_UNAVAILABLE);
                    }
                    let directory = Directory {
                        seed: true,
                        deployment,
                        revision,
                        expires_at: chrono::Utc::now().timestamp() + 1,
                        controls: ordered.iter().map(|i| all[*i].clone()).collect(),
                    };
                    let signature =
                        certificate::sign(&signer, certificate::ANNOUNCEMENT, &directory).unwrap();
                    Ok(axum::Json(Announcement {
                        directory,
                        signature,
                    }))
                }
            }),
        );
        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        Ok(Self {
            key,
            clients: Default::default(),
            members,
            visible,
            path: tempfile::tempdir()?,
            origin,
            task,
        })
    }

    fn signed(&self) -> Result<Announcement> {
        let (revision, visible) = self.visible.read().unwrap().clone();
        Announcement::sign(
            &self.key,
            self.members[0].certificate.claims.deployment_id,
            visible
                .into_iter()
                .map(|i| Ok((revision, Some(serde_json::to_string(&self.members[i])?))))
                .collect::<Result<Vec<_>>>()?,
            chrono::Utc::now().timestamp(),
        )
    }

    async fn choose(&self, indices: &[usize]) {
        {
            let mut set = self.visible.write().unwrap();
            set.0 += 1;
            set.1 = indices.to_vec();
        }
        if indices.is_empty() {
            return;
        }
        let routes = self.signed().unwrap();
        let subscribers = self.clients.lock().unwrap().clone();
        for (weak, file) in subscribers {
            if let Some(discovery) = weak.upgrade() {
                discovery
                    .apply_test_announcement(&file, &routes)
                    .await
                    .unwrap();
            }
        }
    }

    fn client(&self, _origin: &str, file: IdentityFile) -> Result<Client> {
        let path = self
            .path
            .path()
            .join(file.certificate.claims.node_id.to_string());
        std::fs::create_dir_all(&path)?;
        let client = Client::new(&self.origin, &path, file, Default::default())?;
        self.attach(&client);
        Ok(client)
    }

    fn data_config(text: &str) -> Result<crate::config::node::NodeConfig> {
        crate::config::node::NodeConfig::parse(
            &format!("{text}\nnode_url='tcp://127.0.0.1:19003'\nlisten_node='127.0.0.1:19003'\n"),
            "data",
        )
    }

    async fn context(
        &self,
        mut config: crate::config::node::NodeConfig,
        role: &str,
    ) -> Result<Arc<crate::node::NodeContext>> {
        config.instance.control_url = Some(self.origin.clone());
        let context = crate::node::NodeContext::new(config, role).await?;
        self.attach(&context.client);
        Ok(context)
    }

    fn attach(&self, client: &Client) {
        client.discovery.seed(&self.signed().unwrap()).unwrap();
        self.clients
            .lock()
            .unwrap()
            .push((Arc::downgrade(&client.discovery), client.file.clone()));
        let (pool, mut incoming) = super::super::transport::pool::Pool::bounded(16, 64);
        client.node_pool.set(pool).ok().unwrap();
        client.cursor.store(0, Ordering::Relaxed);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    Some(call)=incoming.control.recv()=>super::super::transport::participant::dispatch(call).await,
                    Some(call)=incoming.data.recv()=>super::super::transport::participant::dispatch(call).await,
                    else=>break,
                }
            }
        });
    }
}
impl Drop for Controls {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn routing_identity(role: &str, deployment: Uuid, key: &Key) -> Result<IdentityFile> {
    IdentityFile::issue(
        &NodeState {
            format: 1,
            deployment_id: deployment,
            node_id: Uuid::new_v4(),
            role: role.to_owned(),
            credential_generation: 1,
            credential: credential()?,
        },
        key,
    )
}

#[tokio::test]
async fn node_rpc_waits_for_cooling_address() -> Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let deployment = Uuid::new_v4();
    let key = Key::new("aes-256-gcm", [31; 32])?;
    let file = |role: &str| routing_identity(role, deployment, &key);
    let mut members = Vec::new();
    for port in [9003, 9004] {
        members.push(Endpoint {
            certificate: file("control")?.certificate,
            region: None,
            url: format!("tcp://127.0.0.1:{port}"),
        });
    }
    let data = file("data")?;
    let controls = Controls::serve(members, key).await?;
    let client = controls.client(&controls.origin, data)?;
    let peers = client.peers().await?;
    let excluded = HashSet::from([peers[0].address]);
    let retry_at = Instant::now() + Duration::from_millis(150);
    peers[1].health.lock().unwrap().retry_at = retry_at;
    let waiting = client.select(&excluded, Request::Session, false);
    tokio::pin!(waiting);
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut waiting)
            .await
            .is_err()
    );
    let selected = tokio::time::timeout(Duration::from_secs(1), waiting).await??;
    assert_eq!(selected.0.address, peers[1].address);
    assert!(Instant::now() >= retry_at);

    peers[1].health.lock().unwrap().retry_at = Instant::now() + Duration::from_secs(30);
    let waiting = client.select(&excluded, Request::Session, false);
    tokio::pin!(waiting);
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut waiting)
            .await
            .is_err()
    );
    peers[1].succeeded();
    let selected = tokio::time::timeout(Duration::from_millis(500), waiting).await??;
    assert_eq!(selected.0.address, peers[1].address);

    let excluded = peers.iter().map(|peer| peer.address).collect();
    assert_eq!(
        tokio::time::timeout(
            Duration::from_millis(50),
            client.select(&excluded, Request::Session, false)
        )
        .await?
        .err()
        .unwrap()
        .code(),
        Code::Unavailable
    );
    Ok(())
}

async fn node_state(
    states: &mut tokio::sync::watch::Receiver<crate::node::State>,
    predicate: impl Fn(&crate::node::State) -> bool,
) -> Result<crate::node::State> {
    tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            let state = states.borrow_and_update().clone();
            if predicate(&state) {
                return Ok(state);
            }
            states.changed().await?;
        }
    })
    .await
    .with_context(|| {
        let state = states.borrow();
        format!(
            "node runtime did not reach expected state: phase={:?}, peer={:?}, epoch={}",
            state.phase, state.peer, state.epoch
        )
    })?
}

#[tokio::test]
#[ignore = "requires two isolated controls and TLS origins; see tests/README.md"]
async fn node_runtime_recovers_without_database_or_resurrecting_old_work() -> Result<()> {
    use crate::{
        config::node::NodeConfig,
        node::{NodeContext, Phase},
    };
    assert_eq!(
        std::env::var("MOKYU_TEST_ALLOW_STATE_CHANGES")?,
        "isolated-only"
    );
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let path = PathBuf::from(std::env::var("MOKYU_TEST_NODE_STATE")?);
    let identity_file = fixture_identity(&path).await?;

    let url = std::env::var("MOKYU_TEST_CONTROL_URL")?;
    let directory = path.parent().unwrap().join("node-runtime");
    tokio::fs::create_dir(&directory).await?;
    crate::cluster::identity::write_identity(&directory.join("node.json"), &identity_file).await?;
    let configuration = format!(
        "[instance]\ncontrol_url='{url}'\ndata_path='{}'\n",
        directory.display()
    );
    assert!(
        NodeContext::new(NodeConfig::parse(&configuration, "worker")?, "worker")
            .await
            .is_err()
    );
    let controls = Controls::new().await?;
    let context = controls
        .context(Controls::data_config(&configuration)?, "data")
        .await?;
    assert!(
        NodeContext::new(Controls::data_config(&configuration)?, "data")
            .await
            .is_err()
    );
    let mut states = context.subscribe();
    assert!(context.snapshot().is_err());

    // Lose the first committed Welcome; the driver's retry must retain its connection ID.
    fixture("lose-welcome").await?;
    let driver = tokio::spawn(context.clone().run());
    let initial = node_state(&mut states, |state| state.phase == Phase::Ready).await?;
    assert_eq!(initial.epoch, 2);
    assert_eq!(initial.peer, Some(controls.members[1].url.clone()));
    let held = context.snapshot()?.lease.clone();
    assert_eq!(context.budget.get().unwrap().database_connections, 0);
    fixture("resume-welcome").await?;
    fixture("session-internal").await?;

    controls.choose(&[0]).await;

    fixture("session-internal-retried").await?;
    assert!(!driver.is_finished());
    assert_eq!(states.borrow().phase, Phase::Recovering);
    held.check()?;
    fixture("session-restore").await?;
    let moved = node_state(&mut states, |state| {
        state.phase == Phase::Ready
            && state.epoch > initial.epoch
            && state.peer == Some(controls.members[0].url.clone())
    })
    .await?;
    assert!(Arc::ptr_eq(&context.snapshot()?.lease, &held));

    controls.choose(&[0, 1]).await;

    fixture("stop-first").await?;
    // Unary is still usable while the separate session connection recovers.
    assert_eq!(
        context
            .client
            .sync(held.run.clone(), vec![])
            .await?
            .settings
            .len(),
        5
    );
    node_state(&mut states, |state| {
        state.phase == Phase::Ready
            && state.epoch > moved.epoch
            && state.peer == Some(controls.members[1].url.clone())
    })
    .await?;
    assert!(Arc::ptr_eq(&context.snapshot()?.lease, &held));

    fixture("change-settings").await?;
    node_state(&mut states, |state| {
        state
            .snapshot
            .as_ref()
            .is_some_and(|snapshot| snapshot.runtime().requests.read_idle_timeout == "31s")
    })
    .await?;
    fixture("enable-maintenance").await?;
    node_state(&mut states, |state| state.maintenance).await?;
    assert!(context.snapshot().is_err());
    held.check()?;
    fixture("disable-maintenance").await?;
    node_state(&mut states, |state| !state.maintenance).await?;
    context.snapshot()?;

    fixture("expire-run").await?;
    let replacement = node_state(&mut states, |state| {
        state.phase == Phase::Ready
            && state
                .snapshot
                .as_ref()
                .is_some_and(|snapshot| snapshot.lease.run.fence != held.run.fence)
    })
    .await?;
    assert!(held.check().is_err());
    let fresh = replacement.snapshot.unwrap().lease.clone();
    assert_eq!(fresh.run.boot_id, held.run.boot_id);
    fresh.check()?;

    context.drain();
    assert!(context.snapshot().is_err());
    let draining = node_state(&mut states, |state| {
        state.phase == Phase::Draining && state.draining
    })
    .await?;
    fresh.check()?;
    fixture("start-first").await?;
    controls.choose(&[0]).await;

    node_state(&mut states, |state| {
        state.phase == Phase::Draining
            && state.epoch > draining.epoch
            && state.peer == Some(controls.members[0].url.clone())
    })
    .await?;
    fresh.check()?;

    fixture("rotate-node").await?;
    node_state(&mut states, |state| state.phase == Phase::Fenced).await?;
    assert!(fresh.check().is_err());
    assert!(driver.await?.is_err());
    assert!(context.snapshot().is_err());
    context.stop();
    drop(context);

    let rotated_file = fixture_identity(&path).await?;

    crate::cluster::identity::write_identity(&directory.join("node.json"), &rotated_file).await?;
    let context = controls
        .context(Controls::data_config(&configuration)?, "data")
        .await?;
    let mut states = context.subscribe();
    let driver = tokio::spawn(context.clone().run());
    node_state(&mut states, |state| state.phase == Phase::Ready).await?;
    let held = context.snapshot()?.lease.clone();
    driver.abort();
    assert!(driver.await.unwrap_err().is_cancelled());
    assert_eq!(states.borrow().phase, Phase::Stopped);
    assert!(held.check().is_err());
    assert!(context.snapshot().is_err());
    println!(
        "PASS automatic Welcome recovery, transient session errors, DNS migration, origin loss, settings, maintenance, expiry fencing, drain recovery, rotation, cancellation and directory ownership without database configuration"
    );
    Ok(())
}

async fn fixture(action: &str) -> Result<()> {
    let directory = PathBuf::from(std::env::var("MOKYU_TEST_RPC_ACTIONS")?);
    let request = directory.join(action);
    let done = request.with_extension("done");
    let _ = tokio::fs::remove_file(&done).await;
    tokio::fs::write(&request, b"requested").await?;
    let timeout = if matches!(
        action,
        "http-complete"
            | "http-cleanup"
            | "write-cache-drained"
            | "part-cache-drain"
            | "part-cache-matrix"
            | "migration-matrix"
            | "migration-conflicts"
    ) {
        120
    } else {
        30
    };
    tokio::time::timeout(Duration::from_secs(timeout), async {
        while !done.exists() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;
    ensure!(
        tokio::fs::read(&done).await? == b"ok",
        "fixture action failed"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires two isolated native controls and an issued data identity"]
async fn node_rpc_balances_controls_and_recovers_sessions() -> Result<()> {
    ensure!(std::env::var("MOKYU_TEST_ALLOW_STATE_CHANGES")? == "isolated-only");
    let controls = Controls::new().await?;
    let file = fixture_identity(std::env::var("MOKYU_TEST_NODE_STATE")?).await?;
    let client = controls.client(&controls.origin, file)?;
    let (boot, connection) = (Uuid::new_v4(), Uuid::new_v4());
    let mut first = client.open(boot, connection, 0).await?;
    let run = first.welcome.run.clone().unwrap();
    first.pulse(1, false).await?;
    for result in
        futures_util::future::join_all((0..16).map(|_| client.sync(run.clone(), vec![]))).await
    {
        assert_eq!(result?.settings.len(), 5);
    }
    let peer = client
        .peers()
        .await?
        .into_iter()
        .find(|p| p.address != first.peer)
        .context("second control required")?;
    let index = controls
        .members
        .iter()
        .position(|e| e.certificate.claims.node_id == peer.address)
        .unwrap();
    client.cursor.store(index as u64, Ordering::Relaxed);
    let mut replacement = client
        .open(boot, Uuid::new_v4(), first.welcome.epoch)
        .await?;
    assert_eq!(replacement.peer, peer.address);
    assert_eq!(replacement.welcome.run.as_ref().unwrap().fence, run.fence);
    assert!(replacement.welcome.epoch > first.welcome.epoch);
    assert_eq!(
        first.pulse(2, false).await.unwrap_err().code(),
        Code::Aborted
    );
    replacement.pulse(1, false).await?;
    assert_eq!(
        client
            .open(Uuid::new_v4(), Uuid::new_v4(), 0)
            .await
            .err()
            .unwrap()
            .code(),
        Code::Aborted
    );
    controls.choose(&[index]).await;

    assert_eq!(client.peers().await?.len(), 1);
    controls.choose(&[]).await;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(client.sync(run.clone(), vec![]).await?.settings.len(), 5);
    let conn = client.connection(&peer).await?;
    let mut raw = conn.open().await?;
    use tokio::io::AsyncWriteExt;
    raw.write_u16(u16::MAX).await?;
    let error =
        super::super::transport::message::receive::<_, wire::SyncReply>(&mut raw, MESSAGE_LIMIT)
            .await
            .unwrap_err();
    assert_eq!(error.code(), Code::Unimplemented);
    client.pool()?.retire(&peer.endpoint.certificate);
    assert!(client.connection(&peer).await.is_ok());
    controls.choose(&[index]).await;

    client.close(run).await?;
    Ok(())
}
