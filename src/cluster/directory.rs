use super::certificate::{self, Certificate, decode};
use crate::{app::App, content::codec::Key};
use anyhow::{Context as _, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    net::{IpAddr, SocketAddr},
    sync::Arc,
};
use uuid::Uuid;

pub(crate) const PATH: &str = "/api/v1/node/controls";
const LIFETIME: i64 = 300;
const MAX_SEEDS: usize = 32;
const MAX_SEED_BYTES: usize = 128 * 1024;
const MAX_CONTROLS: usize = 1024;
pub(crate) const MAX_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const PAGE_BYTES: usize = 32 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Endpoint {
    pub(crate) certificate: Certificate,
    pub(crate) url: String,
    pub(crate) region: Option<String>,
}

pub(crate) fn address(value: &str) -> Result<(String, u16)> {
    let url = reqwest::Url::parse(value).context("invalid instance.node_url")?;
    let host = url
        .host_str()
        .context("node_url requires a host")?
        .trim_matches(['[', ']']);
    let valid_host = match host.parse::<IpAddr>() {
        Ok(ip) => !ip.is_unspecified() && !ip.is_multicast(),
        Err(_) => host.trim_end_matches('.').split('.').all(|part| {
            !part.is_empty()
                && part.len() <= 63
                && !part.starts_with('-')
                && !part.ends_with('-')
                && part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
        }),
    };
    ensure!(
        value.len() <= 2048
            && value.trim() == value
            && url.scheme() == "tcp"
            && url.username().is_empty()
            && url.password().is_none()
            && matches!(url.path(), "" | "/")
            && url.query().is_none()
            && url.fragment().is_none()
            && !host.is_empty()
            && !host.contains('%')
            && valid_host,
        "node_url must be a reachable TCP address with an explicit port"
    );
    let port = url
        .port()
        .filter(|p| *p != 0)
        .context("node_url requires a nonzero port")?;
    Ok((host.to_owned(), port))
}

pub(crate) fn listen(instance: &crate::config::Instance) -> Result<SocketAddr> {
    address(
        instance
            .node_url
            .as_deref()
            .context("instance.node_url is required")?,
    )?;
    let bind: SocketAddr = instance
        .listen_node
        .as_deref()
        .context("instance.listen_node is required")?
        .parse()
        .context("invalid instance.listen_node")?;
    ensure!(bind.port() != 0, "listen_node requires a nonzero port");
    Ok(bind)
}

impl Endpoint {
    pub(crate) fn validate(&self, authority: &str, deployment: Uuid) -> Result<()> {
        address(&self.url)?;
        ensure!(
            self.region.as_ref().is_none_or(|r| !r.is_empty()
                && r.len() <= 128
                && r.trim() == r
                && !r.chars().any(char::is_control)),
            "invalid node region"
        );
        self.certificate.authenticate(
            authority,
            deployment,
            &decode::<32>(&self.certificate.claims.public_key)?,
        )
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Directory {
    pub(crate) seed: bool,
    pub(crate) deployment: Uuid,
    pub(crate) revision: i64,
    pub(crate) expires_at: i64,
    pub(crate) controls: Vec<Endpoint>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Announcement {
    pub(crate) directory: Directory,
    pub(crate) signature: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Delta {
    base: i64,
    revision: i64,
    expires_at: i64,
    removed: Vec<Uuid>,
    changed: Vec<Endpoint>,
    signature: String,
}

impl Delta {
    fn between(base: &Directory, next: &Announcement) -> Self {
        let old: std::collections::BTreeMap<_, _> = base
            .controls
            .iter()
            .map(|e| (e.certificate.claims.node_id, e))
            .collect();
        let new: std::collections::BTreeMap<_, _> = next
            .directory
            .controls
            .iter()
            .map(|e| (e.certificate.claims.node_id, e))
            .collect();
        Self {
            base: base.revision,
            revision: next.directory.revision,
            expires_at: next.directory.expires_at,
            removed: old
                .keys()
                .filter(|id| !new.contains_key(*id))
                .copied()
                .collect(),
            changed: new
                .iter()
                .filter(|(id, e)| old.get(*id) != Some(*e))
                .map(|(_, e)| (*e).clone())
                .collect(),
            signature: next.signature.clone(),
        }
    }

    fn apply(self, old: &Announcement) -> Result<Announcement> {
        ensure!(
            !old.directory.seed
                && self.base == old.directory.revision
                && self.revision >= self.base
                && self.changed.len() <= MAX_CONTROLS
                && self.removed.len() <= MAX_CONTROLS,
            "directory delta requires a different base"
        );
        let mut by_id: std::collections::BTreeMap<_, _> = old
            .directory
            .controls
            .iter()
            .cloned()
            .map(|e| (e.certificate.claims.node_id, e))
            .collect();
        for id in self.removed {
            ensure!(by_id.remove(&id).is_some(), "unknown directory withdrawal");
        }
        for endpoint in self.changed {
            by_id.insert(endpoint.certificate.claims.node_id, endpoint);
        }
        ensure!(by_id.len() <= MAX_CONTROLS, "directory delta is too large");
        Ok(Announcement {
            directory: Directory {
                seed: false,
                deployment: old.directory.deployment,
                revision: self.revision,
                expires_at: self.expires_at,
                controls: by_id.into_values().collect(),
            },
            signature: self.signature,
        })
    }
}

pub(crate) fn update_bytes(
    next: &Announcement,
    previous: Option<&Announcement>,
) -> Result<(Vec<u8>, bool)> {
    if let Some(base) = previous
        && !base.directory.seed
        && base.directory.revision <= next.directory.revision
    {
        return Ok((
            serde_json::to_vec(&Delta::between(&base.directory, next))?,
            true,
        ));
    }
    Ok((serde_json::to_vec(next)?, false))
}

async fn read_update(
    reader: &mut (impl tokio::io::AsyncRead + Unpin),
    previous: Option<&Announcement>,
) -> Result<Vec<u8>> {
    use crate::rpc::{transport::message, wire};
    let mut bytes = Vec::new();
    let mut delta = None;
    for page in 0..MAX_BYTES.div_ceil(PAGE_BYTES) {
        let frame: wire::DirectoryFrame = message::receive(reader, PAGE_BYTES + 32)
            .await?
            .context("directory subscription ended")?;
        ensure!(
            frame.page as usize == page
                && delta.is_none_or(|d| d == frame.delta)
                && !frame.payload.is_empty()
                && frame.payload.len() <= PAGE_BYTES
                && (!frame.more || frame.payload.len() == PAGE_BYTES),
            "invalid directory page"
        );
        delta = Some(frame.delta);
        bytes.extend_from_slice(&frame.payload);
        if !frame.more {
            return if frame.delta {
                let diff: Delta = serde_json::from_slice(&bytes)?;
                Ok(serde_json::to_vec(
                    &diff.apply(previous.context("missing directory base")?)?,
                )?)
            } else {
                Ok(bytes)
            };
        }
    }
    anyhow::bail!("native directory is too large")
}

impl Announcement {
    pub(crate) fn sign(
        key: &Key,
        deployment: Uuid,
        entries: Vec<(i64, Option<String>)>,
        now: i64,
    ) -> Result<Self> {
        ensure!(
            !entries.is_empty() && entries.len() <= MAX_CONTROLS,
            "control directory is unavailable"
        );
        let revision = entries[0].0;
        let mut controls = Vec::new();
        for (version, json) in entries {
            ensure!(
                version == revision,
                "inconsistent control directory revision"
            );
            if let Some(json) = json {
                controls.push(serde_json::from_str::<Endpoint>(&json)?);
            }
        }
        ensure!(!controls.is_empty(), "control directory is empty");
        controls.sort_by_key(|e| e.certificate.claims.node_id);
        let directory = Directory {
            seed: false,
            deployment,
            revision,
            expires_at: now + LIFETIME,
            controls,
        };
        let signer = certificate::signer(key, deployment)?;
        let signature = certificate::sign(&signer, certificate::ANNOUNCEMENT, &directory)?;
        Ok(Self {
            directory,
            signature,
        })
    }

    pub(crate) fn into_seed(mut self, key: &Key) -> Result<Self> {
        self.directory.controls.sort_by_key(|e| {
            (
                e.certificate.claims.role != "control",
                e.certificate.claims.node_id,
            )
        });
        self.directory.controls.truncate(MAX_SEEDS);
        self.directory.seed = true;
        self.signature = certificate::sign(
            &certificate::signer(key, self.directory.deployment)?,
            certificate::ANNOUNCEMENT,
            &self.directory,
        )?;
        Ok(self)
    }

    pub(crate) fn validate(
        &self,
        authority: &str,
        deployment: Uuid,
        now: i64,
        previous: Option<&Directory>,
    ) -> Result<()> {
        certificate::verify(
            authority,
            certificate::ANNOUNCEMENT,
            &self.directory,
            &self.signature,
        )?;
        let d = &self.directory;
        ensure!(
            d.deployment == deployment
                && d.revision > 0
                && d.expires_at > now
                && d.expires_at <= now.saturating_add(LIFETIME + 30)
                && !d.controls.is_empty()
                && d.controls.len() <= if d.seed { MAX_SEEDS } else { MAX_CONTROLS },
            "control announcement is expired or invalid"
        );
        if let Some(old) = previous {
            ensure!(
                old.deployment == deployment
                    && (d.revision > old.revision
                        || (d.revision == old.revision
                            && (old.controls == d.controls
                                || old.seed
                                    && !d.seed
                                    && old.controls.iter().all(|e| d.controls.contains(e)))
                            && d.expires_at >= old.expires_at)),
                "control directory revision moved backwards or changed in place"
            );
        }
        let mut nodes = HashSet::new();
        let mut addresses = HashSet::new();
        for endpoint in &d.controls {
            endpoint.validate(authority, deployment)?;
            ensure!(
                matches!(
                    endpoint.certificate.claims.role.as_str(),
                    "control" | "relay"
                ) && nodes.insert(endpoint.certificate.claims.node_id)
                    && addresses.insert(address(&endpoint.url)?),
                "duplicate or invalid control endpoint"
            );
        }
        Ok(())
    }
}

pub(crate) async fn current(app: &App) -> Result<Announcement> {
    let node = app.node.get().context("control identity is not ready")?;
    let rows = app.node_sessions.control_directory().await?;
    Announcement::sign(
        &app.secrets.credential_key,
        node.deployment_id,
        rows,
        chrono::Utc::now().timestamp(),
    )
}

#[derive(Default)]
pub(crate) struct Publisher {
    pub(crate) updates: tokio::sync::watch::Sender<Option<Arc<Announcement>>>,
    pub(crate) changed: tokio::sync::Notify,
}

impl Publisher {
    pub(crate) async fn run(&self, app: &App) {
        let mut scan = tokio::time::interval(std::time::Duration::from_secs(1));
        scan.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = scan.tick() => {},
                _ = self.changed.notified() => {},
            }
            let now = chrono::Utc::now().timestamp();
            let Ok(revision) = app.node_sessions.directory_revision().await else {
                continue;
            };
            if self.updates.borrow().as_ref().is_some_and(|a| {
                a.directory.revision == revision && a.directory.expires_at > now + 60
            }) {
                continue;
            }
            if let Ok(next) = current(app).await {
                if let Some(pool) = app.node_transport.get() {
                    pool.publish_controls(next.directory.revision, &next.directory.controls);
                }
                self.updates.send_replace(Some(Arc::new(next)));
            }
        }
    }
}

pub(crate) async fn get(
    axum::extract::State(app): axum::extract::State<Arc<App>>,
) -> Result<axum::Json<Announcement>, axum::http::StatusCode> {
    current(&app)
        .await
        .and_then(|a| a.into_seed(&app.secrets.credential_key))
        .map(axum::Json)
        .map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)
}

pub(crate) struct Discovery {
    hosts: super::hosts::Hosts,
    pool: std::sync::OnceLock<std::sync::Weak<crate::rpc::transport::pool::Pool>>,
    pub(crate) latest: tokio::sync::watch::Sender<Option<Arc<Announcement>>>,
    client: reqwest::Client,
    url: reqwest::Url,
    path: std::path::PathBuf,
    cached: tokio::sync::Mutex<Option<Announcement>>,
    expires: std::sync::atomic::AtomicI64,
    pub(crate) revision: tokio::sync::watch::Sender<i64>,
}

pub(crate) fn origin(value: &str) -> Result<reqwest::Url> {
    let mut url = reqwest::Url::parse(value).context("invalid control_url")?;
    ensure!(
        matches!(url.scheme(), "https" | "http")
            && url.host().is_some()
            && url.port() != Some(0)
            && url.username().is_empty()
            && url.password().is_none()
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none(),
        "control_url must be an HTTP origin"
    );
    url.set_path(PATH);
    Ok(url)
}

impl Discovery {
    pub(crate) fn new(
        url: &str,
        data: &std::path::Path,
        hosts: super::hosts::Hosts,
    ) -> Result<Self> {
        Ok(Self {
            hosts,
            pool: Default::default(),
            latest: Default::default(),
            revision: Default::default(),
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(std::time::Duration::from_secs(5))
                .build()?,
            url: origin(url)?,
            path: data.join("node-controls.json"),
            cached: Default::default(),
            expires: Default::default(),
        })
    }

    pub(crate) fn valid(&self) -> bool {
        self.expires.load(std::sync::atomic::Ordering::Acquire) > chrono::Utc::now().timestamp()
    }

    pub(crate) fn permits(&self, endpoint: &Endpoint) -> bool {
        self.latest.borrow().as_ref().is_some_and(|a| {
            !a.directory.seed
                && a.directory.expires_at > chrono::Utc::now().timestamp()
                && a.directory.controls.contains(endpoint)
        })
    }

    #[cfg(test)]
    pub(crate) fn seed(&self, announcement: &Announcement) -> Result<()> {
        std::fs::write(&self.path, serde_json::to_vec(announcement)?)?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn apply_test_announcement(
        &self,
        file: &super::IdentityFile,
        a: &Announcement,
    ) -> Result<()> {
        let mut slot = self.cached.lock().await;
        self.install(file, &mut slot, &serde_json::to_vec(a)?).await
    }

    pub(crate) async fn controls(
        &self,
        local: &super::IdentityFile,
        refresh: bool,
    ) -> Result<Vec<Endpoint>> {
        Ok(self.versioned_controls(local, refresh).await?.1)
    }

    pub(crate) async fn versioned_controls(
        &self,
        local: &super::IdentityFile,
        refresh: bool,
    ) -> Result<(i64, Vec<Endpoint>)> {
        let mut slot = self.cached.lock().await;
        self.load_saved(local, &mut slot).await?;
        let controls = self.refresh(local, &mut slot, refresh).await?;
        Ok((slot.as_ref().unwrap().directory.revision, controls))
    }

    async fn load_saved(
        &self,
        local: &super::IdentityFile,
        slot: &mut Option<Announcement>,
    ) -> Result<()> {
        use tokio::io::AsyncReadExt;
        let deployment = local.certificate.claims.deployment_id;
        if slot.is_none() {
            match tokio::fs::File::open(&self.path).await {
                Ok(file) => {
                    let mut buf = Vec::new();
                    file.take(MAX_BYTES as u64 + 1)
                        .read_to_end(&mut buf)
                        .await?;
                    ensure!(
                        buf.len() <= MAX_BYTES,
                        "cached control directory is too large"
                    );
                    let saved: Announcement = serde_json::from_slice(&buf)?;
                    ensure!(
                        saved.directory.deployment == deployment,
                        "cached directory belongs to another deployment"
                    );
                    {
                        certificate::verify(
                            &local.authority,
                            certificate::ANNOUNCEMENT,
                            &saved.directory,
                            &saved.signature,
                        )?;
                        self.expires.store(
                            if saved.directory.seed {
                                0
                            } else {
                                saved.directory.expires_at
                            },
                            std::sync::atomic::Ordering::Release,
                        );
                        self.revision.send_replace(saved.directory.revision);
                        if !saved.directory.seed {
                            self.latest.send_replace(Some(Arc::new(saved.clone())));
                        }
                        *slot = Some(saved);
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(err.into()),
            }
        }
        Ok(())
    }

    async fn refresh(
        &self,
        local: &super::IdentityFile,
        slot: &mut Option<Announcement>,
        refresh: bool,
    ) -> Result<Vec<Endpoint>> {
        let now = chrono::Utc::now().timestamp();
        if slot.is_none() {
            let bytes = self.bootstrap().await?;
            let seed: Announcement = serde_json::from_slice(&bytes)?;
            ensure!(
                seed.directory.seed,
                "expected a bootstrap control directory"
            );
            self.install(local, slot, &bytes).await?;
        }
        if !refresh
            && let Some(saved) = slot.as_ref()
            && !saved.directory.seed
            && saved.directory.expires_at > now
        {
            return Ok(saved.directory.controls.clone());
        }
        let bytes = self
            .fetch_native(local, &slot.as_ref().unwrap().directory)
            .await?;
        self.install(local, slot, &bytes).await?;
        Ok(slot.as_ref().unwrap().directory.controls.clone())
    }

    pub(crate) async fn rediscover(&self, local: &super::IdentityFile) -> Result<i64> {
        let mut slot = self.cached.lock().await;
        self.load_saved(local, &mut slot).await?;
        let seed: Announcement = serde_json::from_slice(&self.bootstrap().await?)?;
        ensure!(
            seed.directory.seed,
            "expected a bootstrap control directory"
        );
        seed.validate(
            &local.authority,
            local.certificate.claims.deployment_id,
            chrono::Utc::now().timestamp(),
            None,
        )?;
        ensure!(
            slot.as_ref()
                .is_none_or(|old| seed.directory.revision >= old.directory.revision),
            "bootstrap directory is older than the saved revision"
        );
        let bytes = self.fetch_native(local, &seed.directory).await?;
        self.install(local, &mut slot, &bytes).await?;
        Ok(slot.as_ref().unwrap().directory.revision)
    }

    async fn bootstrap(&self) -> Result<Vec<u8>> {
        let mut response = self
            .client
            .get(self.url.clone())
            .send()
            .await?
            .error_for_status()?;
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            ensure!(
                chunk.len() <= MAX_SEED_BYTES - bytes.len(),
                "control directory is too large"
            );
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }

    async fn fetch_native(
        &self,
        local: &super::IdentityFile,
        previous: &Directory,
    ) -> Result<Vec<u8>> {
        use crate::rpc::{
            transport::{control, noise::Lane},
            wire,
        };
        use futures_util::StreamExt;
        let controls = &previous.controls;
        let start = Uuid::new_v4().as_u128() as usize % controls.len().max(1);
        let requests = futures_util::stream::iter((0..controls.len()).map(|i| {
            let endpoint = &controls[(start + i) % controls.len()];
            async move {
                let (connection, _incoming) =
                    control::dial(&self.hosts, local, endpoint, Lane::Control).await?;
                let mut stream = connection.open().await?;
                use crate::rpc::transport::message;
                use tokio::io::AsyncWriteExt;
                stream
                    .write_u16(wire::NodeMethod::NodeIdentityDirectory as u16)
                    .await?;
                message::send_message(&mut stream, &wire::DirectoryCursor::default(), 64).await?;
                message::finish(&mut stream).await?;
                let bytes = tokio::time::timeout(
                    std::time::Duration::from_secs(10),
                    read_update(&mut stream, None),
                )
                .await??;
                let announcement: Announcement = serde_json::from_slice(&bytes)?;
                ensure!(
                    !announcement.directory.seed,
                    "a full routing directory is required"
                );
                announcement.validate(
                    &local.authority,
                    local.certificate.claims.deployment_id,
                    chrono::Utc::now().timestamp(),
                    Some(previous),
                )?;
                Ok::<_, anyhow::Error>(bytes)
            }
        }))
        .buffer_unordered(3);
        tokio::pin!(requests);
        while let Some(result) = requests.next().await {
            if let Ok(bytes) = result {
                return Ok(bytes);
            }
        }
        anyhow::bail!("no known control could refresh the directory on its node listener")
    }

    async fn install(
        &self,
        local: &super::IdentityFile,
        slot: &mut Option<Announcement>,
        bytes: &[u8],
    ) -> Result<()> {
        let next: Announcement = serde_json::from_slice(bytes)?;
        next.validate(
            &local.authority,
            local.certificate.claims.deployment_id,
            chrono::Utc::now().timestamp(),
            slot.as_ref().map(|p| &p.directory),
        )?;
        if slot.as_ref().is_some_and(|a| a.signature == next.signature) {
            return Ok(());
        }
        super::identity::atomic_write(&self.path, bytes.to_vec()).await?;
        self.expires.store(
            if next.directory.seed {
                0
            } else {
                next.directory.expires_at
            },
            std::sync::atomic::Ordering::Release,
        );
        let revision = next.directory.revision;
        if !next.directory.seed {
            self.latest.send_replace(Some(Arc::new(next.clone())));
        }
        if !next.directory.seed
            && let Some(pool) = self.pool.get().and_then(std::sync::Weak::upgrade)
        {
            pool.publish_controls(revision, &next.directory.controls);
        }
        *slot = Some(next);
        self.revision.send_if_modified(|old| {
            if *old == revision {
                false
            } else {
                *old = revision;
                true
            }
        });
        Ok(())
    }

    pub(crate) async fn follow(
        &self,
        local: &super::IdentityFile,
        pool: &Arc<crate::rpc::transport::pool::Pool>,
        region: Option<&str>,
    ) {
        use crate::rpc::{
            transport::{message, noise::Lane},
            wire,
        };
        use tokio::io::AsyncWriteExt;
        self.pool.get_or_init(|| Arc::downgrade(pool));
        let allowed = |e: &Endpoint| {
            local.certificate.claims.role != "relay" || e.certificate.claims.role == "control"
        };
        let nearby = |e: &Endpoint| region.is_some() && e.region.as_deref() == region;
        let mut tried = HashSet::new();
        loop {
            let result = async {
                let (revision, mut endpoints) = self.versioned_controls(local, false).await?;
                pool.publish_controls(revision, &endpoints);
                endpoints.retain(allowed);
                if tried.len() >= MAX_CONTROLS
                    || endpoints
                        .iter()
                        .all(|e| tried.contains(&e.certificate.claims.node_id))
                {
                    tried.clear();
                }
                endpoints.sort_by_key(|e| {
                    (
                        !nearby(e),
                        pool.established(&e.certificate, Lane::Control).is_none(),
                    )
                });
                let mut connection = None;
                for endpoint in &endpoints {
                    if !tried.insert(endpoint.certificate.claims.node_id) {
                        continue;
                    }
                    if let Ok(c) = pool.connection(local, endpoint, Lane::Control).await {
                        connection = Some((c, endpoint));
                        break;
                    }
                }
                let (connection, publisher) =
                    connection.context("no directory publisher is reachable")?;
                let mut stream = connection.open().await?;
                stream
                    .write_u16(wire::NodeMethod::NodeIdentityFollow as u16)
                    .await?;
                let cursor = self
                    .cached
                    .lock()
                    .await
                    .as_ref()
                    .map(|a| wire::DirectoryCursor {
                        revision: a.directory.revision,
                        expires_at: a.directory.expires_at,
                    })
                    .unwrap_or_default();
                message::send_message(&mut stream, &cursor, 64).await?;
                loop {
                    let remaining = self
                        .expires
                        .load(std::sync::atomic::Ordering::Acquire)
                        .saturating_sub(chrono::Utc::now().timestamp())
                        .max(1) as u64;
                    let previous = self.cached.lock().await.clone();
                    let bytes = tokio::time::timeout(
                        std::time::Duration::from_secs(remaining),
                        read_update(&mut stream, previous.as_ref()),
                    )
                    .await??;
                    let confirmed = {
                        let mut slot = self.cached.lock().await;
                        self.install(local, &mut slot, &bytes).await?;
                        let applied = &slot
                            .as_ref()
                            .context("missing installed directory")?
                            .directory;
                        wire::DirectoryCursor {
                            revision: applied.revision,
                            expires_at: applied.expires_at,
                        }
                    };
                    message::send_message(&mut stream, &confirmed, 64).await?;
                    let has_nearer = region.is_some()
                        && !nearby(publisher)
                        && self.latest.borrow().as_ref().is_some_and(|next| {
                            next.directory.controls.iter().any(|e| {
                                allowed(e)
                                    && nearby(e)
                                    && !tried.contains(&e.certificate.claims.node_id)
                            })
                        });
                    if !self.permits(publisher) || has_nearer {
                        break;
                    }
                }
                anyhow::Ok(())
            }
            .await;
            if let Err(error) = result {
                tracing::debug!(%error,"directory subscription reconnecting");
            }
            tokio::time::sleep(std::time::Duration::from_millis(
                500 + u64::from(Uuid::new_v4().as_bytes()[0]),
            ))
            .await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{IdentityFile, NodeState, identity::credential};

    #[tokio::test]
    async fn paged_snapshots_and_deltas_validate_as_one_signed_directory() -> Result<()> {
        use crate::rpc::{transport::message, wire};
        let key = Key::new("aes-256-gcm", [9; 32])?;
        let deployment = Uuid::new_v4();
        let mut rows = Vec::new();
        let mut authority = String::new();
        for i in 0..100 {
            let file = IdentityFile::issue(
                &NodeState {
                    format: 1,
                    deployment_id: deployment,
                    node_id: Uuid::new_v4(),
                    role: "control".into(),
                    credential_generation: 1,
                    credential: credential()?,
                },
                &key,
            )?;
            authority = file.authority;
            rows.push((
                7,
                Some(serde_json::to_string(&Endpoint {
                    certificate: file.certificate,
                    url: format!("tcp://c{i}.test:9003"),
                    region: None,
                })?),
            ));
        }
        let old = Announcement::sign(&key, deployment, rows.clone(), 100)?;
        let seed = old.clone().into_seed(&key)?;
        assert_eq!(seed.directory.controls.len(), MAX_SEEDS);
        old.validate(&authority, deployment, 101, Some(&seed.directory))?;
        rows.pop();
        for row in &mut rows {
            row.0 = 8;
        }
        let new = Announcement::sign(&key, deployment, rows, 101)?;
        let (snapshot, _) = update_bytes(&old, None)?;
        assert!(snapshot.len() > PAGE_BYTES);
        let mut stream = Vec::new();
        let n = snapshot.chunks(PAGE_BYTES).len();
        for (i, chunk) in snapshot.chunks(PAGE_BYTES).enumerate() {
            message::send_message(
                &mut stream,
                &wire::DirectoryFrame {
                    page: i as u32,
                    more: i + 1 < n,
                    delta: false,
                    payload: chunk.to_vec(),
                },
                PAGE_BYTES + 32,
            )
            .await?;
        }
        let bytes = read_update(&mut stream.as_slice(), None).await?;
        assert_eq!(bytes, snapshot);
        assert!(
            read_update(&mut &stream[..stream.len() - 1], None)
                .await
                .is_err()
        );
        let (diff, is_delta) = update_bytes(&new, Some(&old))?;
        assert!(is_delta && diff.len() < snapshot.len() / 10);
        let decoded: Delta = serde_json::from_slice(&diff)?;
        let restored = decoded.apply(&old)?;
        restored.validate(&authority, deployment, 102, Some(&old.directory))?;
        assert_eq!(restored.directory.controls, new.directory.controls);
        assert!(serde_json::from_slice::<Delta>(&diff)?.apply(&new).is_err());
        let mut tampered = restored.clone();
        tampered.directory.controls.pop();
        assert!(
            tampered
                .validate(&authority, deployment, 102, Some(&old.directory))
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn discovery_requires_a_current_signed_control_set() -> Result<()> {
        let key = Key::new("aes-256-gcm", [3; 32])?;
        let deployment = Uuid::new_v4();
        let state = NodeState {
            format: 1,
            deployment_id: deployment,
            node_id: Uuid::new_v4(),
            role: "control".into(),
            credential_generation: 1,
            credential: credential()?,
        };
        let file = IdentityFile::issue(&state, &key)?;
        let member = Endpoint {
            certificate: file.certificate.clone(),
            url: "tcp://control.example:9003".into(),
            region: None,
        };
        let sign = |rev: i64, entry: &Endpoint| {
            Announcement::sign(
                &key,
                deployment,
                vec![(rev, Some(serde_json::to_string(entry)?))],
                100,
            )
        };
        let active = sign(7, &member)?;
        active.validate(&file.authority, deployment, 101, None)?;
        assert!(
            active
                .validate(&file.authority, deployment, 400, None)
                .is_err()
        );
        assert!(
            active
                .validate(&file.authority, Uuid::new_v4(), 101, None)
                .is_err()
        );
        assert!(
            sign(6, &member)?
                .validate(&file.authority, deployment, 101, Some(&active.directory))
                .is_err()
        );
        let mut moved = member.clone();
        moved.url = "tcp://[::1]:9003".into();
        assert!(
            sign(7, &moved)?
                .validate(&file.authority, deployment, 101, Some(&active.directory))
                .is_err()
        );
        sign(8, &moved)?.validate(&file.authority, deployment, 101, Some(&active.directory))?;
        let mut tampered = active.clone();
        tampered.directory.controls[0].url = moved.url.clone();
        assert!(
            tampered
                .validate(&file.authority, deployment, 101, None)
                .is_err()
        );
        let data = IdentityFile::issue(
            &NodeState {
                role: "data".into(),
                ..state
            },
            &key,
        )?;
        moved.certificate = data.certificate;
        assert!(
            sign(8, &moved)?
                .validate(&file.authority, deployment, 101, None)
                .is_err()
        );
        for url in [
            "https://control.example:9003",
            "tcp://a.example",
            "tcp://0.0.0.0:9003",
            "tcp://u:p@a:9003",
            "tcp://a:9003/path",
        ] {
            assert!(address(url).is_err());
        }
        Ok(())
    }
}
