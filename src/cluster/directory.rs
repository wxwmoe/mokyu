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
const MAX_CONTROLS: usize = 32;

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
        let directory = Directory {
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
                && d.controls.len() <= MAX_CONTROLS,
            "control announcement is expired or invalid"
        );
        if let Some(old) = previous {
            ensure!(
                old.deployment == deployment
                    && (d.revision > old.revision
                        || (d.revision == old.revision
                            && old.controls == d.controls
                            && d.expires_at >= old.expires_at)),
                "control directory revision moved backwards or changed in place"
            );
        }
        let mut nodes = HashSet::new();
        let mut addresses = HashSet::new();
        for endpoint in &d.controls {
            endpoint.validate(authority, deployment)?;
            ensure!(
                endpoint.certificate.claims.role == "control"
                    && nodes.insert(endpoint.certificate.claims.node_id)
                    && addresses.insert(address(&endpoint.url)?),
                "duplicate or invalid control endpoint"
            );
        }
        Ok(())
    }
}

pub(crate) async fn get(
    axum::extract::State(app): axum::extract::State<Arc<App>>,
) -> Result<axum::Json<Announcement>, axum::http::StatusCode> {
    let build = async {
        let node = app.node.get().context("control identity is not ready")?;
        let rows = app.node_sessions.control_directory().await?;
        Announcement::sign(
            &app.secrets.credential_key,
            node.deployment_id,
            rows,
            chrono::Utc::now().timestamp(),
        )
    };
    build
        .await
        .map(axum::Json)
        .map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)
}

pub(crate) struct Discovery {
    client: reqwest::Client,
    url: reqwest::Url,
    path: std::path::PathBuf,
    cached: tokio::sync::Mutex<Option<Announcement>>,
    expires: std::sync::atomic::AtomicI64,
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
    pub(crate) fn new(url: &str, data: &std::path::Path) -> Result<Self> {
        Ok(Self {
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

    #[cfg(test)]
    pub(crate) fn seed(&self, announcement: &Announcement) -> Result<()> {
        std::fs::write(&self.path, serde_json::to_vec(announcement)?)?;
        Ok(())
    }

    pub(crate) async fn controls(
        &self,
        local: &super::IdentityFile,
        refresh: bool,
    ) -> Result<Vec<Endpoint>> {
        const MAX_BYTES: usize = 128 * 1024;
        use tokio::io::AsyncReadExt;
        let mut slot = self.cached.lock().await;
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
                    if saved.directory.deployment == deployment {
                        certificate::verify(
                            &local.authority,
                            certificate::ANNOUNCEMENT,
                            &saved.directory,
                            &saved.signature,
                        )?;
                        self.expires.store(
                            saved.directory.expires_at,
                            std::sync::atomic::Ordering::Release,
                        );
                        *slot = Some(saved);
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(err.into()),
            }
        }
        let now = chrono::Utc::now().timestamp();
        if !refresh
            && let Some(saved) = slot.as_ref()
            && saved.directory.expires_at > now
        {
            return Ok(saved.directory.controls.clone());
        }
        let mut response = self
            .client
            .get(self.url.clone())
            .send()
            .await?
            .error_for_status()?;
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            ensure!(
                chunk.len() <= MAX_BYTES - bytes.len(),
                "control directory is too large"
            );
            bytes.extend_from_slice(&chunk);
        }
        let next: Announcement = serde_json::from_slice(&bytes)?;
        next.validate(
            &local.authority,
            deployment,
            chrono::Utc::now().timestamp(),
            slot.as_ref().map(|p| &p.directory),
        )?;
        super::identity::atomic_write(&self.path, bytes).await?;
        let endpoints = next.directory.controls.clone();
        self.expires.store(
            next.directory.expires_at,
            std::sync::atomic::Ordering::Release,
        );
        *slot = Some(next);
        Ok(endpoints)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{IdentityFile, NodeState, identity::credential};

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
