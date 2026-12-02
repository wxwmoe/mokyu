use super::{Claim, Grant, Operation, issue};
use crate::{app::App, node::NodeContext};
use anyhow::{Context, Result, ensure};
use reqwest::{Method, Url, header::HeaderMap};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock, Weak},
    time::Duration,
};
use tokio::time::Instant;
use uuid::Uuid;

pub(crate) enum Origin {
    Embedded(Weak<App>),
    Node(Weak<NodeContext>),
}

pub(crate) type Binding = Arc<OnceLock<Origin>>;

pub(crate) struct Route {
    authority: Binding,
    storage: Uuid,
    secret: String,
    pub(super) contacts: crate::rpc::transport::peers::Contacts,
    paths: Mutex<Paths>,
}

#[derive(Default)]
struct Paths {
    public_retry: Option<Instant>,
    peer_retry: Option<(Uuid, Instant)>,
    shared_retry: Option<Instant>,
}

pub(crate) struct Passage {
    pub cached: bool,
    pub peer: Uuid,
    pub target: String,
    pub ticket: String,
}

const COOLDOWN: Duration = Duration::from_secs(10);
const PROBE: Duration = Duration::from_secs(2);

impl std::fmt::Debug for Route {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Relay")
            .field("storage", &self.storage)
            .finish_non_exhaustive()
    }
}

impl Route {
    pub(super) fn storage_id(&self) -> Uuid {
        self.storage
    }
    pub(crate) fn new(binding: Binding, storage: Uuid, secret: &str) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            authority: binding,
            storage,
            secret: secret.to_owned(),
            contacts: Default::default(),
            paths: Default::default(),
        }))
    }

    pub(crate) fn operation(
        &self,
        method: &Method,
        url: &Url,
        headers: &HeaderMap,
        bytes: u64,
    ) -> Option<Operation> {
        let mut parts = url.path().rsplit('/');
        let file = parts.next()?;
        let marker = file == "mokyu.json" && *method == Method::GET;
        let listing = *method == Method::GET && url.query_pairs().any(|(k, _)| k == "uploads");
        if !marker && !listing && (file.len() != 32 || !file.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return None;
        }
        let verification = super::VERIFY.try_with(|v| *v).ok().filter(|v| {
            matches!(*method, Method::HEAD | Method::GET) && file == v.source.simple().to_string()
        });
        if !matches!(
            *method,
            Method::PUT | Method::POST | Method::HEAD | Method::DELETE
        ) && verification.is_none()
            && !marker
            && !listing
            && !(*method == Method::GET && url.query_pairs().any(|(k, _)| k == "uploadId"))
        {
            return None;
        }
        let mut forwarded = BTreeMap::new();
        for (name, value) in headers {
            if matches!(
                name.as_str(),
                "connection" | "transfer-encoding" | "expect" | "accept-encoding"
            ) {
                continue;
            }
            forwarded.insert(name.to_string(), value.to_str().ok()?.to_owned());
        }
        let checksum = [
            "content-md5",
            "x-amz-checksum-sha256",
            "x-amz-content-sha256",
        ]
        .into_iter()
        .find_map(|k| {
            forwarded
                .get(k)
                .filter(|v| v.as_str() != "UNSIGNED-PAYLOAD")
                .cloned()
        });
        let cache = if *method == Method::PUT {
            super::cache::SOURCE
                .try_with(|source| {
                    if source.storage != self.storage
                        || file != source.address.simple().to_string()
                        || matches!(source.reference, super::cache::Reference::Write(_))
                            && url.query_pairs().any(|(key, _)| key == "partNumber")
                    {
                        return None;
                    }
                    let preferred = match self.authority.get() {
                        Some(Origin::Node(node)) => node
                            .upgrade()
                            .and_then(|n| source.reader_hint.map(|id| n.upload_readers.get(id)))
                            .unwrap_or_default(),
                        _ => Vec::new(),
                    };
                    Some(super::cache::Request {
                        reference: source.reference,
                        preferred,
                        only: false,
                    })
                })
                .ok()
                .flatten()
        } else {
            None
        };
        Some(Operation {
            cache,
            storage: self.storage,
            method: method.to_string(),
            url: url.to_string(),
            headers: forwarded,
            bytes,
            checksum,
            verification,
            attempt: Uuid::new_v4(),
        })
    }

    pub(crate) fn direct_failed(&self) {
        self.paths.lock().unwrap().public_retry = Some(Instant::now() + COOLDOWN);
    }

    pub(crate) fn direct_ok(&self) {
        self.paths.lock().unwrap().public_retry = None;
    }

    pub(crate) fn peer_failed(&self, peer: Uuid) {
        let mut p = self.paths.lock().unwrap();
        p.peer_retry = Some((peer, Instant::now() + COOLDOWN));
        p.public_retry = None;
    }

    pub(crate) fn throttle(&self, headers: &HeaderMap) {
        if let Some(delay) = retry_after(headers) {
            let next = Instant::now() + delay;
            let mut p = self.paths.lock().unwrap();
            p.shared_retry = Some(p.shared_retry.map_or(next, |old| old.max(next)));
        }
    }

    pub(crate) async fn next(&self, mut op: Operation, limit: Duration) -> Result<Option<Passage>> {
        let now = Instant::now();
        let (use_peer, skip, delay) = {
            let mut p = self.paths.lock().unwrap();
            let use_peer = match p.public_retry {
                Some(at) if at > now => true,
                Some(_) => {
                    p.public_retry = Some(now + PROBE);
                    false
                }
                None => false,
            };
            let skip: Vec<Uuid> = p
                .peer_retry
                .filter(|(_, until)| *until > now)
                .map(|(id, _)| id)
                .into_iter()
                .collect();
            (
                use_peer,
                skip,
                p.shared_retry
                    .and_then(|until| until.checked_duration_since(now)),
            )
        };
        if let Some(delay) = delay {
            ensure!(
                delay < limit,
                "S3 Retry-After exceeds the remaining retry window"
            );
            tokio::time::sleep(delay).await;
        }
        let cached = op.cache.as_mut().is_some_and(|c| {
            c.only = !use_peer;
            c.preferred.iter().any(|peer| !skip.contains(peer))
        });
        if !use_peer && !cached {
            return Ok(None);
        }
        let authorize = async {
            let Some(origin) = self.authority.get() else {
                return Ok(None);
            };
            let grant: Option<Grant> = match origin {
                Origin::Node(weak) => {
                    let node = weak.upgrade().context("data node stopped")?;
                    self.contacts
                        .bind(crate::rpc::transport::peers::Routes::Node(Arc::downgrade(
                            &node.client,
                        )));
                    let run = node.background_snapshot()?.lease.run.clone();
                    let claim = Claim::new(op, &self.secret, node.client.identity.node_id, skip)?;
                    node.client.authorize_relay(run, &claim).await?
                }
                Origin::Embedded(weak) => {
                    let app = weak.upgrade().context("control stopped")?;
                    if !app.shared_storage_only() {
                        return Ok(None);
                    }
                    self.contacts.bind(app.storage.native_control.routes());
                    let id = app.node.get().context("control identity unavailable")?;
                    let claim = Claim::new(op, &self.secret, id.node_id, skip)?;
                    issue(
                        app.storage_records.as_ref(),
                        app.storage_profiles.as_ref(),
                        app.node_sessions.as_ref(),
                        app.node_writes.as_ref(),
                        app.raw.as_ref(),
                        &app.secrets.credential_key,
                        id.deployment_id,
                        id.node_id,
                        claim,
                    )
                    .await?
                }
            };
            let Some(grant) = grant else { return Ok(None) };
            let mut passage = Passage {
                cached: false,
                peer: grant.peer,
                target: grant.url,
                ticket: grant.ticket,
            };
            match super::native::reserve(&self.contacts, &passage).await {
                Ok(Some(cached)) => {
                    passage.cached = cached;
                    Ok(Some(passage))
                }
                Ok(None) if !use_peer => Ok(None),
                _ => {
                    self.peer_failed(passage.peer);
                    Ok(None)
                }
            }
        };
        match tokio::time::timeout(limit.min(Duration::from_secs(8)), authorize).await {
            Ok(Ok(passage)) => Ok(passage),
            Ok(Err(error)) => {
                tracing::debug!(storage=%self.storage,"S3 relay authorization unavailable");
                let _: anyhow::Error = error;
                Ok(None)
            }
            Err(_) => Ok(None),
        }
    }
}

pub(crate) fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let value = headers.get(reqwest::header::RETRY_AFTER)?.to_str().ok()?;
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(seconds.min(86400)));
    }
    let date = chrono::DateTime::parse_from_rfc2822(value).ok()?;
    Some(
        (date.to_utc() - chrono::Utc::now())
            .to_std()
            .unwrap_or_default()
            .min(Duration::from_secs(86400)),
    )
}

pub(crate) fn tls_error(mut error: &(dyn std::error::Error + 'static)) -> bool {
    loop {
        if error.downcast_ref::<rustls::Error>().is_some() {
            return true;
        }
        if let Some(io) = error.downcast_ref::<std::io::Error>()
            && let Some(cause) = io.get_ref()
            && cause.downcast_ref::<rustls::Error>().is_some()
        {
            return true;
        }
        match error.source() {
            Some(source) => error = source,
            None => return false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header;

    #[tokio::test]
    async fn public_recovery_and_peer_errors_reopen_the_public_path() -> Result<()> {
        let route = Route::new(Default::default(), Uuid::new_v4(), "example")?;
        route.direct_failed();
        assert!(route.paths.lock().unwrap().public_retry.is_some());
        let peer = Uuid::new_v4();
        route.peer_failed(peer);
        {
            let paths = route.paths.lock().unwrap();
            assert!(paths.public_retry.is_none());
            assert_eq!(paths.peer_retry.unwrap().0, peer);
        }
        let mut headers = HeaderMap::new();
        headers.insert(header::RETRY_AFTER, "3".parse()?);
        route.throttle(&headers);
        assert!(
            route
                .paths
                .lock()
                .unwrap()
                .shared_retry
                .is_some_and(|at| at > Instant::now() + Duration::from_secs(2))
        );
        route.direct_ok();
        assert!(route.paths.lock().unwrap().public_retry.is_none());
        Ok(())
    }

    #[test]
    fn retry_after_accepts_seconds_and_http_dates() {
        let mut headers = HeaderMap::new();
        for (value, expected) in [
            ("4", Some(4)),
            ("garbage", None),
            ("Sun, 06 Nov 1994 08:49:37 GMT", Some(0)),
        ] {
            headers.insert(header::RETRY_AFTER, value.parse().unwrap());
            assert_eq!(retry_after(&headers).map(|v| v.as_secs()), expected);
        }
    }
}
