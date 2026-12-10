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
    pub(super) sample: OnceLock<super::probe::Target>,
}

#[derive(Default)]
struct Paths {
    public_retry: Option<Instant>,
    probe: Option<Uuid>,
    slow: u8,
    slow_large: Option<Instant>,
    recovered: u8,
    probe_kind: ProbeKind,
    reservation_rtt: Option<Duration>,
    peer_retry: Option<(Uuid, Instant)>,
    shared_retry: Option<Instant>,
    small_due: Option<Instant>,
    healthy_small: [Option<(Instant, Duration)>; PROBE_SIZE_BANDS],
}

#[derive(Default, PartialEq, Eq)]
enum ProbeKind {
    #[default]
    AnyRequest,
    RelayUploadFirst,
    DirectUpload,
}

pub(crate) struct Passage {
    pub cached: bool,
    pub peer: Uuid,
    pub target: String,
    pub ticket: String,
}

const COOLDOWN: Duration = Duration::from_secs(10);
const MIN_PAYLOAD_BYTES: u64 = 16 * 1024;
const MAX_PROBE_BYTES: u64 = 1024 * 1024;
const LARGE_UPLOAD: u64 = 8 * 1024 * 1024;
const SLOW_WINDOW: Duration = Duration::from_secs(60);
const PROBE_SIZE_BANDS: usize = (MAX_PROBE_BYTES.ilog2() - MIN_PAYLOAD_BYTES.ilog2() + 1) as usize;
// Control traffic alone cannot demonstrate that the public path can carry uploads.
pub(super) fn payload(method: &str, bytes: u64) -> bool {
    method == "PUT" && bytes >= MIN_PAYLOAD_BYTES
}

impl Paths {
    fn prefer_peer(&mut self, now: Instant, attempt: Uuid, method: &str, bytes: u64) -> bool {
        let Some(at) = self.public_retry else {
            return false;
        };
        if payload(method, bytes) && bytes <= MAX_PROBE_BYTES {
            self.small_due = Some(now + super::probe::INTERVAL);
        }
        if self.probe_kind != ProbeKind::AnyRequest && !payload(method, bytes) {
            return true;
        }
        if self.probe_kind == ProbeKind::RelayUploadFirst {
            // Even a quiet bucket must try the alternate path before testing direct again.
            self.probe_kind = ProbeKind::DirectUpload;
            self.public_retry = Some(now + COOLDOWN);
            return true;
        }
        // A large upload can use the relay and leave the due probe for a smaller request.
        if now < at || bytes > MAX_PROBE_BYTES {
            return true;
        }
        if self.probe_kind == ProbeKind::DirectUpload {
            self.probe_kind = ProbeKind::RelayUploadFirst;
        }
        self.probe = Some(attempt);
        self.public_retry = Some(now + COOLDOWN);
        false
    }

    fn direct_success(&mut self, attempt: Uuid, bytes: u64, is_payload: bool, elapsed: Duration) {
        if self.public_retry.is_some() && self.probe != Some(attempt) {
            return;
        }
        let latency = self
            .reservation_rtt
            .unwrap_or_default()
            .saturating_mul(4)
            .clamp(Duration::from_millis(350), Duration::from_secs(2));
        let mut allowance =
            latency + Duration::from_micros(bytes.saturating_mul(1_000_000) / (2 * 1024 * 1024));
        if is_payload && (MIN_PAYLOAD_BYTES..=MAX_PROBE_BYTES).contains(&bytes) {
            let band = (bytes.next_power_of_two().ilog2() - MIN_PAYLOAD_BYTES.ilog2()) as usize;
            let now = Instant::now();
            let previous = self.healthy_small[band]
                .filter(|(seen, _)| now.duration_since(*seen) < Duration::from_secs(600))
                .map(|(_, elapsed)| elapsed);
            if self.public_retry.is_some() {
                if let Some(healthy) = previous {
                    let learned = healthy.saturating_mul(2) + latency / 2;
                    allowance = learned.clamp(allowance, allowance.saturating_mul(2));
                }
            } else if elapsed <= allowance {
                let estimate = previous.map_or(elapsed, |old| (old * 3 + elapsed) / 4);
                self.healthy_small[band] = Some((now, estimate));
            }
        }
        if is_payload && elapsed > allowance {
            self.recovered = 0;
            // A quick small tail between two slow packs cannot confirm bulk throughput.
            let repeated_large = bytes >= LARGE_UPLOAD
                && self
                    .slow_large
                    .replace(Instant::now())
                    .is_some_and(|at| at.elapsed() < SLOW_WINDOW);
            self.slow = if repeated_large || elapsed >= allowance.saturating_mul(2) {
                2
            } else {
                self.slow.saturating_add(1)
            };
            if self.slow >= 2 {
                self.probe_kind = ProbeKind::RelayUploadFirst;
                self.public_retry = Some(Instant::now() + COOLDOWN);
                self.probe = None;
            }
        } else if self.public_retry.is_some() {
            self.probe = None;
            self.recovered += 1;
            if self.recovered >= 2 {
                self.reset_public();
            }
        } else if is_payload {
            self.slow = 0;
            if bytes >= LARGE_UPLOAD {
                self.slow_large = None;
            }
        }
    }

    fn reset_public(&mut self) {
        self.public_retry = None;
        self.probe = None;
        self.slow = 0;
        self.slow_large = None;
        self.recovered = 0;
        self.probe_kind = ProbeKind::AnyRequest;
        self.small_due = None;
    }
}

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
            sample: Default::default(),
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

    pub(super) fn direct_failed(&self, is_payload: bool) {
        let mut paths = self.paths.lock().unwrap();
        let switched = paths.public_retry.is_none();
        paths.public_retry = Some(Instant::now() + COOLDOWN);
        paths.probe = None;
        paths.recovered = 0;
        if is_payload {
            paths.probe_kind = ProbeKind::RelayUploadFirst;
        }
        drop(paths);
        if switched && is_payload {
            self.wake_upload();
        }
    }

    pub(super) fn direct_ok(&self, attempt: Uuid, method: &Method, bytes: u64, elapsed: Duration) {
        let mut paths = self.paths.lock().unwrap();
        let previous = paths.public_retry.is_some();
        paths.direct_success(attempt, bytes, payload(method.as_str(), bytes), elapsed);
        let prefer_relay = paths.public_retry.is_some();
        drop(paths);
        if previous != prefer_relay {
            tracing::info!(storage=%self.storage, prefer_relay, "S3 upload route changed");
            if prefer_relay {
                self.wake_upload();
            }
        }
    }

    fn wake_upload(&self) {
        if let Some(Origin::Node(node)) = self.authority.get()
            && let Some(node) = node.upgrade()
        {
            node.wake_relay_upload();
        }
    }

    fn peer_busy(&self, peer: Uuid, rtt: Duration) {
        let now = Instant::now();
        let mut paths = self.paths.lock().unwrap();
        // A reservation can free up before the next chunk. Preserve the measured public path.
        let retry = now
            + rtt
                .saturating_mul(2)
                .clamp(Duration::from_millis(100), Duration::from_secs(1));
        if paths.peer_retry.is_none_or(|(_, until)| until <= retry) {
            paths.peer_retry = Some((peer, retry));
        }
    }

    pub(crate) fn peer_failed(&self, peer: Uuid) {
        let mut p = self.paths.lock().unwrap();
        p.peer_retry = Some((peer, Instant::now() + COOLDOWN));
        p.reset_public();
    }

    pub(crate) fn throttle(&self, headers: &HeaderMap) {
        if let Some(delay) = retry_after(headers) {
            let next = Instant::now() + delay;
            let mut p = self.paths.lock().unwrap();
            p.shared_retry = Some(p.shared_retry.map_or(next, |old| old.max(next)));
        }
    }

    pub(crate) async fn next(
        self: &Arc<Self>,
        mut op: Operation,
        limit: Duration,
    ) -> Result<Option<Passage>> {
        if let Some(target) = self.sample.get() {
            target.check(self);
        }
        let now = Instant::now();
        let (use_peer, probing, skip, delay) = {
            let mut p = self.paths.lock().unwrap();
            let use_peer = p.prefer_peer(now, op.attempt, &op.method, op.bytes);
            let skip: Vec<Uuid> = p
                .peer_retry
                .filter(|(_, until)| *until > now)
                .map(|(id, _)| id)
                .into_iter()
                .collect();
            (
                use_peer,
                p.probe == Some(op.attempt),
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
        let cached = !probing
            && op.cache.as_mut().is_some_and(|c| {
                c.only = !use_peer;
                c.preferred.iter().any(|peer| !skip.contains(peer))
            });
        if !use_peer && !cached {
            return Ok(None);
        }
        let large = use_peer && op.method == "PUT" && op.bytes > MAX_PROBE_BYTES;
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
            let started = Instant::now();
            match super::native::reserve(&self.contacts, &passage).await {
                Ok(super::native::Reservation::Accepted { cached }) => {
                    self.paths.lock().unwrap().reservation_rtt = Some(started.elapsed());
                    passage.cached = cached;
                    Ok(Some(passage))
                }
                Ok(super::native::Reservation::Busy) => {
                    self.peer_busy(passage.peer, started.elapsed());
                    Ok(None)
                }
                Ok(super::native::Reservation::Unavailable) if !use_peer => Ok(None),
                _ => {
                    self.peer_failed(passage.peer);
                    Ok(None)
                }
            }
        };
        match tokio::time::timeout(limit.min(Duration::from_secs(8)), authorize).await {
            Ok(Ok(passage)) => {
                if large && passage.is_some() {
                    self.probe_missing_upload();
                }
                Ok(passage)
            }
            Ok(Err(error)) => {
                tracing::debug!(storage=%self.storage,"S3 relay authorization unavailable");
                let _: anyhow::Error = error;
                Ok(None)
            }
            Err(_) => Ok(None),
        }
    }
}

impl Route {
    pub(super) fn probe_owner(&self) -> Option<(Uuid, std::path::PathBuf)> {
        match self.authority.get()? {
            Origin::Node(weak) => {
                let node = weak.upgrade()?;
                Some((
                    node.client.identity.node_id,
                    node.config.instance.data_path.clone(),
                ))
            }
            Origin::Embedded(weak) => {
                let app = weak.upgrade()?;
                Some((
                    app.node.get()?.node_id,
                    app.config.instance.data_path.clone(),
                ))
            }
        }
    }

    fn probe_missing_upload(self: &Arc<Self>) {
        let Some(target) = self.sample.get() else {
            return;
        };
        let now = Instant::now();
        let mut paths = self.paths.lock().unwrap();
        let due = paths.small_due.get_or_insert(now + super::probe::INTERVAL);
        if *due > now
            || paths.public_retry.is_none_or(|retry| retry > now)
            || paths.probe_kind != ProbeKind::DirectUpload
            || paths.shared_retry.is_some_and(|until| until > now)
        {
            return;
        }
        let id = Uuid::new_v4();
        if target.start(self, id) {
            paths.probe = Some(id);
            paths.public_retry = Some(now + COOLDOWN);
            paths.small_due = Some(now + super::probe::INTERVAL);
        }
    }

    pub(super) fn sample_failed(&self, id: Uuid) {
        let mut paths = self.paths.lock().unwrap();
        if paths.probe == Some(id) {
            paths.probe = None;
            paths.recovered = 0;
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

    #[test]
    fn small_probes_use_recent_healthy_uploads_of_similar_size() {
        let bytes = 512 * 1024;
        let mut paths = Paths::default();
        let id = Uuid::new_v4();
        paths.direct_success(id, bytes, true, Duration::from_millis(550));
        paths.public_retry = Some(Instant::now());
        for (size, elapsed, recovered) in [(bytes, 850, 1), (bytes / 2, 850, 0), (bytes, 1500, 0)] {
            paths.probe = Some(id);
            paths.direct_success(id, size, true, Duration::from_millis(elapsed));
            assert_eq!(paths.recovered, recovered);
        }
        for (at, _) in paths.healthy_small.iter_mut().flatten() {
            *at -= Duration::from_secs(601);
        }
        paths.probe = Some(id);
        paths.direct_success(id, bytes, true, Duration::from_millis(850));
        assert_eq!(paths.recovered, 0);
    }

    #[test]
    fn fast_tails_do_not_hide_recent_slow_packs() {
        let mut p = Paths::default();
        let id = Uuid::new_v4();
        let pack = 31 * 1024 * 1024;
        let slow = Duration::from_secs(21);
        let fast = Duration::from_millis(220);
        p.direct_success(id, pack, true, slow);
        p.direct_success(id, 1280 * 1024, true, fast);
        *p.slow_large.as_mut().unwrap() -= SLOW_WINDOW;
        p.direct_success(id, pack, true, slow);
        assert!(p.public_retry.is_none());
        p.direct_success(id, LARGE_UPLOAD, true, fast);
        p.direct_success(id, pack, true, slow);
        p.direct_success(id, 1280 * 1024, true, fast);
        assert!(p.public_retry.is_none());
        p.direct_success(id, pack, true, slow);
        assert!(p.public_retry.is_some());
        p.reset_public();
        p.direct_success(id, pack, true, slow);
        assert!(p.public_retry.is_none());
    }

    #[test]
    fn slow_payloads_use_the_peer_until_two_direct_probes_recover() {
        let mut p = Paths::default();
        let id = Uuid::new_v4();
        let bytes = 512 * 1024;
        let slow = Duration::from_secs(1);
        let fast = Duration::from_millis(120);
        p.direct_success(id, bytes, true, slow);
        assert!(p.public_retry.is_none());
        p.direct_success(id, 0, false, fast);
        p.direct_success(id, bytes, true, slow);
        let due = p.public_retry.unwrap();
        assert!(p.prefer_peer(due, Uuid::new_v4(), "HEAD", 0));
        let delayed = due + Duration::from_secs(30);
        assert!(p.prefer_peer(delayed, id, "PUT", bytes));
        assert!(p.prefer_peer(delayed, id, "PUT", bytes));
        let first = Uuid::new_v4();
        assert!(!p.prefer_peer(delayed + COOLDOWN, first, "PUT", bytes));
        assert!(p.prefer_peer(delayed + COOLDOWN, id, "PUT", bytes));
        p.direct_success(id, bytes, true, fast);
        assert_eq!(p.recovered, 0);
        p.direct_success(first, bytes, true, fast);
        assert!(p.public_retry.is_some());
        let second = Uuid::new_v4();
        assert!(!p.prefer_peer(p.public_retry.unwrap(), second, "PUT", bytes));
        p.direct_success(second, bytes, true, fast);
        assert!(p.public_retry.is_none());
        let now = Instant::now();
        let large = 12 * MAX_PROBE_BYTES;
        assert!(!p.prefer_peer(now, Uuid::new_v4(), "PUT", large));
        assert!(!p.prefer_peer(now, Uuid::new_v4(), "PUT", large));
    }

    #[tokio::test]
    async fn public_recovery_and_peer_errors_reopen_the_public_path() -> Result<()> {
        let route = Route::new(Default::default(), Uuid::new_v4(), "example")?;
        route.direct_failed(true);
        {
            let mut paths = route.paths.lock().unwrap();
            let later = paths.public_retry.unwrap() + COOLDOWN;
            assert!(paths.prefer_peer(later, Uuid::new_v4(), "GET", 0));
            assert!(paths.prefer_peer(later, Uuid::new_v4(), "PUT", 512 * 1024));
        }
        let peer = Uuid::new_v4();
        route.peer_busy(peer, Duration::from_millis(44));
        {
            let paths = route.paths.lock().unwrap();
            assert!(paths.public_retry.is_some());
            let (busy, until) = paths.peer_retry.unwrap();
            assert_eq!(busy, peer);
            assert!(until <= Instant::now() + Duration::from_millis(100));
        }
        route.peer_failed(peer);
        route.peer_busy(peer, Duration::from_millis(44));
        {
            let paths = route.paths.lock().unwrap();
            assert!(paths.public_retry.is_none());
            let (failed, until) = paths.peer_retry.unwrap();
            assert_eq!(failed, peer);
            assert!(until > Instant::now() + Duration::from_secs(1));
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
        route.direct_ok(Uuid::new_v4(), &Method::GET, 0, Duration::from_millis(5));
        assert!(route.paths.lock().unwrap().public_retry.is_none());
        Ok(())
    }

    #[test]
    fn large_uploads_leave_due_probes_for_smaller_writes() {
        let mut paths = Paths::default();
        let id = Uuid::new_v4();
        let now = Instant::now();
        let large = MAX_PROBE_BYTES + 1;
        assert!(!paths.prefer_peer(now, id, "PUT", large));
        paths.public_retry = Some(now);
        assert!(paths.prefer_peer(now, id, "PUT", large));
        paths.probe_kind = ProbeKind::RelayUploadFirst;
        assert!(paths.prefer_peer(now, id, "PUT", large));
        let due = paths.public_retry.unwrap();
        assert!(paths.prefer_peer(due, id, "PUT", large));
        assert!(paths.prefer_peer(due, id, "PUT", 1));
        assert!(paths.prefer_peer(due, id, "HEAD", 0));
        assert_eq!(paths.public_retry, Some(due));
        assert!(paths.probe.is_none());
        assert!(!paths.prefer_peer(due, id, "PUT", MAX_PROBE_BYTES));
        assert_eq!(paths.probe, Some(id));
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
