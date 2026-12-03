use super::{
    connection::{Connection, Stream},
    noise::{self, Lane, Link},
};
use crate::{
    cluster::{
        IdentityFile,
        certificate::Certificate,
        directory::{self, Endpoint},
    },
    config::Budget,
};
use anyhow::{Context, Result, ensure};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc},
    time::{Instant, timeout},
};
use uuid::Uuid;

const STREAMS: usize = 16;
const SAMPLE: Duration = Duration::from_secs(2);
const IDLE: Duration = Duration::from_secs(30);
const REFUSED: u8 = u8::MAX;

impl Lane {
    fn index(self) -> usize {
        if self == Self::Control { 0 } else { 1 }
    }
    fn ceiling(self) -> usize {
        if self == Self::Control { 4 } else { 8 }
    }
}

pub(crate) struct Call {
    pub peer: Certificate,
    pub lane: Lane,
    pub stream: Stream,
}

pub(crate) struct Incoming {
    pub control: mpsc::Receiver<Call>,
    pub data: mpsc::Receiver<Call>,
}

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
struct PeerKey {
    node: Uuid,
    generation: i64,
    lane: usize,
}

struct Socket {
    id: Uuid,
    handle: Option<Connection>,
}

struct Group {
    routes: Option<Arc<[std::net::IpAddr]>>,
    retry_route: Instant,
    slots: Vec<Option<Socket>>,
    target: usize,
    since: Instant,
    busy: u32,
    bytes: u64,
    rate: Option<u64>,
    grew: bool,
    cooldown: Instant,
    probes: VecDeque<u64>,
    prior_control: u64,
    wait_samples: u64,
    measured_rate: Option<u64>,
    used: Instant,
}

impl Group {
    fn new(lane: Lane) -> Self {
        Self {
            routes: None,
            retry_route: Instant::now(),
            slots: (0..lane.ceiling()).map(|_| None).collect(),
            target: 1,
            since: Instant::now(),
            busy: 0,
            bytes: 0,
            rate: None,
            grew: false,
            cooldown: Instant::now(),
            probes: VecDeque::with_capacity(32),
            prior_control: 0,
            wait_samples: 0,
            measured_rate: None,
            used: Instant::now(),
        }
    }

    fn clean(&mut self) {
        for slot in &mut self.slots {
            if slot
                .as_ref()
                .and_then(|s| s.handle.as_ref())
                .is_some_and(Connection::is_closed)
            {
                *slot = None;
            }
        }
    }

    fn sockets(&self) -> impl Iterator<Item = &Connection> {
        self.slots
            .iter()
            .filter_map(|s| s.as_ref()?.handle.as_ref())
    }

    fn p95(&self) -> u64 {
        let mut samples: Vec<_> = self.probes.iter().copied().collect();
        samples.sort_unstable();
        samples
            .get(
                samples
                    .len()
                    .saturating_mul(95)
                    .div_ceil(100)
                    .saturating_sub(1),
            )
            .copied()
            .unwrap_or(0)
    }

    fn sample(&mut self, lane: Lane, pressure: bool, control_p95: u64) {
        let now = Instant::now();
        self.clean();
        if pressure {
            self.busy = self.busy.saturating_add(1);
            self.used = now;
        }
        let elapsed = now.duration_since(self.since);
        if elapsed < SAMPLE {
            return;
        }
        let bytes = self.sockets().map(Connection::bytes).sum::<u64>();
        let rate =
            (bytes.saturating_sub(self.bytes) as u128 * 1000 / elapsed.as_millis().max(1)) as u64;
        self.measured_rate = Some(rate);
        let waits = self.sockets().map(Connection::wait_samples).sum::<u64>();
        let backlog = waits > self.wait_samples || self.sockets().any(|s| s.queued() > 0);
        self.wait_samples = waits;
        let no_gain = self.grew
            && lane == Lane::Data
            && self.busy > 0
            && (self
                .rate
                .is_some_and(|old| old > 0 && rate < old + old / 20)
                || (self.prior_control > 0
                    && control_p95 > self.prior_control + (self.prior_control / 4).max(2000)));
        if self.target > 1 && (no_gain || now.duration_since(self.used) >= IDLE) {
            self.target = if no_gain { self.target / 2 } else { 1 };
            self.grew = false;
            self.cooldown = now + SAMPLE * 3;
        } else if now >= self.cooldown
            && (backlog || lane == Lane::Data && bytes > self.bytes)
            && self.busy >= 3
            && self.target < lane.ceiling()
            && self.sockets().count() >= self.target
        {
            self.target = (self.target * 2).min(lane.ceiling());
            self.grew = true;
            self.prior_control = control_p95;
            self.cooldown = now + SAMPLE;
        } else {
            self.grew = false;
        }
        if self.busy > 0 {
            self.rate = Some(rate);
        }
        self.bytes = bytes;
        self.busy = 0;
        self.since = now;
        let routes = self.routes.as_deref();
        let mut preferred = self.sockets().filter(|c| preferred_path(c, routes)).count();
        let mut survivors = self.sockets().count();
        for slot in self.slots.iter_mut().rev() {
            if let Some(conn) = slot.as_ref().and_then(|s| s.handle.as_ref())
                && conn.in_flight() == 0
                && conn.queued() == 0
                && ((!preferred_path(conn, routes) && preferred > 0)
                    || (survivors > self.target && (preferred == 0 || survivors == preferred)))
            {
                preferred -= usize::from(preferred_path(conn, routes));
                conn.close();
                *slot = None;
                survivors -= 1;
            }
        }
    }
}

pub(crate) struct Pool {
    hosts: crate::cluster::hosts::Hosts,
    controls: std::sync::RwLock<Option<(i64, HashMap<Uuid, Endpoint>)>>,
    pub(super) revision: tokio::sync::watch::Sender<i64>,
    groups: Mutex<HashMap<PeerKey, Group>>,
    physical: [Arc<Semaphore>; 2],
    logical: [Arc<Semaphore>; 2],
    queues: [mpsc::Sender<Call>; 2],
    changed: Notify,
    dialing: Mutex<HashSet<PeerKey>>,
    handshakes: Arc<Semaphore>,
}

fn preferred_path(conn: &Connection, routes: Option<&[std::net::IpAddr]>) -> bool {
    match routes {
        Some(ips) => conn.remote_ip.is_some_and(|ip| ips.contains(&ip)),
        None => !conn.mapped,
    }
}

struct Dial<'a> {
    pool: &'a Pool,
    key: PeerKey,
}

impl Drop for Dial<'_> {
    fn drop(&mut self) {
        self.pool.dialing.lock().unwrap().remove(&self.key);
        self.pool.changed.notify_waiters();
    }
}

struct Reservation {
    pool: Arc<Pool>,
    key: PeerKey,
    index: usize,
    id: Uuid,
    capacity: Option<OwnedSemaphorePermit>,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut groups = self.pool.groups.lock().unwrap();
        if let Some(group) = groups.get_mut(&self.key) {
            let slot = &mut group.slots[self.index];
            if slot
                .as_ref()
                .is_some_and(|s| s.id == self.id && s.handle.is_none())
            {
                *slot = None;
            }
        }
        self.pool.changed.notify_waiters();
    }
}

impl Pool {
    pub(crate) fn uses_preferred_address(&self, connection: &Connection, url: &str) -> bool {
        if !connection.mapped && !self.hosts.has_entries() {
            return true;
        }
        directory::address(url).is_ok_and(|(host, _)| {
            preferred_path(connection, self.hosts.addresses(&host).as_deref())
        })
    }

    pub(super) fn control_streams(&self) -> Arc<Semaphore> {
        self.logical[Lane::Control.index()].clone()
    }
    pub(crate) fn new(
        budget: &Budget,
        hosts: &crate::cluster::hosts::Hosts,
        serves_control: bool,
    ) -> (Arc<Self>, Incoming) {
        let capacity = (budget.memory_bytes / (STREAMS as u64 * 256 * 1024 * 8)).max(2) as usize;
        let data_connections = capacity.min((budget.request_connections / 2).max(1));
        let data_streams = (budget.data_slots * 4).clamp(4, 128);
        let (control_connections, control_streams) = if serves_control {
            // Sessions, directory subscriptions and relay tunnels each hold a stream while idle.
            // Allow one 256 KiB receive window per 4 MiB of memory on the control lane.
            let windows = (budget.memory_bytes / (4 * 1024 * 1024)).max(2) as usize;
            (
                budget.request_connections.min(windows / 2),
                budget.request_connections.saturating_mul(2).min(windows),
            )
        } else {
            (data_connections, data_streams)
        };
        Self::with_hosts(
            [control_connections, data_connections],
            [control_streams, data_streams],
            hosts.clone(),
        )
    }

    pub(crate) fn bounded(connections: usize, streams: usize) -> (Arc<Self>, Incoming) {
        Self::with_hosts([connections; 2], [streams; 2], Default::default())
    }

    fn with_hosts(
        connections: [usize; 2],
        streams: [usize; 2],
        hosts: crate::cluster::hosts::Hosts,
    ) -> (Arc<Self>, Incoming) {
        let (control_tx, control) = mpsc::channel(streams[Lane::Control.index()]);
        let (data_tx, data) = mpsc::channel(streams[Lane::Data.index()]);
        let permits = |count| Arc::new(Semaphore::new(count));
        (
            Arc::new(Self {
                hosts,
                controls: Default::default(),
                revision: Default::default(),
                groups: Default::default(),
                physical: connections.map(permits),
                logical: streams.map(permits),
                queues: [control_tx, data_tx],
                changed: Notify::new(),
                dialing: Default::default(),
                handshakes: Arc::new(Semaphore::new(
                    connections[0].max(connections[1]).clamp(2, 64),
                )),
            }),
            Incoming { control, data },
        )
    }

    fn key(peer: &Certificate, lane: Lane) -> PeerKey {
        PeerKey {
            node: peer.claims.node_id,
            generation: peer.claims.credential_generation,
            lane: lane.index(),
        }
    }

    fn select(
        &self,
        peer: &Certificate,
        lane: Lane,
        pressure: bool,
    ) -> (Option<Connection>, usize, bool) {
        let mut groups = self.groups.lock().unwrap();
        let control_p95 = groups
            .get(&Self::key(peer, Lane::Control))
            .map_or(0, Group::p95);
        let Some(group) = groups.get_mut(&Self::key(peer, lane)) else {
            return (None, 1, true);
        };
        let threshold = if lane == Lane::Control { 4 } else { 2 };
        let saturated = group.sockets().all(|s| s.in_flight() >= threshold);
        group.sample(lane, pressure && saturated, control_p95);
        if pressure
            && lane == Lane::Control
            && group.target < lane.ceiling()
            && group.sockets().count() >= group.target
            && group.sockets().all(|c| c.in_flight() >= STREAMS - 1)
        {
            group.target = (group.target * 2).min(lane.ceiling());
        }
        let count = group.slots.iter().filter(|s| s.is_some()).count();
        (
            group
                .slots
                .iter()
                .filter_map(|s| s.as_ref()?.handle.as_ref())
                .min_by_key(|c| {
                    (
                        !preferred_path(c, group.routes.as_deref()),
                        c.mapped,
                        c.in_flight(),
                    )
                })
                .cloned(),
            group.target,
            count < group.target,
        )
    }

    fn reserve(
        self: &Arc<Self>,
        peer: &Certificate,
        lane: Lane,
        id: Uuid,
        target: usize,
        fixed: Option<usize>,
    ) -> Option<Reservation> {
        let capacity = self.physical[lane.index()]
            .clone()
            .try_acquire_owned()
            .ok()?;
        self.reserve_slot(peer, lane, id, target, fixed, capacity)
    }

    fn reserve_slot(
        self: &Arc<Self>,
        peer: &Certificate,
        lane: Lane,
        id: Uuid,
        target: usize,
        fixed: Option<usize>,
        capacity: OwnedSemaphorePermit,
    ) -> Option<Reservation> {
        let key = Self::key(peer, lane);
        let mut groups = self.groups.lock().unwrap();
        groups.retain(|_, g| {
            g.clean();
            g.slots.iter().any(Option::is_some)
        });
        if groups
            .keys()
            .any(|k| k.node == key.node && k.generation > key.generation)
        {
            return None;
        }
        groups.retain(|k, g| {
            if k.node == key.node && k.generation < key.generation {
                for conn in g.sockets() {
                    conn.close();
                }
                return false;
            }
            true
        });
        let group = groups.entry(key).or_insert_with(|| Group::new(lane));
        group.clean();
        let limit = target.max(group.target).clamp(1, lane.ceiling());
        let index = match fixed {
            Some(i) if i < lane.ceiling() && group.slots[i].is_none() => i,
            Some(_) => return None,
            None => group.slots.iter().take(limit).position(Option::is_none)?,
        };
        group.slots[index] = Some(Socket { id, handle: None });
        group.target = group.target.max((index + 1).next_power_of_two());
        Some(Reservation {
            pool: self.clone(),
            key,
            index,
            id,
            capacity: Some(capacity),
        })
    }

    async fn admit(
        self: &Arc<Self>,
        peer: &Certificate,
        lane: Lane,
        id: Uuid,
        started: Instant,
        target: usize,
        fixed: Option<usize>,
    ) -> Option<Reservation> {
        if let Some(reservation) = self.reserve(peer, lane, id, target, fixed) {
            return Some(reservation);
        }
        // A restarted peer can lose its socket without delivering a FIN. Traffic on
        // the old socket lets TCP discover the disconnect before we retry admission.
        let old = {
            let groups = self.groups.lock().unwrap();
            let group = groups.get(&Self::key(peer, lane))?;
            let limit = target.max(group.target).clamp(1, lane.ceiling());
            let slots = match fixed {
                Some(i) => std::slice::from_ref(group.slots.get(i)?),
                None => &group.slots[..limit],
            };
            if slots.iter().any(Option::is_none) {
                return None;
            }
            slots
                .iter()
                .filter_map(|s| s.as_ref()?.handle.as_ref())
                // Crossed dials can install a healthy socket during this handshake.
                .find(|c| c.established < started && c.in_flight() == 0 && c.queued() == 0)
                .cloned()
        }?;
        let ping = crate::rpc::wire::NodeEcho {
            nonce: id.as_u64_pair().0,
        };
        timeout(Duration::from_secs(1), async {
            if super::control::unary::<_, crate::rpc::wire::NodeEcho>(
                &old,
                crate::rpc::wire::NodeMethod::NodeTransportEcho,
                &ping,
            )
            .await
            .is_ok()
            {
                return self.reserve(peer, lane, id, target, fixed);
            }
            // A failed stream can wake before the driver drops the physical permit.
            old.closed().await;
            let capacity = self.physical[lane.index()]
                .clone()
                .acquire_owned()
                .await
                .ok()?;
            self.reserve_slot(peer, lane, id, target, fixed, capacity)
        })
        .await
        .ok()
        .flatten()
    }

    pub(crate) async fn attach(
        self: &Arc<Self>,
        link: Link,
        local: &IdentityFile,
        initiated: bool,
        target: usize,
    ) -> Result<Option<Connection>> {
        timeout(
            Duration::from_secs(5),
            self.attach_at(link, local, initiated, target, None, None),
        )
        .await
        .context("node pool admission timed out")?
    }

    async fn attach_at(
        self: &Arc<Self>,
        mut link: Link,
        local: &IdentityFile,
        initiated: bool,
        target: usize,
        address: Option<&str>,
        revision: Option<i64>,
    ) -> Result<Option<Connection>> {
        let peer = link.peer.clone();
        let lane = link.lane;
        let mine = &local.certificate.claims;
        ensure!(
            link.pooled && peer.claims.node_id != mine.node_id,
            "invalid pooled peer identity"
        );
        let rank = |c: &crate::cluster::certificate::Claims| (c.role != "worker", c.node_id);
        let coordinator = rank(mine) < rank(&peer.claims);
        let mut buf = [0u8; 2];
        let mut reserved = if coordinator {
            ensure!(
                link.reader.read(&mut buf).await? == 1,
                "missing node pool demand"
            );
            let requested = usize::from(buf[0]);
            ensure!(
                requested.is_power_of_two() && requested <= lane.ceiling(),
                "invalid node pool size"
            );
            let reserved = self
                .admit(
                    &peer,
                    lane,
                    link.connection,
                    link.started,
                    target.max(requested),
                    None,
                )
                .await;
            let slot = reserved.as_ref().map_or(REFUSED, |r| r.index as u8);
            link.writer.write(&[slot]).await?;
            if reserved.is_none() {
                return Ok(None);
            }
            ensure!(
                link.reader.read(&mut buf).await? == 1 && buf[0] == 1,
                "peer did not reserve socket"
            );
            reserved.unwrap()
        } else {
            link.writer.write(&[target as u8]).await?;
            ensure!(
                link.reader.read(&mut buf).await? == 1,
                "missing node pool slot"
            );
            if buf[0] == REFUSED {
                return Ok(None);
            }
            let index = usize::from(buf[0]);
            let reserved = self
                .admit(
                    &peer,
                    lane,
                    link.connection,
                    link.started,
                    target,
                    Some(index),
                )
                .await;
            link.writer.write(&[u8::from(reserved.is_some())]).await?;
            reserved.context("cannot admit node pool socket")?
        };
        let (handle, mut inbound) = Connection::with_budget(
            link,
            initiated,
            STREAMS,
            self.logical[lane.index()].clone(),
            reserved.capacity.take(),
        );
        {
            let controls = self.controls.read().unwrap();
            ensure!(
                revision.is_none_or(|r| controls.as_ref().map_or(0, |c| c.0) == r),
                "node directory changed during connection setup"
            );
            // A relay registers and reports its drain over this upstream connection.
            // The full control has already checked its identity against the database.
            let upstream = !initiated && mine.role == "control" && peer.claims.role == "relay";
            ensure!(
                upstream || Self::control_allowed(controls.as_ref(), &peer, address),
                "peer endpoint changed during admission"
            );
            let mut groups = self.groups.lock().unwrap();
            let group = groups
                .get_mut(&reserved.key)
                .context("peer left during admission")?;
            let slot = group.slots[reserved.index]
                .as_mut()
                .context("node socket reservation expired")?;
            ensure!(slot.id == reserved.id, "node socket reservation changed");
            slot.handle = Some(handle.clone());
        }
        self.changed.notify_waiters();
        let queue = self.queues[lane.index()].clone();
        tokio::spawn(async move {
            while let Some(stream) = inbound.recv().await {
                if queue
                    .send(Call {
                        peer: peer.clone(),
                        lane,
                        stream,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
        Ok(Some(handle))
    }

    pub(crate) async fn connection(
        self: &Arc<Self>,
        file: &IdentityFile,
        endpoint: &Endpoint,
        lane: Lane,
    ) -> Result<Connection> {
        self.connection_at(file, endpoint, lane, None).await
    }

    pub(crate) fn warm_data(self: &Arc<Self>, file: &IdentityFile, endpoint: &Endpoint) {
        if file.certificate.claims.role == "relay"
            || self
                .established(&endpoint.certificate, Lane::Data)
                .is_some()
        {
            return;
        }
        let (pool, file, endpoint) = (self.clone(), file.clone(), endpoint.clone());
        tokio::spawn(async move {
            let _ = pool.connection(&file, &endpoint, Lane::Data).await;
        });
    }

    pub(super) async fn connection_at(
        self: &Arc<Self>,
        file: &IdentityFile,
        endpoint: &Endpoint,
        lane: Lane,
        revision: Option<i64>,
    ) -> Result<Connection> {
        let started = Instant::now();
        ensure!(
            Self::control_allowed(
                self.controls.read().unwrap().as_ref(),
                &endpoint.certificate,
                Some(&endpoint.url)
            ),
            "control endpoint is withdrawn"
        );
        let changed = self.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let key = Self::key(&endpoint.certificate, lane);
        let (mut current, mut target, mut expand) = self.select(&endpoint.certificate, lane, true);
        let mut improve = false;
        if self.hosts.has_entries() || current.as_ref().is_some_and(|c| c.mapped) {
            let (host, port) = directory::address(&endpoint.url)?;
            let addresses = self.hosts.addresses(&host);
            if let Some(group) = self.groups.lock().unwrap().get_mut(&key) {
                if group.routes != addresses {
                    group.routes = addresses.clone();
                    group.retry_route = Instant::now();
                }
                current = group
                    .sockets()
                    .min_by_key(|c| {
                        (
                            !preferred_path(c, addresses.as_deref()),
                            c.mapped,
                            c.in_flight(),
                        )
                    })
                    .cloned();
                improve = current
                    .as_ref()
                    .is_some_and(|c| !preferred_path(c, addresses.as_deref()))
                    && Instant::now() >= group.retry_route
                    && addresses.as_ref().is_none_or(|ips| {
                        ips.iter()
                            .any(|ip| self.hosts.available((*ip, port).into()))
                    });
                if improve {
                    group.retry_route = Instant::now() + Duration::from_secs(5);
                    target = (group.slots.iter().flatten().count() + 1)
                        .next_power_of_two()
                        .min(lane.ceiling());
                    expand = true;
                }
            }
        }
        if !expand && let Some(conn) = &current {
            return Ok(conn.clone());
        }
        if !self.dialing.lock().unwrap().insert(key) {
            if let Some(conn) = current {
                return Ok(conn);
            }
            let wait = async {
                loop {
                    if let Some(conn) = self.select(&endpoint.certificate, lane, false).0 {
                        return Ok(conn);
                    }
                    if !self.dialing.lock().unwrap().contains(&key) {
                        anyhow::bail!("node dial ended");
                    }
                    changed.as_mut().await;
                    changed.set(self.changed.notified());
                    changed.as_mut().enable();
                }
            };
            return timeout(Duration::from_secs(7), wait)
                .await
                .context("node dial admission timed out")?;
        }
        let _dial = Dial { pool: self, key };
        let mut mapped_handshake_failed = false;
        let connect = async {
            let _handshake = self
                .handshakes
                .clone()
                .try_acquire_owned()
                .context("node handshake budget is full")?;
            let (host, port) = directory::address(&endpoint.url)?;
            let (tcp, mapped) = self.hosts.dial(&host, port).await?;
            if improve
                && !mapped
                && self.hosts.addresses(&host).is_some()
                && current.as_ref().is_some_and(|c| !c.mapped)
            {
                return Ok(current.clone());
            }
            let mut link = noise::connect_pool(tcp, file, &endpoint.certificate, lane)
                .await
                .inspect_err(|_| mapped_handshake_failed = mapped)?;
            link.started = started;
            link.mapped = mapped;
            self.attach_at(link, file, true, target, Some(&endpoint.url), revision)
                .await
        };
        match timeout(Duration::from_secs(6), connect).await {
            Ok(Ok(Some(new))) => Ok(new),
            Ok(Err(error)) if mapped_handshake_failed => Err(error),
            result => {
                if let Some(conn) = self
                    .select(&endpoint.certificate, lane, false)
                    .0
                    .or(current)
                {
                    return Ok(conn);
                }
                if let Ok(Err(e)) = result {
                    return Err(e);
                }
                let _ = timeout(Duration::from_millis(200), changed).await;
                self.select(&endpoint.certificate, lane, false)
                    .0
                    .context("node pool admission unavailable")
            }
        }
    }

    fn control_allowed(
        controls: Option<&(i64, HashMap<Uuid, Endpoint>)>,
        peer: &Certificate,
        address: Option<&str>,
    ) -> bool {
        if peer.claims.role != "control" && peer.claims.role != "relay" {
            return true;
        }
        controls.is_none_or(|(_, set)| {
            set.get(&peer.claims.node_id).is_some_and(|active| {
                active.certificate == *peer && address.is_none_or(|a| a == active.url)
            })
        })
    }

    pub(crate) fn publish_controls(&self, revision: i64, endpoints: &[Endpoint]) {
        let mut known = self.controls.write().unwrap();
        if known
            .as_ref()
            .is_some_and(|(current, _)| *current >= revision)
        {
            return;
        }
        let next: HashMap<_, _> = endpoints
            .iter()
            .map(|e| (e.certificate.claims.node_id, e.clone()))
            .collect();
        if let Some((_, old)) = known.as_ref() {
            let mut groups = self.groups.lock().unwrap();
            for (id, prior) in old {
                let new = next.get(id);
                if new.is_some_and(|e| e.certificate == prior.certificate && e.url == prior.url) {
                    continue;
                }
                for lane in [Lane::Control, Lane::Data] {
                    if let Some(group) = groups.remove(&Self::key(&prior.certificate, lane)) {
                        for conn in group.sockets() {
                            if new.is_some_and(|e| e.certificate == prior.certificate) {
                                conn.drain();
                            } else {
                                conn.close();
                            }
                        }
                    }
                }
            }
        }
        *known = Some((revision, next));
        self.revision.send_replace(revision);
        self.changed.notify_waiters();
    }

    pub(crate) fn probe(&self, peer: &Certificate, elapsed: Duration) {
        if let Some(group) = self
            .groups
            .lock()
            .unwrap()
            .get_mut(&Self::key(peer, Lane::Control))
        {
            if group.probes.len() == 32 {
                group.probes.pop_front();
            }
            group
                .probes
                .push_back(elapsed.as_micros().min(u128::from(u64::MAX)) as u64);
        }
    }

    pub(crate) fn statistics(&self) -> crate::model::node::NodePools {
        use crate::model::node::{NodeLane, NodePools};
        use std::cmp::Reverse;
        // The full report shares a 30 KiB envelope with runtime and cache metrics.
        const MAX_REPORTED_LANES: usize = 24;
        let groups = self.groups.lock().unwrap();
        let mut active: Vec<_> = groups.iter().collect();
        active.sort_unstable_by_key(|(key, g)| {
            (
                Reverse(g.sockets().map(Connection::in_flight).sum::<usize>()),
                Reverse(g.used),
                key.node,
                key.lane,
            )
        });
        let total = active.len();
        let connections = active
            .into_iter()
            .take(MAX_REPORTED_LANES)
            .map(|(key, g)| {
                let (wait, opens) = g
                    .sockets()
                    .map(Connection::open_wait)
                    .fold((0u64, 0u64), |(sum, n), (t, c)| {
                        (sum.saturating_add(t), n.saturating_add(c))
                    });
                let (sent, received) = g
                    .sockets()
                    .map(Connection::ciphertext_bytes)
                    .fold((0u64, 0u64), |(tx, rx), (s, r)| {
                        (tx.saturating_add(s), rx.saturating_add(r))
                    });
                NodeLane {
                    node_id: key.node,
                    generation: key.generation,
                    lane: if key.lane == 0 { "control" } else { "data" }.into(),
                    connections: g.sockets().filter(|s| !s.is_closed()).count(),
                    target: g.target,
                    in_flight: g.sockets().map(Connection::in_flight).sum(),
                    queued: g.sockets().map(Connection::queued).sum(),
                    mean_open_wait_us: wait.checked_div(opens),
                    bytes_per_second: g.measured_rate,
                    ciphertext_sent_bytes: sent,
                    ciphertext_received_bytes: received,
                    rtt_p95_us: (!g.probes.is_empty()).then(|| g.p95()),
                    congestion: g
                        .sockets()
                        .filter_map(|s| s.congestion.clone())
                        .collect::<std::collections::BTreeSet<_>>()
                        .into_iter()
                        .collect(),
                }
            })
            .collect();
        NodePools { total, connections }
    }

    pub(crate) fn retire(&self, peer: &Certificate) {
        self.retire_endpoint(peer, false);
    }

    pub(super) fn retire_endpoint(&self, peer: &Certificate, drain: bool) {
        let mut groups = self.groups.lock().unwrap();
        for lane in [Lane::Control, Lane::Data] {
            if let Some(group) = groups.remove(&Self::key(peer, lane)) {
                for conn in group.sockets() {
                    if drain {
                        conn.drain();
                    } else {
                        conn.close();
                    }
                }
            }
        }
        self.changed.notify_waiters();
    }

    pub(crate) fn established(&self, peer: &Certificate, lane: Lane) -> Option<Connection> {
        self.select(peer, lane, false).0
    }

    pub(crate) fn maintain(&self) {
        let mut groups = self.groups.lock().unwrap();
        groups.retain(|key, group| {
            group.sample(
                if key.lane == 0 {
                    Lane::Control
                } else {
                    Lane::Data
                },
                false,
                0,
            );
            group.slots.iter().any(Option::is_some)
        });
    }
}

#[cfg(test)]
#[path = "../../../tests/rpc/native_pool.rs"]
mod tests;
