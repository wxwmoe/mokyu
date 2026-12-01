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
    net::TcpStream,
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
        for slot in self.slots.iter_mut().skip(self.target) {
            if let Some(conn) = slot.as_ref().and_then(|s| s.handle.as_ref())
                && conn.in_flight() == 0
            {
                conn.close();
                *slot = None;
            }
        }
    }
}

pub(crate) struct Pool {
    groups: Mutex<HashMap<PeerKey, Group>>,
    physical: [Arc<Semaphore>; 2],
    logical: [Arc<Semaphore>; 2],
    queues: [mpsc::Sender<Call>; 2],
    changed: Notify,
    dialing: Mutex<HashSet<PeerKey>>,
    handshakes: Arc<Semaphore>,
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
    pub(crate) fn new(budget: &Budget) -> (Arc<Self>, Incoming) {
        let capacity = (budget.memory_bytes / (STREAMS as u64 * 256 * 1024 * 8)).max(2) as usize;
        let per_lane = capacity.min((budget.request_connections / 2).max(1));
        Self::bounded(per_lane, (budget.data_slots * 4).clamp(4, 128))
    }

    pub(crate) fn bounded(connections: usize, streams: usize) -> (Arc<Self>, Incoming) {
        let (control_tx, control) = mpsc::channel(streams);
        let (data_tx, data) = mpsc::channel(streams);
        let permits = |count| std::array::from_fn(|_| Arc::new(Semaphore::new(count)));
        (
            Arc::new(Self {
                groups: Default::default(),
                physical: permits(connections),
                logical: permits(streams),
                queues: [control_tx, data_tx],
                changed: Notify::new(),
                dialing: Default::default(),
                handshakes: Arc::new(Semaphore::new(connections.clamp(2, 64))),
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
        let count = group.slots.iter().filter(|s| s.is_some()).count();
        (
            group
                .slots
                .iter()
                .take(group.target)
                .filter_map(|s| s.as_ref()?.handle.as_ref())
                .min_by_key(|c| c.in_flight())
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

    pub(crate) async fn attach(
        self: &Arc<Self>,
        link: Link,
        local: &IdentityFile,
        initiated: bool,
        target: usize,
    ) -> Result<Option<Connection>> {
        timeout(
            Duration::from_secs(5),
            self.exchange(link, local, initiated, target),
        )
        .await
        .context("node pool admission timed out")?
    }

    async fn exchange(
        self: &Arc<Self>,
        mut link: Link,
        local: &IdentityFile,
        initiated: bool,
        target: usize,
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
            let reserved = self.reserve(&peer, lane, link.connection, target.max(requested), None);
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
            let reserved = self.reserve(&peer, lane, link.connection, target, Some(index));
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
        let changed = self.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let (current, target, expand) = self.select(&endpoint.certificate, lane, true);
        if !expand && let Some(conn) = &current {
            return Ok(conn.clone());
        }
        let key = Self::key(&endpoint.certificate, lane);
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
        let connect = async {
            let _handshake = self
                .handshakes
                .clone()
                .try_acquire_owned()
                .context("node handshake budget is full")?;
            let (host, port) = directory::address(&endpoint.url)?;
            let tcp = TcpStream::connect((host.as_str(), port)).await?;
            let link = noise::connect_pool(tcp, file, &endpoint.certificate, lane).await?;
            self.attach(link, file, true, target).await
        };
        match timeout(Duration::from_secs(6), connect).await {
            Ok(Ok(Some(new))) => Ok(new),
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
        let mut groups = self.groups.lock().unwrap();
        for lane in [Lane::Control, Lane::Data] {
            if let Some(group) = groups.remove(&Self::key(peer, lane)) {
                for conn in group.sockets() {
                    conn.close();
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
