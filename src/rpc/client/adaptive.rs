use super::{Peer, Reason, wire::NodeMethod};
use std::{collections::VecDeque, sync::Arc, time::Duration};
use tokio::time::Instant;
use uuid::Uuid;

const FRESH: Duration = Duration::from_secs(180);
const HISTORY: Duration = Duration::from_secs(600);
const HOLD: Duration = Duration::from_secs(30);
const EXPLORE_EVERY: u32 = 12;
const RECHECK_EVERY: u32 = 32;
const SLOW_MS: u64 = 30;

pub(super) fn index(method: NodeMethod) -> Option<usize> {
    match method {
        NodeMethod::NodeReadsOpenRead => Some(0),
        NodeMethod::NodeWritesPublishWrite => Some(1),
        _ => None,
    }
}

#[derive(Default)]
pub(super) struct Samples(VecDeque<(Instant, u64)>);

impl Samples {
    pub(super) fn record(&mut self, at: Instant, elapsed: Duration) {
        if self.0.back().is_some_and(|(last, _)| at - *last > FRESH) {
            self.0.clear();
        }
        if self.0.len() == 6 {
            self.0.pop_front();
        }
        self.0.push_back((at, elapsed.as_millis() as u64));
    }

    fn latest(&self, now: Instant) -> Option<u64> {
        self.0
            .back()
            .filter(|(last, _)| now - *last <= FRESH)
            .map(|(_, ms)| *ms)
    }

    fn windows(&self, now: Instant) -> Option<[u64; 2]> {
        if self.0.len() < 6 || now - self.0[0].0 > HISTORY || self.latest(now).is_none() {
            return None;
        }
        let median = |i: usize| {
            let mut v = [self.0[i].1, self.0[i + 1].1, self.0[i + 2].1];
            v.sort_unstable();
            v[1]
        };
        Some([median(0), median(3)])
    }
}

#[derive(Default)]
pub(super) struct Preference {
    remote: Option<(Uuid, Instant)>,
    until_sample: u32,
    sample_cursor: usize,
}

impl Preference {
    pub(super) fn choose<'a>(
        &mut self,
        peers: &[&'a Arc<Peer>],
        region: &str,
        method: usize,
        now: Instant,
    ) -> Option<(&'a Arc<Peer>, Reason)> {
        let local = |p: &&Arc<Peer>| p.endpoint.region.as_deref() == Some(region);
        let remotes = || peers.iter().copied().filter(|p| !local(p));
        let locals = || peers.iter().copied().filter(local);
        if remotes().next().is_none() || locals().next().is_none() {
            return None;
        }

        let mut best_local = [u64::MAX; 2];
        let mut all_local_measured = true;
        let mut latest_local = None;
        for peer in locals() {
            let samples = peer.samples.lock().unwrap();
            if let Some(ms) = samples[method].latest(now) {
                latest_local = Some(latest_local.map_or(ms, |fastest: u64| fastest.min(ms)));
            }
            let Some(pair) = samples[method].windows(now) else {
                all_local_measured = false;
                continue;
            };
            for i in 0..2 {
                best_local[i] = best_local[i].min(pair[i]);
            }
        }
        let score = |p: &Peer| p.samples.lock().unwrap()[method].windows(now);
        let faster = |remote: [u64; 2]| {
            (0..2).all(|i| remote[i] + 15 <= best_local[i] && remote[i] * 4 <= best_local[i] * 3)
        };
        let competitive = |local: u64, remote: u64| local <= remote + 5 || local * 9 <= remote * 10;
        let selected = self.remote.and_then(|(id, since)| {
            remotes().find(|p| p.address == id).filter(|p| {
                score(p).is_some_and(|remote| {
                    let local_recovered = best_local[0] != u64::MAX
                        && (0..2).all(|i| competitive(best_local[i], remote[i]));
                    now - since < HOLD || !local_recovered
                })
            })
        });
        // Starting a detour requires a comparison with every healthy local.
        // While the detour is in use, sparse local rechecks may be too old to compare.
        if selected.is_none() && !all_local_measured {
            self.remote = None;
            return None;
        }
        let selected = selected.or_else(|| {
            remotes()
                .filter_map(|p| score(p).filter(|r| faster(*r)).map(|r| (p, r[0] + r[1])))
                .min_by_key(|(p, cost)| (*cost, p.address))
                .map(|(p, _)| p)
        });
        if selected.map(|p| p.address) != self.remote.map(|(id, _)| id) {
            self.remote = selected.map(|p| (p.address, now));
        }
        if selected.is_none() && best_local.iter().any(|&ms| ms < SLOW_MS) {
            return None;
        }
        let confirming_return = selected
            .and_then(|p| score(p))
            .is_some_and(|remote| latest_local.is_some_and(|local| competitive(local, remote[1])));
        let interval = if selected.is_some() && !confirming_return {
            RECHECK_EVERY
        } else {
            EXPLORE_EVERY
        };
        self.until_sample = self.until_sample.min(interval - 1);
        if self.until_sample == 0 {
            let peer = if selected.is_some() {
                locals().nth(self.sample_cursor % locals().count())
            } else {
                remotes().nth(self.sample_cursor % remotes().count())
            };
            self.until_sample = interval - 1;
            self.sample_cursor = self.sample_cursor.wrapping_add(1);
            return peer.map(|p| (p, Reason::Sampling));
        }
        self.until_sample -= 1;
        selected.map(|p| (p, Reason::Measured))
    }
}
