use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(super) struct Admission {
    slots: Arc<Semaphore>,
    outstanding: AtomicU64,
    rate: Mutex<Option<(Instant, u64)>>,
}

pub(super) struct Transfer {
    _slot: OwnedSemaphorePermit,
    admission: Arc<Admission>,
    bytes: u64,
}

impl Admission {
    pub(super) fn new(slots: usize) -> Arc<Self> {
        Arc::new(Self {
            slots: Arc::new(Semaphore::new(slots)),
            outstanding: AtomicU64::new(0),
            rate: Default::default(),
        })
    }

    pub(super) fn outstanding(&self) -> u64 {
        self.outstanding.load(Ordering::Relaxed)
    }

    pub(super) fn reserve(self: &Arc<Self>, bytes: u64) -> Option<Transfer> {
        let slot = self.slots.clone().try_acquire_owned().ok()?;
        // Admit one large body even on a slow link. Subsequent bodies share two seconds of measured capacity.
        let window = self
            .rate
            .lock()
            .unwrap()
            .filter(|(at, _)| at.elapsed() < Duration::from_secs(30))
            .map_or(u64::MAX, |(_, rate)| rate.saturating_mul(2));
        self.outstanding
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                let total = current.checked_add(bytes)?;
                (current == 0 || bytes == 0 || total <= window).then_some(total)
            })
            .ok()?;
        Some(Transfer {
            _slot: slot,
            admission: self.clone(),
            bytes,
        })
    }

    pub(super) fn observe(&self, bytes: u64, elapsed: Duration) {
        if bytes < 256 * 1024 || elapsed < Duration::from_millis(5) {
            return;
        }
        let sample = (bytes as f64 / elapsed.as_secs_f64()) as u64;
        let mut rate = self.rate.lock().unwrap();
        let next = rate
            .filter(|(at, _)| at.elapsed() < Duration::from_secs(30))
            .map_or(sample, |(_, old)| {
                old.saturating_mul(3).saturating_add(sample) / 4
            });
        *rate = Some((Instant::now(), next));
    }
}

impl Drop for Transfer {
    fn drop(&mut self) {
        self.admission
            .outstanding
            .fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slow_egress_limits_concurrent_bytes_until_release() {
        let admission = Admission::new(3);
        let mib = 1024 * 1024;
        admission.observe(mib, Duration::from_secs(1));
        let large = admission.reserve(8 * mib).unwrap();
        assert!(admission.reserve(mib).is_none());
        let control = admission.reserve(0).unwrap();
        assert_eq!(admission.outstanding(), 8 * mib);
        drop(large);
        let a = admission.reserve(mib).unwrap();
        let b = admission.reserve(mib).unwrap();
        assert!(admission.reserve(0).is_none());
        drop((a, b, control));
        assert_eq!(admission.outstanding(), 0);
        *admission.rate.lock().unwrap() = Some((Instant::now() - Duration::from_secs(31), 1));
        let first = admission.reserve(8 * mib).unwrap();
        assert!(admission.reserve(8 * mib).is_some());
        drop(first);
    }
}
