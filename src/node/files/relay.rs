use super::{Cache, NodeContext, RawFile};
use crate::storage::relay::cache::Source;
use anyhow::{Result, ensure};
use bytes::Bytes;
use md5::{Digest, Md5};
use std::sync::{Arc, atomic::Ordering};
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
    sync::mpsc,
};
use uuid::Uuid;

use crate::model::{node_work::CachedUpload, raw::RawSource};
use std::{
    collections::VecDeque,
    sync::Mutex,
    time::{Duration, Instant},
};

pub(super) struct Offers {
    entries: Mutex<VecDeque<(CachedUpload, Instant, Instant)>>,
    pins: Arc<
        Mutex<std::collections::HashMap<Uuid, (Arc<crate::storage::cache::CachePin>, Instant)>>,
    >,
}

impl Default for Offers {
    fn default() -> Self {
        Self {
            entries: Default::default(),
            pins: Default::default(),
        }
    }
}
impl Offers {
    pub(super) fn add(&self, source: &RawSource) -> bool {
        if !source.pending_upload {
            return false;
        }
        let Some(digest) = source.digest.as_deref().and_then(|d| d.try_into().ok()) else {
            return false;
        };
        let offer = CachedUpload {
            source: source.id,
            location: source.location_id,
            digest,
        };
        let now = Instant::now();
        let mut offers = self.entries.lock().unwrap();
        if offers.iter().any(|(o, _, _)| o.location == offer.location) {
            return false;
        }
        if offers.len() == 64 {
            offers.pop_front();
        }
        offers.push_back((offer, now, now));
        true
    }

    pub(in crate::node) fn remove(&self, location: Uuid) -> bool {
        self.pins.lock().unwrap().remove(&location);
        let mut offers = self.entries.lock().unwrap();
        offers.retain(|(entry, _, _)| entry.location != location);
        let now = Instant::now();
        offers.iter().any(|(_, _, next)| *next <= now)
    }

    fn next(&self) -> Option<CachedUpload> {
        let now = Instant::now();
        let mut offers = self.entries.lock().unwrap();
        offers.retain(|(_, at, _)| now.duration_since(*at) < Duration::from_secs(900));
        let index = offers.iter().position(|(_, _, next)| *next <= now)?;
        let (offer, at, _) = offers.remove(index)?;
        offers.push_back((offer.clone(), at, now + Duration::from_secs(2)));
        Some(offer)
    }
}

impl NodeContext {
    fn relay_files(&self) -> Option<Arc<Cache>> {
        self.body.lock().unwrap().as_ref().map(|b| b.files.clone())
    }

    pub(crate) async fn cached_upload(&self, source: &Source, length: u64) -> Option<RawFile> {
        let cache = self.relay_files()?;
        if let Some(file) = cache.raw(&source.raw).await {
            return Some(file);
        }
        if length >= source.raw.size as u64 {
            return None;
        }
        let end = source.start.checked_add(length)?;
        cache
            .partial_with(&source.raw, source.policy)
            .await?
            .verified_range(source.start..end)
            .await
    }

    pub(crate) async fn reject_cached_upload(&self, id: Uuid) {
        if let Some(cache) = self.relay_files() {
            cache.reject(id).await;
        }
    }

    pub(in crate::node) async fn offer_cached_upload(
        &self,
    ) -> Option<(CachedUpload, Arc<crate::storage::cache::CachePin>)> {
        let cache = self.relay_files()?;
        let offer = cache.offers.next()?;
        let Some((pin, crate::storage::cache::CacheFile::Raw)) =
            cache.files().pin(offer.location).await
        else {
            if cache.offers.remove(offer.location) {
                self.upload_work.notify_one();
            }
            return None;
        };
        // Keep the verified file available until control has had time to switch the owner.
        let pin = Arc::new(pin);
        let pins = &cache.offers.pins;
        let deadline = Instant::now() + Duration::from_secs(18);
        let mut held = pins.lock().unwrap();
        if let Some((existing, until)) = held.get_mut(&offer.location) {
            *until = deadline;
            return Some((offer, existing.clone()));
        }
        if held.len() >= 4 {
            return None;
        }
        let location = offer.location;
        held.insert(location, (pin.clone(), deadline));
        let pins = Arc::clone(pins);
        tokio::spawn(async move {
            let mut next = deadline;
            loop {
                tokio::time::sleep_until(next.into()).await;
                let mut held = pins.lock().unwrap();
                match held.get(&location) {
                    Some((_, until)) if *until > Instant::now() => next = *until,
                    _ => {
                        held.remove(&location);
                        break;
                    }
                }
            }
        });
        Some((offer, pin))
    }

    pub(crate) fn capture_upload(&self, source: Source, bytes: u64) -> Option<mpsc::Sender<Bytes>> {
        let cache = self.relay_files()?;
        let (send, input) = mpsc::channel(32);
        tokio::spawn(async move {
            if let Err(error) = cache.capture_upload(source, bytes, input).await {
                tracing::debug!(%error, "skipped relay cache fill");
            }
        });
        Some(send)
    }
}

impl Cache {
    async fn capture_upload(
        self: &Arc<Self>,
        source: Source,
        bytes: u64,
        mut input: mpsc::Receiver<Bytes>,
    ) -> Result<()> {
        let whole = source.start == 0 && bytes == source.raw.size as u64;
        let id = if whole {
            source.raw.location_id
        } else {
            Uuid::new_v4()
        };
        let policy = self.cache_policy(source.policy);
        let Some(mut write) = self.begin_raw_with(id, bytes, policy).await? else {
            return Ok(());
        };
        let mut md5 = Md5::new();
        let mut size = 0u64;
        {
            let mut buffer = tokio::io::BufWriter::with_capacity(256 * 1024, &mut write);
            while let Some(data) = input.recv().await {
                size += data.len() as u64;
                ensure!(size <= bytes, "relay cache length changed");
                md5.update(&data);
                buffer.write_all(&data).await?;
            }
            buffer.flush().await?;
        }
        if size != bytes {
            return Ok(());
        }
        ensure!(
            <[u8; 16]>::from(md5.finalize()) == source.md5,
            "relay cache checksum differs"
        );
        if whole {
            if let Some(ready) = self.prepare_raw(write, &source.raw) {
                let _ = ready.send(());
            }
        } else if let Some(partial) = self.partial_with(&source.raw, source.policy).await {
            let epoch = write.epoch;
            let file = write.file.as_mut().unwrap();
            file.rewind().await?;
            let mut buf = vec![0; 1024 * 1024];
            let mut at = 0;
            while at < bytes && self.epoch.load(Ordering::Acquire) == epoch {
                let n = (bytes - at).min(buf.len() as u64) as usize;
                file.read_exact(&mut buf[..n]).await?;
                partial.retain_part(source.start + at, &buf[..n]).await?;
                at += n as u64;
            }
        }
        Ok(())
    }
}
