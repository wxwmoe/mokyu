use crate::model::journal::record::Reference;
use anyhow::Result;
use bytes::Bytes;
use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
    ops::Range,
    rc::{Rc, Weak},
};
use tokio::sync::OnceCell;
use uuid::Uuid;

// Material identities are unique within the recovery point held by one Reader.
type Cell = Rc<OnceCell<Bytes>>;
type PackRange = (Uuid, u64, u64);
const MAX_ENTRIES: usize = 64;
struct Entry {
    key: Reference,
    bytes: usize,
    cell: Cell,
}

#[derive(Default)]
pub(super) struct ChunkCache {
    limit: usize,
    entries: RefCell<VecDeque<Entry>>,
    recent: RefCell<VecDeque<Reference>>,
    ranges: RefCell<BTreeMap<PackRange, Weak<OnceCell<Bytes>>>>,
}

impl ChunkCache {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            limit,
            ..Default::default()
        }
    }

    pub(super) fn ready(&self, key: Reference) -> bool {
        self.entries
            .borrow()
            .iter()
            .any(|e| e.key == key && e.cell.get().is_some())
    }

    fn reserve(&self, key: Reference, bytes: usize) -> Option<(Cell, bool)> {
        if bytes == 0 || bytes > self.limit {
            return None;
        }
        let mut entries = self.entries.borrow_mut();
        if let Some(entry) = entries.iter().find(|e| e.key == key) {
            return Some((entry.cell.clone(), false));
        }
        let mut used: usize = entries.iter().map(|entry| entry.bytes).sum();
        while entries.len() >= MAX_ENTRIES || used + bytes > self.limit {
            let pos = entries
                .iter()
                .position(|e| Rc::strong_count(&e.cell) == 1)?;
            used -= entries.remove(pos)?.bytes;
        }
        let cell = Rc::new(OnceCell::new());
        entries.push_back(Entry {
            key,
            bytes,
            cell: cell.clone(),
        });
        let mut recent = self.recent.borrow_mut();
        let cold = !recent.contains(&key);
        if cold {
            if recent.len() == MAX_ENTRIES {
                recent.pop_front();
            }
            recent.push_back(key);
        }
        Some((cell, cold))
    }

    pub(super) async fn pack_range<F, Fut>(
        &self,
        pack: Uuid,
        range: &Range<u64>,
        load: F,
    ) -> Result<Bytes>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Bytes>>,
    {
        if self.limit == 0 {
            return load().await;
        }
        let key = (pack, range.start, range.end);
        let cell = {
            let mut ranges = self.ranges.borrow_mut();
            if let Some(active) = ranges.get(&key).and_then(Weak::upgrade) {
                Some(active)
            } else {
                if ranges.len() == MAX_ENTRIES {
                    ranges.retain(|_, cell| cell.strong_count() > 0);
                }
                (ranges.len() < MAX_ENTRIES).then(|| {
                    // The active readers already budgeted this range. Drop its body with them.
                    let cell = Rc::new(OnceCell::new());
                    ranges.insert(key, Rc::downgrade(&cell));
                    cell
                })
            }
        };
        match cell {
            Some(cell) => cell.get_or_try_init(load).await.cloned(),
            None => load().await,
        }
    }

    pub(super) async fn read<F, Fut>(&self, key: Reference, bytes: usize, load: F) -> Result<Bytes>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Bytes>>,
    {
        let Some((cell, cold)) = self.reserve(key, bytes) else {
            return load().await;
        };
        let body = cell
            .get_or_try_init(|| async {
                let body = load().await?;
                anyhow::ensure!(body.len() == bytes, "decoded chunk length changed");
                // A single reader can take ownership of the decoder's allocation.
                Ok::<_, anyhow::Error>(if cold && Rc::strong_count(&cell) == 2 {
                    body
                } else {
                    Bytes::copy_from_slice(&body)
                })
            })
            .await?;
        let result = body.clone();
        if cold && Rc::strong_count(&cell) == 2 {
            self.entries.borrow_mut().retain(|entry| entry.key != key);
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::journal::record::Kind;
    fn chunk() -> Reference {
        Reference {
            kind: Kind::Chunk,
            id: uuid::Uuid::new_v4(),
            member: None,
        }
    }
    #[tokio::test]
    async fn share_verified_reads_and_retry_failures() -> Result<()> {
        let cache = ChunkCache::new(4);
        let key = chunk();
        let (first, second) = tokio::join!(
            cache.read(key, 4, || async {
                tokio::task::yield_now().await;
                Ok(Bytes::from_static(b"same"))
            }),
            cache.read(key, 4, || async { anyhow::bail!("duplicate read") })
        );
        assert_eq!(first?, second?);
        let other = chunk();
        assert!(
            cache
                .read(other, 4, || async { anyhow::bail!("short read") })
                .await
                .is_err()
        );
        assert_eq!(
            cache
                .read(other, 4, || async { Ok(Bytes::from_static(b"good")) })
                .await?,
            &b"good"[..]
        );
        assert!(!cache.ready(key));
        Ok(())
    }

    #[tokio::test]
    async fn retain_repeats_only_when_they_fit() -> Result<()> {
        let cache = ChunkCache::new(4);
        let key = chunk();
        let load = || async { Ok(Bytes::from_static(b"data")) };
        cache.read(key, 4, load).await?;
        assert!(!cache.ready(key));
        cache.read(key, 4, load).await?;
        assert!(cache.ready(key));
        let large = chunk();
        cache
            .read(large, 5, || async { Ok(Bytes::from_static(b"large")) })
            .await?;
        assert!(!cache.ready(large));
        assert!(cache.ready(key));
        Ok(())
    }

    #[tokio::test]
    async fn share_a_pack_range_only_while_readers_overlap() -> Result<()> {
        let cache = ChunkCache::new(4);
        let pack = Uuid::new_v4();
        let range = 8..12;
        let (first, second) = tokio::join!(
            cache.pack_range(pack, &range, || async {
                tokio::task::yield_now().await;
                Ok(Bytes::from_static(b"data"))
            }),
            cache.pack_range(pack, &range, || async { anyhow::bail!("duplicate read") })
        );
        assert_eq!(first?, second?);
        assert!(
            cache
                .pack_range(pack, &range, || async {
                    anyhow::bail!("backend unavailable")
                })
                .await
                .is_err()
        );
        Ok(())
    }
}
