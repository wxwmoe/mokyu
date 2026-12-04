use anyhow::{Result, ensure};
use std::{
    collections::BTreeMap,
    future::Future,
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
};
use tokio::sync::{OnceCell, OwnedSemaphorePermit, Semaphore};
use uuid::Uuid;

pub(crate) const MAX_RANGE: u64 = 32 * 1024 * 1024;

#[cfg(test)]
#[path = "../../tests/storage/pack_ranges.rs"]
mod tests;

struct Buffered {
    address: Uuid,
    storage: Uuid,
    file_size: u64,
    bytes: Vec<u8>,
    _memory: OwnedSemaphorePermit,
}

struct Group {
    range: Range<u64>,
    saved_gets: i64,
    data: OnceCell<Option<Buffered>>,
}

#[derive(Default)]
pub(crate) struct Window {
    savings: i64,
    coalesced: AtomicI64,
    pub(crate) multiple: bool,
    groups: BTreeMap<(Uuid, u64, u64), Arc<Group>>,
    sparse: BTreeMap<(Uuid, u64, u64), Arc<Group>>,
}

fn ordered<K: Copy + Ord>(
    members: impl IntoIterator<Item = (K, Range<u64>)>,
) -> Vec<(K, u64, u64)> {
    let mut sorted: Vec<_> = members
        .into_iter()
        .filter(|(_, span)| span.start < span.end && span.end - span.start <= MAX_RANGE)
        .map(|(pack, span)| (pack, span.start, span.end))
        .collect();
    sorted.sort_unstable();
    sorted.dedup();
    sorted
}

fn visit_runs<K: Copy + Eq>(
    mut members: &[(K, u64, u64)],
    gap_limit: u64,
    mut visit: impl FnMut(&[(K, u64, u64)], Range<u64>, u64),
) {
    while let Some(&(pack, start, mut end)) = members.first() {
        let (mut count, mut gaps) = (1, 0);
        for &(id, next, stop) in &members[1..] {
            if id != pack || next < end || stop - start > MAX_RANGE {
                break;
            }
            let extra = gaps + (next - end);
            if extra > gap_limit || extra > (stop - start - extra) / 20 {
                break;
            }
            count += 1;
            gaps = extra;
            end = stop;
        }
        visit(&members[..count], start..end, gaps);
        members = &members[count..];
    }
}

pub(crate) fn runs<K: Copy + Ord>(
    members: impl IntoIterator<Item = (K, Range<u64>)>,
    mut visit: impl FnMut(&[(K, u64, u64)], Range<u64>),
) {
    visit_runs(&ordered(members), 0, |items, range, _| visit(items, range));
}

impl Window {
    pub fn new(members: impl IntoIterator<Item = (Uuid, Range<u64>)>) -> Self {
        let mut groups = BTreeMap::new();
        let (mut gets, mut bytes) = (0u64, 0u64);
        let members = ordered(members);
        let mut sparse = BTreeMap::new();
        let group = |items: &[(Uuid, u64, u64)], range, saved_gets, map: &mut BTreeMap<_, _>| {
            let group = Arc::new(Group {
                range,
                saved_gets,
                data: OnceCell::new(),
            });
            map.extend(items.iter().map(|&member| (member, group.clone())));
        };
        visit_runs(&members, 0, |adjacent, range, _| {
            gets += 1;
            bytes += range.end - range.start;
            if adjacent.len() > 1 {
                group(adjacent, range, 0, &mut groups);
            }
        });
        if gets > 1 {
            visit_runs(&members, 64 * 1024, |items, range, gaps| {
                let splits_adjacent = |member| {
                    groups.get(member).is_some_and(|group| {
                        group.range.start < range.start || group.range.end > range.end
                    })
                };
                // Keeping each adjacent run whole prevents a second GET from rereading it.
                if gaps > 0
                    && !splits_adjacent(&items[0])
                    && !splits_adjacent(&items[items.len() - 1])
                {
                    let saved = items
                        .windows(2)
                        .filter(|pair| pair[0].2 != pair[1].1)
                        .count();
                    group(items, range, saved as i64, &mut sparse);
                }
            });
        }
        Self {
            groups,
            sparse,
            multiple: members.len() > 1,
            savings: gets.saturating_sub(bytes.div_ceil(MAX_RANGE)) as i64,
            coalesced: AtomicI64::new(0),
        }
    }

    pub fn savings(&self) -> i64 {
        (self.savings - self.coalesced.load(Ordering::Relaxed)).max(0)
    }

    pub async fn read<F, Fut>(
        &self,
        pack: &crate::content::pack::Pack,
        span: Range<u64>,
        file_size: u64,
        memory: &Arc<Semaphore>,
        serial_s3: impl FnOnce() -> bool,
        fetch: F,
    ) -> Result<Vec<u8>>
    where
        F: Fn(Range<u64>) -> Fut,
        Fut: Future<Output = Result<Vec<u8>>>,
    {
        let key = (pack.location_id, span.start, span.end);
        let sparse = self.sparse.get(&key).filter(|_| serial_s3());
        if let Some(group) = sparse.or_else(|| self.groups.get(&key))
            && group.range.end <= file_size
            && let Some(storage) = pack.storage_id
        {
            let length = (group.range.end - group.range.start) as usize;
            let data = group
                .data
                .get_or_try_init(|| async {
                    // Other readers and writers may already own the budget. A single member can always progress.
                    let Ok(permit) = memory
                        .clone()
                        .try_acquire_many_owned(length.div_ceil(1024 * 1024) as u32)
                    else {
                        return Ok::<_, anyhow::Error>(None);
                    };
                    let bytes = fetch(group.range.clone()).await?;
                    ensure!(
                        bytes.len() == length,
                        crate::content::codec::IntegrityError::Length
                    );
                    if group.saved_gets > 0 {
                        self.coalesced
                            .fetch_add(group.saved_gets, Ordering::Relaxed);
                    }
                    Ok(Some(Buffered {
                        address: pack.address(),
                        storage,
                        file_size,
                        bytes,
                        _memory: permit,
                    }))
                })
                .await?;
            if let Some(data) = data
                && data.address == pack.address()
                && data.storage == storage
                && data.file_size == file_size
            {
                let from = (span.start - group.range.start) as usize;
                let to = (span.end - group.range.start) as usize;
                return Ok(data.bytes[from..to].to_vec());
            }
        }
        fetch(span).await
    }
}
