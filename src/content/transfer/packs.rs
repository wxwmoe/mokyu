use crate::{
    content::{
        codec,
        compression::Pool,
        pack::{Pack, frame},
    },
    model::{
        Id,
        transfer::{Input, Member},
    },
};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use std::{
    collections::VecDeque,
    ops::Range,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

const WINDOW_BYTES: usize = 256 * 1024;
pub(super) const STREAM_BYTES: usize = 4 * WINDOW_BYTES;
const MAX_PACKS: usize = 16;

pub(crate) enum Encoded {
    File(Vec<u8>),
    Members(Vec<Vec<u8>>),
}

impl From<Vec<u8>> for Encoded {
    fn from(bytes: Vec<u8>) -> Self {
        Self::File(bytes)
    }
}

pub(crate) fn stream_pack(
    input: &Input,
    window: Option<&Window>,
    batch_bytes: u32,
) -> Result<bool> {
    let Input::Pack { .. } = input else {
        return Ok(false);
    };
    let bytes = match window {
        Some(window) => window.bytes(),
        None => super::encoded_length(input)?,
    };
    Ok(bytes > (batch_bytes as usize).min(crate::content::pack::SINGLE_PUT))
}
const MAX_RANGES: usize = 4;
const JOIN_GAP: u64 = 4 * WINDOW_BYTES as u64;

#[derive(PartialEq, Eq)]
struct Identity {
    storage: Uuid,
    address: Uuid,
    size: u64,
    digest: [u8; 32],
}

impl Identity {
    fn new(pack: &Pack) -> Result<Self> {
        Ok(Self {
            storage: pack.storage_id.context(codec::IntegrityError::Metadata)?,
            address: pack.address(),
            size: pack
                .stored_size
                .context(codec::IntegrityError::Length)?
                .try_into()?,
            digest: pack
                .digest
                .as_deref()
                .context(codec::IntegrityError::Hash)?
                .try_into()?,
        })
    }
}

struct VerifiedPack {
    identity: Identity,
    windows: Vec<blake3::Hash>,
}

#[derive(Default)]
pub(crate) struct VerifiedPacks(Mutex<VecDeque<Arc<VerifiedPack>>>);

pub(crate) struct Window {
    ranges: Vec<Range<u64>>,
    pack: Arc<VerifiedPack>,
}

impl Window {
    pub(crate) fn bytes(&self) -> usize {
        self.ranges.iter().map(|r| (r.end - r.start) as usize).sum()
    }

    fn member(&self, member: Range<u64>) -> Result<Range<usize>> {
        let mut offset = 0;
        for range in &self.ranges {
            if member.start >= range.start && member.end <= range.end {
                return Ok(offset + (member.start - range.start) as usize
                    ..offset + (member.end - range.start) as usize);
            }
            offset += (range.end - range.start) as usize;
        }
        Err(codec::IntegrityError::Length.into())
    }

    fn verify(&self, identity: &Identity, mut data: &[u8]) -> Result<()> {
        ensure!(
            self.pack.identity == *identity && data.len() == self.bytes(),
            codec::IntegrityError::Length
        );
        for range in &self.ranges {
            let (part, rest) = data.split_at((range.end - range.start) as usize);
            let start = range.start as usize / WINDOW_BYTES;
            for (i, bytes) in part.chunks(WINDOW_BYTES).enumerate() {
                ensure!(
                    self.pack.windows.get(start + i) == Some(&blake3::hash(bytes)),
                    codec::IntegrityError::Hash
                );
            }
            data = rest;
        }
        Ok(())
    }
}

pub(crate) async fn read_encoded<F, Fut>(
    window: Option<&Window>,
    length: usize,
    mut get: F,
) -> Result<Vec<u8>>
where
    F: FnMut((Range<u64>, u64)) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<u8>>>,
{
    let total = u64::try_from(length)?;
    let Some(window) = window else {
        return get((0..total, total)).await;
    };
    ensure!(
        total == window.pack.identity.size,
        codec::IntegrityError::Length
    );
    if let [range] = window.ranges.as_slice() {
        return get((range.clone(), total)).await;
    }
    let mut data = Vec::with_capacity(window.bytes());
    for range in &window.ranges {
        let part = get((range.clone(), total)).await?;
        ensure!(
            part.len() as u64 == range.end - range.start,
            codec::IntegrityError::Length
        );
        data.extend_from_slice(&part);
    }
    Ok(data)
}

impl VerifiedPacks {
    pub(crate) fn window(&self, input: &Input) -> Result<Option<Window>> {
        let Input::Pack { pack, members } = input else {
            return Ok(None);
        };
        if members.len() == usize::try_from(pack.member_count)? {
            return Ok(None);
        }
        let identity = Identity::new(pack)?;
        if identity.size <= WINDOW_BYTES as u64 {
            return Ok(None);
        }
        let found = self
            .0
            .lock()
            .unwrap()
            .iter()
            .find(|p| p.identity == identity)
            .cloned();
        let Some(verified) = found else {
            return Ok(None);
        };
        let block = WINDOW_BYTES as u64;
        let mut runs: Vec<Range<u64>> = Vec::new();
        for member in members {
            let part =
                member
                    .position
                    .range(member.size.try_into()?, identity.size, pack.member_count)?;
            let start = part.start / block * block;
            let end = (part.end.div_ceil(block) * block).min(identity.size);
            if let Some(last) = runs.last_mut()
                && start <= last.end + JOIN_GAP
            {
                last.end = last.end.max(end);
            } else {
                runs.push(start..end);
            }
        }
        ensure!(!runs.is_empty(), codec::IntegrityError::Metadata);
        if runs.len() > MAX_RANGES {
            // Keep the largest gaps and bound the number of backend round trips.
            let mut gaps: Vec<_> = runs
                .windows(2)
                .enumerate()
                .map(|(i, p)| (p[1].start - p[0].end, i + 1))
                .collect();
            gaps.sort_unstable_by(|a, b| b.cmp(a));
            gaps.truncate(MAX_RANGES - 1);
            gaps.sort_unstable_by_key(|g| g.1);
            let mut first = 0;
            runs = gaps
                .into_iter()
                .map(|g| g.1)
                .chain(std::iter::once(runs.len()))
                .map(|end| {
                    let range = runs[first].start..runs[end - 1].end;
                    first = end;
                    range
                })
                .collect();
        }
        if runs.len() == 1 && runs[0] == (0..identity.size) {
            return Ok(None);
        }
        Ok(Some(Window {
            ranges: runs,
            pack: verified,
        }))
    }

    pub(crate) async fn stream(
        &self,
        input: &Input,
        window: Option<&Window>,
        file: &mut crate::storage::raw::RawFile,
        resources: &super::Resources,
    ) -> Result<Encoded> {
        let Input::Pack { pack, members } = input else {
            anyhow::bail!("streamed transfer requires a pack");
        };
        let identity = Identity::new(pack)?;
        if let Some(window) = window {
            ensure!(
                window.pack.identity == identity,
                codec::IntegrityError::Metadata
            );
        }
        let selected = members
            .iter()
            .map(|member| {
                member
                    .position
                    .range(member.size.try_into()?, identity.size, pack.member_count)
            })
            .collect::<Result<Vec<_>>>()?;
        let mut bodies = vec![Vec::new(); selected.len()];
        let mut index = 0;
        let full = [0..identity.size];
        let ranges = window.map_or(full.as_slice(), |w| w.ranges.as_slice());
        let mut digest = blake3::Hasher::new();
        let mut hashes = Vec::new();
        let remember = window.is_none() && members.len() < pack.member_count as usize;
        let mut buffer = vec![0; STREAM_BYTES];
        for range in ranges {
            file.seek_range(range.clone()).await?;
            let mut pos = range.start;
            while pos < range.end {
                let end = (pos + STREAM_BYTES as u64).min(range.end);
                let count = (end - pos) as usize;
                file.read_exact(&mut buffer[..count]).await?;
                let cpu = resources.cpu.clone().acquire_owned().await?;
                let memory = resources.memory.clone();
                let proof = window.map(|w| w.pack.clone());
                (buffer, digest, hashes) = tokio::task::spawn_blocking(move || {
                    let _permits = (cpu, memory);
                    let bytes = &buffer[..count];
                    if let Some(proof) = proof {
                        let first = pos as usize / WINDOW_BYTES;
                        for (i, chunk) in bytes.chunks(WINDOW_BYTES).enumerate() {
                            ensure!(
                                proof.windows.get(first + i) == Some(&blake3::hash(chunk)),
                                codec::IntegrityError::Hash
                            );
                        }
                    } else {
                        if pos == 0 {
                            ensure!(
                                bytes.starts_with(frame::HEADER),
                                codec::IntegrityError::FileHeader
                            );
                        }
                        digest.update(bytes);
                        if remember {
                            hashes.extend(bytes.chunks(WINDOW_BYTES).map(blake3::hash));
                        }
                    }
                    Ok::<_, anyhow::Error>((buffer, digest, hashes))
                })
                .await??;
                let bytes = &buffer[..count];
                while let Some(member) = selected.get(index) {
                    if member.start >= end {
                        break;
                    }
                    let start = member.start.max(pos);
                    let stop = member.end.min(end);
                    ensure!(start < stop, codec::IntegrityError::Length);
                    if bodies[index].is_empty() {
                        bodies[index].reserve_exact((member.end - member.start) as usize);
                    }
                    bodies[index]
                        .extend_from_slice(&bytes[(start - pos) as usize..(stop - pos) as usize]);
                    if stop < member.end {
                        break;
                    }
                    index += 1;
                }
                pos = end;
            }
        }
        ensure!(index == members.len(), codec::IntegrityError::Length);
        if window.is_none() {
            ensure!(
                digest.finalize().as_bytes() == &identity.digest,
                codec::IntegrityError::Hash
            );
            if remember {
                self.remember(identity, hashes);
            }
        }
        Ok(Encoded::Members(bodies))
    }

    fn remember(&self, identity: Identity, windows: Vec<blake3::Hash>) {
        let mut recent = self.0.lock().unwrap();
        if !recent.iter().any(|p| p.identity == identity) {
            if recent.len() == MAX_PACKS {
                recent.pop_front();
            }
            recent.push_back(Arc::new(VerifiedPack { identity, windows }));
        }
    }

    pub(super) fn decode(
        &self,
        pack: &Pack,
        members: &[Member],
        file: Vec<u8>,
        window: Option<Window>,
        keys: &dyn codec::KeySource,
        pool: &Pool,
    ) -> Result<Vec<(Id, Bytes)>> {
        pack.validate(keys)?;
        let identity = Identity::new(pack)?;
        if let Some(read) = &window {
            read.verify(&identity, &file)?;
        } else {
            frame::validate_file(pack, &file)?;
        }
        let mut decoded = Vec::with_capacity(members.len());
        for member in members {
            let entry = member.entry()?;
            let range = entry
                .position
                .range(entry.raw_size, identity.size, pack.member_count)?;
            let local = match &window {
                Some(read) => read.member(range)?,
                None => range.start as usize..range.end as usize,
            };
            let body = file.get(local).context(codec::IntegrityError::Length)?;
            decoded.push((
                member.id,
                frame::decode_entry(pack, &entry, body.to_vec(), keys, pool, true)?,
            ));
        }
        if window.is_none()
            && members.len() < pack.member_count as usize
            && file.len() > WINDOW_BYTES
        {
            let windows = file.chunks(WINDOW_BYTES).map(blake3::hash).collect();
            self.remember(identity, windows);
        }
        Ok(decoded)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[tokio::test]
    async fn later_pages_read_authenticated_windows() -> Result<()> {
        let keys = BTreeMap::new();
        let pool = Pool::new(Default::default(), 1)?;
        let cache = VerifiedPacks::default();
        let mut file = frame::HEADER.to_vec();
        let width = WINDOW_BYTES + 17;
        let mut members = Vec::new();
        for ordinal in 0..8 {
            let body = vec![ordinal as u8; width];
            members.push(Member {
                id: (1 + i64::from(ordinal)).into(),
                uuid: Uuid::now_v7(),
                size: width as u32,
                hash: blake3::hash(&body).as_bytes().to_vec(),
                position: frame::Position {
                    ordinal,
                    offset: file.len() as u64,
                    encoding: frame::Encoding {
                        location_id: Uuid::now_v7(),
                        stored_size: width as i32,
                        compressed: false,
                        algorithm: "none".into(),
                        block_key_id: None,
                        nonce: None,
                    },
                },
            });
            file.extend(body);
        }
        let pack = Pack {
            id: 1.into(),
            location_id: Uuid::now_v7(),
            address: None,
            home_storage_id: None,
            storage_id: Some(Uuid::now_v7()),
            algorithm: "none".into(),
            block_key_id: None,
            raw_size: (members.len() * width) as i64,
            stored_size: Some(file.len() as i64),
            compressed: false,
            nonce: None,
            digest: Some(blake3::hash(&file).as_bytes().to_vec()),
            tier_index: None,
            member_count: 8,
            state: "ready".into(),
            created_at: chrono::Utc::now(),
        };
        let input = |n: usize| Input::Pack {
            pack: pack.clone(),
            members: vec![members[n].clone()],
        };
        let mut damaged = file.clone();
        *damaged.last_mut().unwrap() ^= 1;
        assert!(super::super::decode(&input(0), damaged, &cache, None, &keys, &pool).is_err());
        let fetch = |(range, total): (Range<u64>, u64)| {
            assert_eq!(total, file.len() as u64);
            std::future::ready(Ok(file[range.start as usize..range.end as usize].to_vec()))
        };
        for (index, n) in [0, 5, 2, 7, 3, 1, 4, 6].into_iter().enumerate() {
            let input = input(n);
            let window = cache.window(&input)?;
            assert_eq!(window.is_some(), index != 0);
            let budget = super::super::encoded_work(
                &input,
                window.as_ref(),
                crate::model::transfer::COPY_BYTES as u32,
            )?;
            if index == 0 {
                assert_eq!(budget, file.len());
            } else {
                assert!((width..=2 * WINDOW_BYTES).contains(&budget));
            }
            let data = read_encoded(window.as_ref(), file.len(), fetch).await?;
            if index == 1 {
                let mut damaged = data.clone();
                damaged[0] ^= 1;
                assert!(
                    super::super::decode(
                        &input,
                        damaged,
                        &cache,
                        cache.window(&input)?,
                        &keys,
                        &pool
                    )
                    .is_err()
                );
                assert!(
                    super::super::decode(
                        &input,
                        vec![],
                        &cache,
                        cache.window(&input)?,
                        &keys,
                        &pool
                    )
                    .is_err()
                );
            }
            let values = super::super::decode(&input, data, &cache, window, &keys, &pool)?;
            assert_eq!(
                values,
                vec![(members[n].id, Bytes::from(vec![n as u8; width]))]
            );
        }
        let edges = Input::Pack {
            pack: pack.clone(),
            members: vec![members[0].clone(), members[7].clone()],
        };
        let window = cache.window(&edges)?.unwrap();
        assert_eq!(window.ranges.len(), 2);
        let mut ranges = Vec::new();
        let body = read_encoded(Some(&window), file.len(), |span| {
            ranges.push(span.0.clone());
            fetch(span)
        })
        .await?;
        assert_eq!(ranges, window.ranges);
        assert!(body.len() < file.len() / 2);
        let mut damaged = body.clone();
        *damaged.last_mut().unwrap() ^= 1;
        assert!(
            super::super::decode(&edges, damaged, &cache, cache.window(&edges)?, &keys, &pool)
                .is_err()
        );
        let result = super::super::decode(&edges, body, &cache, Some(window), &keys, &pool)?;
        assert_eq!(result[0].1.as_ref(), vec![0; width]);
        assert_eq!(result[1].1.as_ref(), vec![7; width]);
        let memory_file = |data: Vec<u8>| crate::storage::raw::RawFile::Memory {
            data: data.into(),
            offset: 0,
        };
        let streamed = VerifiedPacks::default();
        let resources = super::super::Resources {
            cpu: Arc::new(tokio::sync::Semaphore::new(1)),
            memory: Arc::new(
                Arc::new(tokio::sync::Semaphore::new(1))
                    .acquire_owned()
                    .await?,
            ),
        };
        let mut wrong = file.clone();
        wrong[2 * width] ^= 1;
        assert!(
            streamed
                .stream(&edges, None, &mut memory_file(wrong), &resources)
                .await
                .is_err()
        );
        assert!(streamed.window(&edges)?.is_none());
        let cpu = resources.cpu.clone().acquire_owned().await?;
        let mut source = memory_file(file.clone());
        let read = streamed.stream(&edges, None, &mut source, &resources);
        tokio::pin!(read);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(25), &mut read)
                .await
                .is_err()
        );
        drop(cpu);
        let data = read.await?;
        assert_eq!(
            super::super::decode(&edges, data, &streamed, None, &keys, &pool)?,
            result
        );
        let hot = streamed.window(&edges)?.unwrap();
        let data = streamed
            .stream(
                &edges,
                Some(&hot),
                &mut memory_file(file.clone()),
                &resources,
            )
            .await?;
        assert_eq!(
            super::super::decode(&edges, data, &streamed, Some(hot), &keys, &pool)?,
            result
        );
        let mut wrong = file;
        *wrong.last_mut().unwrap() ^= 1;
        assert!(
            streamed
                .stream(
                    &edges,
                    streamed.window(&edges)?.as_ref(),
                    &mut memory_file(wrong),
                    &resources
                )
                .await
                .is_err()
        );
        let mut changed = pack;
        changed.address = Some(Uuid::now_v7());
        assert!(
            cache
                .window(&Input::Pack {
                    pack: changed,
                    members: vec![members[2].clone()]
                })?
                .is_none()
        );
        Ok(())
    }
}
