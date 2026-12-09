use crate::content::{
    codec::IntegrityError,
    raw_pages::{HASH, Size},
};
use anyhow::{Context, Result, ensure};
use bytes::{Bytes, BytesMut};
use futures_util::{FutureExt, StreamExt, TryStreamExt, future::BoxFuture, stream::BoxStream};
use object_store::{GetOptions, GetRange, ObjectStore, path::Path};
use std::{
    collections::VecDeque,
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::mpsc;

pub(crate) const SEGMENT: u64 = 8 * 1024 * 1024;

#[derive(Clone)]
pub(crate) struct Remote {
    pub(crate) backend: Arc<dyn ObjectStore>,
    pub(crate) key: Path,
    pub(crate) size: u64,
    pub(crate) tag: Option<String>,
    pub(crate) version: Option<String>,
    pub(crate) gets: Arc<AtomicU64>,
    pub(crate) diagnostics: Arc<super::diagnostics::Diagnostics>,
}

pub(crate) struct Proof {
    page_size: Size,
    pub(crate) first: u64,
    pub(crate) hashes: Vec<u8>,
    cpu: Arc<tokio::sync::Semaphore>,
}

impl Proof {
    pub(crate) fn new(
        range: &Range<u64>,
        hashes: Vec<u8>,
        page_size: Size,
        cpu: Arc<tokio::sync::Semaphore>,
    ) -> Result<Self> {
        let page = page_size as u64;
        let first = range.start / page;
        ensure!(
            range.end > range.start
                && hashes.len() as u64 == ((range.end - 1) / page - first + 1) * HASH as u64,
            IntegrityError::RawMetadata
        );
        Ok(Self {
            first,
            hashes,
            page_size,
            cpu,
        })
    }

    async fn verify(self: &Arc<Self>, start: u64, bytes: Bytes) -> Result<Bytes> {
        let cpu = self.cpu.clone().acquire_owned().await?;
        let proof = self.clone();
        tokio::task::spawn_blocking(move || {
            let _cpu = cpu;
            proof.check(start, &bytes)?;
            Ok(bytes)
        })
        .await?
    }

    pub(super) fn contains(&self, page: u64) -> bool {
        page >= self.first && page - self.first < (self.hashes.len() / HASH) as u64
    }
    pub(super) fn check(&self, start: u64, bytes: &[u8]) -> Result<()> {
        let index = (start / self.page_size as u64)
            .checked_sub(self.first)
            .context(IntegrityError::RawMetadata)?;
        let offset = usize::try_from(index)?
            .checked_mul(HASH)
            .context(IntegrityError::RawMetadata)?;
        ensure!(
            self.hashes.get(offset..offset + HASH)
                == Some(blake3::hash(bytes).as_bytes().as_slice()),
            IntegrityError::Hash
        );
        Ok(())
    }
}

pub(crate) type Permit = Box<dyn Send + Sync>;
pub(crate) type Acquire = Arc<dyn Fn() -> BoxFuture<'static, Result<Permit>> + Send + Sync>;
pub(crate) type Retain = Arc<dyn Fn(usize) -> BoxFuture<'static, Result<Permit>> + Send + Sync>;

struct Held(Bytes, #[allow(dead_code)] Permit);
impl AsRef<[u8]> for Held {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

pub(super) fn held(bytes: Bytes, permit: Permit) -> Bytes {
    Bytes::from_owner(Held(bytes, permit))
}

struct Job {
    incoming: mpsc::Receiver<Result<Bytes>>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Job {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn bounds(request: &Range<u64>, proof_page: Option<Size>, size: u64) -> (Range<u64>, u64) {
    let page = proof_page.unwrap_or(Size::MiB1) as u64;
    let span = if proof_page.is_some() {
        request.start / page * page..request.end.div_ceil(page).saturating_mul(page).min(size)
    } else {
        request.clone()
    };
    let length = span.end - span.start;
    let stride = if request.end - request.start <= 1024 * 1024 {
        length
    } else if length <= SEGMENT {
        length.div_ceil(page).div_ceil(2) * page
    } else {
        SEGMENT
    };
    (span, stride)
}

impl Remote {
    pub(crate) fn stream(
        self,
        requested: Range<u64>,
        proof: Option<Arc<Proof>>,
        width: usize,
        acquire: Acquire,
        retain: Retain,
        recovery: Arc<super::read_retry::Recovery>,
    ) -> BoxStream<'static, Result<Bytes>> {
        Box::pin(async_stream::try_stream! {
            ensure_range(&self, &requested)?;
            let (span,stride) = bounds(&requested, proof.as_ref().map(|p|p.page_size),self.size);
            let width = width.clamp(1,crate::model::node_read::LANES);
            let mut next = span.start;
            let mut jobs = VecDeque::new();
            let (position,head)=tokio::sync::watch::channel(span.start);
            let (first,mut turn)=tokio::sync::oneshot::channel();
            let _=first.send(());
            let remote = Arc::new(self);
            while next < span.end || !jobs.is_empty() {
                while next < span.end && jobs.len() < width {
                    let end = next.saturating_add(stride).min(span.end);
                    let range = next..end;
                    let remote=remote.clone();let proof=proof.clone();let requested=requested.clone();
                    let acquire=acquire.clone();let retain=retain.clone();
                    let piece=proof.as_ref().map_or(256*1024,|p|p.page_size as usize);
                    let bytes=(range.end-range.start) as usize;
                    // A granted segment can finish even while an earlier one owns the HTTP cursor.
                    let (tx,incoming)=mpsc::channel(bytes.div_ceil(piece)+1);
                    let (admitted,after)=tokio::sync::oneshot::channel();
                    let before=std::mem::replace(&mut turn,after);
                    let op=super::read_retry::Attempt::segment(recovery.clone(),head.clone(),range.start);
                    let task=tokio::spawn(async move {
                        let result=async {
                            before.await?;
                            let buffer=Arc::new(retain(bytes).await?);
                            let io=acquire().await?;
                            let _=admitted.send(());
                            super::read_retry::OP.scope(op.clone(),remote.download(range,&requested,proof.as_ref(),&tx,io,buffer,op.clone())).await
                        }.await;
                        if let Err(error)=result { let _=tx.send(Err(error)).await; }
                    });
                    jobs.push_back((next,Job { incoming,task }));
                    next=end;
                }
                let (start,mut head)=jobs.pop_front().context("empty raw read window")?;
                position.send_replace(start);
                loop {
                    let bytes=head.incoming.recv().await;
                    let Some(bytes)=bytes else{break};yield bytes?;
                }
                (&mut head.task).await?;
            }
        })
    }

    async fn open(
        &self,
        span: Range<u64>,
    ) -> Result<BoxStream<'static, object_store::Result<Bytes>>> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        let reply = self
            .backend
            .get_opts(
                &self.key,
                GetOptions {
                    if_match: self.tag.clone(),
                    version: self.version.clone(),
                    range: Some(GetRange::Bounded(span.clone())),
                    ..Default::default()
                },
            )
            .await
            .inspect_err(|error| self.diagnostics.backend(error))
            .map_err(super::raw::remote_error)?;
        ensure!(
            reply.range == span
                && reply.meta.size == self.size
                && self
                    .tag
                    .as_ref()
                    .is_none_or(|t| reply.meta.e_tag.as_ref() == Some(t))
                && self
                    .version
                    .as_ref()
                    .is_none_or(|v| reply.meta.version.as_ref() == Some(v)),
            IntegrityError::Length
        );
        Ok(reply.into_stream())
    }

    async fn download(
        &self,
        span: Range<u64>,
        requested: &Range<u64>,
        proof: Option<&Arc<Proof>>,
        tx: &mpsc::Sender<Result<Bytes>>,
        _io: Permit,
        buffer: Arc<Permit>,
        op: Arc<super::read_retry::Attempt>,
    ) -> Result<()> {
        let mut stream = None;
        let mut cursor = span.start;
        let mut restored = false;
        let mut leftover = Bytes::new();
        let mut pos = span.start;
        while pos < span.end {
            let output = tx.reserve().await.context("raw reader closed")?;
            let n = (span.end - pos).min(proof.as_ref().map_or(256 * 1024, |p| p.page_size as u64))
                as usize;
            let immediate = proof.is_none() && pos == span.start;
            let mut page = BytesMut::new();
            while page.len() < n {
                if leftover.is_empty() {
                    loop {
                        let frame = op
                            .progress(async {
                                if stream.is_none() {
                                    stream = Some(self.open(cursor..span.end).await?);
                                }
                                stream
                                    .as_mut()
                                    .unwrap()
                                    .next()
                                    .await
                                    .transpose()
                                    .inspect_err(|error| self.diagnostics.backend(error))
                                    .map_err(super::raw::remote_error)?
                                    .ok_or_else(|| {
                                        std::io::Error::new(
                                            std::io::ErrorKind::UnexpectedEof,
                                            "raw response truncated",
                                        )
                                        .into()
                                    })
                            })
                            .await;
                        match frame {
                            Ok(data) => {
                                leftover = data;
                                cursor += leftover.len() as u64;
                                break;
                            }
                            Err(error) if !restored && op.may_retry(&error) => {
                                stream = None;
                                restored = true;
                            }
                            Err(error) => return Err(error),
                        }
                    }
                    ensure!(
                        leftover.len() as u64 <= span.end - pos - page.len() as u64,
                        IntegrityError::Length
                    );
                }
                let count = leftover.len().min(n - page.len());
                if page.capacity() == 0 {
                    page = BytesMut::with_capacity(if immediate { count } else { n });
                }
                page.extend_from_slice(&leftover.split_to(count));
                if immediate && !page.is_empty() {
                    break;
                }
            }
            let page = Bytes::from_owner(Held(page.freeze(), Box::new(buffer.clone())));
            let page = if let Some(proof) = proof {
                proof.verify(pos, page).await?
            } else {
                page
            };
            let end = pos + page.len() as u64;
            let from = requested.start.saturating_sub(pos).min(page.len() as u64) as usize;
            let to = requested.end.min(end).saturating_sub(pos) as usize;
            ensure!(from < to, IntegrityError::Length);
            output.send(Ok(page.slice(from..to)));
            pos = end;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum PendingStart {
    Bulk,
    FirstPage,
    WholeObject,
}

pub(crate) fn pending_read(
    peer: crate::cluster::pending::io::Remote,
    requested: Range<u64>,
    size: u64,
    proof: Arc<Proof>,
    retain: Retain,
    cache: Option<super::raw_partial::Partial>,
    region: Option<String>,
    start: PendingStart,
) -> BoxStream<'static, Result<(Bytes, bool)>> {
    let page = proof.page_size as u64;
    let holder = peer.clone();
    let open = move |range, retain: Retain, prefetch: bool, stream_pages: bool| {
        let peer = if prefetch {
            peer.prefetch()
        } else {
            peer.clone()
        };
        match &cache {
            Some(cache) => {
                cache
                    .clone()
                    .pending_stream(peer, range, proof.clone(), retain, stream_pages)
            }
            None => pending(peer, range, size, proof.clone(), retain, stream_pages)
                .map_ok(|bytes| (bytes, true))
                .boxed(),
        }
    };
    let width = crate::content::codec::MAX as u64;
    const FIRST_MIB: u64 = 1024 * 1024;
    let sequential = start == PendingStart::WholeObject && requested.start == 0 && page < FIRST_MIB;
    let startup =
        (start != PendingStart::Bulk && requested.end - requested.start >= width).then(|| {
            let first_end = (requested.start / page + 1) * page;
            (
                first_end,
                if sequential {
                    FIRST_MIB
                } else {
                    first_end + FIRST_MIB
                },
            )
        });
    let first = if let Some((first_end, start_end)) = startup {
        // A whole-object GET can consume the first MiB page by page. For a Range,
        // the first peer request fetches a single verification page.
        let head = if sequential {
            open(requested.start..start_end, retain.clone(), false, true)
        } else {
            open(requested.start..first_end, retain.clone(), false, false)
                .chain(open(first_end..start_end, retain.clone(), false, false))
                .boxed()
        };
        head.chain(open(start_end..requested.end, retain.clone(), false, false))
            .boxed()
    } else {
        open(requested.clone(), retain.clone(), false, false)
    };
    let Some(region) = region.filter(|_| requested.end - requested.start > 2 * width) else {
        return first;
    };
    Box::pin(async_stream::try_stream! {
        let mut cursor = requested.start;
        let mut input = first;
        while let Some(item) = input.next().await {
            let (bytes, miss) = item?;
            cursor += bytes.len() as u64;
            let can_overlap = miss && (bytes.len() as u64 >= width - page
                || startup.is_some_and(|(_, end)| cursor == end))
                && cursor.is_multiple_of(page) && requested.end.saturating_sub(cursor) > width;
            yield (bytes, miss);
            if can_overlap && holder.different_region(&region) {
                // Only start a second window once the caller asks for more cold sequential data.
                drop(input);
                while requested.end - cursor > width {
                    let split = cursor + width;
                    let end = (split + width).min(requested.end);
                    // Reserve both windows before either can hold a fill lock or wait for memory.
                    let bytes = end.div_ceil(page).saturating_mul(page).min(size) - cursor;
                    let Some(memory) = retain(bytes as usize).now_or_never().transpose()? else { break };
                    let memory = Arc::new(memory);
                    let prepaid: Retain = Arc::new(move |_| {
                        let memory = memory.clone();
                        Box::pin(async move { Ok(Box::new(memory) as Permit) })
                    });
                    // An open but stalled HTTP response must never suspend a speculative fill
                    // while it owns page locks. Dropping the response cancels this one window.
                    let second = open(split..end, prepaid.clone(), true, false);
                    let ahead = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(
                        second.try_collect::<Vec<_>>(),
                    ));
                    let mut head = open(cursor..split, prepaid, false, false);
                    while let Some(item) = head.next().await {
                        if item.as_ref().is_err_and(pending_busy) { break; }
                        let (bytes, miss) = item?;
                        cursor += bytes.len() as u64;
                        yield (bytes, miss);
                    }
                    drop(head);
                    let result = ahead.await?;
                    if cursor != split || result.as_ref().is_err_and(|error|
                        error.is::<crate::cluster::pending::Unavailable>()
                    ) { break; }
                    for (bytes, miss) in result? {
                        cursor += bytes.len() as u64;
                        yield (bytes, miss);
                    }
                    if cursor != end { Err(IntegrityError::Length)?; }
                }
                if cursor < requested.end {
                    let mut tail = open(cursor..requested.end, retain.clone(), false, false);
                    while let Some(item) = tail.next().await { yield item?; }
                }
                break;
            }
        }
    })
}

fn pending_busy(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<tonic::Status>()
        .is_some_and(|status| status.code() == tonic::Code::ResourceExhausted)
}

pub(crate) fn pending(
    peer: crate::cluster::pending::io::Remote,
    requested: Range<u64>,
    size: u64,
    proof: Arc<Proof>,
    retain: Retain,
    stream_pages: bool,
) -> BoxStream<'static, Result<Bytes>> {
    Box::pin(async_stream::try_stream! {
        let page = proof.page_size as u64;
        let (span, _) = bounds(&requested, Some(proof.page_size), size);
        let mut pos = span.start;
        while pos < span.end {
            let end = (pos + crate::content::codec::MAX as u64).min(span.end);
            let memory = retain((end - pos) as usize).await?;
            if stream_pages {
                let memory = Arc::new(memory);
                let mut pages = peer.raw_pages(pos..end, proof.page_size);
                while let Some(bytes) = pages.next().await {
                    let bytes = proof.verify(pos, bytes?).await?;
                    let next = pos + bytes.len() as u64;
                    let from = requested.start.saturating_sub(pos) as usize;
                    let to = (requested.end.min(next) - pos) as usize;
                    yield held(bytes.slice(from..to), Box::new(memory.clone()));
                    pos = next;
                }
                continue;
            }
            let (data, compressed) = peer.read(pos..end).await?;
            if compressed || data.len() as u64 != end - pos { Err(IntegrityError::Length)?; }
            let cpu = proof.cpu.clone().acquire_owned().await?;
            let check = proof.clone();
            let verified = tokio::task::spawn_blocking(move || {
                let _cpu = cpu;
                for (i, block) in data.chunks(page as usize).enumerate() {
                    check.check(pos + i as u64 * page, block)?;
                }
                Ok::<_, anyhow::Error>(held(data, memory))
            }).await??;
            let from = requested.start.saturating_sub(pos) as usize;
            let to = (requested.end.min(end) - pos) as usize;
            yield verified.slice(from..to);
            pos = end;
        }
    })
}

pub(crate) fn local<'a>(
    file: &'a mut super::raw::RawFile,
    requested: Range<u64>,
    size: u64,
    proof: Option<Arc<Proof>>,
    retain: Retain,
) -> BoxStream<'a, Result<Bytes>> {
    Box::pin(async_stream::try_stream! {
        if !(requested.start<requested.end && requested.end<=size){ Err(IntegrityError::Length)?; }
        let (span,_)=bounds(&requested,proof.as_ref().map(|p|p.page_size),size);
        file.seek(std::io::SeekFrom::Start(span.start)).await?;
        let mut pos=span.start;
        while pos<span.end {
            let n=(span.end-pos).min(proof.as_ref().map_or(256*1024,|p|p.page_size as u64)) as usize;
            let memory=retain(n).await?;
            let mut data=vec![0;n];
            file.read_exact(&mut data).await?;
            let data=Bytes::from_owner(Held(Bytes::from(data),memory));
            let output=if let Some(proof)=&proof {proof.verify(pos,data).await?}else{data};
            let end=pos+n as u64;
            let from=requested.start.saturating_sub(pos) as usize;
            let to=requested.end.min(end).saturating_sub(pos) as usize;
            yield output.slice(from..to);
            pos=end;
        }
    })
}

fn ensure_range(source: &Remote, range: &Range<u64>) -> Result<()> {
    ensure!(
        range.start < range.end && range.end <= source.size,
        IntegrityError::Length
    );
    ensure!(
        source.version.is_some()
            || source
                .tag
                .as_ref()
                .is_some_and(|tag| !tag.is_empty() && !tag.starts_with("W/")),
        IntegrityError::RawMetadata
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_small_reads_and_adjacent_parallel_ranges() {
        let p = Size::MiB1 as u64;
        assert_eq!(bounds(&(p - 1..p + 1), None, 9 * p), (p - 1..p + 1, 2));
        assert_eq!(
            bounds(&(p - 1..p + 1), Some(Size::MiB1), 9 * p),
            (0..2 * p, 2 * p)
        );
        assert_eq!(bounds(&(11..p + 12), None, 9 * p), (11..p + 12, p));
        assert_eq!(
            bounds(&(p..9 * p + 3), Some(Size::MiB1), 9 * p + 3),
            (p..9 * p + 3, 8 * p)
        );
    }
}
