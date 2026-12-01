use super::noise::{RECORD_LIMIT, Reader, Writer};
use anyhow::{Context, Result, ensure};
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use uuid::Uuid;

const HEADER: usize = 12;
pub(super) const FRAME: usize = 32 * 1024;
const DESCRIPTOR: usize = 129;

// The application marks only immutable spans produced by a successful chunk encryption.
#[derive(Clone, Copy)]
pub(crate) struct Binding {
    pub source: Uuid,
    pub operation: Uuid,
    pub fragment: Uuid,
    pub revision: u64,
    pub source_offset: u64,
    pub fragment_offset: u64,
}

#[derive(Clone, Copy)]
pub(crate) struct Mark {
    pub binding: Binding,
    pub from_end: usize,
    pub length: usize,
}

#[derive(Clone, Copy)]
struct Span {
    start: u64,
    length: usize,
    binding: Binding,
}

#[derive(Default)]
struct Position {
    consumed: u64,
    spans: VecDeque<Span>,
}
#[derive(Default)]
pub(crate) struct Cursor {
    written: AtomicU64,
    position: Mutex<Position>,
}

impl Cursor {
    pub(super) fn wrote(&self, length: usize) {
        self.written.fetch_add(length as u64, Ordering::Relaxed);
    }
    pub(super) fn mark(&self, mark: Mark, message: usize) {
        if mark.length == 0 || mark.length > mark.from_end || mark.from_end > message {
            return;
        }
        let Some(start) = self
            .written
            .load(Ordering::Relaxed)
            .checked_add((message - mark.from_end) as u64)
        else {
            return;
        };
        let mut pos = self.position.lock().unwrap();
        if pos.spans.len() < 16 && start >= pos.consumed {
            pos.spans.push_back(Span {
                start,
                length: mark.length,
                binding: mark.binding,
            });
        }
    }
    fn frame(&self, size: usize) -> Result<Option<(usize, Span)>> {
        let mut pos = self.position.lock().unwrap();
        let start = pos.consumed;
        let end = start
            .checked_add(size as u64)
            .context("node stream offset overflow")?;
        let mut best: Option<(usize, Span)> = None;
        for span in &pos.spans {
            if span.start >= end {
                break;
            }
            let low = span.start.max(start);
            let high = span.start.saturating_add(span.length as u64).min(end);
            let length = high.saturating_sub(low) as usize;
            if length < 256 || best.is_some_and(|(_, prior)| prior.length >= length) {
                continue;
            }
            let skip = low - span.start;
            let mut binding = span.binding;
            binding.source_offset = binding
                .source_offset
                .checked_add(skip)
                .context("encoded offset overflow")?;
            binding.fragment_offset = binding
                .fragment_offset
                .checked_add(skip)
                .context("fragment offset overflow")?;
            best = Some((
                (low - start) as usize,
                Span {
                    start: low,
                    length,
                    binding,
                },
            ));
        }
        pos.consumed = end;
        while pos
            .spans
            .front()
            .is_some_and(|s| s.start.saturating_add(s.length as u64) <= end)
        {
            pos.spans.pop_front();
        }
        Ok(best)
    }
}

#[derive(Default)]
pub(super) struct Registry {
    streams: Mutex<HashMap<u32, Weak<Cursor>>>,
    pub(super) sent: AtomicU64,
    pub(super) received: AtomicU64,
}
impl Registry {
    pub(super) fn register(&self, id: u32) -> Arc<Cursor> {
        let cursor = Arc::new(Cursor::default());
        let mut streams = self.streams.lock().unwrap();
        streams.retain(|_, c| c.strong_count() > 0);
        streams.insert(id, Arc::downgrade(&cursor));
        cursor
    }
    fn cursor(&self, id: u32) -> Option<Arc<Cursor>> {
        self.streams
            .lock()
            .unwrap()
            .get(&id)
            .and_then(Weak::upgrade)
    }
}

fn mux_size(header: &[u8]) -> Result<usize> {
    ensure!(
        header.len() == HEADER && header[0] == 0 && header[1] <= 3,
        "invalid node multiplex header"
    );
    let length = if header[1] == 0 {
        u32::from_be_bytes(header[8..12].try_into()?) as usize
    } else {
        0
    };
    ensure!(length <= FRAME, "node multiplex frame exceeds budget");
    Ok(length)
}

pub(super) async fn transmit(
    mut mux: impl AsyncRead + Unpin,
    writer: &mut Writer,
    registry: &Registry,
) -> Result<()> {
    let mut head = [0u8; HEADER];
    let mut data = vec![0; FRAME];
    let mut record = Vec::with_capacity(FRAME + DESCRIPTOR);
    loop {
        mux.read_exact(&mut head).await?;
        let len = mux_size(&head)?;
        mux.read_exact(&mut data[..len]).await?;
        let id = u32::from_be_bytes(head[4..8].try_into()?);
        let marked = match registry.cursor(id) {
            Some(cursor) if len > 0 => cursor.frame(len)?,
            _ => None,
        };
        record.clear();
        if let Some((offset, span)) = marked {
            let end = offset + span.length;
            let raw = &data[offset..end];
            let b = span.binding;
            record.push(1);
            record.extend_from_slice(&head);
            record.extend_from_slice(&(offset as u16).to_be_bytes());
            record.extend_from_slice(&(span.length as u16).to_be_bytes());
            record.extend_from_slice(&span.start.to_be_bytes());
            for id in [b.source, b.operation, b.fragment] {
                record.extend_from_slice(id.as_bytes());
            }
            for offset in [b.revision, b.source_offset, b.fragment_offset] {
                record.extend_from_slice(&offset.to_be_bytes());
            }
            record.extend_from_slice(blake3::hash(raw).as_bytes());
            debug_assert_eq!(record.len(), DESCRIPTOR);
            record.extend_from_slice(&data[..offset]);
            record.extend_from_slice(&data[end..len]);
            writer.write(&record).await?;
            writer.write_ciphertext(raw).await?;
            registry
                .sent
                .fetch_add(span.length as u64, Ordering::Relaxed);
        } else {
            record.push(0);
            record.extend_from_slice(&head);
            record.extend_from_slice(&data[..len]);
            writer.write(&record).await?;
        }
    }
}

pub(super) async fn receive(
    reader: &mut Reader,
    mut mux: impl AsyncWrite + Unpin,
    registry: &Registry,
) -> Result<()> {
    let mut record = vec![0; RECORD_LIMIT];
    let mut data = vec![0; FRAME];
    loop {
        let size = reader.read(&mut record).await?;
        ensure!(size >= 1 + HEADER, "truncated node multiplex record");
        let head = &record[1..1 + HEADER];
        let len = mux_size(head)?;
        match record[0] {
            0 => {
                ensure!(
                    size == 1 + HEADER + len,
                    "invalid node multiplex record length"
                );
                mux.write_all(&record[1..size]).await?;
            }
            1 => {
                ensure!(
                    size >= DESCRIPTOR && head[1] == 0,
                    "invalid encoded range descriptor"
                );
                let start = u16::from_be_bytes(record[13..15].try_into()?) as usize;
                let count = u16::from_be_bytes(record[15..17].try_into()?) as usize;
                let end = start + count;
                ensure!(
                    count > 0 && end <= len && size == DESCRIPTOR + len - count,
                    "invalid encoded range length"
                );
                for field in record[25..73].chunks_exact(16) {
                    ensure!(
                        !Uuid::from_slice(field)?.is_nil(),
                        "missing encoded range identity"
                    );
                }
                ensure!(
                    u64::from_be_bytes(record[73..81].try_into()?) > 0,
                    "invalid encoded range revision"
                );
                reader.read_ciphertext(&mut data[start..end]).await?;
                ensure!(
                    blake3::hash(&data[start..end]).as_bytes()
                        == &record[DESCRIPTOR - 32..DESCRIPTOR],
                    "encoded range verification failed"
                );
                data[..start].copy_from_slice(&record[DESCRIPTOR..DESCRIPTOR + start]);
                data[end..len].copy_from_slice(&record[DESCRIPTOR + start..size]);
                mux.write_all(head).await?;
                mux.write_all(&data[..len]).await?;
                registry.received.fetch_add(count as u64, Ordering::Relaxed);
            }
            _ => anyhow::bail!("unknown node multiplex record"),
        }
    }
}
