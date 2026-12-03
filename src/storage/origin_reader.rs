use super::{Area, Disk, local::Reservation};
use bytes::Bytes;
use futures_util::stream::BoxStream;
use std::{io, sync::Arc, time::Duration};
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncWriteExt},
    sync::{OwnedSemaphorePermit, mpsc, oneshot, watch},
};

const MAX_SPILL: u64 = 64 * 1024 * 1024;
const CHUNK: usize = 64 * 1024;

struct Tail {
    file: File,
    written: watch::Receiver<u64>,
    suffix: mpsc::Receiver<Bytes>,
    error: oneshot::Receiver<io::Error>,
    _space: Arc<Reservation>,
}
struct Spill {
    file: File,
    written: watch::Sender<u64>,
    space: Arc<Reservation>,
}

pub(crate) struct ReaderFeed {
    queue: Option<mpsc::Sender<Bytes>>,
    tail: Option<oneshot::Sender<io::Result<Tail>>>,
    spill: Option<Spill>,
    spill_error: Option<oneshot::Sender<io::Error>>,
    remaining: Option<u64>,
    disk: Arc<Disk>,
    tried: bool,
}

pub(crate) fn reader(
    disk: Arc<Disk>,
    length: Option<u64>,
    memory: Arc<OwnedSemaphorePermit>,
) -> (
    ReaderFeed,
    BoxStream<'static, io::Result<Bytes>>,
    oneshot::Sender<bool>,
) {
    let (queue, mut items) = mpsc::channel(8);
    let (tail, next) = oneshot::channel::<io::Result<Tail>>();
    let (complete, result) = oneshot::channel();
    let body = async_stream::try_stream! {
        while let Some(bytes) = items.recv().await {
            yield bytes;
        }
        if let Ok(tail) = next.await {
            let mut tail = tail?;
            let mut offset = 0;
            loop {
                let high = *tail.written.borrow_and_update();
                if offset == high {
                    if tail.written.changed().await.is_err() {
                        break;
                    }
                    continue;
                }
                let mut bytes = vec![0; (high - offset).min(CHUNK as u64) as usize];
                tail.file.read_exact(&mut bytes).await?;
                offset += bytes.len() as u64;
                yield super::external::buffered(bytes, &memory);
            }
            drop((tail.file, tail._space));
            while let Some(bytes) = tail.suffix.recv().await {
                yield bytes;
            }
            if let Ok(error) = tail.error.await {
                Err(error)?;
            }
        }
        if !matches!(result.await, Ok(true)) {
            Err(io::Error::other("origin fill interrupted"))?;
        }
    };
    (
        ReaderFeed {
            queue: Some(queue),
            tail: Some(tail),
            spill: None,
            spill_error: None,
            remaining: length,
            disk,
            tried: false,
        },
        Box::pin(body),
        complete,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;
    use tokio::sync::Semaphore;

    #[tokio::test]
    async fn stalled_readers_preserve_the_body_and_release_scratch_space() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let disk = Disk::workspace(root.path().to_owned(), None, 0, 1);
        let memory = Arc::new(Arc::new(Semaphore::new(1)).acquire_owned().await?);
        let (mut feed, mut body, done) = reader(disk.clone(), Some(12), memory);
        for n in 0..12 {
            feed.send(Bytes::from(vec![n])).await;
        }
        assert!(feed.spill.is_some());
        drop(feed);
        done.send(true).unwrap();
        let mut received = Vec::new();
        while let Some(bytes) = body.next().await {
            received.extend_from_slice(&bytes?);
        }
        assert_eq!(received, (0..12).collect::<Vec<u8>>());
        assert_eq!(disk.used()[Area::Cache as usize], 0);
        Ok(())
    }

    #[tokio::test]
    async fn unknown_length_continues_in_order_when_the_spill_fills() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let disk = Disk::workspace(root.path().to_owned(), None, 0, 1);
        let memory = Arc::new(Arc::new(Semaphore::new(1)).acquire_owned().await?);
        let (mut feed, mut body, done) = reader(disk.clone(), None, memory);
        feed.send(Bytes::from_static(b"prefix")).await;
        feed.spill(4).await;
        feed.send(Bytes::from_static(b"body")).await;
        feed.send(Bytes::from_static(b"suffix")).await;
        assert!(feed.spill.is_none());
        assert_eq!(disk.used()[Area::Cache as usize], 4);
        drop(feed);
        done.send(true).unwrap();
        let mut received = Vec::new();
        while let Some(bytes) = body.next().await {
            received.extend_from_slice(&bytes?);
        }
        assert_eq!(received, b"prefixbodysuffix");
        assert_eq!(disk.used()[Area::Cache as usize], 0);
        Ok(())
    }
}

impl ReaderFeed {
    async fn spill(&mut self, length: u64) {
        self.tried = true;
        let disk = self.disk.clone();
        let files = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
            let space = Arc::new(disk.reserve_at(Area::Cache, length, false, &disk.root)?);
            // A waiting client must leave space for the fill itself.
            let mut ingress = disk.reserve_space(&disk.root, disk.floor, length)?;
            ingress.defer();
            let tmp = tempfile::NamedTempFile::new_in(&disk.root)?;
            let input = tmp.reopen()?;
            Ok((
                File::from_std(tmp.into_file()),
                File::from_std(input),
                space,
            ))
        })
        .await;
        let Ok(Ok((output, input, space))) = files else {
            return;
        };
        let (written, progress) = watch::channel(0);
        let (queue, suffix) = mpsc::channel(8);
        let (failure, error) = oneshot::channel();
        let tail = Tail {
            file: input,
            written: progress,
            suffix,
            error,
            _space: space.clone(),
        };
        if self.tail.take().is_some_and(|tx| tx.send(Ok(tail)).is_ok()) {
            self.queue = Some(queue);
            self.spill_error = Some(failure);
            self.spill = Some(Spill {
                file: output,
                written,
                space,
            });
        } else {
            self.queue = None;
        }
    }

    fn fail(&mut self, error: io::Error) {
        if let Some(tx) = self.spill_error.take() {
            let _ = tx.send(error);
        } else if let Some(tx) = self.tail.take() {
            let _ = tx.send(Err(error));
        }
        self.queue = None;
        self.spill = None;
    }

    async fn write_spill(&mut self, bytes: &Bytes) -> bool {
        let Some(spill) = &mut self.spill else {
            return false;
        };
        if spill.written.is_closed() {
            self.spill = None;
            self.queue = None;
            return true;
        }
        if bytes.len() as u64 > spill.space.bytes - *spill.written.borrow() {
            // The reader drains the file before accepting subsequent bytes from the queue.
            self.spill = None;
            return false;
        }
        let result = async {
            spill.file.write_all(bytes).await?;
            spill.file.flush().await
        }
        .await;
        match result {
            Ok(()) => spill.written.send_modify(|n| *n += bytes.len() as u64),
            Err(error) => self.fail(error),
        }
        true
    }

    pub(crate) async fn send(&mut self, bytes: Bytes) {
        let left = self.remaining;
        self.remaining = left.and_then(|n| n.checked_sub(bytes.len() as u64));
        if self.write_spill(&bytes).await {
            return;
        }
        if let Some(queue) = self.queue.as_ref() {
            let bytes = match queue.try_send(bytes.clone()) {
                Ok(()) => return,
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    self.queue = None;
                    return;
                }
                Err(mpsc::error::TrySendError::Full(bytes)) => bytes,
            };
            let length = left.unwrap_or(MAX_SPILL);
            if !self.tried && (1..=MAX_SPILL).contains(&length) {
                match tokio::time::timeout(Duration::from_millis(20), queue.send(bytes.clone()))
                    .await
                {
                    Ok(_) => return,
                    Err(_) => {
                        self.spill(length).await;
                        if self.write_spill(&bytes).await {
                            return;
                        }
                    }
                }
            }
            if let Some(queue) = self.queue.as_ref() {
                if !matches!(
                    tokio::time::timeout(Duration::from_secs(30), queue.send(bytes)).await,
                    Ok(Ok(()))
                ) {
                    self.fail(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "origin reader stalled",
                    ));
                }
            }
        }
    }
}
