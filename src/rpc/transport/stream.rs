use std::{
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::{OwnedSemaphorePermit, Semaphore},
};
use tokio_util::compat::{Compat, FuturesAsyncReadCompatExt};

pub(crate) struct Usage {
    pub(super) bytes: AtomicU64,
    pub(super) waits: AtomicU64,
    pub(super) completed_opens: AtomicU64,
    pub(super) open_wait_us: AtomicU64,
    pub(super) local: Arc<Semaphore>,
    pub(super) global: Arc<Semaphore>,
    pub(super) maximum: usize,
    pub(super) records: Option<Arc<super::records::Registry>>,
}

pub(crate) struct Stream {
    io: Compat<yamux::Stream>,
    usage: Arc<Usage>,
    pub(crate) cursor: Option<Arc<super::records::Cursor>>,
    _permits: Permits,
}

pub(super) type Permits = (OwnedSemaphorePermit, OwnedSemaphorePermit);

impl Usage {
    pub(super) fn reserve(&self) -> Option<Permits> {
        Some((
            self.local.clone().try_acquire_owned().ok()?,
            self.global.clone().try_acquire_owned().ok()?,
        ))
    }

    pub(super) async fn acquire(&self) -> Result<Permits, tokio::sync::AcquireError> {
        Ok((
            self.local.clone().acquire_owned().await?,
            self.global.clone().acquire_owned().await?,
        ))
    }

    pub(super) fn wrap(self: &Arc<Self>, stream: yamux::Stream, permits: Permits) -> Stream {
        Stream {
            cursor: self.records.as_ref().map(|r| r.register(stream.id().val())),
            io: stream.compat(),
            usage: self.clone(),
            _permits: permits,
        }
    }

    pub(super) fn in_flight(&self) -> usize {
        self.maximum - self.local.available_permits()
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let result = Pin::new(&mut self.io).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = &result {
            self.usage
                .bytes
                .fetch_add((buf.filled().len() - before) as u64, Ordering::Relaxed);
        }
        result
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let result = Pin::new(&mut self.io).poll_write(cx, bytes);
        if let Poll::Ready(Ok(n)) = result {
            if let Some(cursor) = &self.cursor {
                cursor.wrote(n);
            }
            self.usage.bytes.fetch_add(n as u64, Ordering::Relaxed);
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}
