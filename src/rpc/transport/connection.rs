use super::{
    noise::{Link, RECORD_LIMIT},
    stream::{Permits, Usage},
};
use anyhow::Result;
use std::sync::{Arc, atomic::Ordering};
use std::{
    future::poll_fn,
    task::{Poll, ready},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::{mpsc, oneshot},
};
use tokio_util::compat::{Compat, TokioAsyncReadCompatExt};

pub(crate) use super::stream::Stream;
type Opening = (oneshot::Sender<Result<Stream, tonic::Status>>, Permits);

#[derive(Clone)]
pub(crate) struct Connection {
    pub(super) established: tokio::time::Instant,
    pub(crate) executor: Option<uuid::Uuid>,
    pub(super) remote_ip: Option<std::net::IpAddr>,
    pub(super) mapped: bool,
    opens: mpsc::Sender<Opening>,
    pub(super) congestion: Option<String>,
    usage: Arc<Usage>,
    stop: watch::Sender<bool>,
}

impl Connection {
    pub(crate) fn in_flight(&self) -> usize {
        self.usage.in_flight()
    }
    pub(crate) fn queued(&self) -> usize {
        self.opens.max_capacity() - self.opens.capacity()
    }
    pub(crate) fn wait_samples(&self) -> u64 {
        self.usage.waits.load(Ordering::Relaxed)
    }
    pub(super) fn open_wait(&self) -> (u64, u64) {
        (
            self.usage.open_wait_us.load(Ordering::Relaxed),
            self.usage.completed_opens.load(Ordering::Relaxed),
        )
    }
    pub(crate) fn bytes(&self) -> u64 {
        self.usage.bytes.load(Ordering::Relaxed)
    }
    pub(crate) fn ciphertext_bytes(&self) -> (u64, u64) {
        self.usage.records.as_ref().map_or((0, 0), |registry| {
            (
                registry.sent.load(Ordering::Relaxed),
                registry.received.load(Ordering::Relaxed),
            )
        })
    }

    pub(crate) fn same(&self, other: &Self) -> bool {
        self.opens.same_channel(&other.opens)
    }
    pub(crate) fn close(&self) {
        self.stop.send_replace(true);
    }
    pub(super) fn drain(&self) {
        self.usage.local.close();
        if self.in_flight() == 0 {
            return self.close();
        }
        let connection = self.clone();
        tokio::spawn(async move {
            while connection.in_flight() > 0 && !connection.opens.is_closed() {
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            }
            connection.close();
        });
    }
    pub(crate) fn is_closed(&self) -> bool {
        self.opens.is_closed()
    }

    pub(super) async fn closed(&self) {
        self.opens.closed().await;
    }

    pub(crate) async fn open(&self) -> Result<Stream, tonic::Status> {
        if self.usage.local.is_closed() {
            return Err(tonic::Status::unavailable("node address is draining"));
        }
        let permits = self.usage.reserve().ok_or_else(|| {
            self.usage.waits.fetch_add(1, Ordering::Relaxed);
            tonic::Status::resource_exhausted("node stream budget is full")
        })?;
        self.open_reserved(permits).await
    }

    pub(super) async fn open_pending(&self, prefetch: bool) -> Result<Stream, tonic::Status> {
        if prefetch {
            // Keep the second half of a busy connection available for foreground reads.
            if self.in_flight() * 2 >= self.usage.maximum {
                return Err(tonic::Status::resource_exhausted(
                    "pending prefetch is busy",
                ));
            }
            return self.open().await;
        }
        // Foreground requests share the admission deadline with the remote reader.
        if let Some(permits) = self.usage.reserve() {
            return self.open_reserved(permits).await;
        }
        self.usage.waits.fetch_add(1, Ordering::Relaxed);
        let closed = || tonic::Status::unavailable("node connection closed");
        let permits = tokio::select! {
            _ = self.closed() => return Err(closed()),
            result = self.usage.acquire() => result.map_err(|_| closed())?,
        };
        if self.usage.local.is_closed() {
            return Err(tonic::Status::unavailable("node address is draining"));
        }
        self.open_reserved(permits).await
    }

    async fn open_reserved(&self, permits: Permits) -> Result<Stream, tonic::Status> {
        let (tx, rx) = oneshot::channel();
        let started = tokio::time::Instant::now();
        self.opens
            .try_send((tx, permits))
            .map_err(|err| match err {
                mpsc::error::TrySendError::Full(_) => {
                    self.usage.waits.fetch_add(1, Ordering::Relaxed);
                    tonic::Status::resource_exhausted("node stream queue is full")
                }
                mpsc::error::TrySendError::Closed(_) => {
                    tonic::Status::unavailable("node connection closed")
                }
            })?;
        let result = rx
            .await
            .map_err(|_| tonic::Status::unavailable("node stream closed before opening"))?;
        let elapsed = started.elapsed();
        self.usage.open_wait_us.fetch_add(
            elapsed.as_micros().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
        self.usage.completed_opens.fetch_add(1, Ordering::Relaxed);
        if elapsed >= std::time::Duration::from_millis(1) || result.is_err() {
            self.usage.waits.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    pub(crate) fn start(
        link: Link,
        initiated: bool,
        max_streams: usize,
    ) -> (Self, mpsc::Receiver<Stream>) {
        Self::with_budget(
            link,
            initiated,
            max_streams,
            Arc::new(Semaphore::new(max_streams)),
            None,
        )
    }

    pub(super) fn with_budget(
        link: Link,
        initiated: bool,
        max_streams: usize,
        global: Arc<Semaphore>,
        physical: Option<OwnedSemaphorePermit>,
    ) -> (Self, mpsc::Receiver<Stream>) {
        let data = link.lane == super::noise::Lane::Data;
        let (mut connection, incoming) = Self::multiplex(
            super::noise::Socket {
                reader: link.reader,
                writer: link.writer,
                congestion: link.congestion,
            },
            initiated,
            max_streams,
            global,
            physical,
            data,
        );
        connection.executor = Some(link.peer.claims.node_id);
        connection.remote_ip = link.remote_ip;
        connection.mapped = link.mapped;
        (connection, incoming)
    }

    pub(crate) fn from_socket(
        socket: super::noise::Socket,
        initiated: bool,
        max_streams: usize,
        global: Arc<Semaphore>,
        physical: Option<OwnedSemaphorePermit>,
    ) -> (Self, mpsc::Receiver<Stream>) {
        Self::multiplex(socket, initiated, max_streams, global, physical, false)
    }

    fn multiplex(
        socket: super::noise::Socket,
        initiated: bool,
        max_streams: usize,
        global: Arc<Semaphore>,
        physical: Option<OwnedSemaphorePermit>,
        data: bool,
    ) -> (Self, mpsc::Receiver<Stream>) {
        let congestion = socket.congestion;
        let (mut rx, mut tx) = (socket.reader, socket.writer);
        let max_streams = max_streams.clamp(1, 64);
        let (stop, mut stopping) = watch::channel(false);
        let usage = Arc::new(Usage {
            records: data.then(|| Arc::new(super::records::Registry::default())),
            maximum: max_streams,
            local: Arc::new(Semaphore::new(max_streams)),
            global,
            bytes: Default::default(),
            waits: Default::default(),
            completed_opens: Default::default(),
            open_wait_us: Default::default(),
        });
        let (opens, requests) = mpsc::channel(max_streams);
        let (send, incoming) = mpsc::channel(max_streams);
        let (socket, pipe) = tokio::io::duplex(RECORD_LIMIT);
        let (mut plain_rx, mut plain_tx) = tokio::io::split(pipe);
        let mut config = yamux::Config::default();
        // Both ends may open their full allowance before observing the other end's streams.
        let wire_streams = max_streams * 2;
        let mut receive_window = wire_streams * 256 * 1024;
        if data {
            receive_window += 4 * 1024 * 1024;
        }
        config
            .set_split_send_size(super::records::FRAME)
            .set_max_num_streams(wire_streams)
            .set_max_connection_receive_window(Some(receive_window));
        let mode = if initiated {
            yamux::Mode::Client
        } else {
            yamux::Mode::Server
        };
        let session = yamux::Connection::new(socket.compat(), config, mode);
        let records = usage.records.clone();
        let meter = usage.clone();
        tokio::spawn(async move {
            let _physical = physical;
            let encrypt = async {
                if let Some(registry) = &records {
                    return super::records::transmit(&mut plain_rx, &mut tx, registry).await;
                }
                let mut buf = vec![0; RECORD_LIMIT];
                loop {
                    let n = plain_rx.read(&mut buf).await?;
                    if n == 0 {
                        return Ok(());
                    }
                    tx.write(&buf[..n]).await?;
                }
            };
            let decrypt = async {
                if let Some(registry) = &records {
                    return super::records::receive(&mut rx, &mut plain_tx, registry).await;
                }
                let mut buf = vec![0; RECORD_LIMIT];
                loop {
                    let n = rx.read(&mut buf).await?;
                    plain_tx.write_all(&buf[..n]).await?;
                }
            };
            let result: Result<()> = tokio::select! {
                r = drive(session, requests, send, meter) => r,
                _ = stopping.wait_for(|stop| *stop) => Ok(()),
                r = encrypt => r,
                r = decrypt => r,
            };
            if let Err(error) = result {
                tracing::debug!(%error, "node connection closed");
            }
        });
        (
            Self {
                established: tokio::time::Instant::now(),
                executor: None,
                remote_ip: None,
                mapped: false,
                opens,
                usage,
                stop,
                congestion,
            },
            incoming,
        )
    }
}

async fn drive(
    mut connection: yamux::Connection<Compat<tokio::io::DuplexStream>>,
    mut requests: mpsc::Receiver<Opening>,
    incoming: mpsc::Sender<Stream>,
    usage: Arc<Usage>,
) -> Result<()> {
    let mut pending = None;
    loop {
        let active = poll_fn(|cx| {
            if pending.is_none() {
                match requests.poll_recv(cx) {
                    Poll::Ready(Some(open)) => pending = Some(open),
                    Poll::Ready(None) => return Poll::Ready(Ok(false)),
                    Poll::Pending => {}
                }
            }
            if pending.as_ref().is_some_and(|(reply, _)| reply.is_closed()) {
                pending = None;
                cx.waker().wake_by_ref();
            }
            if pending.is_some()
                && let Poll::Ready(stream) = connection.poll_new_outbound(cx)
            {
                let stream = stream?;
                let (reply, permits) = pending.take().unwrap();
                let _ = reply.send(Ok(usage.wrap(stream, permits)));
                cx.waker().wake_by_ref();
            }
            match ready!(connection.poll_next_inbound(cx)) {
                Some(Ok(stream)) => {
                    if let Some(permits) = usage.reserve() {
                        let _ = incoming.try_send(usage.wrap(stream, permits));
                    }
                    Poll::Ready(Ok(true))
                }
                Some(Err(error)) => Poll::Ready(Err(error)),
                None => Poll::Ready(Ok(false)),
            }
        })
        .await?;
        if !active {
            return Ok(());
        }
    }
}
