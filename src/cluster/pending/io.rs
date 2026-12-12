use super::{File, Permit};
use crate::{
    cluster::{IdentityFile, certificate::Certificate},
    content::codec,
    rpc::{
        transport::{
            channel, control, message,
            noise::Lane,
            peers::{Contacts, Routes},
            pool::Call,
        },
        wire,
    },
    storage::cache::CacheFile,
};
use anyhow::{Context, Result, ensure};
use bytes::{Bytes, BytesMut};
use futures_util::{StreamExt, stream::BoxStream};
use std::{
    ops::Range,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt},
    sync::Semaphore,
};
use tonic::Status;

const ADMISSION: Duration = Duration::from_secs(8);

pub(crate) struct Serving {
    file: IdentityFile,
    root: PathBuf,
    slots: Arc<Semaphore>,
    pub(crate) readers: Option<Arc<crate::storage::relay::cache::Readers>>,
}
impl Serving {
    pub fn new(file: IdentityFile, root: PathBuf, slots: Arc<Semaphore>) -> Self {
        Self {
            file,
            root,
            slots,
            readers: None,
        }
    }
    pub async fn serve(
        &self,
        mut call: Call,
        admit: impl std::future::Future<Output = Result<(), Status>>,
    ) {
        let outcome = async {
            if call.lane != Lane::Data {
                return Err(Status::permission_denied(
                    "pending reads require a data connection",
                ));
            }
            let request: wire::PendingRead = tokio::time::timeout(
                Duration::from_secs(10),
                control::input(&mut call.stream, 8192),
            )
            .await
            .map_err(|_| Status::deadline_exceeded("pending request stalled"))??;
            let end = request
                .offset
                .checked_add(u64::from(request.length))
                .ok_or_else(|| Status::invalid_argument("invalid pending range"))?;
            let range = request.offset..end;
            let permit: Permit = serde_json::from_slice(&request.permit)
                .map_err(|_| Status::invalid_argument("invalid pending permit"))?;
            permit
                .check(
                    &self.file.authority,
                    &call.peer.claims,
                    &self.file.certificate.claims,
                    &range,
                )
                .map_err(|_| Status::permission_denied("invalid pending read authorization"))?;
            admit.await?;
            let _slot = read_slot(&self.slots, request.prefetch).await?;
            if permit.grant.expires <= chrono::Utc::now().timestamp() {
                return Err(Status::permission_denied(
                    "pending read authorization expired",
                ));
            }
            let (mut file, length, compressed) = open_range(&self.root, &permit.grant.file, range)
                .await
                .map_err(|e| {
                    tracing::debug!(error=%e,"pending source could not be read");
                    if e.is::<codec::IntegrityError>() {
                        Status::data_loss("pending source length changed")
                    } else {
                        Status::unavailable("pending source unavailable")
                    }
                })?;
            let window = match permit.grant.file {
                File::Raw { .. } => length.min(256 * 1024),
                _ => length,
            };
            let mut data = vec![0; window];
            let mut remaining = length;
            while remaining > 0 {
                let count = remaining.min(data.len());
                file.read_exact(&mut data[..count]).await.map_err(|e| {
                    if e.kind() == std::io::ErrorKind::UnexpectedEof {
                        Status::data_loss("pending source length changed")
                    } else {
                        Status::unavailable("pending source unavailable")
                    }
                })?;
                if remaining == length {
                    message::accept(&mut call.stream).await?;
                }
                for part in data[..count].chunks(crate::content::fragment::UNIT) {
                    message::send_message(
                        &mut call.stream,
                        &wire::PendingData {
                            data: part.to_vec(),
                            compressed,
                        },
                        crate::content::fragment::UNIT + 32,
                    )
                    .await
                    .map_err(|_| Status::unavailable("pending reader disconnected"))?;
                }
                remaining -= count;
            }
            message::finish(&mut call.stream)
                .await
                .map_err(|_| Status::unavailable("pending reader disconnected"))?;
            if let Some(readers) = &self.readers
                && let File::Raw { id, .. } = permit.grant.file
            {
                readers.saw(id, permit.grant.reader);
            }
            Ok(())
        };
        let result = tokio::time::timeout(Duration::from_secs(45), outcome)
            .await
            .unwrap_or_else(|_| Err(Status::deadline_exceeded("pending read expired")));
        if let Err(status) = result {
            let _ = message::status(&mut call.stream, &status).await;
        }
    }
}
async fn read_slot(
    slots: &Arc<Semaphore>,
    prefetch: bool,
) -> Result<tokio::sync::OwnedSemaphorePermit, Status> {
    // The authenticated transport already bounds open streams and the request header.
    // Speculation may start only when a foreground read could still take a slot.
    if !prefetch {
        return tokio::time::timeout(ADMISSION / 2, slots.clone().acquire_owned())
            .await
            .map_err(|_| Status::resource_exhausted("pending reads are busy"))?
            .map_err(|_| Status::unavailable("pending source is stopping"));
    }
    let mut available = slots
        .clone()
        .try_acquire_many_owned(2)
        .map_err(|_| Status::resource_exhausted("pending reads are busy"))?;
    Ok(available.split(1).expect("one pending read slot acquired"))
}

async fn open(path: PathBuf) -> Result<tokio::fs::File> {
    let mut options = tokio::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    let file = options.open(path).await?;
    ensure!(
        file.metadata().await?.is_file(),
        "pending source is not a regular file"
    );
    Ok(file)
}
async fn open_range(
    root: &Path,
    source: &File,
    range: Range<u64>,
) -> Result<(tokio::fs::File, usize, bool)> {
    let (mut file, at, length, compressed) = match source {
        File::Chunk { id, size } => {
            let mut found = None;
            for (kind, compressed) in [
                (CacheFile::PendingChunk(false), false),
                (CacheFile::PendingChunk(true), true),
                (CacheFile::Chunk(false), false),
                (CacheFile::Chunk(true), true),
            ] {
                match open(kind.path(root, *id)).await {
                    Ok(file) => {
                        found = Some((file, compressed));
                        break;
                    }
                    Err(e)
                        if e.downcast_ref::<std::io::Error>()
                            .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound) => {}
                    Err(e) => return Err(e),
                }
            }
            let (file, compressed) = found.context("pending chunk is no longer on this node")?;
            let len = file.metadata().await?.len();
            ensure!(
                len > 0 && len <= *size && (compressed || len == *size),
                codec::IntegrityError::Length
            );
            (file, 0, len, compressed)
        }
        File::Raw { id, size, .. } => {
            let f = match open(CacheFile::PendingRaw.path(root, *id)).await {
                Ok(file) => file,
                Err(e)
                    if e.downcast_ref::<std::io::Error>()
                        .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound) =>
                {
                    open(CacheFile::Raw.path(root, *id)).await?
                }
                Err(e) => return Err(e),
            };
            ensure!(
                f.metadata().await?.len() == *size,
                codec::IntegrityError::Length
            );
            (f, range.start, range.end - range.start, false)
        }
        File::Fragment {
            id,
            size,
            candidate,
            raw_part,
            at,
        } => {
            let path = if let Some(raw) = raw_part {
                CacheFile::PendingRaw
                    .path(root, *raw)
                    .with_extension("part")
            } else if let Some(file) = candidate {
                root.join("pending/multipart/candidate")
                    .join(file.simple().to_string())
            } else {
                root.join("pending/multipart/fragment")
                    .join(id.simple().to_string())
            };
            let file = open(path).await?;
            let limit = file.metadata().await?.len();
            ensure!(
                at.checked_add(*size).is_some_and(|end| end <= limit)
                    && (candidate.is_some() || raw_part.is_some() || (*at == 0 && *size == limit)),
                codec::IntegrityError::Length
            );
            (file, *at, *size, false)
        }
    };
    file.seek(std::io::SeekFrom::Start(at)).await?;
    Ok((file, usize::try_from(length)?, compressed))
}
pub(crate) type Renew =
    Arc<dyn Fn(Permit) -> futures_util::future::BoxFuture<'static, Result<Permit>> + Send + Sync>;
#[derive(Clone)]
pub(crate) struct Remote {
    contacts: Arc<Contacts>,
    pub permit: Permit,
    current: Arc<tokio::sync::Mutex<(i64, Vec<u8>)>>,
    renew: Renew,
    prefetch: bool,
}
impl Remote {
    pub(crate) fn prefetch(&self) -> Self {
        Self {
            prefetch: true,
            ..self.clone()
        }
    }
    pub(crate) fn is_prefetch(&self) -> bool {
        self.prefetch
    }
    pub(crate) fn different_region(&self, local: &str) -> bool {
        self.contacts
            .different_region(self.permit.grant.holder, local)
    }

    pub fn new(
        contacts: Arc<Contacts>,
        routes: Routes,
        permit: Permit,
        renew: Renew,
    ) -> Result<Self> {
        contacts.bind(routes);
        let encoded = serde_json::to_vec(&permit)?;
        let current = Arc::new(tokio::sync::Mutex::new((permit.grant.expires, encoded)));
        Ok(Self {
            contacts,
            permit,
            current,
            renew,
            prefetch: false,
        })
    }
    pub async fn read(&self, range: Range<u64>) -> Result<(Bytes, bool)> {
        self.fetch(range)
            .await
            .map_err(|cause| self.read_error(cause))
    }
    fn read_error(&self, cause: anyhow::Error) -> anyhow::Error {
        if cause.is::<codec::IntegrityError>() {
            return cause;
        }
        match cause.downcast_ref::<Status>().map(Status::code) {
            Some(tonic::Code::DataLoss) => cause.context(codec::IntegrityError::Length),
            Some(
                tonic::Code::PermissionDenied
                | tonic::Code::Unauthenticated
                | tonic::Code::InvalidArgument
                | tonic::Code::OutOfRange,
            ) => cause,
            _ => cause.context(super::Unavailable {
                window: self.permit.grant.window,
            }),
        }
    }
    async fn response(&self, range: Range<u64>) -> Result<channel::Receiver<wire::PendingData>> {
        ensure!(
            range.start >= self.permit.grant.range.start
                && range.end <= self.permit.grant.range.end
                && range.start < range.end,
            "pending read outside the window"
        );
        let length = range.end - range.start;
        let encoded = {
            let mut current = self.current.lock().await;
            if current.0 <= chrono::Utc::now().timestamp() + ADMISSION.as_secs() as i64 {
                let new = (self.renew)(self.permit.clone()).await?;
                let old = &self.permit.grant;
                let g = &new.grant;
                ensure!(
                    old.file == g.file
                        && old.reader == g.reader
                        && old.generation == g.generation
                        && old.holder == g.holder
                        && old.stream == g.stream
                        && old.revision == g.revision
                        && old.range == g.range
                        && g.expires > chrono::Utc::now().timestamp(),
                    "pending source changed during renewal"
                );
                *current = (g.expires, serde_json::to_vec(&new)?);
            }
            current.1.clone()
        };
        let request = wire::PendingRead {
            permit: encoded,
            offset: range.start,
            length: length.try_into()?,
            prefetch: self.prefetch,
        };
        let conn = self
            .contacts
            .by_id(self.permit.grant.holder, Lane::Data)
            .await?;
        channel::pending_read(
            &conn,
            &request,
            crate::content::fragment::UNIT + 32,
            8192,
            ADMISSION,
        )
        .await
    }
    async fn fetch(&self, range: Range<u64>) -> Result<(Bytes, bool)> {
        let mut input = self.response(range.clone()).await?;
        let length = range.end - range.start;
        let mut result = BytesMut::new();
        let mut compressed = None;
        while let Some(piece) =
            tokio::time::timeout(Duration::from_secs(12), input.message()).await??
        {
            ensure!(
                !piece.data.is_empty()
                    && piece.data.len() <= crate::content::fragment::UNIT
                    && result.len() + piece.data.len() <= length as usize
                    && compressed
                        .replace(piece.compressed)
                        .is_none_or(|v| v == piece.compressed),
                codec::IntegrityError::Metadata
            );
            result.extend_from_slice(&piece.data);
        }
        let compressed = compressed.ok_or(codec::IntegrityError::Length)?;
        ensure!(
            (compressed && matches!(self.permit.grant.file, File::Chunk { .. }))
                || (!compressed && result.len() == length as usize),
            codec::IntegrityError::Length
        );
        Ok((result.freeze(), compressed))
    }
    pub(crate) fn raw_pages(
        &self,
        range: Range<u64>,
        page_size: crate::content::raw_pages::Size,
    ) -> BoxStream<'_, Result<Bytes>> {
        let output = async_stream::try_stream! {
            let page = page_size as u64;
            if !matches!(self.permit.grant.file, File::Raw { page: signed, .. } if signed == page)
                || !range.start.is_multiple_of(page)
            {
                Err(codec::IntegrityError::RawMetadata)?;
            }
            let mut input = self.response(range.clone()).await?;
            let mut left = range.end - range.start;
            let mut page_bytes = BytesMut::with_capacity(left.min(page) as usize);
            while let Some(piece) = tokio::time::timeout(Duration::from_secs(12), input.message()).await?? {
                let mut data = piece.data.as_slice();
                if piece.compressed || data.is_empty() || data.len() > crate::content::fragment::UNIT
                    || data.len() as u64 > left {
                    Err(codec::IntegrityError::Length)?;
                }
                while !data.is_empty() {
                    let count = data.len().min(page as usize - page_bytes.len());
                    page_bytes.extend_from_slice(&data[..count]);
                    data = &data[count..];
                    left -= count as u64;
                    if page_bytes.len() == page as usize && left != 0 {
                        yield page_bytes.split().freeze();
                    }
                }
            }
            // The last page also needs a successful end-of-stream record.
            if left != 0 || page_bytes.is_empty() { Err(codec::IntegrityError::Length)?; }
            yield page_bytes.freeze();
        };
        output
            .map(|r| r.map_err(|cause| self.read_error(cause)))
            .boxed()
    }
}
pub async fn node_admits(node: &crate::node::NodeContext, peer: Certificate) -> Result<(), Status> {
    node.background_snapshot()?;
    node.client
        .resolve_peer(peer.claims.node_id, Some(&peer))
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn prefetch_keeps_the_last_source_slot_available() {
        let slots = Arc::new(Semaphore::new(2));
        let ahead = read_slot(&slots, true).await.unwrap();
        assert_eq!(slots.available_permits(), 1);
        assert_eq!(
            read_slot(&slots, true).await.unwrap_err().code(),
            tonic::Code::ResourceExhausted
        );
        let foreground = read_slot(&slots, false).await.unwrap();
        assert_eq!(slots.available_permits(), 0);
        let waiting = read_slot(&slots, false);
        tokio::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        drop(foreground);
        let next = waiting.await.unwrap();
        drop((next, ahead));
        assert_eq!(slots.available_permits(), 2);
    }
}
