use crate::model::Id;
use crate::{config, content::codec::MAX};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures_util::StreamExt;
use s3s::dto::StreamingBlob;
use std::sync::{Arc, Mutex};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use uuid::Uuid;

use super::{Active, App, Extent, StoredStream};

impl App {
    pub(super) async fn pending_source(
        &self,
        stream: Id,
        revision: Option<i64>,
        span: std::ops::Range<i64>,
        location: Uuid,
    ) -> Result<Option<crate::cluster::pending::io::Remote>> {
        if self.deployment_mode() != "single_control" {
            return Ok(None);
        }
        let Some(state) = self.node.get() else {
            return Ok(None);
        };
        let store = self.node_reads.clone();
        let key = self.secrets.credential_key.clone();
        let state = state.clone();
        let Some(permit) = store
            .embedded_source(&state, &key, stream, revision, span.clone(), location)
            .await?
        else {
            return Ok(None);
        };
        let revision = Some(permit.grant.revision);
        let renew = Arc::new(
            move |_: crate::cluster::pending::Permit| -> futures_util::future::BoxFuture<
                'static,
                Result<crate::cluster::pending::Permit>,
            > {
                let store = store.clone();
                let key = key.clone();
                let state = state.clone();
                let span = span.clone();
                Box::pin(async move {
                    store
                        .embedded_source(&state, &key, stream, revision, span, location)
                        .await?
                        .ok_or(crate::model::Error::SourceUnavailable.into())
                })
            },
        );
        Ok(Some(crate::cluster::pending::io::Remote::new(
            self.storage.pending_contacts.clone(),
            self.storage.native_control.routes(),
            permit,
            renew,
        )?))
    }

    async fn extent_chunk(
        &self,
        extent: &Extent,
        chunk: &crate::content::codec::Chunk,
        revision: Option<i64>,
        context: &crate::storage::ReadContext,
    ) -> Result<(Bytes, crate::storage::cache::ReadTrace)> {
        let result = self.storage.get_with_trace(chunk, Some(context)).await;
        if result.is_ok() || self.deployment_mode() != "single_control" {
            return result;
        }
        let location = if chunk.location_id.is_nil() {
            chunk.uuid
        } else {
            chunk.location_id
        };
        let Some(source) = self
            .pending_source(
                extent.stream_id,
                revision,
                extent.offset_bytes..extent.offset_bytes + i64::from(extent.length),
                location,
            )
            .await?
        else {
            return result;
        };
        let (bytes, compressed) = match source.read(0..chunk.raw_size.try_into()?).await {
            Ok(value) => value,
            Err(cause) => {
                if cause.is::<crate::cluster::pending::Unavailable>()
                    && let Some(ready) = self.chunks.ready_chunk(chunk.id).await?
                    && ready.uuid == chunk.uuid
                    && ready.hash == chunk.hash
                    && ready.raw_size == chunk.raw_size
                    && let Ok(value) = self.storage.get_with_trace(&ready, Some(context)).await
                {
                    return Ok(value);
                }
                return Err(cause);
            }
        };
        let pool = self
            .storage
            .store_backend(chunk.storage_id.context("missing chunk storage")?)?
            .compression
            .clone();
        let cpu = self.storage.cpu.clone().acquire_owned().await?;
        let chunk = chunk.clone();
        let bytes = tokio::task::spawn_blocking(move || {
            let _cpu = cpu;
            crate::content::codec::decode_cache_read(&chunk, bytes, compressed, &pool, true)
        })
        .await??;
        Ok((bytes, Default::default()))
    }
    pub async fn extent_bytes(&self, e: &Extent) -> Result<Bytes> {
        self.extent_bytes_with(e, &crate::storage::ReadContext::default())
            .await
    }
    pub(crate) async fn copy_extents(&self, destination: Id, source: &StoredStream) -> Result<()> {
        self.renew_write_lease(destination).await?;
        let source_target = self
            .chunks
            .storage_for_stream(source.id)
            .await?
            .context("source stream has no store")?;
        let destination_target = self
            .chunks
            .storage_for_stream(destination)
            .await?
            .context("destination stream has no store")?;
        let raw_revision = self.storage.raw_policy(destination_target)?;
        if source_target == destination_target
            && source.payload_type == "raw"
            && let Some(revision) = raw_revision
            && self.raw.copyable(source.id, destination_target).await?
        {
            let mut offset = 0;
            loop {
                self.renew_write_lease(destination).await?;
                let mut rows = self.raw.page(source.id, offset, source.size).await?;
                rows.retain(|row| row.offset_bytes >= offset);
                let (start, end, sources) =
                    crate::model::raw::copy_window(destination_target, &rows)?;
                ensure!(
                    start == offset && end <= source.size && (end > offset || source.size == 0),
                    "invalid raw copy mapping"
                );
                self.verify_raw_copy(destination, &rows, &sources).await?;
                #[cfg(feature = "fault-injection")]
                crate::faults::point("raw-copy-found").await;
                self.raw
                    .copy_references(destination, source.id, destination_target, revision, &rows)
                    .await?;
                if end == source.size {
                    return Ok(());
                }
                offset = end;
            }
        }
        if source.payload_type == "raw" || raw_revision.is_some() {
            return Box::pin(self.copy_payload(
                destination,
                destination_target,
                raw_revision,
                source,
            ))
            .await;
        }
        if source_target != destination_target {
            let context = crate::storage::ReadContext::default();
            let mut offset = 0;
            while offset < source.size {
                self.renew_write_lease(destination).await?;
                let rows = self.chunks.extents_for_copy(source.id, offset).await?;
                ensure!(!rows.is_empty(), "source mapping is incomplete");
                for row in rows {
                    ensure!(row.offset_bytes == offset, "invalid copy mapping");
                    let data = self.extent_bytes_with(&row, &context).await?;
                    self.put_chunk(destination, offset, data.to_vec(), false)
                        .await?;
                    offset += i64::from(row.length);
                }
            }
            return Ok(());
        }
        let mut offset = 0;
        while offset < source.size {
            self.renew_write_lease(destination).await?;
            let rows = self.chunks.extents_for_copy(source.id, offset).await?;
            ensure!(!rows.is_empty(), "source mapping is incomplete");
            let mut end = offset;
            let mut chunks = Vec::with_capacity(rows.len());
            for row in &rows {
                ensure!(
                    row.offset_bytes == end && row.fragment_id.is_none(),
                    "invalid copy mapping"
                );
                chunks.push(row.chunk_id.context("copy source has no chunk")?);
                end += i64::from(row.length);
            }
            ensure!(end <= source.size, "copy mapping exceeds source");
            chunks.sort_unstable();
            chunks.dedup();
            self.chunks
                .copy_references(destination, source.id, offset, end, &chunks)
                .await?;
            offset = end;
        }
        Ok(())
    }

    async fn verify_raw_copy(
        &self,
        destination: Id,
        rows: &[crate::model::raw::RawRange],
        sources: &[Id],
    ) -> Result<()> {
        let verify = async {
            for id in sources {
                let row = rows
                    .iter()
                    .find(|row| row.source.id == *id)
                    .context("raw copy source missing")?;
                // A cached body cannot establish that the shared physical source is intact.
                drop(self.storage.raw_reader_uncached(&row.source, true).await?);
            }
            Ok(())
        };
        if self.role == "single" {
            return verify.await;
        }
        let period =
            std::time::Duration::from_secs((self.write_lease_seconds()? / 3).max(1) as u64);
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        tokio::select! {
            result = verify => result,
            result = async {
                loop {
                    tick.tick().await;
                    self.renew_write_lease(destination).await?;
                }
            } => result,
        }
    }

    pub(crate) fn payload_bytes<'a>(
        &'a self,
        source: &'a StoredStream,
    ) -> impl futures_util::Stream<Item = Result<Bytes>> + Send + 'a {
        async_stream::try_stream! {
            let context = crate::storage::ReadContext::default();
            let mut offset = 0;
            if source.payload_type=="raw" {
                use md5::{Digest, Md5};
                loop {
                    let rows = self.raw.page(source.id,offset,source.size).await?;
                    (!rows.is_empty()).then_some(()).context("raw mapping is incomplete")?;
                    let before = offset;
                    for row in rows {
                        if row.offset_bytes+row.length<=offset && source.size!=0 { continue; }
                        row.validate()?;
                        (row.offset_bytes==offset).then_some(()).context("raw mapping has gaps or overlaps")?;
                        let whole_source = row.source_offset == 0 && row.length == row.source.size;
                        let mut digest = Md5::new();
                        let target = self.storage.store_backend(row.source.storage_id)?;
                        let mut reader = self.storage.raw_reader(&row.source,!whole_source).await?;
                        let mut cache = if whole_source && matches!(&reader.file, crate::storage::raw::RawFile::Remote(_)) {
                            tokio::time::timeout(std::time::Duration::from_millis(100), self.storage.begin_raw_cache(&row.source)).await.ok().and_then(Result::ok).flatten()
                        } else { None };
                        reader.file.seek(std::io::SeekFrom::Start(row.source_offset as u64)).await?;
                        let mut remaining = row.length;
                        while remaining>0 {
                            self.ensure_mode()?;
                            let mut buffer = vec![0; remaining.min(256*1024) as usize];
                            let count = reader.file.read(&mut buffer).await?;
                            (count>0).then_some(()).context("raw source was truncated")?;
                            buffer.truncate(count);
                            if whole_source { digest.update(&buffer); }
                            crate::storage::raw_cache::append(&mut cache, &buffer).await;
                            remaining -= count as i64;
                            offset += count as i64;
                            reader.file.account_read(&self.storage, count as u64);
                            yield Bytes::from(buffer);
                        }
                        if whole_source {
                            (Some(digest.finalize().as_slice()) == row.source.digest.as_deref())
                                .then_some(()).context(crate::content::codec::IntegrityError::Hash)?;
                            if let Some(cache) = cache {
                                let fill = self.storage.prepare_raw_fill(cache, row.source.location_id, row.source.size as u64, target);
                                let _ = fill.send(());
                            }
                        }
                    }
                    if offset==source.size { break; }
                    (offset>before && offset<source.size).then_some(()).context("raw mapping length mismatch")?;
                }
            } else {
                while offset<source.size {
                    let rows = self.chunks.extents(source.id,offset,source.size).await?;
                    (!rows.is_empty()).then_some(()).context("object mapping is incomplete")?;
                    for row in rows {
                        (row.offset_bytes==offset).then_some(()).context("object mapping has gaps or overlaps")?;
                        let data = self.extent_bytes_with(&row, &context).await?;
                        offset += i64::from(row.length);
                        yield data;
                    }
                }
                (offset==source.size).then_some(()).context("object mapping length mismatch")?;
            }
        }
    }

    pub(crate) fn replay_payload<'a>(
        &'a self,
        destination: Id,
        sources: &'a [StoredStream],
        range: std::ops::Range<u64>,
    ) -> futures_util::stream::BoxStream<'a, Result<Bytes>> {
        self.replay_ranges(Some(destination), sources, range, false)
    }

    pub(crate) fn checked_range<'a>(
        &'a self,
        source: &'a StoredStream,
        range: std::ops::Range<u64>,
    ) -> futures_util::stream::BoxStream<'a, Result<Bytes>> {
        self.replay_ranges(None, std::slice::from_ref(source), range, true)
    }

    fn replay_ranges<'a>(
        &'a self,
        destination: Option<Id>,
        sources: &'a [StoredStream],
        range: std::ops::Range<u64>,
        verify: bool,
    ) -> futures_util::stream::BoxStream<'a, Result<Bytes>> {
        Box::pin(async_stream::try_stream! {
            let context = crate::storage::ReadContext::default();
            let mut base = 0u64;
            let mut emitted = 0u64;
            let mut renewed = tokio::time::Instant::now();
            if let Some(destination) = destination { self.renew_write_lease(destination).await?; }
            for source in sources {
                let end = base.checked_add(source.size as u64).context("replay size overflow")?;
                if range.start >= end { base = end; continue; }
                if range.end <= base { break; }
                let mut position = range.start.saturating_sub(base) as i64;
                let until = (range.end.min(end) - base) as i64;
                let mut cursor = if source.payload_type == "raw" || position == 0 { position }
                    else { self.chunks.read_start(source.id, position).await?.context("replay source mapping is missing")? };
                while position < until {
                    self.ensure_mode()?;
                    if renewed.elapsed() >= std::time::Duration::from_secs(5) {
                        if let Some(destination) = destination { self.renew_write_lease(destination).await?; }
                        renewed = tokio::time::Instant::now();
                    }
                    let before = position;
                    if source.payload_type == "raw" {
                        for row in self.raw.page(source.id, position, until).await? {
                            if row.offset_bytes + row.length <= position { continue; }
                            row.validate()?;
                            (row.offset_bytes <= position).then_some(()).context("replay source mapping has a gap")?;
                            let end = (row.offset_bytes + row.length).min(until);
                            let mut reader = self.storage.raw_reader(&row.source, verify).await?;
                            reader.file.seek(std::io::SeekFrom::Start((row.source_offset + position - row.offset_bytes) as u64)).await?;
                            while position < end {
                                let mut bytes = vec![0; (end - position).min(256 * 1024) as usize];
                                let count = reader.file.read(&mut bytes).await?;
                                (count > 0).then_some(()).context("replay raw source was truncated")?;
                                bytes.truncate(count);
                                position += count as i64;
                                emitted += count as u64;
                                reader.file.account_read(&self.storage, count as u64);
                                if renewed.elapsed() >= std::time::Duration::from_secs(5) {
                                    if let Some(destination) = destination { self.renew_write_lease(destination).await?; }
                                    renewed = tokio::time::Instant::now();
                                }
                                yield Bytes::from(bytes);
                            }
                            if position == until { break; }
                        }
                    } else {
                        for row in self.chunks.extents(source.id, cursor, until).await? {
                            (row.offset_bytes <= position && row.offset_bytes + i64::from(row.length) > position)
                                .then_some(()).context("replay source mapping has a gap")?;
                            let bytes = self.extent_bytes_with(&row, &context).await?;
                            let skip = (position - row.offset_bytes) as usize;
                            let count = (bytes.len() - skip).min((until - position) as usize);
                            position += count as i64;
                            emitted += count as u64;
                            cursor = row.offset_bytes + i64::from(row.length);
                            yield bytes.slice(skip..skip + count);
                            if position == until { break; }
                        }
                    }
                    (position > before).then_some(()).context("replay source is incomplete")?;
                }
                base = end;
            }
            (emitted == range.end - range.start).then_some(()).context("replay length mismatch")?;
        })
    }

    async fn copy_payload(
        &self,
        destination: Id,
        storage: Uuid,
        revision: Option<i64>,
        source: &StoredStream,
    ) -> Result<()> {
        self.copy_body(
            destination,
            storage,
            revision,
            source.size,
            Box::pin(self.payload_bytes(source)),
            None,
            |range| self.replay_payload(destination, std::slice::from_ref(source), range),
        )
        .await
    }

    pub(crate) async fn copy_body<'a>(
        &'a self,
        destination: Id,
        storage: Uuid,
        revision: Option<i64>,
        size: i64,
        mut input: futures_util::stream::BoxStream<'a, Result<Bytes>>,
        accepted: Option<&crate::model::cache::EncodingPolicy>,
        replay: impl FnMut(std::ops::Range<u64>) -> futures_util::stream::BoxStream<'a, Result<Bytes>>,
    ) -> Result<()> {
        use md5::{Digest, Md5};
        let mut offset = 0;
        if let Some(revision) = revision {
            let (id, location) = self
                .raw
                .begin(destination, storage, revision, "durable")
                .await?;
            let mut writer = self
                .storage
                .raw_replay_writer(storage, id, location, size, &[])
                .await?;
            let mut pages = crate::model::raw::PageWrite::new(id);
            let mut digest = Md5::new();
            while let Some(data) = input.next().await {
                let data = data?;
                self.renew_write_lease(destination).await?;
                digest.update(&data);
                pages.feed(self.raw.as_ref(), &data).await?;
                writer.write(&data).await?;
                offset += data.len() as i64;
            }
            ensure!(offset == size, "copy length mismatch");
            let digest = digest.finalize();
            pages.finish(self.raw.as_ref(), size, &digest).await?;
            let written = writer
                .finish_replay(destination, offset as u64, &digest, replay)
                .await?;
            self.finish_raw_received(destination, id, storage, offset, &digest, written)
                .await?;
        } else {
            let mut window = Vec::with_capacity(MAX);
            while let Some(data) = input.next().await {
                let data = data?;
                let mut rest = data.as_ref();
                while !rest.is_empty() {
                    let count = (MAX - window.len()).min(rest.len());
                    window.extend_from_slice(&rest[..count]);
                    rest = &rest[count..];
                    if window.len() == MAX {
                        let count = crate::content::codec::cut(&window);
                        self.put_chunk_with(
                            destination,
                            offset,
                            window[..count].to_vec(),
                            false,
                            accepted,
                        )
                        .await?;
                        offset += count as i64;
                        window.drain(..count);
                    }
                }
            }
            while !window.is_empty() {
                let count = crate::content::codec::cut(&window);
                self.put_chunk_with(
                    destination,
                    offset,
                    window[..count].to_vec(),
                    false,
                    accepted,
                )
                .await?;
                offset += count as i64;
                window.drain(..count);
            }
            ensure!(offset == size, "copy length mismatch");
        }
        Ok(())
    }
    pub async fn extent_bytes_with(
        &self,
        e: &Extent,
        context: &crate::storage::ReadContext,
    ) -> Result<Bytes> {
        tokio::time::timeout(
            std::time::Duration::from_secs(config::seconds(
                &self.config.requests.upload_idle_timeout,
            )?),
            self.extent_bytes_inner(e, context),
        )
        .await
        .context("multipart reconstruction made no progress before timeout")?
    }
    async fn extent_bytes_inner(
        &self,
        e: &Extent,
        context: &crate::storage::ReadContext,
    ) -> Result<Bytes> {
        let data = if let Some(id) = e.chunk_id {
            let c = self
                .chunks
                .ready_chunk(id)
                .await?
                .context("referenced chunk not ready")?;
            self.extent_chunk(e, &c, None, context).await?.0
        } else {
            let id = e.fragment_id.context("extent has no source")?;
            let _gate = self.storage.source_gate.read().await;
            let source = self.chunks.fragment(id).await?;
            let local = self
                .storage
                .read_fragment(source.location_id, &source)
                .await;
            let data = match local {
                Ok(data) => data,
                Err(error) => {
                    let span = e.offset_bytes..e.offset_bytes + i64::from(e.length);
                    let Some(remote) = self
                        .pending_source(e.stream_id, None, span, source.location_id)
                        .await?
                    else {
                        return Err(error.context("multipart fragment missing"));
                    };
                    remote.read(0..source.size.try_into()?).await?.0.to_vec()
                }
            };
            ensure!(source.matches(&data), "local fragment integrity mismatch");
            Bytes::from(data)
        };
        e.slice(data)
    }
    pub async fn body(
        self: &Arc<Self>,
        stream: StoredStream,
        pin: impl std::borrow::Borrow<Active> + Send + Sync + 'static,
        span: std::ops::Range<i64>,
        permits: (OwnedSemaphorePermit, OwnedSemaphorePermit),
        range: bool,
        capture: Option<Arc<Mutex<super::responses::Mapping>>>,
    ) -> Result<StreamingBlob> {
        if let Some(capture) = &capture {
            capture
                .lock()
                .unwrap()
                .start_read(self.storage.read_epoch());
        }
        if stream.payload_type == "raw" {
            return self.raw_body(stream, pin, span, permits, capture).await;
        }
        let app = self.clone();
        let (start, end) = (span.start, span.end);
        let recovery = crate::storage::read_retry::Recovery::new(std::time::Duration::from_secs(
            config::seconds(&app.config.requests.read_idle_timeout)?,
        ));
        let body = async_stream::try_stream! {
            let _pin: &Active=pin.borrow();let (_reader,slot)=permits;let slot=Arc::new(slot);let primary=Arc::new(tokio::sync::Semaphore::new(crate::storage::read_buffer::UNITS));let spare=crate::storage::read_buffer::Spares::new(app.slots.clone());
            #[cfg(feature="fault-injection")]
            crate::faults::point("read-body").await;
            _pin.renew_read_lease().await?;
            let mut cursor=if start==0 {Some(0)} else {app.chunks.read_start(stream.id,start).await?};
            let mut position=start;
            let mut demand=crate::status::access::DemandRead::default();
            while position<end {
                app.ensure_mode()?;
                #[cfg(feature="fault-injection")]
                if position != start && _pin.read_lease.as_ref().is_some_and(|lease| lease.replica) {
                    crate::faults::point("read-replica-page").await;
                }
                _pin.renew_read_lease().await?;
                let from=cursor.context("object mapping is incomplete")?;
                let rows=if position != start && let Some(lease)=_pin.read_lease.as_ref().filter(|lease|lease.replica) {
                    lease.store.read_page(stream.id,lease.id,from,end).await?
                } else {app.chunks.read_extents(stream.id,from,end).await?};
                (!rows.is_empty()).then_some(()).context("object mapping is incomplete")?;
                if let Some(capture)=&capture { let mut mapping=capture.lock().unwrap(); for row in &rows { mapping.record(row); } }
                let mut context=crate::storage::ReadContext::user(range,app.read_checks.clone(),capture.clone());
                context.ranges=crate::storage::pack_ranges::Window::new(rows.iter().filter_map(|row| row.pack_range()));
                let first_position=position;
                let cutoff=rows.last().map(|r| r.extent.offset_bytes+i64::from(r.extent.length)).unwrap_or(end).min(end);
                let multiple=context.ranges.multiple;
                let mut all_origin=true;
                let context=Arc::new(context);
                let mut loaded=futures_util::stream::iter(rows.into_iter().enumerate().map(|(index,row)| {
                    let app=app.clone();
                    let context=context.clone();
                    let primary=primary.clone();let slot=slot.clone();let spare=spare.clone();let recovery=recovery.clone();
                    async move {
                        let raw=usize::try_from(row.chunk.raw_size)?;
                        ensure!((1..=crate::content::codec::MAX).contains(&raw),"invalid read chunk size");
                        let allocation=Arc::new(crate::storage::read_buffer::reserve(&primary,&slot,Some(&spare),3*raw+16).await?);
                        let (data,trace)=crate::storage::read_buffer::WORK.scope(allocation.clone(),crate::storage::read_retry::READ_AHEAD.scope(index!=0,crate::storage::read_retry::REQUEST.scope(recovery,app.extent_chunk(&row.extent,&row.chunk,Some(stream.payload_revision),&context)))).await?;
                        let source=trace.source.or_else(||row.demand_source());
                        let data=row.extent.slice(allocation.hold_shared(data))?;
                        Ok::<_,anyhow::Error>((row.extent,data,source,trace.origin))
                    }
                })).buffered(crate::model::node_read::LANES);
                while let Some(result)=loaded.next().await {
                    _pin.renew_read_lease().await?;
                    let (row,data,source,origin)=result?;
                    (row.offset_bytes<=position && row.offset_bytes+row.length as i64>position).then_some(()).context("object mapping has a gap")?;
                    let skip=(position-row.offset_bytes) as usize;let count=((end-position) as usize).min(data.len()-skip);
                    position+=count as i64;cursor=Some(row.offset_bytes+row.length as i64);
                    if position==end && let Some(capture)=&capture { capture.lock().unwrap().finish_source(); }
                    if let Some(id)=row.chunk_id {app.storage.access.chunk(id,range,count,false);}
                    if let Some(source)=source { app.storage.access.demand(&mut demand,source,count,origin); }
                    all_origin &= origin;
                    if position==cutoff && multiple && all_origin {
                        app.storage.access.pack_read(stream.id,first_position,position,context.ranges.savings());
                    }
                    yield data.slice(skip..skip+count);
                    if position==end {break;}
                }
            }
        };
        let mut body = Box::pin(body);
        let first = if self.deployment_mode() == "single_control" && start < end {
            body.next().await.transpose()?
        } else {
            None
        };
        let mut body = Box::pin(
            futures_util::stream::iter(first.map(Ok))
                .chain(body)
                .map(|r: Result<Bytes>| r.map_err(std::io::Error::other)),
        );
        let idle = std::time::Duration::from_secs(
            config::seconds(&self.config.requests.read_idle_timeout)
                .expect("validated read timeout"),
        );
        let limited = async_stream::stream! {
            loop {match tokio::time::timeout(idle,body.next()).await {
                Ok(Some(result))=>{let failed=result.is_err();yield result;if failed {break;}},
                Ok(None)=>break,
                Err(_)=>{yield Err(std::io::Error::new(std::io::ErrorKind::TimedOut,"read made no progress"));break;}
            }}
        };
        let body = Mutex::new(Box::pin(limited));
        Ok(StreamingBlob::wrap(futures_util::stream::poll_fn(
            move |cx| futures_util::Stream::poll_next(body.lock().unwrap().as_mut(), cx),
        )))
    }
}
