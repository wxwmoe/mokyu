use super::reads::{Prepared, Reads};
use crate::{
    app::{Bucket, Metadata},
    http::{
        compression::{self, Encoding},
        gateway, object,
    },
    model::node_read as read,
    rpc::wire,
};
use anyhow::{Context, Result, ensure};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use futures_util::StreamExt;
use std::{io, sync::Arc, time::Duration};
use tokio::sync::OwnedSemaphorePermit;

pub(crate) fn compression_work(reads: &Reads) -> Option<OwnedSemaphorePermit> {
    reads.reader.http_work()
}

pub(crate) fn bucket(prepared: &Prepared) -> Result<Option<Bucket>> {
    prepared
        .reply
        .bucket
        .as_ref()
        .map(|version| prepared.material(version))
        .transpose()
}

pub(crate) fn error(error: anyhow::Error) -> s3s::S3Error {
    if error.is::<crate::cluster::pending::Unavailable>() {
        return crate::cluster::pending::unavailable_response();
    }
    if error.is::<s3s::S3Error>() {
        return error.downcast::<s3s::S3Error>().expect("checked S3 error");
    }
    if let Some(status) = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<tonic::Status>())
    {
        if let Some(code) = status
            .metadata()
            .get("mokyu-s3-code")
            .and_then(|value| value.to_str().ok())
        {
            let code = match code {
                "QuotaExceeded" => {
                    return crate::app::quota::database_error(
                        &crate::model::Error::QuotaExceeded.into(),
                    )
                    .unwrap();
                }
                "AccessDenied" => s3s::S3ErrorCode::AccessDenied,
                "NoSuchBucket" => s3s::S3ErrorCode::NoSuchBucket,
                "NoSuchKey" => s3s::S3ErrorCode::NoSuchKey,
                "NoSuchUpload" => s3s::S3ErrorCode::NoSuchUpload,
                "NotImplemented" => s3s::S3ErrorCode::NotImplemented,
                "ServiceUnavailable" => s3s::S3ErrorCode::ServiceUnavailable,
                "SlowDown" => s3s::S3ErrorCode::SlowDown,
                "InvalidBucketState" => s3s::S3ErrorCode::InvalidBucketState,
                "OperationAborted" => s3s::S3ErrorCode::OperationAborted,
                "PreconditionFailed" => s3s::S3ErrorCode::PreconditionFailed,
                "IncompleteBody" => s3s::S3ErrorCode::IncompleteBody,
                "InvalidArgument" => s3s::S3ErrorCode::InvalidArgument,
                "InvalidRequest" => s3s::S3ErrorCode::InvalidRequest,
                "EntityTooLarge" => s3s::S3ErrorCode::EntityTooLarge,
                "EntityTooSmall" => s3s::S3ErrorCode::EntityTooSmall,
                "InvalidPart" => s3s::S3ErrorCode::InvalidPart,
                "InvalidPartOrder" => s3s::S3ErrorCode::InvalidPartOrder,
                "BadDigest" => s3s::S3ErrorCode::BadDigest,
                _ => s3s::S3ErrorCode::ServiceUnavailable,
            };
            return s3s::S3Error::new(code);
        }
        return match status.code() {
            tonic::Code::ResourceExhausted => s3s::s3_error!(SlowDown),
            tonic::Code::InvalidArgument => s3s::s3_error!(InvalidRequest),
            _ => s3s::s3_error!(ServiceUnavailable),
        };
    }
    crate::app::internal(error)
}

pub(crate) async fn response(
    reads: &Arc<Reads>,
    mut prepared: Prepared,
    head: bool,
    proxy: Option<&HeaderMap>,
    overrides: &HeaderMap,
    mut memory: Option<OwnedSemaphorePermit>,
    ranges: Option<Vec<std::ops::Range<u64>>>,
) -> Result<object::Read> {
    prepared.check()?;
    let outcome = wire::ReadOutcome::try_from(prepared.reply.outcome)?;
    match outcome {
        wire::ReadOutcome::Ready | wire::ReadOutcome::NotModified => {}
        wire::ReadOutcome::NoSuchBucket => return Err(s3s::s3_error!(NoSuchBucket).into()),
        wire::ReadOutcome::NoSuchKey => {
            if let (Some(id), Some(us)) =
                (&prepared.reply.version_id, prepared.reply.delete_marker_us)
            {
                return Err(crate::app::versions::marker(
                    id,
                    us,
                    prepared.reply.http_status == 405,
                )
                .into());
            }
            if prepared.reply.version_id.is_some() {
                return Err(s3s::s3_error!(NoSuchVersion).into());
            }
            return Err(s3s::s3_error!(NoSuchKey).into());
        }
        wire::ReadOutcome::AccessDenied => return Err(s3s::s3_error!(AccessDenied).into()),
        wire::ReadOutcome::PreconditionFailed => {
            return Err(s3s::s3_error!(PreconditionFailed).into());
        }
        wire::ReadOutcome::Pending => return Err(crate::app::readiness::pending()),
        wire::ReadOutcome::NotAcceptable => {
            return Err(crate::http::problem(StatusCode::NOT_ACCEPTABLE, "NotAcceptable").0);
        }
        wire::ReadOutcome::InvalidRange => {
            let object: read::Object = prepared.material(
                prepared
                    .reply
                    .object
                    .as_ref()
                    .context("read object missing")?,
            )?;
            return Err(gateway::invalid_range(object.size).into());
        }
        _ => anyhow::bail!("invalid read outcome"),
    }
    let object: read::Object = prepared.material(
        prepared
            .reply
            .object
            .as_ref()
            .context("read object missing")?,
    )?;
    let metadata: Metadata = serde_json::from_value(object.metadata.clone())?;
    let mut encoding = match prepared.reply.representation.as_str() {
        "identity" => Encoding::Identity,
        "zstd" => Encoding::Zstd,
        "br" => Encoding::Brotli,
        "gzip" => Encoding::Gzip,
        _ => anyhow::bail!("invalid read representation"),
    };
    let original_tag = format!("\"{}\"", object.etag);
    ensure!(
        prepared.reply.etag == encoding.etag(&original_tag),
        "read etag mismatch"
    );
    let mut headers = object::metadata_headers(&metadata)?;
    if let Some(id) = &prepared.reply.version_id {
        headers.insert("x-amz-version-id", id.parse()?);
    }
    headers.extend(overrides.clone());
    compression::vary(&mut headers, "Accept-Encoding");
    headers.insert(header::ETAG, prepared.reply.etag.parse()?);
    headers.insert(
        header::LAST_MODIFIED,
        gateway::http_date(gateway::stamp(object.modified_at))?.parse()?,
    );
    headers.insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    if outcome == wire::ReadOutcome::NotModified {
        headers.remove(header::CONTENT_ENCODING);
        return Ok(object::Read {
            status: StatusCode::NOT_MODIFIED,
            headers,
            body: None,
            metadata,
            checksums: object.checksums,
            partial: false,
        });
    }
    let status = StatusCode::from_u16(prepared.reply.http_status.try_into()?)?;
    let partial = status == StatusCode::PARTIAL_CONTENT;
    let end = prepared
        .reply
        .offset
        .checked_add(prepared.reply.length)
        .context("read size overflow")?;
    ensure!(
        object.size >= 0
            && end <= object.size as u64
            && matches!(status, StatusCode::OK | StatusCode::PARTIAL_CONTENT),
        "invalid read span"
    );
    ensure!(
        !partial || (encoding == Encoding::Identity && prepared.reply.length > 0),
        "invalid partial representation"
    );
    let proxy_policy = if proxy.is_some() {
        ensure!(
            !head && !partial && ranges.is_none() && encoding == Encoding::Identity,
            "invalid file delivery read plan"
        );
        prepared
            .reply
            .policy
            .as_ref()
            .map(|v| prepared.material::<read::Policy>(v))
            .transpose()?
    } else {
        None
    };
    if proxy_policy.as_ref().is_some_and(|p| !p.body_cache_enabled)
        && !prepared.verify
        && object.payload == "raw"
        && crate::http::delivery::proxy_response(&metadata, &headers)
        && let Some(version) = &prepared.reply.mapping
    {
        let mapping: read::Mapping = prepared.material(version)?;
        if let [segment] = mapping.segments.as_slice()
            && mapping.stream == object.id
            && mapping.revision == object.revision
            && mapping.start == 0
            && mapping.end == object.size
            && segment.offset == 0
            && segment.source_offset == 0
            && segment.length == object.size
            && let read::Source::Raw { source, .. } = &segment.source
            && source.size == object.size
            && !source.pending_upload
            && source.medium == "shared"
        {
            let backend = prepared.backend(source.storage_id)?;
            let profile = &backend.profile;
            if profile.file_delivery == "x_accel_redirect"
                && profile.cache_enabled
                && profile.read_integrity != "inline"
            {
                source.validate()?;
                reads.reader.files.initialize().await?;
                use crate::storage::raw_partial::Shelf;
                if reads.reader.files.files().delivery_raw(source).await? {
                    prepared.check()?;
                    crate::http::delivery::handoff(profile, source.location_id, &mut headers)?;
                    if let Some(demand) = segment.source.demand() {
                        reads.node.access.demand(
                            &mut Default::default(),
                            demand,
                            object.size as usize,
                            false,
                        );
                    }
                    return Ok(object::Read {
                        status,
                        headers,
                        body: None,
                        metadata,
                        checksums: object.checksums,
                        partial,
                    });
                }
            }
        }
    }
    if let Some(request) = proxy {
        // The grant covers the full stored object. Select the application response on this node.
        encoding = object::representation(
            &object.stream(),
            &metadata,
            request,
            &headers,
            false,
            !proxy_policy.is_some_and(|p| p.http_compression_enabled),
        )
        .ok_or_else(|| crate::http::problem(StatusCode::NOT_ACCEPTABLE, "NotAcceptable").0)?;
        if encoding != Encoding::Identity {
            memory = compression_work(reads);
            if memory.is_none() && compression::AcceptEncoding::new(request).identity() {
                encoding = Encoding::Identity;
            }
        }
    }
    if encoding == Encoding::Identity {
        headers.insert(
            header::CONTENT_LENGTH,
            prepared.reply.length.to_string().parse()?,
        );
        headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    } else {
        headers.insert(header::ETAG, encoding.etag(&original_tag).parse()?);
        headers.insert(
            header::CONTENT_ENCODING,
            HeaderValue::from_static(encoding.name()),
        );
    }
    if partial {
        headers.insert(
            header::CONTENT_RANGE,
            format!(
                "bytes {}-{}/{}",
                prepared.reply.offset,
                end - 1,
                object.size
            )
            .parse()?,
        );
    }
    let body = if head {
        None
    } else {
        let size = prepared.reply.length;
        let direct = prepared
            .cached_body
            .as_ref()
            .and_then(|entry| entry.node_body())
            .is_some_and(|proof| proof.representation == encoding.name());
        let memory = if encoding == Encoding::Identity || direct {
            None
        } else {
            Some(memory.ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?)
        };
        let idle = Duration::from_secs(crate::config::seconds(
            &reads
                .node
                .background_snapshot()?
                .runtime()
                .requests
                .read_idle_timeout,
        )?);
        let lease = prepared.run.clone();
        let mut events = reads.node.subscribe();
        ensure!(
            ranges.is_none() || encoding == Encoding::Identity,
            "image source must be identity"
        );
        let builder = if direct || ranges.is_some() {
            None
        } else {
            reads.cache_body(&prepared, &object, encoding, &headers)?
        };
        let source: compression::ByteStream = if let Some(entry) = prepared.cached_body.take() {
            ensure!(entry.usable(0), "cached body verification failed");
            let proof = entry.node_body().context("cached body proof missing")?;
            ensure!(
                direct || proof.representation == "identity",
                "invalid cached representation"
            );
            let bytes = if proof.representation == "identity" {
                ensure!(
                    entry.bytes.len() as u64 == object.size as u64,
                    "cached body length mismatch"
                );
                entry
                    .bytes
                    .slice(prepared.reply.offset as usize..end as usize)
            } else {
                ensure!(!partial, "encoded cache cannot serve a range");
                headers.insert(
                    header::CONTENT_LENGTH,
                    entry.bytes.len().to_string().parse()?,
                );
                entry.bytes.clone()
            };
            reads.bodies.hit();
            reads.bodies.validated();
            if direct
                && let Some(observe) = object::observation(
                    &reads.node.observations.compression,
                    &object.stream(),
                    encoding,
                )
            {
                observe(object.size as u64, entry.bytes.len() as u64);
            }
            let access = reads.node.access.clone();
            let span = prepared.reply.offset as i64..end as i64;
            Box::pin(async_stream::try_stream! {
                let _request = prepared;
                #[cfg(feature = "fault-injection")]
                crate::faults::point("response-cache-body").await;
                if let Some(ranges) = ranges {
                    for range in ranges {
                        if range.start < span.start as u64 || range.end > span.end as u64 || range.start > range.end { Err(io::Error::other("invalid image source range"))?; }
                        entry.demand(&access,range.start as i64..range.end as i64);
                        yield bytes.slice((range.start-span.start as u64) as usize..(range.end-span.start as u64) as usize);
                    }
                } else {
                    entry.demand(&access,span);
                    yield bytes;
                }
            })
        } else {
            let first_storage = prepared
                .reply
                .mapping
                .as_ref()
                .map(|v| prepared.material::<read::Mapping>(v))
                .transpose()?
                .and_then(|mapping| mapping.segments.into_iter().next())
                .map(|segment| segment.source.storage())
                .transpose()?
                .flatten();
            let native = first_storage
                .map(|id| prepared.backend(id))
                .transpose()?
                .is_some_and(|backend| backend.store.native.is_some());
            prepared.capture = builder.as_ref().map(|builder| builder.capture.clone());
            let preflight = native || !prepared.reply.pending.is_empty();
            let mut body = super::body::stream(reads.clone(), prepared, ranges);
            // A disconnected primary must fail before HTTP commits a successful Range response.
            let first = if preflight && size > 0 {
                tokio::time::timeout(idle, body.next())
                    .await
                    .map_err(|_| s3s::s3_error!(ServiceUnavailable, "storage read timed out"))?
                    .transpose()?
            } else {
                None
            };
            Box::pin(
                futures_util::stream::iter(first.map(Ok))
                    .chain(body)
                    .map(|result| result.map_err(io::Error::other)),
            )
        };
        let body = if let Some(memory) = memory {
            compression::encode(
                source,
                encoding,
                Some(size),
                reads.reader.cpu.clone(),
                memory,
                object::observation(
                    &reads.node.observations.compression,
                    &object.stream(),
                    encoding,
                ),
            )
        } else {
            source
        };
        let body = if let Some(builder) = builder {
            object::collect(body, builder, size, encoding)
        } else {
            body
        };
        Some(object::blob(Box::pin(async_stream::try_stream! {
            let mut body = body;
            loop {
                let item = {
                    let next = body.next();
                    tokio::pin!(next);
                    let timeout = tokio::time::Instant::now() + idle;
                    loop {
                        lease.check().map_err(io::Error::other)?;
                        tokio::select! {
                            biased;
                            event = events.changed() => if event.is_err() {
                                break Some(Err(io::Error::other("node state closed")));
                            },
                            _ = tokio::time::sleep_until(lease.deadline()) => {},
                            _ = tokio::time::sleep_until(timeout) => break Some(Err(io::Error::new(io::ErrorKind::TimedOut, "response read idle timeout"))),
                            result = &mut next => break result,
                        }
                    }
                };
                lease.check().map_err(io::Error::other)?;
                let Some(bytes) = item else { break };
                yield bytes?;
            }
        })))
    };
    Ok(object::Read {
        status,
        headers,
        body,
        metadata,
        checksums: object.checksums,
        partial,
    })
}
