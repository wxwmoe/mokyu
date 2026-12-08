use super::{
    compression::{self, AcceptEncoding, Encoding},
    gateway,
};
use crate::{
    app::{App, Bucket, Metadata, StoredStream, responses},
    model::CompressionObservation,
};
use anyhow::Result;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use futures_util::StreamExt;
use s3s::dto::{Range, StreamingBlob, Timestamp, TimestampFormat};
use std::{
    io,
    sync::{Arc, Mutex},
};

pub(crate) const POLICY: i32 = 1;

pub(crate) struct Read {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Option<StreamingBlob>,
    pub metadata: Metadata,
    pub checksums: serde_json::Value,
    pub partial: bool,
}

impl Read {
    pub(super) fn response(self) -> axum::response::Response {
        let mut response = axum::response::Response::new(match self.body {
            Some(body) => axum::body::Body::new(s3s::Body::from(body)),
            None => axum::body::Body::from_stream(futures_util::stream::empty::<
                std::io::Result<bytes::Bytes>,
            >()),
        });
        *response.status_mut() = self.status;
        *response.headers_mut() = self.headers;
        response
    }
}

pub(crate) fn conditional(request: &HeaderMap) -> bool {
    [
        header::IF_MATCH,
        header::IF_NONE_MATCH,
        header::IF_MODIFIED_SINCE,
        header::IF_UNMODIFIED_SINCE,
    ]
    .iter()
    .any(|name| request.contains_key(name))
}

pub(crate) fn reuse_public(request: &HeaderMap) -> bool {
    !conditional(request)
        && cacheable(request)
        && !request
            .get_all(header::CACHE_CONTROL)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .any(|v| {
                v.split(',').any(|part| {
                    part.trim()
                        .split('=')
                        .next()
                        .unwrap_or("")
                        .trim()
                        .eq_ignore_ascii_case("no-cache")
                })
            })
        && !request
            .get_all(header::PRAGMA)
            .iter()
            .any(|v| v.as_bytes().eq_ignore_ascii_case(b"no-cache"))
        && !request.contains_key("x-amz-checksum-mode")
}

pub(crate) fn beneficial(raw: u64, encoded: u64) -> bool {
    raw >= 1024 && raw.saturating_sub(encoded) >= 128.max(raw.div_ceil(50))
}

fn available(stream: &StoredStream, metadata: &Metadata, encoding: Encoding) -> bool {
    if encoding == Encoding::Identity {
        return true;
    }
    if stream.size < 1024 {
        return false;
    }
    let summary = &stream.http_compression;
    if summary["version"].as_i64() == Some(i64::from(POLICY))
        && let Some(size) = summary[encoding.name()].as_u64()
    {
        return size > 0 && beneficial(stream.size as u64, size);
    }
    if let Some(estimate) = summary["estimated_size"].as_u64() {
        return beneficial(stream.size as u64, estimate);
    }
    let mime = metadata
        .content_type
        .as_deref()
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    stream.size <= 8 * 1024 * 1024
        && (mime.starts_with("text/")
            || matches!(
                mime.as_str(),
                "application/json" | "application/javascript" | "application/xml" | "image/svg+xml"
            )
            || mime.ends_with("+json")
            || mime.ends_with("+xml"))
}

pub(crate) fn conditions(stream: &StoredStream, request: &HeaderMap, etag: &str) -> Result<bool> {
    let date = |name: header::HeaderName| {
        request
            .get(name)
            .and_then(|s| s.to_str().ok())
            .and_then(|s| Timestamp::parse(TimestampFormat::HttpDate, s).ok())
    };
    if if request.contains_key(header::IF_MATCH) {
        !compression::matches(request, header::IF_MATCH, etag, false)
    } else {
        date(header::IF_UNMODIFIED_SINCE)
            .is_some_and(|date| gateway::stamp(stream.touched_at) > date)
    } {
        return Err(s3s::s3_error!(PreconditionFailed).into());
    }
    Ok(if request.contains_key(header::IF_NONE_MATCH) {
        compression::matches(request, header::IF_NONE_MATCH, etag, true)
    } else {
        date(header::IF_MODIFIED_SINCE)
            .is_some_and(|date| gateway::stamp(stream.touched_at) <= date)
    })
}

pub(crate) fn representation(
    stream: &StoredStream,
    metadata: &Metadata,
    request: &HeaderMap,
    headers: &HeaderMap,
    checksum: bool,
    force_identity: bool,
) -> Option<Encoding> {
    let accept = AcceptEncoding::new(request);
    if let Some(codings) = headers.get(header::CONTENT_ENCODING) {
        // Passing through the stored bytes preserves their coding and strong ETag.
        return codings.to_str().ok().and_then(|value| {
            compression::accepts_stored(request, value).then_some(Encoding::Identity)
        });
    }
    let transform = !checksum
        && !compression::no_transform(request)
        && !compression::no_transform(headers)
        && !metadata
            .cache_control
            .as_deref()
            .is_some_and(compression::no_transform_value)
        && metadata.content_encoding.is_none();
    let prefer_identity = accept.identity()
        && (request.contains_key(header::IF_MATCH)
            || (request.contains_key(header::RANGE) && gateway::if_range_matches(stream, request)));
    accept.select(|encoding| {
        encoding == Encoding::Identity
            || (!force_identity
                && !prefer_identity
                && transform
                && available(stream, metadata, encoding))
    })
}

pub(crate) fn metadata_headers(metadata: &Metadata) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        metadata
            .content_type
            .as_deref()
            .unwrap_or("application/octet-stream")
            .parse()?,
    );
    for (name, value) in [
        (header::CACHE_CONTROL, &metadata.cache_control),
        (header::CONTENT_DISPOSITION, &metadata.content_disposition),
        (header::CONTENT_ENCODING, &metadata.content_encoding),
        (header::CONTENT_LANGUAGE, &metadata.content_language),
        (header::EXPIRES, &metadata.expires),
    ] {
        if let Some(value) = value {
            headers.insert(name, value.parse()?);
        }
    }
    Ok(headers)
}

pub(crate) fn cacheable(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::CACHE_CONTROL)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .all(cache_control)
}

pub(crate) fn cache_control(value: &str) -> bool {
    !value.split(',').any(|value| {
        matches!(
            value
                .trim()
                .split('=')
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase()
                .as_str(),
            "private" | "no-store"
        )
    })
}

pub(crate) fn observation(
    queue: &Arc<crate::app::compression::Observations>,
    stream: &StoredStream,
    encoding: Encoding,
) -> Option<compression::Complete> {
    (encoding != Encoding::Identity
        && stream.http_compression["version"].as_i64().unwrap_or(0) <= i64::from(POLICY)
        && (stream.http_compression["version"].as_i64() != Some(i64::from(POLICY))
            || stream.http_compression.get(encoding.name()).is_none()))
    .then(|| {
        let queue = Arc::downgrade(queue);
        let id = stream.id;
        Box::new(move |raw, encoded| {
            if let Some(queue) = queue.upgrade()
                && let Ok(size) = i64::try_from(encoded)
            {
                queue.submit(CompressionObservation {
                    stream: id,
                    version: POLICY,
                    encoding: encoding.name(),
                    size: if beneficial(raw, encoded) { size } else { 0 },
                });
            }
        }) as compression::Complete
    })
}

pub(crate) async fn read(
    app: &Arc<App>,
    bucket_info: &Bucket,
    key: &str,
    request: &HeaderMap,
    head: bool,
    overrides: &HeaderMap,
    checksum: bool,
    part_number: Option<i32>,
) -> Result<Read> {
    if bucket_info.image_revision > 0 && !crate::app::reads::image_selected(bucket_info.id, key) {
        let route = crate::model::ReadRoute::Image {
            route: Box::new(crate::model::ReadRoute::Bucket {
                name: bucket_info.name.clone(),
                key: key.to_owned(),
                alias: None,
            }),
            request: Default::default(),
        };
        let prepared = app
            .prepare_read(&route, None, reuse_public(request))
            .await?;
        if let Some(response) = Box::pin(super::image::single(
            app.clone(),
            prepared,
            format!("/{}", crate::app::listing::encode_key(key)).parse()?,
            request.clone(),
            if head {
                axum::http::Method::HEAD
            } else {
                axum::http::Method::GET
            },
        ))
        .await?
        {
            return super::image::read(response);
        }
    }
    let deadline = crate::app::readiness::deadline();
    let bucket = bucket_info.id;
    if bucket_info.state != "active" {
        return Err(s3s::s3_error!(AccessDenied).into());
    }
    let light = head || conditional(request);
    let policy = bucket_info
        .storage_id
        .map(|id| app.storage.profile(id))
        .transpose()?;
    let proxy_delivery = policy
        .as_ref()
        .is_some_and(|profile| profile.file_delivery != "application");
    // A full file handoff needs either a validated mapping or a pin on the current object.
    let public_snapshot = crate::app::reads::cached(bucket, key)
        .filter(|(_, mapping)| !proxy_delivery || light || mapping.is_some());
    let cache_allowed =
        !proxy_delivery && super::delivery::body_cache(app, bucket, key, bucket_info.storage_id);
    let candidate = if cache_allowed
        && public_snapshot.is_none()
        && !light
        && !checksum
        && cacheable(request)
        && !crate::app::reads::is_raw(bucket, key)
        && app.response_cache.candidate(bucket, key)
    {
        app.ensure_mode()?;
        app.stream_store.cached(bucket, key).await?
    } else {
        None
    };
    let candidate = if let Some(candidate) = candidate {
        if !candidate.bucket_active {
            return Err(s3s::s3_error!(AccessDenied).into());
        }
        if candidate.bucket_revision != bucket_info.settings_revision {
            return Err(s3s::s3_error!(
                ServiceUnavailable,
                "bucket settings changed; retry the request"
            )
            .into());
        }
        let mut mapping = responses::Mapping::new(candidate.stream.size);
        for row in &candidate.extents {
            mapping.record_cached(row);
        }
        mapping
            .signature()
            .map(|mapping| (candidate.stream, mapping))
    } else {
        None
    };
    let mut cached_mapping = None;
    let initial = if let Some((stream, mapping)) = public_snapshot {
        cached_mapping = mapping;
        Ok((stream, None))
    } else if let Some((stream, mapping)) = candidate {
        cached_mapping = Some(mapping);
        #[cfg(feature = "fault-injection")]
        crate::faults::point("read-cache-snapshot").await;
        Ok((stream, None))
    } else if light {
        app.metadata(bucket, key).await.map(|stream| (stream, None))
    } else {
        app.current(bucket, key)
            .await
            .map(|(stream, pin)| (stream, Some(pin)))
    };
    let (mut stream, mut pin) = match initial {
        Ok(current) => current,
        Err(error) if !head && crate::app::mirroring::missing(&error) => {
            if let Some(mut read) = app
                .mirror_read(
                    bucket_info,
                    key,
                    request,
                    true,
                    light
                        || part_number.is_some()
                        || checksum
                        || request.contains_key(header::RANGE)
                        || request.contains_key(header::IF_RANGE),
                )
                .await?
            {
                read.headers.extend(overrides.clone());
                return Ok(read);
            }
            return crate::app::reads::scope(
                None,
                Box::pin(read(
                    app,
                    bucket_info,
                    key,
                    request,
                    head,
                    overrides,
                    checksum,
                    part_number,
                )),
            )
            .await;
        }
        Err(error) => return Err(error),
    };
    let mut force_identity = policy.is_some_and(|profile| !profile.http_compression_enabled);
    loop {
        if !stream.public_read {
            return Err(s3s::s3_error!(AccessDenied).into());
        }
        let metadata: Metadata = serde_json::from_value(stream.metadata.clone())?;
        let mut headers = metadata_headers(&metadata)?;
        let original_cacheable = cacheable(&headers);
        headers.extend(overrides.clone());
        compression::vary(&mut headers, "Accept-Encoding");
        let original_tag = format!("\"{}\"", stream.etag);
        headers.insert(
            header::LAST_MODIFIED,
            gateway::http_date(gateway::stamp(stream.touched_at))?.parse()?,
        );
        headers.insert(
            "x-content-type-options",
            HeaderValue::from_static("nosniff"),
        );
        if proxy_delivery
            && part_number.is_none()
            && super::delivery::prepare(
                app,
                &stream,
                &metadata,
                request,
                head,
                checksum,
                &mut headers,
            )
            .await?
        {
            headers.insert(header::ETAG, original_tag.parse()?);
            return Ok(Read {
                status: StatusCode::OK,
                headers,
                body: None,
                metadata,
                checksums: stream.checksums,
                partial: false,
            });
        }
        let range_requested =
            request.contains_key(header::RANGE) && gateway::if_range_matches(&stream, request);
        let Some(encoding) = representation(
            &stream,
            &metadata,
            request,
            &headers,
            checksum,
            force_identity || part_number.is_some(),
        ) else {
            return Err(super::problem(StatusCode::NOT_ACCEPTABLE, "NotAcceptable").0);
        };
        let not_modified = conditions(&stream, request, &encoding.etag(&original_tag))?;
        if !head && !not_modified && pin.is_none() && cached_mapping.is_none() {
            // Conditional GET must recheck the live object before sending the selected body.
            let current = if light {
                crate::app::reads::scope(None, app.current(bucket, key)).await?
            } else {
                app.current(bucket, key).await?
            };
            stream = current.0;
            pin = Some(current.1);
            continue;
        }
        headers.insert(header::ETAG, encoding.etag(&original_tag).parse()?);
        if not_modified {
            headers.remove(header::CONTENT_ENCODING);
            return Ok(Read {
                status: StatusCode::NOT_MODIFIED,
                headers,
                body: None,
                metadata,
                checksums: stream.checksums,
                partial: false,
            });
        }
        let range = if let Some(number) = part_number {
            if let Some(count) = gateway::part_count(&stream.checksums) {
                headers.insert("x-amz-mp-parts-count", count.to_string().parse()?);
            }
            gateway::part_range(&stream.checksums, stream.size, number)?
        } else if range_requested && encoding == Encoding::Identity {
            Some(gateway::checked_range(
                Range::parse(request[header::RANGE].to_str().unwrap_or(""))
                    .map_err(|_| gateway::invalid_range(stream.size))?,
                stream.size,
            )?)
        } else {
            None
        };
        let span = range.clone().unwrap_or(0..stream.size as u64);
        if encoding == Encoding::Identity {
            headers.insert(
                header::CONTENT_LENGTH,
                (span.end - span.start).to_string().parse()?,
            );
            headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
        } else {
            headers.insert(
                header::CONTENT_ENCODING,
                HeaderValue::from_static(encoding.name()),
            );
        }
        if range.is_some() && !span.is_empty() {
            headers.insert(
                header::CONTENT_RANGE,
                format!("bytes {}-{}/{}", span.start, span.end - 1, stream.size).parse()?,
            );
        }
        let cache_key = responses::Key {
            bucket,
            stream: stream.id,
            encoding: encoding.name(),
            policy: POLICY,
        };
        let use_cache = cache_allowed
            && !checksum
            && original_cacheable
            && cacheable(request)
            && cacheable(&headers)
            && app.response_cache.eligible(&stream);
        let mut input = None;
        if use_cache {
            for (position, cached_key) in [
                cache_key,
                responses::Key {
                    encoding: "identity",
                    ..cache_key
                },
            ]
            .into_iter()
            .enumerate()
            {
                if position == 1 && (head || encoding == Encoding::Identity) {
                    break;
                }
                let cached = if head || position == 1 {
                    app.response_cache.get(cached_key)
                } else {
                    app.response_cache.lookup(cached_key).await
                };
                if let Some(entry) = cached {
                    let mut valid = entry.usable(app.storage.read_epoch())
                        && entry.raw_size == stream.size
                        && entry.etag == stream.etag;
                    if valid
                        && !head
                        && let Some(mapping) = cached_mapping
                    {
                        valid = mapping == entry.mapping;
                    } else if valid && !head {
                        let mapping = match app.response_mapping(&stream).await {
                            Ok(mapping) => mapping,
                            Err(error) => {
                                app.response_cache.remove(cached_key, &entry);
                                return Err(error);
                            }
                        };
                        valid = mapping.map(|mapping| mapping.0) == Some(entry.mapping);
                    }
                    if valid {
                        if position == 1 {
                            input = Some(entry);
                            break;
                        }
                        let bytes = if encoding == Encoding::Identity {
                            entry.bytes.slice(span.start as usize..span.end as usize)
                        } else {
                            entry.bytes.clone()
                        };
                        headers.insert(header::CONTENT_LENGTH, bytes.len().to_string().parse()?);
                        if !head {
                            app.response_cache.hit();
                            if cached_mapping.is_some() || crate::app::reads::is_raw(bucket, key) {
                                app.response_cache.validated();
                            }
                            if let Some(observe) =
                                observation(&app.compression_observations, &stream, encoding)
                            {
                                observe(stream.size as u64, entry.bytes.len() as u64);
                            }
                        }
                        drop(pin.take());
                        return Ok(Read {
                            status: if range.is_some() {
                                StatusCode::PARTIAL_CONTENT
                            } else {
                                StatusCode::OK
                            },
                            headers,
                            body: (!head).then(|| {
                                cached_body(
                                    bytes,
                                    entry,
                                    app.storage.access.clone(),
                                    span.start as i64..span.end as i64,
                                )
                            }),
                            metadata,
                            checksums: stream.checksums,
                            partial: range.is_some(),
                        });
                    }
                    app.response_cache.remove(cached_key, &entry);
                }
            }
        }
        if !head && pin.is_none() && input.is_none() {
            // A cache miss must acquire source protection and recheck the current representation.
            let current = app.current(bucket, key).await?;
            stream = current.0;
            pin = Some(current.1);
            cached_mapping = None;
            continue;
        }
        let permits = if head {
            None
        } else {
            Some(app.admit(false).await?)
        };
        if !head && input.is_none() && app.wait_read(&stream, deadline).await? {
            let bucket = app.bucket(&bucket_info.name, false).await?;
            if bucket.state != "active" || bucket.settings_revision != bucket_info.settings_revision
            {
                return Err(crate::app::readiness::pending());
            }
            let current = app.current(bucket.id, key).await?;
            stream = current.0;
            pin = Some(current.1);
            cached_mapping = None;
            continue;
        }
        let memory = (encoding != Encoding::Identity && !head)
            .then(|| app.storage.http_work())
            .flatten();
        if encoding != Encoding::Identity && !head && memory.is_none() {
            if !AcceptEncoding::new(request).identity() {
                return Err(s3s::s3_error!(ServiceUnavailable).into());
            }
            force_identity = true;
            continue;
        }
        let checksums = stream.checksums.clone();
        let body = if head {
            None
        } else {
            let permits = permits.expect("body read was admitted");
            let size = stream.size as u64;
            let mut builder = if use_cache && range.is_none() {
                app.response_cache.begin(cache_key, &stream, key)
            } else {
                None
            };
            let observation = observation(&app.compression_observations, &stream, encoding);
            let body = if let Some(entry) = input {
                if let Some(builder) = &mut builder {
                    builder.reuse(&entry);
                }
                app.response_cache.hit();
                if cached_mapping.is_some() || crate::app::reads::is_raw(bucket, key) {
                    app.response_cache.validated();
                }
                drop(pin.take());
                let access = app.storage.access.clone();
                blob(Box::pin(async_stream::try_stream! {
                    let _permits = permits;
                    entry.demand(&access,0..entry.raw_size);
                    yield entry.bytes.clone();
                }))
            } else {
                let capture = builder.as_ref().map(|builder| builder.capture.clone());
                let mut pin = pin.take().expect("body read is protected");
                pin.allow_replica();
                app.body(
                    stream,
                    pin,
                    span.start as i64..span.end as i64,
                    permits,
                    range.is_some(),
                    capture,
                )
                .await?
            };
            Some(if encoding == Encoding::Identity && builder.is_none() {
                body
            } else {
                let source = Box::pin(body.map(|part| part.map_err(io::Error::other)));
                let source: compression::ByteStream = if encoding == Encoding::Identity {
                    source
                } else {
                    compression::encode(
                        source,
                        encoding,
                        Some(size),
                        app.storage.cpu.clone(),
                        memory.expect("encoder memory was admitted"),
                        observation,
                    )
                };
                blob(if let Some(builder) = builder {
                    collect(source, builder, size, encoding)
                } else {
                    source
                })
            })
        };
        return Ok(Read {
            status: if range.is_some() {
                StatusCode::PARTIAL_CONTENT
            } else {
                StatusCode::OK
            },
            headers,
            body,
            metadata,
            checksums,
            partial: range.is_some(),
        });
    }
}

pub(crate) async fn identity_body(
    app: &Arc<App>,
    stream: StoredStream,
    pin: crate::app::Active,
    span: std::ops::Range<i64>,
    permits: (
        tokio::sync::OwnedSemaphorePermit,
        tokio::sync::OwnedSemaphorePermit,
    ),
    range: bool,
    cache: bool,
) -> Result<StreamingBlob> {
    let key = responses::Key {
        bucket: stream.bucket_id,
        stream: stream.id,
        encoding: "identity",
        policy: POLICY,
    };
    let cache = cache
        && super::delivery::body_cache(app, stream.bucket_id, &stream.object_key, None)
        && app.response_cache.eligible(&stream);
    if cache && let Some(entry) = app.response_cache.lookup(key).await {
        let mapping = match app.response_mapping(&stream).await {
            Ok(mapping) => mapping,
            Err(error) => {
                app.response_cache.remove(key, &entry);
                return Err(error);
            }
        };
        if entry.usable(app.storage.read_epoch())
            && entry.raw_size == stream.size
            && entry.etag == stream.etag
            && mapping.map(|mapping| mapping.0) == Some(entry.mapping)
        {
            app.response_cache.hit();
            if crate::app::reads::is_raw(stream.bucket_id, &stream.object_key) {
                app.response_cache.validated();
            }
            return Ok(cached_body(
                entry.bytes.slice(span.start as usize..span.end as usize),
                entry,
                app.storage.access.clone(),
                span,
            ));
        }
        app.response_cache.remove(key, &entry);
    }
    let builder = if cache && !range {
        app.response_cache.begin(key, &stream, &stream.object_key)
    } else {
        None
    };
    let capture = builder.as_ref().map(|builder| builder.capture.clone());
    let size = stream.size as u64;
    let body = app.body(stream, pin, span, permits, range, capture).await?;
    Ok(if let Some(builder) = builder {
        blob(collect(
            Box::pin(body.map(|part| part.map_err(io::Error::other))),
            builder,
            size,
            Encoding::Identity,
        ))
    } else {
        body
    })
}

pub(crate) fn collect(
    mut source: compression::ByteStream,
    builder: responses::Builder,
    raw_size: u64,
    encoding: Encoding,
) -> compression::ByteStream {
    Box::pin(async_stream::try_stream! {
        let mut builder = Some(builder);
        while let Some(data) = source.next().await {
            let data = data?;
            if let Some(candidate) = &mut builder && !candidate.append(&data) { builder = None; }
            // Hyper can stop polling at Content-Length; the source has already verified its final extent.
            if encoding == Encoding::Identity && builder.as_ref().is_some_and(|builder| builder.source_complete() && builder.len() as u64 == raw_size) {
                builder.take().unwrap().finish();
            }
            yield data;
        }
        if let Some(builder) = builder && (encoding == Encoding::Identity || beneficial(raw_size, builder.len() as u64)) { builder.finish(); }
    })
}

fn cached_body(
    bytes: bytes::Bytes,
    entry: Arc<crate::app::responses::Entry>,
    access: Arc<crate::status::access::Access>,
    span: std::ops::Range<i64>,
) -> StreamingBlob {
    blob(Box::pin(async_stream::try_stream! {
        #[cfg(feature="fault-injection")]
        crate::faults::point("response-cache-body").await;
        entry.demand(&access,span);
        yield bytes;
    }))
}

pub(crate) fn blob(stream: compression::ByteStream) -> StreamingBlob {
    let stream = Mutex::new(stream);
    StreamingBlob::wrap(futures_util::stream::poll_fn(move |cx| {
        stream.lock().unwrap().as_mut().poll_next(cx)
    }))
}
