use super::{compression, cors, gateway, object, s3};
use crate::{
    config::RequestSettings,
    model::{ReadRoute, node_read as read},
    node::{
        delivery,
        reads::{Prepared, Reads},
    },
    rpc::wire,
};
use crate::{node::writes, upload::checksum};
use anyhow::{Context, Result, ensure};
use axum::{
    body::Body,
    http::{HeaderMap, HeaderValue, Method, StatusCode},
    response::{IntoResponse, Response},
};
use hyper::body::Body as _;
use s3s::{
    S3, S3Request, S3Response, S3Result,
    access::{S3Access, S3AccessContext},
    auth::{S3Auth, SecretKey},
    dto::*,
};
use std::{cell::RefCell, sync::Arc};
use tracing::Instrument;

mod catalog;
mod copy;
mod multipart;
mod objects;

enum PreparedRequest {
    Read(RequestRead),
    Write(writes::Request),
    Control(crate::node::request::Request),
}

impl PreparedRequest {
    fn check(&self) -> Result<()> {
        match self {
            Self::Read(read) => read.prepared.check(),
            Self::Write(write) | Self::Control(write) => write.check(),
        }
    }
    fn access(&self) -> &str {
        match self {
            Self::Read(read) => &read.input.access_key,
            Self::Write(write) | Self::Control(write) => &write.access,
        }
    }
    fn credential(&self) -> Option<&wire::Cached> {
        match self {
            Self::Read(read) => read.prepared.reply.credential.as_ref(),
            Self::Write(write) | Self::Control(write) => write.reply.credential.as_ref(),
        }
    }
    fn material<T: serde::de::DeserializeOwned>(&self, version: &wire::Cached) -> Result<T> {
        match self {
            Self::Read(read) => read.prepared.material(version),
            Self::Write(write) | Self::Control(write) => write.material(version),
        }
    }
    fn bucket(&self) -> Result<Option<crate::app::Bucket>> {
        match self {
            Self::Read(read) => delivery::bucket(&read.prepared),
            Self::Write(write) | Self::Control(write) => write
                .reply
                .bucket
                .as_ref()
                .map(|version| write.material(version))
                .transpose(),
        }
    }
}

struct RequestRead {
    proxy: Option<HeaderMap>,
    route: ReadRoute,
    input: wire::ReadRequest,
    prepared: Prepared,
    deadline: tokio::time::Instant,
    compression: Option<tokio::sync::OwnedSemaphorePermit>,
}

enum ReadAccess {
    Anonymous,
    Signed(Option<String>),
}

tokio::task_local! {
    static CURRENT: RefCell<Option<PreparedRequest>>;
}

#[derive(Clone)]
pub(crate) struct Gateway {
    reads: Arc<Reads>,
    writes: Arc<writes::Writes>,
    cors: Arc<cors::Cache>,
    settings: RequestSettings,
    controls: Arc<tokio::sync::Semaphore>,
}

impl Gateway {
    pub(crate) fn new(reads: Arc<Reads>) -> Result<Self> {
        let settings = reads.node.background_snapshot()?.runtime().requests.clone();
        reads.report_foreground();
        let cors = reads.cors.clone();
        reads.start_public();
        let controls = Arc::new(tokio::sync::Semaphore::new(
            reads
                .node
                .budget
                .get()
                .context("node budget missing")?
                .data_slots,
        ));
        let writes = Arc::new(writes::Writes::new(reads.clone())?);
        writes.start_native();
        Ok(Self {
            writes,
            reads,
            cors,
            settings,
            controls,
        })
    }

    pub(crate) fn service(&self) -> Result<s3s::service::S3Service> {
        let mut builder = s3s::service::S3ServiceBuilder::new(self.clone());
        builder.set_auth(self.clone());
        builder.set_access(self.clone());
        s3::configure(&mut builder, &self.settings)?;
        Ok(builder.build())
    }

    #[cfg(test)]
    pub(crate) fn cors_cache(&self) -> serde_json::Value {
        self.cors.snapshot()
    }

    #[cfg(test)]
    pub(crate) fn write_resources(&self) -> [usize; 3] {
        self.writes.available()
    }

    #[cfg(test)]
    pub(crate) async fn limit_write_io(&self) -> Result<tokio::sync::OwnedSemaphorePermit> {
        self.writes.limit_io().await
    }

    #[cfg(test)]
    pub(crate) fn control_slots(&self) -> Arc<tokio::sync::Semaphore> {
        self.controls.clone()
    }

    async fn prepare(
        &self,
        mut route: ReadRoute,
        access: ReadAccess,
        method: &Method,
        web: bool,
        headers: &HeaderMap,
        overrides: &HeaderMap,
        image_query: Option<&str>,
    ) -> Result<RequestRead> {
        let (access, anonymous) = match access {
            ReadAccess::Anonymous => (None, true),
            ReadAccess::Signed(key) => (key, false),
        };
        if anonymous && *method != Method::OPTIONS {
            route = ReadRoute::Image {
                route: Box::new(route),
                request: super::image::request(image_query)?,
            };
        }
        let mut part_number = None;
        let mut version_id = None;
        if let Some(query) = image_query {
            for (name, value) in axum::extract::Query::<Vec<(String, String)>>::try_from_uri(
                &format!("/?{query}").parse()?,
            )?
            .0
            {
                if !web && name == "partNumber" {
                    let number = value
                        .parse::<i32>()
                        .ok()
                        .filter(|v| (1..=10_000).contains(v))
                        .ok_or_else(|| s3s::s3_error!(InvalidArgument))?;
                    ensure!(
                        part_number.replace(number).is_none(),
                        s3s::s3_error!(InvalidArgument)
                    );
                    ensure!(
                        !headers.contains_key("range"),
                        s3s::s3_error!(InvalidRequest)
                    );
                }
                if name == "versionId" {
                    ensure!(
                        version_id.is_none() && crate::model::history::valid_id(&value),
                        s3s::s3_error!(InvalidArgument)
                    );
                    ensure!(!anonymous, s3s::s3_error!(AccessDenied));
                    version_id = Some(value);
                }
            }
        }
        let read_route = route.clone();
        let image = route.image().cloned();
        let head = method != Method::GET;
        let reuse = anonymous
            && access.is_none()
            && matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS)
            && part_number.is_none()
            && object::reuse_public(headers);
        let proxy = anonymous
            && !head
            && part_number.is_none()
            && super::delivery::proxy_request(headers, "x_accel_redirect");
        let mut headers = headers.clone();
        headers.remove("x-mokyu-image-source");
        let mut memory = None;
        if !proxy && !head && access.is_none() && part_number.is_none() {
            let accept = compression::AcceptEncoding::new(&headers);
            if accept
                .select(|_| true)
                .is_some_and(|encoding| encoding != compression::Encoding::Identity)
            {
                memory = delivery::compression_work(&self.reads);
                if memory.is_none() && accept.identity() {
                    // Existing encodings need no compressor. Keep the client's coding preferences.
                    headers.append(
                        hyper::header::CACHE_CONTROL,
                        HeaderValue::from_static("no-transform"),
                    );
                }
            }
        }
        let route = match route.base() {
            ReadRoute::Image { .. } => unreachable!(),
            ReadRoute::Bucket { name, key, alias } => {
                wire::read_route::Route::Bucket(wire::BucketRoute {
                    name: name.clone(),
                    key: key.clone(),
                    alias_host: alias
                        .as_ref()
                        .map(|value| value.0.clone())
                        .unwrap_or_default(),
                    alias_key: alias
                        .as_ref()
                        .map(|value| value.1.clone())
                        .unwrap_or_default(),
                })
            }
            ReadRoute::Host { host, key } => wire::read_route::Route::Host(wire::HostRoute {
                host: host.clone(),
                key: key.clone(),
            }),
        };
        let fields = |headers: &HeaderMap, allowed: &[&str]| {
            headers
                .iter()
                .filter(|(name, _)| allowed.contains(&name.as_str()))
                .map(|(name, value)| wire::ReadHeader {
                    name: name.to_string(),
                    value: value.as_bytes().to_vec(),
                })
                .collect()
        };
        let mut input = wire::ReadRequest {
            part_number,
            version_id,
            route: Some(wire::ReadRoute { route: Some(route) }),
            access_key: access.unwrap_or_default(),
            method: if head {
                wire::ReadMethod::Head
            } else {
                wire::ReadMethod::Get
            } as i32,
            surface: if web {
                wire::ReadSurface::Web
            } else {
                wire::ReadSurface::S3
            } as i32,
            include: if head {
                vec![
                    wire::ReadInclude::Object as i32,
                    wire::ReadInclude::Policy as i32,
                ]
            } else {
                vec![
                    wire::ReadInclude::Object as i32,
                    wire::ReadInclude::Mapping as i32,
                    wire::ReadInclude::Policy as i32,
                ]
            },
            headers: fields(&headers, crate::rpc::read::HEADERS),
            overrides: fields(overrides, crate::rpc::read::OVERRIDES),
            ..Default::default()
        };
        if proxy {
            // Request the stored bytes. Only this node can check its file cache for a handoff.
            input
                .headers
                .retain(|field| field.name != "accept-encoding");
        }
        if let Some(image) = image {
            input.include.push(wire::ReadInclude::Image as i32);
            if !input.include.contains(&(wire::ReadInclude::Mapping as i32)) {
                input.include.push(wire::ReadInclude::Mapping as i32);
            }
            input.image_query = image.query();
        }
        let deadline = crate::app::readiness::deadline();
        let prepared = if reuse {
            self.reads
                .open_public(input.clone(), method == Method::OPTIONS)
                .await?
        } else {
            self.reads.open(input.clone()).await?
        };
        Ok(RequestRead {
            proxy: proxy.then_some(headers),
            route: read_route,
            input,
            prepared,
            deadline,
            compression: memory,
        })
    }

    async fn finish(
        &self,
        mut request: RequestRead,
        overrides: &HeaderMap,
    ) -> Result<object::Read> {
        let head = request.input.method == wire::ReadMethod::Head as i32;
        if !head
            && request.input.version_id.is_none()
            && request.prepared.reply.delete_marker_us.is_none()
            && request.prepared.reply.outcome == wire::ReadOutcome::NoSuchKey as i32
        {
            let credential = request.prepared.reply.credential.clone();
            let bucket = request.prepared.reply.bucket.clone();
            let until = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
            loop {
                drop(request.prepared);
                request.prepared = self.reads.mirror(request.input.clone()).await?;
                ensure!(
                    request.prepared.reply.credential == credential
                        && request.prepared.reply.bucket == bucket,
                    s3s::s3_error!(AccessDenied)
                );
                if request.prepared.reply.origin_work_json.is_some() {
                    let mut read = self.writes.mirror_foreground(request.prepared).await?;
                    read.headers.extend(overrides.clone());
                    return Ok(read);
                }
                if request.prepared.reply.origin_range_json.is_some() {
                    let headers = crate::rpc::read::headers(request.input.headers.clone(), false)?;
                    let mut read = self.writes.mirror_range(request.prepared, &headers).await?;
                    read.headers.extend(overrides.clone());
                    return Ok(read);
                }
                if request.prepared.reply.outcome != wire::ReadOutcome::Pending as i32 {
                    break;
                }
                ensure!(
                    tokio::time::Instant::now() < until,
                    s3s::s3_error!(SlowDown, "origin fill is still in progress")
                );
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
        if !head && request.prepared.reply.outcome == wire::ReadOutcome::Pending as i32 {
            let credential = request.prepared.reply.credential.clone();
            let bucket = request.prepared.reply.bucket.clone();
            for at in crate::app::readiness::probes(request.deadline) {
                drop(request.prepared);
                tokio::time::sleep_until(at).await;
                request.prepared = self.reads.open(request.input.clone()).await?;
                if request.prepared.reply.credential != credential
                    || request.prepared.reply.bucket != bucket
                {
                    return Err(crate::app::readiness::pending());
                }
                if request.prepared.reply.outcome != wire::ReadOutcome::Pending as i32 {
                    break;
                }
            }
        }
        let mut read = delivery::response(
            &self.reads,
            request.prepared,
            head,
            request.proxy.as_ref(),
            overrides,
            request.compression,
            None,
        )
        .await?;
        if request.input.part_number.is_some()
            && read.status.is_success()
            && let Some(count) = gateway::part_count(&read.checksums)
        {
            read.partial = true;
            read.headers
                .insert("x-amz-mp-parts-count", count.to_string().parse()?);
        }
        Ok(read)
    }

    async fn image(
        &self,
        mut request: RequestRead,
        image: crate::processing::image::request::Selection,
        uri: hyper::Uri,
        headers: HeaderMap,
        method: Method,
    ) -> Result<Response> {
        drop(request.compression.take());
        request.prepared.check()?;
        if method == Method::GET
            && request.prepared.reply.outcome == wire::ReadOutcome::NoSuchKey as i32
        {
            request.input.headers.push(wire::ReadHeader {
                name: "x-mokyu-image-source".into(),
                value: b"1".to_vec(),
            });
            let until = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
            loop {
                let next = self.reads.mirror(request.input.clone()).await?;
                ensure!(
                    next.reply.credential == request.prepared.reply.credential
                        && next.reply.bucket == request.prepared.reply.bucket
                        && next.reply.image_policy == request.prepared.reply.image_policy
                        && next.reply.image_style == request.prepared.reply.image_style,
                    s3s::s3_error!(OperationAborted)
                );
                request.prepared = next;
                if request.prepared.reply.outcome != wire::ReadOutcome::Pending as i32 {
                    break;
                }
                ensure!(
                    tokio::time::Instant::now() < until,
                    s3s::s3_error!(SlowDown, "origin fill is still in progress")
                );
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
        for at in crate::app::readiness::probes(request.deadline) {
            if request.prepared.reply.outcome != wire::ReadOutcome::Pending as i32 {
                break;
            }
            tokio::time::sleep_until(at).await;
            let next = self
                .reads
                .open_memory(request.input.clone(), Some(request.prepared.memory()))
                .await?;
            ensure!(
                next.reply.credential == request.prepared.reply.credential
                    && next.reply.bucket == request.prepared.reply.bucket
                    && next.reply.image_policy == request.prepared.reply.image_policy
                    && next.reply.image_style == request.prepared.reply.image_style,
                s3s::s3_error!(OperationAborted)
            );
            request.prepared = next;
        }
        if request.prepared.reply.outcome == wire::ReadOutcome::Pending as i32 {
            return Err(crate::app::readiness::pending());
        }
        if request.prepared.reply.outcome != wire::ReadOutcome::Ready as i32 {
            let response = self.finish(request, &HeaderMap::new()).await?;
            drop(response);
            return Err(s3s::s3_error!(OperationAborted).into());
        }
        let object: read::Object = request.prepared.material(
            request
                .prepared
                .reply
                .object
                .as_ref()
                .context("image source missing")?,
        )?;
        ensure!(object.public, s3s::s3_error!(AccessDenied));
        let generation = self.reads.image_generation();
        let run = request.prepared.run.clone();
        let slot = request.prepared.memory();
        let verify = request.input.clone();
        let route = request.route.clone();
        let expected = request.prepared.image_state(&route)?;
        let validation_memory = slot.clone();
        let reads = self.reads.clone();
        let spans = request.prepared.image_demand(object.size)?;
        let image = super::image::respond(
            self.reads.images.clone(),
            object.stream(),
            image,
            uri,
            headers,
            method,
            Some(slot),
            Some(run.clone()),
            spans,
            move |ranges| async move {
                if request.prepared.needs_source() {
                    let next = reads
                        .open_memory(request.input.clone(), Some(request.prepared.memory()))
                        .await?;
                    ensure!(
                        next.reply.object == request.prepared.reply.object
                            && next.reply.image_policy == request.prepared.reply.image_policy
                            && next.reply.image_style == request.prepared.reply.image_style,
                        s3s::s3_error!(OperationAborted)
                    );
                    request.prepared = next;
                }
                let response = delivery::response(
                    &reads,
                    request.prepared,
                    false,
                    None,
                    &HeaderMap::new(),
                    None,
                    ranges,
                )
                .await?;
                let body = response.body.context("image source body missing")?;
                Ok(Body::new(s3s::Body::from(body)))
            },
        )
        .await?;
        #[cfg(feature = "fault-injection")]
        crate::faults::point("image-public-validation").await;
        run.check()?;
        if self.reads.image_generation() != generation
            && !self.reads.image_current(&route, &expected)
        {
            let fresh = self
                .reads
                .open_memory(verify, Some(validation_memory))
                .await?;
            ensure!(
                fresh.reply.outcome == wire::ReadOutcome::Ready as i32
                    && fresh.image_state(&route)? == expected,
                s3s::s3_error!(OperationAborted)
            );
        }
        Ok(image)
    }

    fn cors(&self, prepared: &Prepared, headers: &HeaderMap, method: &Method) -> Result<HeaderMap> {
        let Some(mut bucket) = delivery::bucket(prepared)? else {
            return Ok(HeaderMap::new());
        };
        if let Some(version) = &prepared.reply.policy {
            let policy: crate::model::node_read::Policy = prepared.material(version)?;
            anyhow::ensure!(
                Some(policy.storage_id) == bucket.storage_id && policy.revision > 0,
                "read policy does not match the bucket"
            );
            if policy.cors_cache_enabled {
                self.cors.current(&mut bucket);
            }
        }
        super::cors_headers(
            &self.cors,
            &bucket,
            headers,
            method.as_str(),
            None,
            self.cors.generation(),
        )
    }

    async fn public_read(
        &self,
        host: String,
        key: String,
        headers: HeaderMap,
        method: Method,
    ) -> Result<Response, super::HttpError> {
        let uri = format!("/{}", crate::app::listing::encode_key(&key)).parse()?;
        let prepared = self
            .prepare(
                ReadRoute::Host { host, key },
                ReadAccess::Anonymous,
                &method,
                true,
                &headers,
                &HeaderMap::new(),
                None,
            )
            .await
            .map_err(delivery::error)?;
        if let Some(image) = prepared
            .prepared
            .image(&prepared.route)?
            .filter(|i| i.rule.is_some() || i.settings.policy.protect_original)
        {
            return Box::pin(self.image(prepared, image, uri, headers, method))
                .await
                .map_err(|e| super::HttpError(delivery::error(e).into()));
        }
        Ok(self
            .finish(prepared, &HeaderMap::new())
            .await
            .map_err(delivery::error)?
            .response())
    }

    pub(crate) async fn public(&self, mut request: hyper::Request<Body>) -> Response {
        let observation = crate::status::stats::Request::new(
            &self.reads.node.statistics.http[1],
            "web",
            request.method().clone(),
        );
        request.extensions_mut().insert(observation.context.clone());
        let head = request.method() == Method::HEAD;
        let result: Result<Response, super::HttpError> = async {
            super::transport::authority(&mut request)?;
            self.reads
                .node
                .snapshot()
                .map_err(|error| delivery::error(error.into()))?;
            if !matches!(
                *request.method(),
                Method::GET | Method::HEAD | Method::OPTIONS
            ) {
                return Ok(StatusCode::METHOD_NOT_ALLOWED.into_response());
            }
            if request.headers().contains_key("authorization")
                || request
                    .uri()
                    .query()
                    .is_some_and(|query| query.to_ascii_lowercase().contains("x-amz-"))
            {
                return Err(super::unauthorized());
            }
            let host =
                super::transport::hostname(request.headers()).ok_or_else(super::unauthorized)?;
            let key = if request.method() == Method::OPTIONS {
                String::new()
            } else {
                s3::decode_path(
                    request
                        .uri()
                        .path()
                        .strip_prefix('/')
                        .unwrap_or(request.uri().path()),
                )
                .map_err(|_| super::unauthorized())?
            };
            let prepared = self
                .prepare(
                    ReadRoute::Host {
                        host: host.clone(),
                        key: key.clone(),
                    },
                    ReadAccess::Anonymous,
                    request.method(),
                    true,
                    request.headers(),
                    &HeaderMap::new(),
                    request.uri().query(),
                )
                .await
                .map_err(delivery::error)?;
            let bucket = delivery::bucket(&prepared.prepared)?.ok_or_else(super::unauthorized)?;
            let mut cors = self.cors(&prepared.prepared, request.headers(), request.method())?;
            if request.method() == Method::OPTIONS {
                let allowed = cors.contains_key("access-control-allow-origin")
                    && request
                        .headers()
                        .get("access-control-request-method")
                        .is_some_and(|method| method == "GET" || method == "HEAD");
                let mut response = if allowed {
                    StatusCode::NO_CONTENT
                } else {
                    cors.remove("access-control-allow-origin");
                    StatusCode::FORBIDDEN
                }
                .into_response();
                *response.headers_mut() = cors;
                return Ok(response);
            }
            let image = prepared.prepared.image(&prepared.route)?;
            let result = if let Some(image) =
                image.filter(|i| i.rule.is_some() || i.settings.policy.protect_original)
            {
                Box::pin(self.image(
                    prepared,
                    image,
                    request.uri().clone(),
                    request.headers().clone(),
                    request.method().clone(),
                ))
                .await
                .map_err(|e| super::HttpError(delivery::error(e).into()))
            } else {
                self.finish(prepared, &HeaderMap::new())
                    .await
                    .map(|read| read.response())
                    .map_err(|error| super::HttpError(delivery::error(error).into()))
            };
            let result = match result {
                Err(error)
                    if bucket.website_enabled && error.has_code(s3s::S3ErrorCode::NoSuchKey) =>
                {
                    super::public::website_response(
                        &bucket,
                        &key,
                        request.into_parts().0,
                        |key, headers, method| self.public_read(host.clone(), key, headers, method),
                    )
                    .await
                }
                other => other,
            };
            let mut response = result.unwrap_or_else(IntoResponse::into_response);
            compression::merge(response.headers_mut(), cors);
            compression::vary(response.headers_mut(), "Accept-Encoding");
            Ok(response)
        }
        .instrument(observation.span.clone())
        .await;
        let mut response = result.unwrap_or_else(IntoResponse::into_response);
        if head {
            super::transport::finish_head(&mut response);
        }
        observation.response(response, false).map(Body::new)
    }

    pub(crate) async fn s3(
        &self,
        service: &s3s::service::S3Service,
        mut request: hyper::Request<s3s::Body>,
    ) -> hyper::Response<crate::status::stats::ObservedBody<s3s::Body>> {
        let observation = crate::status::stats::Request::new(
            &self.reads.node.statistics.http[0],
            "s3",
            request.method().clone(),
        );
        request.extensions_mut().insert(observation.context.clone());
        let head = request.method() == Method::HEAD;
        let read = head || request.method() == Method::GET;
        let close = matches!(
            request.version(),
            hyper::Version::HTTP_10 | hyper::Version::HTTP_11
        ) && !request.body().is_end_stream();
        let mut cors = HeaderMap::new();
        let mut alias = false;
        let result: Result<s3s::HttpResponse> = async {
            super::transport::authority(&mut request)?;
            let snapshot = self.reads.node.snapshot()?;
            let target = s3::Target::new(&request, &self.settings)?;
            let image_uri = request.uri().clone();
            let route = s3::read_route(
                request.uri().path(),
                target.virtual_bucket.as_deref(),
                target.alias.as_deref(),
            )
            .unwrap_or_else(|| ReadRoute::Bucket {
                name: target.virtual_bucket.clone().unwrap_or_else(|| {
                    s3::decode_path(
                        request
                            .uri()
                            .path()
                            .trim_start_matches('/')
                            .split('/')
                            .next()
                            .unwrap_or(""),
                    )
                    .unwrap_or_default()
                }),
                key: String::new(),
                alias: None,
            });
            let overrides = if request.method() == Method::GET {
                overrides(request.uri())?
            } else {
                HeaderMap::new()
            };
            let object_read = read && s3::object_read(&route, &target.query);
            let mut _small_put = None;
            let prepared = if object_read || request.method() == Method::OPTIONS {
                PreparedRequest::Read(
                    self.prepare(
                        route,
                        if target.signed {
                            ReadAccess::Signed(s3::access_key(
                                request.headers(),
                                request.uri().query(),
                            ))
                        } else {
                            ReadAccess::Anonymous
                        },
                        request.method(),
                        false,
                        request.headers(),
                        &overrides,
                        request.uri().query(),
                    )
                    .await?,
                )
            } else {
                let (bucket, key) = match route {
                    ReadRoute::Bucket { name, key, .. } => (name, key),
                    _ => (String::new(), String::new()),
                };
                if read
                    || request.method() == Method::DELETE
                    || (request.method() == Method::POST
                        && target.query.iter().any(|value| value == "uploadId"))
                    || target.query.iter().any(|value| {
                        matches!(
                            value.as_str(),
                            "acl" | "delete" | "uploads" | "versioning" | "versions"
                        )
                    })
                {
                    let query = catalog::query(request.method(), request.uri(), &bucket, &key)?;
                    let memory = Arc::new(
                        self.controls
                            .clone()
                            .try_acquire_owned()
                            .map_err(|_| s3s::s3_error!(SlowDown))?,
                    );
                    PreparedRequest::Control(
                        crate::node::request::prepare(
                            &self.reads,
                            memory,
                            s3::access_key(request.headers(), request.uri().query())
                                .unwrap_or_default(),
                            bucket,
                            query,
                        )
                        .await?,
                    )
                } else {
                    let small = target.signed
                        && request.method() == Method::PUT
                        && !key.is_empty()
                        && !target.query.iter().any(|value| value == "uploadId")
                        && !request.headers().contains_key("x-amz-copy-source")
                        && request
                            .body()
                            .size_hint()
                            .upper()
                            .is_some_and(|n| n <= 1024 * 1024);
                    let (write, turn) = self
                        .writes
                        .prepare(
                            s3::access_key(request.headers(), request.uri().query())
                                .unwrap_or_default(),
                            bucket,
                            small,
                        )
                        .await?;
                    _small_put = turn;
                    PreparedRequest::Write(write)
                }
            };
            cors = match &prepared {
                PreparedRequest::Read(read) => {
                    self.cors(&read.prepared, request.headers(), request.method())?
                }
                PreparedRequest::Write(write) | PreparedRequest::Control(write) => {
                    if let Some(mut bucket) = prepared.bucket()? {
                        if let Some(version) = &write.reply.policy {
                            let policy: read::Policy = write.material(version)?;
                            ensure!(
                                Some(policy.storage_id) == bucket.storage_id,
                                "write policy does not match bucket"
                            );
                            if policy.cors_cache_enabled {
                                self.cors.current(&mut bucket);
                            }
                        }
                        super::cors_headers(
                            &self.cors,
                            &bucket,
                            request.headers(),
                            request.method().as_str(),
                            None,
                            self.cors.generation(),
                        )?
                    } else {
                        HeaderMap::new()
                    }
                }
            };
            if let PreparedRequest::Read(read) = &prepared
                && read.prepared.reply.alias_matched
                && let Some(bucket) = prepared.bucket()?
            {
                alias = true;
                if bucket.state != "active" {
                    return Err(s3s::s3_error!(AccessDenied).into());
                }
                s3::route_to_bucket(&mut request, &bucket.name)?;
            }
            if request.method() == Method::OPTIONS {
                let allowed = cors.contains_key("access-control-allow-origin")
                    && (!alias
                        || request
                            .headers()
                            .get("access-control-request-method")
                            .is_some_and(|method| method == "GET" || method == "HEAD"));
                let mut response = hyper::Response::new(s3s::Body::empty());
                *response.status_mut() = if allowed {
                    StatusCode::NO_CONTENT
                } else {
                    cors.remove("access-control-allow-origin");
                    StatusCode::FORBIDDEN
                };
                return Ok(response);
            }
            if !target.signed
                && let PreparedRequest::Read(read) = &prepared
                && let Some(image) = read
                    .prepared
                    .image(&read.route)?
                    .filter(|i| i.rule.is_some() || i.settings.policy.protect_original)
            {
                let PreparedRequest::Read(read) = prepared else {
                    unreachable!()
                };
                return Ok(Box::pin(self.image(
                    read,
                    image,
                    image_uri,
                    request.headers().clone(),
                    request.method().clone(),
                ))
                .await?
                .map(s3s::Body::http_body_unsync));
            }
            let post = request.method() == Method::POST;
            s3::check_control_body(
                &mut request,
                post && target.query.iter().any(|name| name == "delete"),
                post && target.query.iter().any(|name| name == "uploadId"),
                std::time::Duration::from_secs(crate::config::seconds(
                    &snapshot.runtime().uploads.client_idle_timeout,
                )?),
            )
            .await?;
            if request
                .headers()
                .get("x-amz-content-sha256")
                .is_some_and(|value| value.as_bytes().starts_with(b"STREAMING-"))
            {
                request = request.map(crate::upload::guard_aws_end);
            }
            Ok(CURRENT
                .scope(RefCell::new(Some(prepared)), service.call(request))
                .await
                .map_err(|error| anyhow::anyhow!("S3 HTTP failure: {error:?}"))?)
        }
        .instrument(observation.span.clone())
        .await;
        let mut response = result.unwrap_or_else(|error| {
            delivery::error(error)
                .to_http_response()
                .unwrap_or_else(|_| {
                    let mut response = hyper::Response::new(s3s::Body::empty());
                    *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
                    response
                })
        });
        if alias && response.status() == StatusCode::NOT_FOUND {
            response = s3s::s3_error!(AccessDenied)
                .to_http_response()
                .expect("static S3 error");
        }
        if close && (response.status().is_client_error() || response.status().is_server_error()) {
            response
                .headers_mut()
                .insert(hyper::header::CONNECTION, HeaderValue::from_static("close"));
        }
        compression::merge(response.headers_mut(), cors);
        if read {
            compression::vary(
                response.headers_mut(),
                "Accept-Encoding, Authorization, X-Amz-Checksum-Mode",
            );
        }
        if head {
            *response.body_mut() =
                s3s::Body::from(object::blob(Box::pin(futures_util::stream::empty())));
        }
        crate::status::stats::s3_request_id(&mut response, &observation.context.id);
        observation.response(response, true)
    }
}

fn overrides(uri: &hyper::Uri) -> Result<HeaderMap> {
    let axum::extract::Query(values) =
        axum::extract::Query::<Vec<(String, String)>>::try_from_uri(uri)?;
    let mut headers = HeaderMap::new();
    for (name, value) in values {
        if let Some(name) = name
            .strip_prefix("response-")
            .filter(|name| crate::rpc::read::OVERRIDES.contains(name))
        {
            let name = hyper::header::HeaderName::from_bytes(name.as_bytes())?;
            ensure!(!headers.contains_key(&name), s3s::s3_error!(InvalidRequest));
            headers.insert(name, value.parse()?);
        }
    }
    Ok(headers)
}

fn take(bucket: &str, key: &str, access: Option<&str>) -> Result<RequestRead> {
    let read = CURRENT
        .try_with(|value| value.borrow_mut().take())?
        .context("read request missing")?;
    let PreparedRequest::Read(read) = read else {
        anyhow::bail!(s3s::s3_error!(InvalidRequest));
    };
    ensure!(
        access.unwrap_or("") == read.input.access_key
            && (access.is_some() || read.route.image().is_some()),
        s3s::s3_error!(AccessDenied)
    );
    let Some(wire::read_route::Route::Bucket(route)) = read
        .input
        .route
        .as_ref()
        .and_then(|route| route.route.as_ref())
    else {
        anyhow::bail!("S3 read route missing")
    };
    let resolved = delivery::bucket(&read.prepared)?;
    let (name, object_key) = if read.prepared.reply.alias_matched {
        let bucket = resolved.as_ref().context("custom domain bucket missing")?;
        (&bucket.name, &route.alias_key)
    } else {
        (&route.name, &route.key)
    };
    ensure!(
        bucket == name && key == object_key,
        s3s::s3_error!(AccessDenied)
    );
    read.prepared.check()?;
    Ok(read)
}

#[async_trait::async_trait]
impl S3Auth for Gateway {
    async fn get_secret_key(&self, key: &str) -> S3Result<SecretKey> {
        (|| -> Result<SecretKey> {
            CURRENT.try_with(|current| -> Result<SecretKey> {
                let current = current.borrow();
                let read = current.as_ref().context("read authentication missing")?;
                read.check()?;
                let version = read
                    .credential()
                    .ok_or_else(|| s3s::s3_error!(InvalidAccessKeyId))?;
                let credential: read::Credential = read.material(version)?;
                ensure!(
                    credential.access == key && key == read.access(),
                    s3s::s3_error!(InvalidAccessKeyId)
                );
                Ok(SecretKey::from(credential.secret))
            })?
        })()
        .map_err(delivery::error)
    }
}

#[async_trait::async_trait]
impl S3Access for Gateway {
    async fn check(&self, context: &mut S3AccessContext<'_>) -> S3Result<()> {
        gateway::check_request(context)?;
        if let Some(credential) = context.credentials() {
            self.reads
                .node
                .observations
                .activity
                .record(&credential.access_key);
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl S3 for Gateway {
    async fn complete_multipart_upload(
        &self,
        request: S3Request<CompleteMultipartUploadInput>,
    ) -> S3Result<S3Response<CompleteMultipartUploadOutput>> {
        self.complete_multipart(request)
            .await
            .map_err(delivery::error)
    }
    async fn upload_part(
        &self,
        request: S3Request<UploadPartInput>,
    ) -> S3Result<S3Response<UploadPartOutput>> {
        self.part(request).await.map_err(delivery::error)
    }
    async fn create_multipart_upload(
        &self,
        request: S3Request<CreateMultipartUploadInput>,
    ) -> S3Result<S3Response<CreateMultipartUploadOutput>> {
        self.create_multipart(request)
            .await
            .map_err(delivery::error)
    }
    async fn abort_multipart_upload(
        &self,
        request: S3Request<AbortMultipartUploadInput>,
    ) -> S3Result<S3Response<AbortMultipartUploadOutput>> {
        self.abort_multipart(request).await.map_err(delivery::error)
    }
    async fn list_multipart_uploads(
        &self,
        request: S3Request<ListMultipartUploadsInput>,
    ) -> S3Result<S3Response<ListMultipartUploadsOutput>> {
        multipart::uploads(request).map_err(delivery::error)
    }
    async fn list_parts(
        &self,
        request: S3Request<ListPartsInput>,
    ) -> S3Result<S3Response<ListPartsOutput>> {
        multipart::parts(request).map_err(delivery::error)
    }
    async fn upload_part_copy(
        &self,
        request: S3Request<UploadPartCopyInput>,
    ) -> S3Result<S3Response<UploadPartCopyOutput>> {
        self.copy_part(request).await.map_err(delivery::error)
    }
    async fn copy_object(
        &self,
        request: S3Request<CopyObjectInput>,
    ) -> S3Result<S3Response<CopyObjectOutput>> {
        self.copy(request).await.map_err(delivery::error)
    }
    async fn delete_object(
        &self,
        request: S3Request<DeleteObjectInput>,
    ) -> S3Result<S3Response<DeleteObjectOutput>> {
        self.delete(request).await.map_err(delivery::error)
    }
    async fn delete_objects(
        &self,
        request: S3Request<DeleteObjectsInput>,
    ) -> S3Result<S3Response<DeleteObjectsOutput>> {
        self.delete_batch(request).await.map_err(delivery::error)
    }
    async fn get_object_acl(
        &self,
        request: S3Request<GetObjectAclInput>,
    ) -> S3Result<S3Response<GetObjectAclOutput>> {
        catalog::acl(request).map_err(delivery::error)
    }
    async fn put_object_acl(
        &self,
        request: S3Request<PutObjectAclInput>,
    ) -> S3Result<S3Response<PutObjectAclOutput>> {
        self.set_acl(request).await.map_err(delivery::error)
    }
    async fn head_bucket(
        &self,
        request: S3Request<HeadBucketInput>,
    ) -> S3Result<S3Response<HeadBucketOutput>> {
        catalog::describe(
            &request.input.bucket,
            request
                .credentials
                .as_ref()
                .map(|value| value.access_key.as_str()),
        )
        .map_err(delivery::error)?;
        Ok(S3Response::new(HeadBucketOutput {
            bucket_region: Some(self.settings.s3_region.clone()),
            ..Default::default()
        }))
    }

    async fn get_bucket_location(
        &self,
        request: S3Request<GetBucketLocationInput>,
    ) -> S3Result<S3Response<GetBucketLocationOutput>> {
        catalog::describe(
            &request.input.bucket,
            request
                .credentials
                .as_ref()
                .map(|value| value.access_key.as_str()),
        )
        .map_err(delivery::error)?;
        Ok(S3Response::new(GetBucketLocationOutput {
            location_constraint: (self.settings.s3_region != "us-east-1")
                .then(|| BucketLocationConstraint::from(self.settings.s3_region.clone())),
        }))
    }

    async fn list_buckets(
        &self,
        request: S3Request<ListBucketsInput>,
    ) -> S3Result<S3Response<ListBucketsOutput>> {
        catalog::buckets(request, &self.settings.s3_region).map_err(delivery::error)
    }

    async fn get_bucket_versioning(
        &self,
        request: S3Request<GetBucketVersioningInput>,
    ) -> S3Result<S3Response<GetBucketVersioningOutput>> {
        let rows = catalog::result(
            &request.input.bucket,
            request.credentials.as_ref().map(|c| c.access_key.as_str()),
            wire::prepare_request_input::Query::Versioning(wire::VersioningQuery {}),
        )
        .map_err(delivery::error)?;
        let crate::model::node_request::Catalog::Versioning(code) = rows else {
            return Err(s3s::s3_error!(InternalError));
        };
        Ok(S3Response::new(GetBucketVersioningOutput {
            status: match code {
                0 => None,
                1 => Some("Enabled".to_owned().into()),
                2 => Some("Suspended".to_owned().into()),
                _ => return Err(s3s::s3_error!(InternalError)),
            },
            ..Default::default()
        }))
    }
    async fn list_object_versions(
        &self,
        request: S3Request<ListObjectVersionsInput>,
    ) -> S3Result<S3Response<ListObjectVersionsOutput>> {
        let i = request.input;
        let s = gateway::versions::selection(&i);
        let q = wire::prepare_request_input::Query::Versions(wire::VersionsQuery {
            prefix: s.prefix,
            delimiter: s.delimiter,
            key_marker: s.key_marker,
            version_marker: s.version_marker,
            max_keys: s.max_keys,
        });
        let result = catalog::result(
            &i.bucket,
            request.credentials.as_ref().map(|c| c.access_key.as_str()),
            q,
        )
        .map_err(delivery::error)?;
        let crate::model::node_request::Catalog::Versions(page) = result else {
            return Err(s3s::s3_error!(InternalError));
        };
        gateway::versions::listing(i, page).map_err(delivery::error)
    }
    async fn put_bucket_versioning(
        &self,
        request: S3Request<PutBucketVersioningInput>,
    ) -> S3Result<S3Response<PutBucketVersioningOutput>> {
        let access = request
            .credentials
            .as_ref()
            .ok_or_else(|| s3s::s3_error!(AccessDenied))?;
        let i = request.input;
        if i.mfa.is_some() || i.versioning_configuration.mfa_delete.is_some() {
            return Err(s3s::s3_error!(NotImplemented));
        }
        let mode = match i
            .versioning_configuration
            .status
            .as_ref()
            .map(|s| s.as_str())
        {
            Some("Enabled") => 1,
            Some("Suspended") => 2,
            _ => return Err(s3s::s3_error!(InvalidArgument)),
        };
        objects::prepared()
            .map_err(delivery::error)?
            .change(
                &self.reads,
                &access.access_key,
                &i.bucket,
                vec![],
                None,
                None,
                vec![],
                Some(mode),
                false,
            )
            .await
            .map_err(delivery::error)?;
        Ok(S3Response::new(PutBucketVersioningOutput::default()))
    }
    async fn list_objects_v2(
        &self,
        request: S3Request<ListObjectsV2Input>,
    ) -> S3Result<S3Response<ListObjectsV2Output>> {
        catalog::objects(request).map_err(delivery::error)
    }

    async fn put_object(
        &self,
        mut request: S3Request<PutObjectInput>,
    ) -> S3Result<S3Response<PutObjectOutput>> {
        async {
            gateway::reject_features(&request.headers)?;
            let prepared = CURRENT
                .try_with(|value| value.borrow_mut().take())?
                .context("write request missing")?;
            let PreparedRequest::Write(prepared) = prepared else {
                anyhow::bail!(s3s::s3_error!(InvalidRequest));
            };
            let input = &request.input;
            let access = request
                .credentials
                .as_ref()
                .ok_or_else(|| s3s::s3_error!(AccessDenied))?;
            let length = writes::declared(&request.headers, input.content_length)?;
            let check = crate::upload::Integrity::new(
                &request.headers,
                input
                    .checksum_algorithm
                    .as_ref()
                    .map(|value| value.as_str()),
            )?;
            let begin = wire::BeginWriteRequest {
                access_key: access.access_key.clone(),
                bucket: input.bucket.clone(),
                key: input.key.clone(),
                metadata_json: serde_json::to_vec(&gateway::metadata!(input))?,
                public_read: gateway::canned(input.acl.as_ref())?,
                size: length.map(|value| value as u64),
                ..Default::default()
            };
            let condition = |name| -> Result<Option<String>> {
                request
                    .headers
                    .get(name)
                    .map(|value| Ok(value.to_str()?.to_owned()))
                    .transpose()
            };
            let if_match = condition("if-match")?;
            let if_none = condition("if-none-match")?;
            let body = request
                .input
                .body
                .take()
                .unwrap_or_else(|| StreamingBlob::from_bytes(bytes::Bytes::new()));
            let (etag, sums, version_id) = self
                .writes
                .put(
                    prepared,
                    begin,
                    body,
                    check,
                    request.trailing_headers,
                    if_match,
                    if_none,
                )
                .await?;
            let mut output = PutObjectOutput {
                checksum_type: gateway::object_checksum_type(&sums),
                version_id,
                e_tag: Some(ETag::Strong(etag)),
                ..Default::default()
            };
            gateway::checksums!(output, &sums);
            Ok(S3Response::new(output))
        }
        .await
        .map_err(delivery::error)
    }

    async fn get_object(
        &self,
        request: S3Request<GetObjectInput>,
    ) -> S3Result<S3Response<GetObjectOutput>> {
        let prepared = take(
            &request.input.bucket,
            &request.input.key,
            request
                .credentials
                .as_ref()
                .map(|value| value.access_key.as_str()),
        )
        .map_err(delivery::error)?;
        let mut overrides = HeaderMap::new();
        if request.credentials.is_none() && !prepared.input.overrides.is_empty() {
            return Err(s3s::s3_error!(AccessDenied));
        }
        for field in &prepared.input.overrides {
            overrides.insert(
                hyper::header::HeaderName::from_bytes(field.name.as_bytes())
                    .map_err(|_| s3s::s3_error!(InvalidRequest))?,
                HeaderValue::from_bytes(&field.value)
                    .map_err(|_| s3s::s3_error!(InvalidRequest))?,
            );
        }
        gateway::get_read(
            self.finish(prepared, &overrides)
                .await
                .map_err(delivery::error)?,
            request.input.checksum_mode.is_some(),
        )
    }

    async fn head_object(
        &self,
        request: S3Request<HeadObjectInput>,
    ) -> S3Result<S3Response<HeadObjectOutput>> {
        let prepared = take(
            &request.input.bucket,
            &request.input.key,
            request
                .credentials
                .as_ref()
                .map(|value| value.access_key.as_str()),
        )
        .map_err(delivery::error)?;
        gateway::head_read(
            self.finish(prepared, &HeaderMap::new())
                .await
                .map_err(delivery::error)?,
            request.input.checksum_mode.is_some(),
        )
    }
}
