use super::model::Options;
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::{StreamExt, stream::BoxStream};
use md5::Md5;
use object_store::{
    client::{
        HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
    },
    multipart::PartId,
    path::Path,
    signer::{SignedUrlOptions, Signer},
};
use std::{sync::Arc, time::Duration};

#[path = "s3_body.rs"]
mod body;
pub(crate) mod delete;
mod sealed;
pub(super) use body::upload_body;

#[derive(Debug, Clone)]
pub(super) struct Connector {
    pub(super) route: Option<Arc<super::relay::sender::Route>>,
    pub(super) retry_window: Duration,
    pub(super) main: reqwest::Client,
    pub(super) ahead: reqwest::Client,
}

impl HttpConnector for Connector {
    fn connect(&self, _: &object_store::ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(self.clone()))
    }
}

#[async_trait::async_trait]
impl HttpService for Connector {
    async fn call(&self, request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
        if request.method() == axum::http::Method::GET
            && let Ok(op) = super::read_retry::OP.try_with(Arc::clone)
        {
            op.before_wire()
                .await
                .map_err(|e| HttpError::new(HttpErrorKind::Unknown, e))?;
        }
        let client = if request.method() == axum::http::Method::GET
            && super::read_retry::READ_AHEAD
                .try_with(|ahead| *ahead)
                .unwrap_or(false)
        {
            &self.ahead
        } else {
            &self.main
        };
        if let Some(route) = &self.route {
            return route.sdk(client, request, self.retry_window).await;
        }
        if !tracing::enabled!(target: "mokyu::s3::upload", tracing::Level::DEBUG)
            || !matches!(
                *request.method(),
                reqwest::Method::PUT | reqwest::Method::POST
            )
        {
            return HttpService::call(client, request).await;
        }
        let start = tokio::time::Instant::now();
        let method = request.method().clone();
        let part = part_number(request.uri().query());
        let planned_bytes = request.body().content_length();
        let response = HttpService::call(client, request).await;
        tracing::debug!(
            target: "mokyu::s3::upload",
            route = "direct", transport = "sdk", %method, part, planned_bytes,
            status = response.as_ref().ok().map(|r| r.status().as_u16()),
            elapsed_us = start.elapsed().as_micros() as u64,
            "S3 upload attempt"
        );
        response
    }
}

fn part_number(query: Option<&str>) -> Option<u16> {
    query?
        .split('&')
        .find_map(|field| field.strip_prefix("partNumber=")?.parse().ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use md5::Digest;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn upload_progress_counts_only_consumed_bytes() {
        let data = Bytes::from(vec![17; 1024 * 1024]);
        let size = data.len() as u64;
        let digest = Md5::digest(&data);
        let input = futures_util::stream::once(async move { Ok(data) }).boxed();
        let (body, feed, progress) = upload_body::<Md5>(input, size, &digest);
        let consume = async move {
            tokio::pin!(body);
            body.next().await.unwrap().unwrap().len()
        };
        let (complete, consumed) = tokio::join!(feed, consume);
        assert!(!complete.unwrap());
        assert_eq!(consumed, 256 * 1024);
        assert_eq!(progress.borrow().bytes, consumed as u64);
        assert_eq!(part_number(Some("uploadId=a&partNumber=6")), Some(6));
    }

    #[tokio::test]
    async fn uploads_before_source_finishes_and_replays_retryable_parts() {
        replay_upload(true, false, false).await;
    }

    #[tokio::test]
    async fn raw_put_streams_and_replays_after_an_early_error() {
        replay_upload(false, false, false).await;
    }

    #[tokio::test]
    async fn raw_put_stops_when_the_source_makes_no_progress() {
        replay_upload(false, true, false).await;
    }

    #[tokio::test]
    async fn early_success_does_not_hide_an_incomplete_or_stalled_upload() {
        replay_upload(false, true, true).await;
    }

    async fn replay_upload(multipart: bool, stalled: bool, reply_early: bool) {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let first_bytes = Arc::new(tokio::sync::Notify::new());
        let requests = Arc::new(AtomicUsize::new(0));
        let bytes = Bytes::from(vec![77; 256 * 1024]);
        let mut hash = Md5::new();
        for _ in 0..32 {
            hash.update(&bytes);
        }
        let digest: [u8; 16] = hash.finalize().into();
        let router = axum::Router::new().fallback(axum::routing::put({
            let requests = requests.clone();
            let first_bytes = first_bytes.clone();
            move |request: axum::extract::Request| {
                let requests = requests.clone();
                let first_bytes = first_bytes.clone();
                async move {
                    assert_eq!(request.headers()["content-md5"], STANDARD.encode(digest));
                    let query = request.uri().query().unwrap();
                    assert_eq!(query.contains("partNumber=1"), multipart);
                    assert!(query.contains("X-Amz-Signature="));
                    let count = requests.fetch_add(1, Ordering::Relaxed);
                    if count == 0 {
                        return axum::response::Response::builder()
                            .status(503)
                            .body(axum::body::Body::empty())
                            .unwrap();
                    }
                    if reply_early {
                        return axum::response::Response::builder()
                            .status(200)
                            .header("etag", "\"early\"")
                            .body(axum::body::Body::empty())
                            .unwrap();
                    }
                    let mut body = request.into_body().into_data_stream();
                    let mut length = 0;
                    let mut hash = Md5::new();
                    while let Some(bytes) = body.next().await {
                        let Ok(bytes) = bytes else {
                            assert!(stalled);
                            return axum::response::Response::builder()
                                .status(500)
                                .body(axum::body::Body::empty())
                                .unwrap();
                        };
                        length += bytes.len();
                        hash.update(&bytes);
                        first_bytes.notify_one();
                    }
                    assert_eq!(length, 8 * 1024 * 1024);
                    assert_eq!(hash.finalize().as_slice(), digest);
                    axum::response::Response::builder()
                        .status(200)
                        .header("etag", "\"stored\"")
                        .body(axum::body::Body::empty())
                        .unwrap()
                }
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let signer = object_store::aws::AmazonS3Builder::new()
            .with_endpoint(endpoint)
            .with_allow_http(true)
            .with_region("us-east-1")
            .with_bucket_name("bucket")
            .with_access_key_id("access")
            .with_secret_access_key("secret")
            .with_http_connector(Connector {
                route: None,
                retry_window: Duration::from_secs(30),
                main: client.clone(),
                ahead: client.clone(),
            })
            .build()
            .unwrap();
        let signer = Arc::new(signer);
        let streaming = Streaming {
            route: None,
            statistics: None,
            signer: signer.clone(),
            bucket_signer: signer,
            prefix: Path::from(""),
            client,
            raw_client: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(1))
                .build()
                .unwrap(),
            options: Options {
                connect_timeout: Duration::from_secs(1),
                request_timeout: if multipart {
                    Duration::from_secs(5)
                } else {
                    Duration::from_millis(500)
                },
                retry_timeout: Duration::from_secs(10),
                max_retries: 1,
            },
        };
        let opened = AtomicUsize::new(0);
        let input = || {
            opened.fetch_add(1, Ordering::Relaxed);
            let bytes = bytes.clone();
            let first_bytes = first_bytes.clone();
            Box::pin(async_stream::try_stream! {
                yield bytes.clone();
                first_bytes.notified().await;
                for _ in 1..32 {
                    if !multipart { tokio::time::sleep(Duration::from_millis(if stalled { 1500 } else { 40 })).await; }
                    yield bytes.clone();
                }
            }) as BoxStream<'_, Result<Bytes>>
        };
        let started = tokio::time::Instant::now();
        let result = tokio::time::timeout(Duration::from_secs(15), async {
            let path = Path::from("raw/test");
            if multipart {
                let reply = streaming
                    .part(&path, "upload /+", 0, 8 * 1024 * 1024, &digest, input)
                    .await?;
                assert_eq!(reply.content_id, "\"stored\"");
            } else {
                streaming
                    .put(&path, 8 * 1024 * 1024, &digest, input)
                    .await?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .unwrap();
        if stalled {
            assert!(result.is_err());
        } else {
            result.unwrap();
        }
        if !multipart && !stalled {
            assert!(started.elapsed() > streaming.options.request_timeout);
        }
        assert_eq!(opened.load(Ordering::Relaxed), 2);
        assert_eq!(requests.load(Ordering::Relaxed), 2);
        server.abort();
    }
}

pub(crate) struct Streaming {
    pub(crate) route: Option<Arc<super::relay::sender::Route>>,
    pub(crate) statistics: Option<Arc<crate::status::stats::Counters>>,
    pub signer: Arc<dyn Signer>,
    pub bucket_signer: Arc<dyn Signer>,
    pub prefix: Path,
    pub client: reqwest::Client,
    pub raw_client: reqwest::Client,
    pub options: Options,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct UploadedPart {
    pub number: u16,
    pub size: u64,
    pub etag: String,
}

impl UploadedPart {
    pub(crate) fn matches(&self, size: u64, md5: &[u8; 16]) -> bool {
        self.size == size
            && self
                .etag
                .trim_matches('"')
                .eq_ignore_ascii_case(&hex::encode(md5))
    }
}

#[derive(Clone, Copy)]
enum Proof<'a> {
    None,
    Part(&'a str, &'a str, u16),
    Immutable(uuid::Uuid),
}

pub(crate) struct Parts {
    pub sha256: std::collections::BTreeMap<u16, String>,
    pub items: Vec<UploadedPart>,
    pub next: Option<u16>,
}

impl Streaming {
    pub(crate) async fn parts(
        &self,
        key: &Path,
        upload: &str,
        after: u16,
    ) -> Result<Option<Parts>> {
        let options = SignedUrlOptions::default().with_query([
            ("uploadId", upload.to_owned()),
            ("part-number-marker", after.to_string()),
            ("max-parts", "128".into()),
        ]);
        let url = self
            .signer
            .signed_url_opts(
                reqwest::Method::GET,
                key,
                Duration::from_secs(3600),
                &options,
            )
            .await?;
        let reply = self
            .control_call(reqwest::Method::GET, url, &[], Bytes::new(), true)
            .await?;
        if reply.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        ensure!(
            reply.status().is_success(),
            "S3 part listing failed: {}",
            reply.status()
        );
        let mut stream = reply.bytes_stream();
        let mut bytes = Vec::new();
        while let Some(part) = stream.next().await {
            let part = part.map_err(reqwest::Error::without_url)?;
            ensure!(
                bytes.len() + part.len() <= 1024 * 1024,
                "S3 part listing is too large"
            );
            bytes.extend_from_slice(&part);
        }
        let name = if self.prefix.as_ref().is_empty() {
            key.to_string()
        } else {
            format!("{}/{key}", self.prefix)
        };
        Ok(Some(parts_listing(&bytes, &name, upload, after)?))
    }

    pub(crate) async fn abort_pending_multipart(
        &self,
        key: &Path,
        multipart: &dyn object_store::multipart::MultipartStore,
        known: Option<&str>,
    ) -> Result<()> {
        let (mut uploads, more) = self.pending_multipart(key).await?;
        if let Some(known) = known {
            uploads.push(known.to_owned());
        }
        uploads.sort();
        uploads.dedup();
        for upload in uploads {
            match multipart.abort_multipart(key, &upload).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        }
        ensure!(!more, "raw upload cleanup requires another batch");
        Ok(())
    }

    pub(crate) async fn pending_multipart(&self, key: &Path) -> Result<(Vec<String>, bool)> {
        let key = if self.prefix.as_ref().is_empty() {
            key.to_string()
        } else {
            format!("{}/{key}", self.prefix)
        };
        let options = SignedUrlOptions::default().with_query([
            ("uploads", String::new()),
            ("prefix", key.clone()),
            ("max-uploads", "128".into()),
        ]);
        let url = self
            .bucket_signer
            .signed_url_opts(
                reqwest::Method::GET,
                &Path::from(""),
                Duration::from_secs(3600),
                &options,
            )
            .await?;
        let reply = self
            .control_call(reqwest::Method::GET, url, &[], Bytes::new(), true)
            .await?;
        ensure!(
            reply.status().is_success(),
            "S3 multipart listing failed: {}",
            reply.status()
        );
        let mut stream = reply.bytes_stream();
        let mut bytes = Vec::new();
        while let Some(part) = stream.next().await {
            let part = part.map_err(reqwest::Error::without_url)?;
            ensure!(
                bytes.len() + part.len() <= 1024 * 1024,
                "S3 multipart listing is too large"
            );
            bytes.extend_from_slice(&part);
        }
        let (uploads, more) = multipart_listing(&bytes)?;
        let ids: Vec<_> = uploads
            .into_iter()
            .filter_map(|(name, id)| (name == key).then_some(id))
            .collect();
        ensure!(
            !more || !ids.is_empty(),
            "S3 multipart listing cannot advance"
        );
        Ok((ids, more))
    }

    pub async fn part<'a>(
        &self,
        key: &Path,
        upload: &str,
        number: usize,
        length: u64,
        digest: &[u8; 16],
        input: impl FnMut() -> BoxStream<'a, Result<Bytes>>,
    ) -> Result<PartId> {
        let options = SignedUrlOptions::default().with_query([
            ("partNumber", (number + 1).to_string()),
            ("uploadId", upload.to_owned()),
        ]);
        self.upload(
            &self.client,
            key,
            length,
            digest,
            input,
            options,
            Proof::None,
        )
        .await
    }

    pub(crate) async fn put_payload(
        &self,
        key: &Path,
        payload: object_store::PutPayload,
    ) -> Result<()> {
        let length = payload.content_length() as u64;
        let (payload, digest) = tokio::task::spawn_blocking(move || {
            use md5::Digest;
            let mut hash = Md5::new();
            for bytes in payload.iter() {
                hash.update(bytes);
            }
            (payload, <[u8; 16]>::from(hash.finalize()))
        })
        .await?;
        self.put(key, length, &digest, || {
            futures_util::stream::iter(payload.clone().into_iter().map(Ok)).boxed()
        })
        .await
    }

    fn immutable_id(key: &Path, length: u64, digest: &[u8; 16]) -> Result<uuid::Uuid> {
        let mut identity = blake3::Hasher::new_derive_key("Mokyu immutable S3 PUT v1");
        identity.update(key.as_ref().as_bytes());
        identity.update(&length.to_be_bytes());
        identity.update(digest);
        Ok(uuid::Uuid::from_slice(
            &identity.finalize().as_bytes()[..16],
        )?)
    }

    pub(crate) async fn confirms_put(
        &self,
        key: &Path,
        length: u64,
        digest: &[u8; 16],
    ) -> Result<bool> {
        self.confirm_sealed(key, Self::immutable_id(key, length, digest)?, length)
            .await
    }

    pub(crate) async fn put<'a>(
        &self,
        key: &Path,
        length: u64,
        digest: &[u8; 16],
        input: impl FnMut() -> BoxStream<'a, Result<Bytes>>,
    ) -> Result<()> {
        let mut options = SignedUrlOptions::default();
        let mut proof = Proof::None;
        if self.route.is_some() {
            let owner = Self::immutable_id(key, length, digest)?;
            options = options
                .with_signed_header(sealed::OWNER.parse()?, owner.to_string().parse()?)
                .with_signed_header(reqwest::header::IF_NONE_MATCH, "*".parse()?);
            proof = Proof::Immutable(owner);
        }
        self.upload(&self.raw_client, key, length, digest, input, options, proof)
            .await?;
        Ok(())
    }

    async fn upload<'a>(
        &self,
        client: &reqwest::Client,
        key: &Path,
        length: u64,
        digest: &[u8; 16],
        input: impl FnMut() -> BoxStream<'a, Result<Bytes>>,
        options: SignedUrlOptions,
        integrity: Proof<'_>,
    ) -> Result<PartId> {
        let mut operation = self.statistics.as_ref().map(|counts| counts.begin());
        let result = self
            .send_upload(client, key, length, digest, input, options, integrity)
            .await;
        if let Some(operation) = &mut operation {
            if result.is_ok() {
                self.statistics.as_ref().unwrap().bytes(length);
            }
            operation.finish(result.is_err());
        }
        result
    }

    async fn send_upload<'a>(
        &self,
        client: &reqwest::Client,
        key: &Path,
        length: u64,
        digest: &[u8; 16],
        mut input: impl FnMut() -> BoxStream<'a, Result<Bytes>>,
        options: SignedUrlOptions,
        integrity: Proof<'_>,
    ) -> Result<PartId> {
        let started = tokio::time::Instant::now();
        let checksum = STANDARD.encode(digest);
        let options = options.with_signed_header(
            reqwest::header::HeaderName::from_static("content-md5"),
            checksum.parse()?,
        );
        let mut attempt = 0;
        loop {
            let url = self
                .signer
                .signed_url_opts(
                    reqwest::Method::PUT,
                    key,
                    Duration::from_secs(3600),
                    &options,
                )
                .await?;
            let part = part_number(url.query());
            let attempt_start = tokio::time::Instant::now();
            let (body, feed, mut activity) = upload_body::<Md5>(input(), length, digest);
            let watched = super::relay::transport::Attempt::default();
            let send = async {
                let mut request = client
                    .put(url)
                    .header(reqwest::header::CONTENT_LENGTH, length)
                    .header("content-md5", &checksum);
                if let Proof::Part(sha, _, _) = integrity {
                    request = request.header("x-amz-checksum-sha256", sha);
                }
                if let Proof::Immutable(owner) = integrity {
                    request = request
                        .header(sealed::OWNER, owner.to_string())
                        .header(reqwest::header::IF_NONE_MATCH, "*");
                }
                let request = request.body(reqwest::Body::wrap_stream(body)).build()?;
                let request = super::relay::transport::send(
                    client,
                    self.route.as_ref(),
                    request,
                    length,
                    self.options.retry_timeout.saturating_sub(started.elapsed()),
                    Some(&watched),
                );
                tokio::pin!(request);
                let mut ended = false;
                loop {
                    let mut deadline = activity.borrow().at + self.options.request_timeout;
                    if self.route.is_some()
                        && crate::storage::resource_gate::PRIORITY
                            .try_with(|p| *p == crate::storage::resource_gate::FOREGROUND)
                            .unwrap_or(true)
                    {
                        deadline = deadline.min(started + self.options.retry_timeout);
                    }
                    tokio::select! {
                        response = &mut request => return response,
                        changed = activity.changed(), if !ended => { ended = changed.is_err(); },
                        _ = tokio::time::sleep_until(deadline) => { watched.stalled(self.route.as_ref(), length); return Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "S3 upload made no progress").into()); },
                    }
                }
            };
            let (complete, response) = {
                tokio::pin!(feed, send);
                // A rejected request must release a stalled source before retrying.
                tokio::select! {
                    fed = &mut feed => (fed?, send.await),
                    response = &mut send => {
                        let complete = if response.as_ref().is_ok_and(|reply| reply.status().is_success()) {
                            tokio::time::timeout(self.options.request_timeout, feed).await??
                        } else {
                            false
                        };
                        (complete, response)
                    }
                }
            };
            let complete = complete || watched.cached();
            tracing::debug!(
                target: "mokyu::s3::upload",
                transport = "stream", method = "PUT", part,
                attempt = attempt + 1, planned_bytes = length, body_bytes = activity.borrow().bytes,
                status = response.as_ref().ok().map(|r| r.status().as_u16()),
                elapsed_us = attempt_start.elapsed().as_micros() as u64,
                "S3 upload attempt"
            );
            if (complete || activity.borrow().bytes == length)
                && response.is_err()
                && let Proof::Part(sha, upload, number) = integrity
                && let Ok(Some(page)) = self.parts(key, upload, number - 1).await
                && page.sha256.get(&number).is_some_and(|value| value == sha)
                && let Some(part) = page
                    .items
                    .iter()
                    .find(|p| p.number == number && p.size == length)
            {
                return Ok(PartId {
                    content_id: part.etag.clone(),
                });
            }
            if let Proof::Immutable(owner) = integrity
                && ((response.is_err() && (complete || activity.borrow().bytes == length))
                    || response.as_ref().is_ok_and(|reply| {
                        reply.status() == reqwest::StatusCode::PRECONDITION_FAILED
                    }))
            {
                let remaining = self.options.retry_timeout.saturating_sub(started.elapsed());
                if tokio::time::timeout(remaining, self.confirm_sealed(key, owner, length))
                    .await??
                {
                    return Ok(PartId {
                        content_id: String::new(),
                    });
                }
            }
            let retryable = match &response {
                Ok(response) => {
                    response.status().is_server_error()
                        || matches!(response.status().as_u16(), 408 | 429)
                }
                Err(error) => {
                    error.downcast_ref::<reqwest::Error>().is_some_and(|error| {
                        error.is_timeout()
                            || error.is_connect()
                            || error.is_request()
                            || error.is_body()
                    }) || error.downcast_ref::<std::io::Error>().is_some_and(|error| {
                        matches!(
                            error.kind(),
                            std::io::ErrorKind::TimedOut | std::io::ErrorKind::ConnectionReset
                        )
                    })
                }
            };
            if let Ok(response) = &response
                && response.status().is_success()
            {
                ensure!(complete, "S3 accepted an incomplete upload request");
                if let Proof::Part(expected, _, _) = integrity
                    && let Some(actual) = response.headers().get("x-amz-checksum-sha256")
                {
                    ensure!(
                        actual.as_bytes() == expected.as_bytes(),
                        "S3 returned a different part checksum"
                    );
                }
                return Ok(PartId {
                    content_id: response
                        .headers()
                        .get(reqwest::header::ETAG)
                        .context("S3 upload returned no ETag")?
                        .to_str()?
                        .to_owned(),
                });
            }
            let delay = response
                .as_ref()
                .ok()
                .and_then(|r| super::relay::sender::retry_after(r.headers()))
                .unwrap_or_default()
                .max(Duration::from_millis(
                    100u64.saturating_mul(1 << (attempt + 1).min(5)),
                ));
            if !retryable
                || attempt >= self.options.max_retries
                || started.elapsed().saturating_add(delay) >= self.options.retry_timeout
            {
                return match response {
                    Ok(response) => {
                        anyhow::bail!("S3 upload failed with HTTP {}", response.status())
                    }
                    Err(error) => Err(error),
                };
            }
            attempt += 1;
            tokio::time::sleep(delay).await;
        }
    }
}

pub(super) fn parts_listing(bytes: &[u8], key: &str, upload: &str, after: u16) -> Result<Parts> {
    let mut xml = s3s::xml::Deserializer::new(bytes);
    let mut items = Vec::new();
    let mut rows = 0;
    let mut sha256 = std::collections::BTreeMap::new();
    let (mut remote_key, mut remote_upload, mut truncated, mut next) = (None, None, None, None);
    xml.named_element_any(&["ListPartsResult", "ListPartsResponse"], |xml| {
        xml.for_each_element(|xml, name| {
            match name {
                b"Part" => {
                    rows += 1;
                    if rows > 1000 {
                        return Err(s3s::xml::DeError::UnexpectedTagName);
                    }
                    let (mut number, mut size, mut etag, mut hash) = (None, None, None, None);
                    xml.for_each_element(|xml, name| {
                        match name {
                            b"PartNumber" if number.is_none() => {
                                number = Some(
                                    xml.content::<String>()?
                                        .parse::<u16>()
                                        .map_err(|_| s3s::xml::DeError::UnexpectedTagName)?,
                                )
                            }
                            b"Size" if size.is_none() => {
                                size = Some(
                                    xml.content::<String>()?
                                        .parse::<u64>()
                                        .map_err(|_| s3s::xml::DeError::UnexpectedTagName)?,
                                )
                            }
                            b"ETag" if etag.is_none() => etag = Some(xml.content::<String>()?),
                            b"ChecksumSHA256" if hash.is_none() => {
                                hash = Some(xml.content::<String>()?)
                            }
                            b"PartNumber" | b"Size" | b"ETag" | b"ChecksumSHA256" => {
                                return Err(s3s::xml::DeError::UnexpectedTagName);
                            }
                            _ => {
                                let _: String = xml.content()?;
                            }
                        }
                        Ok(())
                    })?;
                    let missing = || s3s::xml::DeError::UnexpectedTagName;
                    let number = number.ok_or_else(missing)?;
                    let part = UploadedPart {
                        number,
                        size: size.ok_or_else(missing)?,
                        etag: etag.ok_or_else(missing)?,
                    };
                    // Some backends list an overwritten part twice after a lost receipt.
                    if items.last() == Some(&part) && sha256.get(&number) == hash.as_ref() {
                        return Ok(());
                    }
                    if let Some(hash) = hash {
                        sha256.insert(number, hash);
                    }
                    items.push(part);
                }
                b"Owner" | b"Initiator" => {
                    xml.for_each_element(|xml, _| {
                        let _: String = xml.content()?;
                        Ok(())
                    })?;
                }
                b"Key" if remote_key.is_none() => remote_key = Some(xml.content::<String>()?),
                b"UploadId" if remote_upload.is_none() => {
                    remote_upload = Some(xml.content::<String>()?)
                }
                b"IsTruncated" if truncated.is_none() => truncated = Some(xml.content::<String>()?),
                b"NextPartNumberMarker" if next.is_none() => {
                    next = Some(
                        xml.content::<String>()?
                            .parse::<u16>()
                            .map_err(|_| s3s::xml::DeError::UnexpectedTagName)?,
                    )
                }
                b"Key" | b"UploadId" | b"IsTruncated" | b"NextPartNumberMarker" => {
                    return Err(s3s::xml::DeError::UnexpectedTagName);
                }
                _ => {
                    let _: String = xml.content()?;
                }
            }
            Ok(())
        })
    })?;
    xml.expect_eof()?;
    ensure!(
        remote_key.as_deref() == Some(key)
            && remote_upload.as_deref() == Some(upload)
            && matches!(truncated.as_deref(), Some("true" | "false")),
        "S3 part listing identity or pagination differs"
    );
    let mut previous = after;
    for part in &items {
        ensure!(
            part.number > previous
                && part.number <= 10000
                && part.size <= 5 * 1024 * 1024 * 1024
                && !part.etag.is_empty()
                && part.etag.len() <= 2048
                && !part.etag.chars().any(char::is_control),
            "invalid S3 uploaded part"
        );
        previous = part.number;
    }
    let next = if truncated.as_deref() == Some("true") {
        let next = next.context("S3 part listing has no continuation")?;
        ensure!(
            !items.is_empty() && next == previous && next > after && next < 10000,
            "S3 part listing cannot advance"
        );
        Some(next)
    } else {
        None
    };
    Ok(Parts {
        items,
        next,
        sha256,
    })
}

pub(super) fn multipart_listing(bytes: &[u8]) -> Result<(Vec<(String, String)>, bool)> {
    let mut xml = s3s::xml::Deserializer::new(bytes);
    let mut uploads = Vec::new();
    let mut more = String::new();
    xml.named_element("ListMultipartUploadsResult", |xml| {
        xml.for_each_element(|xml, name| {
            if name == b"Upload" {
                if uploads.len() >= 128 {
                    return Err(s3s::xml::DeError::UnexpectedTagName);
                }
                let mut key = String::new();
                let mut id = String::new();
                xml.for_each_element(|xml, name| {
                    if matches!(name, b"Owner" | b"Initiator") {
                        xml.for_each_element(|xml, _| {
                            let _: String = xml.content()?;
                            Ok(())
                        })
                    } else {
                        let value: String = xml.content()?;
                        if name == b"Key" {
                            key = value;
                        } else if name == b"UploadId" {
                            id = value;
                        }
                        Ok(())
                    }
                })?;
                uploads.push((key, id));
            } else if name == b"CommonPrefixes" {
                xml.for_each_element(|xml, _| {
                    let _: String = xml.content()?;
                    Ok(())
                })?;
            } else {
                let value: String = xml.content()?;
                if name == b"IsTruncated" {
                    more = value;
                }
            }
            Ok(())
        })
    })?;
    xml.expect_eof()?;
    ensure!(
        matches!(more.as_str(), "" | "false" | "true")
            && uploads.iter().all(|(key, id)| !key.is_empty()
                && !id.is_empty()
                && id.len() <= 4096
                && !id.contains('\0')),
        "invalid S3 multipart listing"
    );
    Ok((uploads, more == "true"))
}

impl Streaming {
    pub(crate) async fn complete(
        &self,
        key: &Path,
        upload: &str,
        parts: &[(i32, String)],
    ) -> Result<bool> {
        let mut body = Vec::new();
        let mut serializer = s3s::xml::Serializer::new(&mut body);
        serializer.element("CompleteMultipartUpload", |xml| {
            for (number, etag) in parts {
                xml.element("Part", |xml| {
                    xml.content("PartNumber", number)?;
                    xml.content("ETag", etag)
                })?;
            }
            Ok(())
        })?;
        let options = SignedUrlOptions::default().with_query([("uploadId", upload.to_owned())]);
        let url = self
            .signer
            .signed_url_opts(
                reqwest::Method::POST,
                key,
                Duration::from_secs(3600),
                &options,
            )
            .await?;
        let reply = self
            .control_call(
                reqwest::Method::POST,
                url,
                &[("content-type", "application/xml")],
                body.into(),
                false,
            )
            .await?;
        let status = reply.status();
        let mut stream = reply.bytes_stream();
        let mut bytes = Vec::new();
        while let Some(part) = stream.next().await {
            let part = part.map_err(reqwest::Error::without_url)?;
            ensure!(
                bytes.len() + part.len() <= 64 * 1024,
                "S3 completion response is too large"
            );
            bytes.extend_from_slice(&part);
        }
        complete_response(status.is_success(), &bytes)
    }
}

pub(super) fn complete_response(success: bool, bytes: &[u8]) -> Result<bool> {
    let mut xml = s3s::xml::Deserializer::new(bytes);
    let mut completed = false;
    let mut code = None;
    xml.element(|xml, root| {
        completed = root == b"CompleteMultipartUploadResult";
        if !completed && root != b"Error" {
            return Err(s3s::xml::DeError::UnexpectedTagName);
        }
        xml.for_each_element(|xml, name| {
            let value: String = xml.content()?;
            if name == b"Code" {
                code = Some(value)
            }
            Ok(())
        })
    })?;
    xml.expect_eof()?;
    if code.as_deref() == Some("InvalidPart") {
        return Ok(false);
    }
    ensure!(
        success && completed && code.is_none(),
        "S3 multipart completion failed: {}",
        code.as_deref().unwrap_or("invalid response")
    );
    Ok(true)
}

#[cfg(test)]
mod completion_tests {
    use super::*;
    #[test]
    fn repeated_parts_must_have_identical_receipts() {
        let part = "<Part><PartNumber>1</PartNumber><Size>7</Size><ETag>opaque</ETag><ChecksumSHA256>hash</ChecksumSHA256></Part>";
        let listing = |other: &str| {
            let xml = format!(
                "<ListPartsResult><Key>k</Key><UploadId>u</UploadId><IsTruncated>false</IsTruncated>{part}{other}</ListPartsResult>"
            );
            parts_listing(xml.as_bytes(), "k", "u", 0)
        };
        let page = listing(part).unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.sha256[&1], "hash");
        for other in [
            part.replace("opaque", "different"),
            part.replace("<Size>7", "<Size>8"),
            part.replace("hash", "different"),
            part.replace("<ChecksumSHA256>hash</ChecksumSHA256>", ""),
            part.repeat(1000),
        ] {
            assert!(listing(&other).is_err());
        }
    }

    #[test]
    fn validates_part_identity_order_and_resume_markers() {
        let body = b"<ListPartsResult><Key>scope/file</Key><UploadId>id</UploadId><IsTruncated>true</IsTruncated><NextPartNumberMarker>2</NextPartNumberMarker><Part><PartNumber>2</PartNumber><ETag>&quot;abc&quot;</ETag><Size>13</Size></Part></ListPartsResult>";
        let page = parts_listing(body, "scope/file", "id", 1).unwrap();
        assert_eq!(page.next, Some(2));
        let with_hash = String::from_utf8(body.to_vec())
            .unwrap()
            .replace("</Part>", "<ChecksumSHA256>abc=</ChecksumSHA256></Part>");
        assert_eq!(
            parts_listing(with_hash.as_bytes(), "scope/file", "id", 1)
                .unwrap()
                .sha256[&2],
            "abc="
        );
        let alternate = std::str::from_utf8(body)
            .unwrap()
            .replace("ListPartsResult", "ListPartsResponse");
        assert_eq!(
            parts_listing(alternate.as_bytes(), "scope/file", "id", 1)
                .unwrap()
                .items,
            page.items
        );
        assert_eq!(
            page.items,
            vec![UploadedPart {
                number: 2,
                size: 13,
                etag: "\"abc\"".into()
            }]
        );
        assert!(parts_listing(body, "other/file", "id", 1).is_err());
        assert!(parts_listing(body, "scope/file", "other", 1).is_err());
        assert!(parts_listing(body, "scope/file", "id", 2).is_err());
        let text = String::from_utf8(body.to_vec()).unwrap();
        for bad in [
            text.replace("<NextPartNumberMarker>2", "<NextPartNumberMarker>1"),
            text.replace("<IsTruncated>true", "<IsTruncated>unknown"),
            text.replace("<Size>13", "<Size>-1"),
            text.replace("<ETag>&quot;abc&quot;</ETag>", ""),
            text.replace(
                "<PartNumber>2</PartNumber>",
                "<PartNumber>2</PartNumber><PartNumber>3</PartNumber>",
            ),
            text.replace(
                "</ListPartsResult>",
                "<Key>scope/file</Key></ListPartsResult>",
            ),
        ] {
            assert!(parts_listing(bad.as_bytes(), "scope/file", "id", 1).is_err());
        }
        let empty = b"<ListPartsResult><Key>scope/file</Key><UploadId>id</UploadId><IsTruncated>false</IsTruncated></ListPartsResult>";
        assert!(
            parts_listing(empty, "scope/file", "id", 0)
                .unwrap()
                .items
                .is_empty()
        );
        assert!(
            parts_listing(
                b"<Error><Code>AccessDenied</Code></Error>",
                "scope/file",
                "id",
                0
            )
            .is_err()
        );
    }

    #[test]
    fn parses_bounded_native_upload_listings() {
        let (uploads,more)=multipart_listing(b"<ListMultipartUploadsResult><IsTruncated>true</IsTruncated><Upload><Key>raw/a</Key><UploadId>first&amp;one</UploadId><Owner><ID>owner</ID></Owner><Initiator><ID>writer</ID><DisplayName>name</DisplayName></Initiator></Upload></ListMultipartUploadsResult>").unwrap();
        assert!(more);
        assert_eq!(uploads, vec![("raw/a".into(), "first&one".into())]);
        assert!(multipart_listing(b"<Error><Code>AccessDenied</Code></Error>").is_err());
        assert!(multipart_listing(b"<ListMultipartUploadsResult><Upload><Key>a</Key></Upload></ListMultipartUploadsResult>").is_err());
        assert!(multipart_listing(b"<ListMultipartUploadsResult><IsTruncated>unknown</IsTruncated></ListMultipartUploadsResult>").is_err());
        let many = format!(
            "<ListMultipartUploadsResult>{}</ListMultipartUploadsResult>",
            "<Upload><Key>a</Key><UploadId>b</UploadId></Upload>".repeat(129)
        );
        assert!(multipart_listing(many.as_bytes()).is_err());
    }
    #[test]
    fn recognizes_late_errors_and_rejects_invalid_results() {
        assert!(complete_response(true,b"  <CompleteMultipartUploadResult><ETag>&quot;done&quot;</ETag></CompleteMultipartUploadResult>").unwrap());
        assert!(!complete_response(true, b"<Error><Code>InvalidPart</Code></Error>").unwrap());
        assert!(complete_response(true, b"<Error><Code>InternalError</Code></Error>").is_err());
        assert!(complete_response(false, b"<CompleteMultipartUploadResult/>").is_err());
        assert!(complete_response(true, b"<CompleteMultipartUploadResult/><Error/>").is_err());
        assert!(complete_response(true, b"<SomethingElse/>").is_err());
    }
}
