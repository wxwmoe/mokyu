pub(super) mod part_copy;
pub(super) mod versions;
use crate::{
    app::listing::{encode_key, url_encoding},
    app::{App, Metadata, StoredStream, internal},
    authorization::Action,
    content::codec,
    upload::checksum,
};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use s3s::{
    S3, S3Request, S3Response, S3Result,
    access::{S3Access, S3AccessContext},
    auth::{S3Auth, SecretKey},
    dto::*,
    s3_error,
};
use std::sync::Arc;

#[derive(Clone)]
pub struct Gateway(pub Arc<App>);
impl Gateway {
    async fn authorize_read(&self, access: Option<&str>, bucket: uuid::Uuid) -> Result<()> {
        if let Some(allowed) = access.and_then(|key| crate::app::reads::allowed(bucket, key)) {
            return if allowed {
                Ok(())
            } else {
                Err(s3_error!(AccessDenied).into())
            };
        }
        self.0.authorize(access, bucket, Action::Read).await?;
        Ok(())
    }
    async fn read_bucket(
        &self,
        name: &str,
        extensions: &axum::http::Extensions,
    ) -> Result<crate::app::Bucket> {
        if let Some(bucket) = extensions
            .get::<crate::app::Bucket>()
            .filter(|b| b.name == name)
        {
            return Ok(bucket.clone());
        }
        self.0.bucket(name, false).await
    }
}
pub(super) fn delete_item_error(object: &ObjectIdentifier) -> Option<&'static str> {
    if object.e_tag.is_some() || object.size.is_some() || object.last_modified_time.is_some() {
        return Some("NotImplemented");
    }
    if object.key.is_empty()
        || object.key.len() > 1024
        || object.key.contains('\0')
        || object
            .version_id
            .as_ref()
            .is_some_and(|id| !crate::model::history::valid_id(id))
    {
        return Some("InvalidArgument");
    }
    None
}

pub(super) fn batch_delete_reply(
    objects: Vec<ObjectIdentifier>,
    quiet: bool,
    mut items: impl Iterator<Item = crate::model::node_object::DeleteItem>,
) -> Result<S3Response<DeleteObjectsOutput>> {
    let mut deleted = Vec::new();
    let mut errors = Vec::new();
    for object in objects {
        if let Some(code) = delete_item_error(&object) {
            errors.push(Error {
                key: Some(object.key),
                version_id: object.version_id,
                code: Some(code.into()),
                ..Default::default()
            });
            continue;
        }
        let item = items.next().context("missing batch delete receipt")?;
        if let Some(error) = item.error {
            errors.push(Error {
                key: Some(object.key),
                version_id: object.version_id,
                code: Some(error),
                message: Some("delete failed".into()),
                ..Default::default()
            });
        } else if !quiet {
            deleted.push(DeletedObject {
                key: Some(object.key),
                version_id: object.version_id,
                delete_marker: item.marker.as_ref().map(|_| true),
                delete_marker_version_id: item.marker,
                ..Default::default()
            });
        }
    }
    Ok(S3Response::new(DeleteObjectsOutput {
        deleted: Some(deleted),
        errors: Some(errors),
        ..Default::default()
    }))
}

pub fn stamp(t: DateTime<Utc>) -> Timestamp {
    Timestamp::from(std::time::SystemTime::from(
        DateTime::from_timestamp(t.timestamp(), 0).unwrap(),
    ))
}
pub fn invalid_range(size: i64) -> s3s::S3Error {
    let mut e = s3_error!(InvalidRange);
    let mut h = hyper::HeaderMap::new();
    h.insert("content-range", format!("bytes */{size}").parse().unwrap());
    e.set_headers(h);
    e
}
pub fn checked_range(range: Range, size: i64) -> S3Result<std::ops::Range<u64>> {
    if size <= 0 {
        return Err(invalid_range(size));
    }
    let span = range.check(size as u64).map_err(|_| invalid_range(size))?;
    if span.is_empty() {
        return Err(invalid_range(size));
    }
    Ok(span)
}

/// Completed streams retain the end offset of each client part, in completion order.
/// A stream without a recorded manifest is available as one complete part.
pub(crate) fn part_range(
    sums: &serde_json::Value,
    size: i64,
    number: i32,
) -> Result<Option<std::ops::Range<u64>>> {
    ensure!((1..=10_000).contains(&number), s3_error!(InvalidArgument));
    let Some(ends) = sums.get("part_ends") else {
        ensure!(number == 1, invalid_range(size));
        return Ok(None);
    };
    let ends = ends.as_array().context("invalid multipart boundaries")?;
    let index = (number - 1) as usize;
    let end = ends
        .get(index)
        .ok_or_else(|| invalid_range(size))?
        .as_u64()
        .context("invalid multipart end")?;
    let start = if index == 0 {
        0
    } else {
        ends[index - 1]
            .as_u64()
            .context("invalid multipart start")?
    };
    ensure!(
        start <= end && end <= size as u64 && ends.last().and_then(|v| v.as_i64()) == Some(size),
        "invalid multipart boundaries"
    );
    Ok(Some(start..end))
}

pub(crate) fn part_count(sums: &serde_json::Value) -> Option<i32> {
    sums.get("part_ends")?.as_array()?.len().try_into().ok()
}

pub fn if_range_matches(s: &StoredStream, headers: &hyper::HeaderMap) -> bool {
    let Some(value) = headers.get("if-range") else {
        return true;
    };
    if let Ok(tag) = ETag::parse_http_header(value.as_bytes()) {
        return tag.strong_cmp(&ETag::Strong(s.etag.clone()));
    }
    // A key can be replaced twice within one second; its Last-Modified is not a strong validator.
    false
}
pub fn http_date(t: Timestamp) -> Result<String> {
    let mut text = Vec::new();
    t.format(TimestampFormat::HttpDate, &mut text)?;
    Ok(String::from_utf8(text)?)
}
pub fn canned(acl: Option<&ObjectCannedACL>) -> Result<bool> {
    match acl.map(ObjectCannedACL::as_str).unwrap_or("private") {
        "private" => Ok(false),
        "public-read" => Ok(true),
        _ => Err(s3_error!(
            NotImplemented,
            "only private and public-read ACLs are supported"
        )
        .into()),
    }
}
pub fn reject_features(headers: &hyper::HeaderMap) -> Result<()> {
    for (name, _) in headers {
        let n = name.as_str();
        if n.starts_with("x-amz-server-side-encryption")
            || n.starts_with("x-amz-copy-source-server-side-encryption")
            || n.starts_with("x-amz-object-lock")
            || n.starts_with("x-amz-grant-")
            || matches!(
                n,
                "x-amz-tagging"
                    | "x-amz-website-redirect-location"
                    | "x-amz-request-payer"
                    | "x-amz-expected-bucket-owner"
                    | "x-amz-source-expected-bucket-owner"
                    | "x-amz-write-offset-bytes"
                    | "x-amz-mfa"
                    | "x-amz-bypass-governance-retention"
                    | "x-amz-annotation-directive"
                    | "x-amz-security-token"
            )
        {
            return Err(
                s3_error!(NotImplemented, "requested storage feature is unsupported").into(),
            );
        }
    }
    if headers
        .get("x-amz-storage-class")
        .is_some_and(|s| s != "STANDARD")
    {
        return Err(s3_error!(InvalidStorageClass).into());
    }
    Ok(())
}
macro_rules! metadata {
    ($i:expr) => {
        crate::app::Metadata {
            content_type: $i.content_type.clone(),
            cache_control: $i.cache_control.clone(),
            content_disposition: $i.content_disposition.clone(),
            content_encoding: $i.content_encoding.clone(),
            content_language: $i.content_language.clone(),
            expires: $i.expires.clone(),
            user: $i.metadata.clone(),
        }
    };
}
pub(crate) use metadata;
macro_rules! checksums {
    ($o:expr,$s:expr) => {{
        let s = $s;
        $o.checksum_crc32 = checksum(s, "crc32");
        $o.checksum_crc32c = checksum(s, "crc32c");
        $o.checksum_crc64nvme = checksum(s, "crc64nvme");
        $o.checksum_sha1 = checksum(s, "sha1");
        $o.checksum_sha256 = checksum(s, "sha256");
        $o.checksum_sha512 = checksum(s, "sha512");
        $o.checksum_md5 = checksum(s, "md5");
        $o.checksum_xxhash64 = checksum(s, "xxhash64");
        $o.checksum_xxhash3 = checksum(s, "xxhash3");
        $o.checksum_xxhash128 = checksum(s, "xxhash128");
    }};
}
pub(crate) use checksums;

pub(super) fn object_checksum_type(sums: &serde_json::Value) -> Option<ChecksumType> {
    let values = sums.as_object()?;
    if let Some(kind) = values.get("type").and_then(serde_json::Value::as_str) {
        return Some(ChecksumType::from(kind.to_owned()));
    }
    // Multipart composite digests carry an explicit type. Untyped stored digests cover the full body.
    values
        .values()
        .any(serde_json::Value::is_string)
        .then(|| ChecksumType::from("FULL_OBJECT".to_owned()))
}

pub(super) fn get_read(
    read: super::object::Read,
    checksum_mode: bool,
) -> S3Result<S3Response<GetObjectOutput>> {
    if read.status == hyper::StatusCode::NOT_MODIFIED {
        let mut error = s3_error!(NotModified);
        error.set_headers(read.headers);
        return Err(error);
    }
    let mut out = GetObjectOutput {
        body: read.body,
        metadata: read.metadata.user,
        content_range: read
            .headers
            .get("content-range")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
        ..Default::default()
    };
    if checksum_mode && !read.partial {
        checksums!(out, &read.checksums);
        out.checksum_type = object_checksum_type(&read.checksums);
    }
    let mut response = S3Response::new(out);
    response.headers = read.headers;
    Ok(response)
}

pub(super) fn head_read(
    read: super::object::Read,
    checksum_mode: bool,
) -> S3Result<S3Response<HeadObjectOutput>> {
    if read.status == hyper::StatusCode::NOT_MODIFIED {
        let mut error = s3_error!(NotModified);
        error.set_headers(read.headers);
        return Err(error);
    }
    let mut out = HeadObjectOutput {
        metadata: read.metadata.user,
        ..Default::default()
    };
    if checksum_mode && !read.partial {
        checksums!(out, &read.checksums);
        out.checksum_type = object_checksum_type(&read.checksums);
    }
    let mut response = S3Response::new(out);
    response.headers = read.headers;
    Ok(response)
}

pub fn conditions(
    s: &StoredStream,
    im: Option<&ETagCondition>,
    inm: Option<&ETagCondition>,
    ims: Option<&Timestamp>,
    iums: Option<&Timestamp>,
    read: bool,
) -> Result<()> {
    let etag = ETag::Strong(s.etag.clone());
    let modified = stamp(s.touched_at);
    let matches = |c: &ETagCondition| match c {
        ETagCondition::Any => true,
        ETagCondition::ETag(e) => etag.strong_cmp(e),
    };
    if im.is_some_and(|c| !matches(c)) || (im.is_none() && iums.is_some_and(|t| modified > *t)) {
        return Err(s3_error!(PreconditionFailed).into());
    }
    let none_matches = inm.is_some_and(|c| match c {
        ETagCondition::Any => true,
        ETagCondition::ETag(e) => etag.weak_cmp(e),
    });
    if none_matches || (inm.is_none() && ims.is_some_and(|t| modified <= *t)) {
        return Err(if read {
            s3_error!(NotModified)
        } else {
            s3_error!(PreconditionFailed)
        }
        .into());
    }
    Ok(())
}
#[async_trait::async_trait]
impl S3Auth for Gateway {
    async fn get_secret_key(&self, key: &str) -> S3Result<SecretKey> {
        async {
            let encrypted = if let Some(encrypted) = crate::app::reads::secret(key) {
                encrypted
            } else {
                self.0.credentials.encrypted_secret(key).await?
            }
            .ok_or_else(|| s3_error!(InvalidAccessKeyId))?;
            Ok(SecretKey::from(codec::unprotect(
                &encrypted,
                &self.0.secrets.credential_key,
                key.as_bytes(),
            )?))
        }
        .await
        .map_err(internal)
    }
}
#[async_trait::async_trait]
impl S3Access for Gateway {
    async fn check(&self, cx: &mut S3AccessContext<'_>) -> S3Result<()> {
        check_request(cx)?;
        if let Some(credential) = cx.credentials() {
            self.0.credential_activity.record(&credential.access_key);
        }
        Ok(())
    }
}

pub(super) fn check_request(cx: &S3AccessContext<'_>) -> S3Result<()> {
    reject_features(cx.headers()).map_err(internal)?;
    let op = cx.s3_op().name();
    let acl = matches!(op, "GetObjectAcl" | "PutObjectAcl");
    let ranged = matches!(op, "GetObject" | "HeadObject") && cx.headers().contains_key("range");
    if (acl || ranged)
        && let Some(query) = cx.uri().query()
    {
        for pair in query.split('&') {
            let name =
                crate::http::decode_path(pair.split('=').next().unwrap_or("")).map_err(internal)?;
            if acl && matches!(name.as_str(), "partNumber" | "versionId") {
                return Err(s3_error!(NotImplemented, "unsupported object subresource"));
            }
            if ranged && name == "partNumber" {
                return Err(s3_error!(
                    InvalidRequest,
                    "partNumber and Range cannot be combined"
                ));
            }
        }
    }
    if cx.s3_op().name() == "DeleteObject"
        && ["x-amz-if-match-last-modified-time", "x-amz-if-match-size"]
            .into_iter()
            .any(|h| cx.headers().contains_key(h))
    {
        return Err(s3_error!(
            NotImplemented,
            "delete conditions on size and modification time are unsupported"
        ));
    }
    if cx.credentials().is_none() && !matches!(cx.s3_op().name(), "GetObject" | "HeadObject") {
        return Err(s3_error!(AccessDenied));
    }
    Ok(())
}
#[async_trait::async_trait]
impl S3 for Gateway {
    async fn create_multipart_upload(
        &self,
        req: S3Request<CreateMultipartUploadInput>,
    ) -> S3Result<S3Response<CreateMultipartUploadOutput>> {
        self.0
            .create_multipart(req, None, None)
            .await
            .map(|(response, _)| response)
            .map_err(internal)
    }
    async fn upload_part(
        &self,
        req: S3Request<UploadPartInput>,
    ) -> S3Result<S3Response<UploadPartOutput>> {
        self.0.upload_part(req, None).await.map_err(internal)
    }
    async fn complete_multipart_upload(
        &self,
        req: S3Request<CompleteMultipartUploadInput>,
    ) -> S3Result<S3Response<CompleteMultipartUploadOutput>> {
        self.0.complete_multipart(req, None).await.map_err(internal)
    }
    async fn abort_multipart_upload(
        &self,
        req: S3Request<AbortMultipartUploadInput>,
    ) -> S3Result<S3Response<AbortMultipartUploadOutput>> {
        self.0.abort_multipart(req, None).await.map_err(internal)
    }
    async fn list_parts(
        &self,
        req: S3Request<ListPartsInput>,
    ) -> S3Result<S3Response<ListPartsOutput>> {
        self.0.list_parts(req).await.map_err(internal)
    }
    async fn list_multipart_uploads(
        &self,
        req: S3Request<ListMultipartUploadsInput>,
    ) -> S3Result<S3Response<ListMultipartUploadsOutput>> {
        self.0.list_uploads(req).await.map_err(internal)
    }
    async fn head_bucket(
        &self,
        req: S3Request<HeadBucketInput>,
    ) -> S3Result<S3Response<HeadBucketOutput>> {
        async {
            let b = self.0.bucket(&req.input.bucket, false).await?;
            self.0
                .authorize(
                    req.credentials.as_ref().map(|c| c.access_key.as_str()),
                    b.id,
                    Action::List,
                )
                .await?;
            Ok(S3Response::new(HeadBucketOutput {
                bucket_region: Some(self.0.config.requests.s3_region.clone()),
                ..Default::default()
            }))
        }
        .await
        .map_err(internal)
    }
    async fn get_bucket_location(
        &self,
        req: S3Request<GetBucketLocationInput>,
    ) -> S3Result<S3Response<GetBucketLocationOutput>> {
        async {
            let b = self.0.bucket(&req.input.bucket, false).await?;
            self.0
                .authorize(
                    req.credentials.as_ref().map(|c| c.access_key.as_str()),
                    b.id,
                    Action::List,
                )
                .await?;
            Ok(S3Response::new(GetBucketLocationOutput {
                location_constraint: if self.0.config.requests.s3_region == "us-east-1" {
                    None
                } else {
                    Some(BucketLocationConstraint::from(
                        self.0.config.requests.s3_region.clone(),
                    ))
                },
            }))
        }
        .await
        .map_err(internal)
    }
    async fn list_buckets(
        &self,
        req: S3Request<ListBucketsInput>,
    ) -> S3Result<S3Response<ListBucketsOutput>> {
        async {
            let key = req
                .credentials
                .as_ref()
                .ok_or_else(|| s3_error!(AccessDenied))?
                .access_key
                .as_str();
            let i = req.input;
            let limit = i.max_buckets.unwrap_or(1000);
            let prefix = i.prefix.as_deref().unwrap_or("");
            let after = crate::app::listing::bucket_cursor(
                key,
                prefix,
                i.bucket_region.as_deref(),
                i.continuation_token.as_deref(),
                limit,
            )?;
            let mut rows = self
                .0
                .credentials
                .buckets(
                    key,
                    prefix,
                    &after,
                    i.bucket_region.as_deref(),
                    &self.0.config.requests.s3_region,
                    limit as i64 + 1,
                )
                .await?;
            let truncated = rows.len() > limit as usize;
            rows.truncate(limit as usize);
            let token = if truncated {
                Some(crate::app::listing::bucket_token(
                    key,
                    prefix,
                    i.bucket_region.as_deref(),
                    &rows.last().unwrap().name,
                )?)
            } else {
                None
            };
            Ok(S3Response::new(ListBucketsOutput {
                buckets: Some(
                    rows.into_iter()
                        .map(|b| Bucket {
                            name: Some(b.name),
                            creation_date: Some(stamp(b.created_at)),
                            bucket_region: Some(self.0.config.requests.s3_region.clone()),
                            ..Default::default()
                        })
                        .collect(),
                ),
                continuation_token: token,
                prefix: i.prefix,
                ..Default::default()
            }))
        }
        .await
        .map_err(internal)
    }
    async fn put_object(
        &self,
        mut req: S3Request<PutObjectInput>,
    ) -> S3Result<S3Response<PutObjectOutput>> {
        async {
            reject_features(&req.headers)?;
            let _permits = self.0.admit_put().await?;
            let i = &req.input;
            let b = self.0.bucket(&i.bucket, true).await?;
            let authority = self
                .0
                .authorize(
                    req.credentials.as_ref().map(|c| c.access_key.as_str()),
                    b.id,
                    Action::Write,
                )
                .await?;
            let (id, _pin) = self
                .0
                .new_stream(
                    &authority,
                    b.id,
                    &i.key,
                    crate::model::StreamPurpose::Object,
                    serde_json::to_value(metadata!(i))?,
                    canned(i.acl.as_ref())?,
                    None,
                    None,
                )
                .await?;
            let body = req
                .input
                .body
                .take()
                .unwrap_or_else(|| StreamingBlob::from_bytes(bytes::Bytes::new()));
            let (_, etag, sums, received) = self
                .0
                .receive(
                    id,
                    b.storage_id.context("bucket has no storage")?,
                    body,
                    &req.headers,
                    req.trailing_headers,
                    req.input.content_length,
                    req.input.checksum_algorithm.as_ref().map(|a| a.as_str()),
                    None,
                    None,
                    Some((b.id, &req.input.key)),
                )
                .await?;
            let version_id = self
                .0
                .publish(
                    id,
                    (b.id, &req.input.key),
                    req.input.if_match.as_ref(),
                    req.input.if_none_match.as_ref(),
                )
                .await?;
            self.0
                .cache_received(id, b.id, req.input.key.clone(), etag.clone(), received);
            let mut out = PutObjectOutput {
                checksum_type: object_checksum_type(&sums),
                version_id,
                e_tag: Some(ETag::Strong(etag)),
                ..Default::default()
            };
            checksums!(out, &sums);
            Ok(S3Response::new(out))
        }
        .await
        .map_err(internal)
    }
    async fn get_object(
        &self,
        req: S3Request<GetObjectInput>,
    ) -> S3Result<S3Response<GetObjectOutput>> {
        async {
            let i = req.input;
            reject_features(&req.headers)?;
            let b = self.read_bucket(&i.bucket, &req.extensions).await?;
            let mut version=None;
            let mut selected=if i.version_id.is_some() || (b.version_mode!=0 && req.credentials.is_some()) {
                let p=self.0.authorize(req.credentials.as_ref().map(|c|c.access_key.as_str()),b.id,if i.version_id.is_some(){Action::ReadVersion}else{Action::Read}).await?;
                let row=self.0.history_read(b.id,&i.key,i.version_id.as_deref(),&p).await?;
                row.map(|(s,pin,id)|{version=Some(id);(s,pin)})
            }else{None};
            if req.credentials.is_none() {
                if i.response_content_type.is_some()
                    || i.response_content_disposition.is_some()
                    || i.response_content_encoding.is_some()
                    || i.response_content_language.is_some()
                    || i.response_cache_control.is_some()
                    || i.response_expires.is_some()
                {
                    return Err(s3_error!(AccessDenied).into());
                }
                let read = super::object::read(
                    &self.0,
                    &b,
                    &i.key,
                    &req.headers,
                    false,
                    &hyper::HeaderMap::new(),
                    i.checksum_mode.is_some(),
                    i.part_number,
                )
                .await?;
                return Ok(get_read(read, i.checksum_mode.is_some())?);
            }
            let light = i.if_match.is_some()
                || i.if_none_match.is_some()
                || i.if_modified_since.is_some()
                || i.if_unmodified_since.is_some();
            let deadline = crate::app::readiness::deadline();
            let permits = self.0.admit(false).await?;
            let initial = if let Some((s,pin))=selected.take(){Ok((s,Some(pin)))}else if light {
                self.0.metadata(b.id, &i.key).await.map(|s| (s, None))
            } else {
                self.0
                    .current(b.id, &i.key)
                    .await
                    .map(|(s, pin)| (s, Some(pin)))
            };
            let (mut s, mut pin) = match initial {
                Ok(current) => current,
                Err(error) if crate::app::mirroring::missing(&error) => {
                    self.authorize_read(
                        req.credentials.as_ref().map(|c| c.access_key.as_str()),
                        b.id,
                    )
                    .await?;
                    if let Some(mut read) = self
                        .0
                        .mirror_read(
                            &b,
                            &i.key,
                            &req.headers,
                            false,
                            light
                                || i.range.is_some()
                                || i.part_number.is_some()
                                || req.headers.contains_key("if-range")
                                || i.checksum_mode.is_some(),
                        )
                        .await?
                    {
                        for (name, value) in [
                            ("content-type", i.response_content_type.as_deref()),
                            (
                                "content-disposition",
                                i.response_content_disposition.as_deref(),
                            ),
                            ("content-encoding", i.response_content_encoding.as_deref()),
                            ("content-language", i.response_content_language.as_deref()),
                            ("cache-control", i.response_cache_control.as_deref()),
                        ] {
                            if let Some(value) = value {
                                read.headers.insert(name, value.parse()?);
                            }
                        }
                        if let Some(value) = i.response_expires {
                            read.headers.insert("expires", http_date(value)?.parse()?);
                        }
                        if let Some(mut body) = read.body.take() {
                            read.body = Some(StreamingBlob::wrap(async_stream::stream! {
                                let _permits = permits;
                                while let Some(bytes) = body.next().await { yield bytes.map_err(std::io::Error::other); }
                            }));
                        }
                        return Ok(get_read(read, false)?);
                    }
                    let (stream, pin) =
                        crate::app::reads::scope(None, self.0.current(b.id, &i.key)).await?;
                    (stream, Some(pin))
                }
                Err(error) => return Err(error),
            };
            loop {
                if i.version_id.is_none() && (req.credentials.is_some() || !s.public_read) {
                    self.authorize_read(
                        req.credentials.as_ref().map(|c| c.access_key.as_str()),
                        b.id,
                    )
                    .await?;
                }
                conditions(
                    &s,
                    i.if_match.as_ref(),
                    i.if_none_match.as_ref(),
                    i.if_modified_since.as_ref(),
                    i.if_unmodified_since.as_ref(),
                    true,
                )?;
                if pin.is_some() {
                    if !self.0.wait_read(&s, deadline).await? {
                        break;
                    }
                    let current = self.0.bucket(&b.name, false).await?;
                    if current.state != "active" || current.settings_revision != b.settings_revision
                    {
                        return Err(crate::app::readiness::pending());
                    }
                }
                if version.is_some(){return Err(crate::app::readiness::pending());}
                let current = self.0.current(b.id, &i.key).await?;
                s = current.0;
                pin = Some(current.1);
            }
            let requested = if if_range_matches(&s, &req.headers) {
                i.range
            } else {
                None
            };
            let selected_range = match i.part_number {
                Some(number) => part_range(&s.checksums, s.size, number)?,
                None => requested.map(|r| checked_range(r, s.size)).transpose()?,
            };
            let partial = selected_range.is_some();
            let range = selected_range.unwrap_or(0..s.size as u64);
            let m: Metadata = serde_json::from_value(s.metadata.clone())?;
            let cache = i.checksum_mode.is_none()
                && super::object::cacheable(&req.headers)
                && [
                    m.cache_control.as_deref(),
                    i.response_cache_control.as_deref(),
                ]
                .into_iter()
                .flatten()
                .all(super::object::cache_control);
            let mut out = GetObjectOutput {
                version_id:version,
                content_length: Some((range.end - range.start) as i64),
                content_range: (partial && !range.is_empty())
                    .then(|| format!("bytes {}-{}/{}", range.start, range.end - 1, s.size)),
                parts_count: i.part_number.and_then(|_| part_count(&s.checksums)),
                accept_ranges: Some("bytes".into()),
                e_tag: Some(ETag::Strong(s.etag.clone())),
                last_modified: Some(stamp(s.touched_at)),
                metadata: m.user,
                content_type: i.response_content_type.or(m.content_type),
                content_disposition: i.response_content_disposition.or(m.content_disposition),
                content_encoding: i.response_content_encoding.or(m.content_encoding),
                content_language: i.response_content_language.or(m.content_language),
                cache_control: i.response_cache_control.or(m.cache_control),
                expires: i.response_expires.map(http_date).transpose()?.or(m.expires),
                ..Default::default()
            };
            if i.checksum_mode.is_some() && !partial {
                checksums!(out, &s.checksums);
                out.checksum_type = object_checksum_type(&s.checksums);
            }
            out.body = Some(
                super::object::identity_body(
                    &self.0,
                    s,
                    pin.expect("body read is protected"),
                    range.start as i64..range.end as i64,
                    permits,
                    partial,
                    cache,
                )
                .await?,
            );
            Ok(S3Response::new(out))
        }
        .await
        .map_err(internal)
    }
    async fn head_object(
        &self,
        req: S3Request<HeadObjectInput>,
    ) -> S3Result<S3Response<HeadObjectOutput>> {
        async {
            let i = req.input;
            reject_features(&req.headers)?;
            let b = self.read_bucket(&i.bucket, &req.extensions).await?;
            let mut version = None;
            let mut selected =
                if i.version_id.is_some() || (b.version_mode != 0 && req.credentials.is_some()) {
                    let p = self
                        .0
                        .authorize(
                            req.credentials.as_ref().map(|c| c.access_key.as_str()),
                            b.id,
                            if i.version_id.is_some() {
                                Action::ReadVersion
                            } else {
                                Action::Read
                            },
                        )
                        .await?;
                    let row = self
                        .0
                        .history_read(b.id, &i.key, i.version_id.as_deref(), &p)
                        .await?;
                    row.map(|(s, pin, id)| {
                        version = Some(id);
                        (s, pin)
                    })
                } else {
                    None
                };
            if req.credentials.is_none() {
                let read = super::object::read(
                    &self.0,
                    &b,
                    &i.key,
                    &req.headers,
                    true,
                    &hyper::HeaderMap::new(),
                    i.checksum_mode.is_some(),
                    i.part_number,
                )
                .await?;
                return Ok(head_read(read, i.checksum_mode.is_some())?);
            }
            let s = if let Some((s, _)) = selected.take() {
                s
            } else {
                self.0.metadata(b.id, &i.key).await?
            };
            if i.version_id.is_none() && (req.credentials.is_some() || !s.public_read) {
                self.authorize_read(
                    req.credentials.as_ref().map(|c| c.access_key.as_str()),
                    b.id,
                )
                .await?;
            }
            conditions(
                &s,
                i.if_match.as_ref(),
                i.if_none_match.as_ref(),
                i.if_modified_since.as_ref(),
                i.if_unmodified_since.as_ref(),
                true,
            )?;
            let selected_range = match i.part_number {
                Some(number) => part_range(&s.checksums, s.size, number)?,
                None => i.range.map(|r| checked_range(r, s.size)).transpose()?,
            };
            let partial = selected_range.is_some();
            let range = selected_range.unwrap_or(0..s.size as u64);
            let m: Metadata = serde_json::from_value(s.metadata)?;
            let mut out = HeadObjectOutput {
                version_id: version,
                parts_count: i.part_number.and_then(|_| part_count(&s.checksums)),
                content_range: (partial && !range.is_empty())
                    .then(|| format!("bytes {}-{}/{}", range.start, range.end - 1, s.size)),
                content_length: Some((range.end - range.start) as i64),
                accept_ranges: Some("bytes".into()),
                e_tag: Some(ETag::Strong(s.etag)),
                last_modified: Some(stamp(s.touched_at)),
                metadata: m.user,
                content_type: m.content_type,
                content_disposition: m.content_disposition,
                content_encoding: m.content_encoding,
                content_language: m.content_language,
                cache_control: m.cache_control,
                expires: m.expires,
                ..Default::default()
            };
            if i.checksum_mode.is_some() && !partial {
                checksums!(out, &s.checksums);
                out.checksum_type = object_checksum_type(&s.checksums);
            }
            Ok(S3Response::new(out))
        }
        .await
        .map_err(internal)
    }
    async fn delete_object(
        &self,
        req: S3Request<DeleteObjectInput>,
    ) -> S3Result<S3Response<DeleteObjectOutput>> {
        async {
            let i = req.input;
            let b = self.0.bucket(&i.bucket, true).await?;
            let authority = self
                .0
                .authorize(
                    req.credentials.as_ref().map(|c| c.access_key.as_str()),
                    b.id,
                    if i.version_id.is_some() {
                        Action::DeleteVersion
                    } else {
                        Action::Delete
                    },
                )
                .await?;
            let row = self
                .0
                .history_delete(
                    &authority,
                    b.id,
                    &i.key,
                    i.version_id.as_deref(),
                    i.if_match,
                )
                .await?;
            Ok(S3Response::new(DeleteObjectOutput {
                delete_marker: row
                    .as_ref()
                    .and_then(|r| r.stream.is_none().then_some(true)),
                version_id: row.map(|v| v.version_id).or(i.version_id),
                ..Default::default()
            }))
        }
        .await
        .map_err(internal)
    }
    async fn delete_objects(
        &self,
        req: S3Request<DeleteObjectsInput>,
    ) -> S3Result<S3Response<DeleteObjectsOutput>> {
        async {
            let i = req.input;
            let b = self.0.bucket(&i.bucket, true).await?;
            let authority = self
                .0
                .authorize(
                    req.credentials.as_ref().map(|c| c.access_key.as_str()),
                    b.id,
                    Action::Delete,
                )
                .await?;
            if i.delete.objects.len() > 1000 {
                return Err(s3_error!(InvalidArgument).into());
            }
            let objects = i.delete.objects;
            let (keys, versions): (Vec<_>, Vec<_>) = objects
                .iter()
                .filter(|o| delete_item_error(o).is_none())
                .map(|o| (o.key.clone(), o.version_id.clone().unwrap_or_default()))
                .unzip();
            use crate::model::node_object::DeleteItem;
            let mut items = Vec::with_capacity(keys.len());
            if let [key] = &keys[..] {
                let version = (!versions[0].is_empty()).then_some(versions[0].as_str());
                let item = match self
                    .0
                    .history_delete(&authority, b.id, key, version, None)
                    .await
                {
                    Ok(row) => DeleteItem {
                        marker: row.filter(|r| r.stream.is_none()).map(|r| r.version_id),
                        error: None,
                    },
                    Err(e) => DeleteItem {
                        marker: None,
                        error: Some(internal(e).code().as_str().into()),
                    },
                };
                items.push(item);
            } else {
                for (keys, versions) in keys.chunks(64).zip(versions.chunks(64)) {
                    match self.0.delete_batch(&authority, b.id, keys, versions).await {
                        Ok(batch) => items.extend(batch),
                        Err(e) => {
                            let item = DeleteItem {
                                marker: None,
                                error: Some(internal(e).code().as_str().into()),
                            };
                            items.extend(std::iter::repeat_n(item, keys.len()));
                        }
                    }
                }
            }
            batch_delete_reply(objects, i.delete.quiet == Some(true), items.into_iter())
        }
        .await
        .map_err(internal)
    }
    async fn get_bucket_versioning(
        &self,
        req: S3Request<GetBucketVersioningInput>,
    ) -> S3Result<S3Response<GetBucketVersioningOutput>> {
        async {
            let b = self.0.bucket(&req.input.bucket, false).await?;
            self.0
                .authorize(
                    req.credentials.as_ref().map(|c| c.access_key.as_str()),
                    b.id,
                    Action::Settings,
                )
                .await?;
            let status = match b.version_mode {
                0 => None,
                1 => Some(BucketVersioningStatus::from("Enabled".to_owned())),
                2 => Some(BucketVersioningStatus::from("Suspended".to_owned())),
                _ => anyhow::bail!("invalid bucket versioning state"),
            };
            Ok(S3Response::new(GetBucketVersioningOutput {
                status,
                ..Default::default()
            }))
        }
        .await
        .map_err(internal)
    }
    async fn put_bucket_versioning(
        &self,
        req: S3Request<PutBucketVersioningInput>,
    ) -> S3Result<S3Response<PutBucketVersioningOutput>> {
        async {
            use crate::model::history::Versioning;
            let i = req.input;
            let b = self.0.bucket(&i.bucket, true).await?;
            let permit = self
                .0
                .authorize(
                    req.credentials.as_ref().map(|c| c.access_key.as_str()),
                    b.id,
                    Action::Settings,
                )
                .await?;
            anyhow::ensure!(
                i.mfa.is_none() && i.versioning_configuration.mfa_delete.is_none(),
                s3_error!(NotImplemented)
            );
            let mode = match i
                .versioning_configuration
                .status
                .as_ref()
                .map(|v| v.as_str())
            {
                Some("Enabled") => Versioning::Enabled,
                Some("Suspended") => Versioning::Suspended,
                _ => anyhow::bail!(s3_error!(InvalidArgument)),
            };
            self.0
                .objects
                .versioning(&permit.principal, b.id, Some(mode))
                .await?;
            Ok(S3Response::new(PutBucketVersioningOutput::default()))
        }
        .await
        .map_err(internal)
    }
    async fn list_object_versions(
        &self,
        req: S3Request<ListObjectVersionsInput>,
    ) -> S3Result<S3Response<ListObjectVersionsOutput>> {
        async {
            let i = req.input;
            let b = self.0.bucket(&i.bucket, false).await?;
            let p = self
                .0
                .authorize(
                    req.credentials.as_ref().map(|c| c.access_key.as_str()),
                    b.id,
                    Action::ListVersions,
                )
                .await?;
            let page = self
                .0
                .objects
                .versions(&p, b.id, &versions::selection(&i))
                .await?;
            versions::listing(i, page)
        }
        .await
        .map_err(internal)
    }
    async fn list_objects_v2(
        &self,
        req: S3Request<ListObjectsV2Input>,
    ) -> S3Result<S3Response<ListObjectsV2Output>> {
        async {
            let i = req.input;
            let b = self.0.bucket(&i.bucket, false).await?;
            self.0
                .authorize(
                    req.credentials.as_ref().map(|c| c.access_key.as_str()),
                    b.id,
                    Action::List,
                )
                .await?;
            let n = i.max_keys.unwrap_or(1000);
            if !(0..=1000).contains(&n) {
                return Err(s3_error!(InvalidArgument).into());
            }
            let list = self
                .0
                .list_s3(
                    b.id,
                    i.prefix.as_deref().unwrap_or(""),
                    i.delimiter.as_deref().unwrap_or(""),
                    i.start_after.as_deref(),
                    i.continuation_token.as_deref(),
                    n as usize,
                )
                .await?;
            listed_objects(
                i,
                list.objects
                    .into_iter()
                    .map(|s| (s.key, s.size, s.etag, s.modified_at)),
                list.prefixes,
                list.next,
            )
        }
        .await
        .map_err(internal)
    }
    async fn get_object_acl(
        &self,
        req: S3Request<GetObjectAclInput>,
    ) -> S3Result<S3Response<GetObjectAclOutput>> {
        async {
            let i = req.input;
            let b = self.read_bucket(&i.bucket, &req.extensions).await?;
            self.0
                .authorize(
                    req.credentials.as_ref().map(|c| c.access_key.as_str()),
                    b.id,
                    Action::Read,
                )
                .await?;
            let s = self.0.metadata(b.id, &i.key).await?;
            Ok(S3Response::new(object_acl(&b, s.public_read)))
        }
        .await
        .map_err(internal)
    }
    async fn put_object_acl(
        &self,
        req: S3Request<PutObjectAclInput>,
    ) -> S3Result<S3Response<PutObjectAclOutput>> {
        async {
            reject_features(&req.headers)?;
            let i = req.input;
            let b = self.0.bucket(&i.bucket, true).await?;
            let authority = self
                .0
                .authorize(
                    req.credentials.as_ref().map(|c| c.access_key.as_str()),
                    b.id,
                    Action::Acl,
                )
                .await?;
            if i.access_control_policy.is_some() {
                return Err(
                    s3_error!(NotImplemented, "use private or public-read canned ACL").into(),
                );
            }
            let public = canned(i.acl.as_ref())?;
            self.0
                .change_object(&authority.principal, b.id, &i.key, None, Some(public), None)
                .await?;
            Ok(S3Response::new(PutObjectAclOutput::default()))
        }
        .await
        .map_err(internal)
    }
    async fn upload_part_copy(
        &self,
        req: S3Request<UploadPartCopyInput>,
    ) -> S3Result<S3Response<UploadPartCopyOutput>> {
        self.copy_part(req).await.map_err(internal)
    }
    async fn copy_object(
        &self,
        req: S3Request<CopyObjectInput>,
    ) -> S3Result<S3Response<CopyObjectOutput>> {
        async {
            reject_features(&req.headers)?;
            let _permits = self.0.admit(true).await?;
            let i = req.input;
            let b = self.0.bucket(&i.bucket, true).await?;
            let access = req.credentials.as_ref().map(|c| c.access_key.as_str());
            let mut authority = self.0.authorize(access, b.id, Action::Write).await?;
            let (bucket, key, version_id) = copy_source(&i)?;
            let source_bucket = self.0.bucket(bucket, false).await?;
            let action = if version_id.is_some() {
                Action::ReadVersion
            } else {
                Action::Read
            };
            self.0.authorize(access, source_bucket.id, action).await?;
            authority.add(source_bucket.id, action);
            let (source, _source_pin) = if let Some(id) = version_id {
                if b.id == source_bucket.id && i.key == key {
                    authority.add(b.id, Action::RestoreVersion);
                }
                let (s, pin, _) = self
                    .0
                    .history_read(source_bucket.id, key, Some(id), &authority)
                    .await?
                    .ok_or_else(|| s3_error!(NoSuchVersion))?;
                (s, pin)
            } else {
                self.0.current(source_bucket.id, key).await?
            };
            conditions(
                &source,
                i.copy_source_if_match.as_ref(),
                i.copy_source_if_none_match.as_ref(),
                i.copy_source_if_modified_since.as_ref(),
                i.copy_source_if_unmodified_since.as_ref(),
                false,
            )?;
            let meta = if i
                .metadata_directive
                .as_ref()
                .is_some_and(|d| d.as_str() == "REPLACE")
            {
                serde_json::to_value(metadata!(i))?
            } else {
                source.metadata.clone()
            };
            let (id, _pin) = self
                .0
                .new_stream(
                    &authority,
                    b.id,
                    &i.key,
                    crate::model::StreamPurpose::Object,
                    meta,
                    canned(i.acl.as_ref())?,
                    None,
                    None,
                )
                .await?;
            self.0.reserve_quota(id, source.size, false, None).await?;
            _source_pin
                .with_read_lease(self.0.copy_extents(id, &source))
                .await?;
            self.0
                .finish_stream(id, source.size, &source.etag, source.checksums)
                .await?;
            let published_version = self
                .0
                .publish(
                    id,
                    (b.id, &i.key),
                    i.if_match.as_ref(),
                    i.if_none_match.as_ref(),
                )
                .await?;
            Ok(S3Response::new(CopyObjectOutput {
                version_id: published_version,
                copy_source_version_id: version_id.map(str::to_owned),
                copy_object_result: Some(CopyObjectResult {
                    e_tag: Some(ETag::Strong(source.etag)),
                    last_modified: Some(stamp(Utc::now())),
                    ..Default::default()
                }),
                ..Default::default()
            }))
        }
        .await
        .map_err(internal)
    }
}

pub(super) fn copy_source(input: &CopyObjectInput) -> Result<(&str, &str, Option<&str>)> {
    if input.checksum_algorithm.is_some() {
        return Err(s3_error!(
            NotImplemented,
            "changing checksum algorithm during copy is unsupported"
        )
        .into());
    }
    if input
        .metadata_directive
        .as_ref()
        .is_some_and(|v| !matches!(v.as_str(), "COPY" | "REPLACE"))
        || input
            .tagging_directive
            .as_ref()
            .is_some_and(|v| v.as_str() != "COPY")
    {
        return Err(s3_error!(NotImplemented, "unsupported copy directive").into());
    }
    copy_location(&input.copy_source)
}

pub(super) fn copy_location(input: &CopySource) -> Result<(&str, &str, Option<&str>)> {
    let CopySource::Bucket {
        bucket,
        key,
        version_id,
    } = input
    else {
        return Err(s3_error!(NotImplemented).into());
    };
    Ok((bucket, key, version_id.as_deref()))
}

#[cfg(test)]
mod range_tests {
    use super::*;

    #[test]
    fn completed_parts_use_original_offsets() -> anyhow::Result<()> {
        use serde_json::json;
        let ends = json!({"part_ends": [5_242_880, 11_534_353, 11_534_353]});
        assert_eq!(part_count(&ends), Some(3));
        assert_eq!(
            part_range(&ends, 11_534_353, 2)?,
            Some(5_242_880..11_534_353)
        );
        assert_eq!(
            part_range(&ends, 11_534_353, 3)?,
            Some(11_534_353..11_534_353)
        );
        for number in [0, 4, 10_001] {
            assert!(part_range(&ends, 11_534_353, number).is_err());
        }
        assert!(part_range(&ends, 77, 1).is_err());
        for size in [0, 1, 12_000_000] {
            assert_eq!(part_range(&json!({}), size, 1)?, None);
            assert!(part_range(&json!({}), size, 2).is_err());
        }
        Ok(())
    }

    #[test]
    fn requested_ranges_always_contain_bytes() {
        for value in ["bytes=-1", "bytes=-99", "bytes=0-", "bytes=0-0"] {
            let error = checked_range(Range::parse(value).unwrap(), 0).unwrap_err();
            assert_eq!(error.code(), &s3s::S3ErrorCode::InvalidRange);
        }
        for (value, size, expected) in [
            ("bytes=-1", 1, 0..1),
            ("bytes=-99", 3, 0..3),
            ("bytes=0-0", 3, 0..1),
            ("bytes=1-", 3, 1..3),
        ] {
            assert_eq!(
                checked_range(Range::parse(value).unwrap(), size).unwrap(),
                expected
            );
        }
        for value in ["bytes=-0", "bytes=3-", "bytes=9-10"] {
            if let Ok(range) = Range::parse(value) {
                assert!(checked_range(range, 3).is_err());
            }
        }
    }
}

pub(super) fn listed_objects(
    i: ListObjectsV2Input,
    objects: impl ExactSizeIterator<Item = (String, i64, String, DateTime<Utc>)>,
    prefixes: Vec<String>,
    next: Option<String>,
) -> Result<S3Response<ListObjectsV2Output>> {
    let n = i.max_keys.unwrap_or(1000);
    if !(0..=1000).contains(&n) {
        return Err(s3_error!(InvalidArgument).into());
    }
    let encoded = url_encoding(i.encoding_type.as_ref())?;
    let encode = |s: String| if encoded { encode_key(&s) } else { s };
    let count = objects.len() + prefixes.len();
    let contents = objects
        .map(|(key, size, etag, modified_at)| Object {
            key: Some(encode(key)),
            size: Some(size),
            e_tag: Some(ETag::Strong(etag)),
            last_modified: Some(stamp(modified_at)),
            storage_class: Some(ObjectStorageClass::from_static("STANDARD")),
            ..Default::default()
        })
        .collect();
    Ok(S3Response::new(ListObjectsV2Output {
        name: Some(i.bucket),
        prefix: i.prefix.map(encode),
        delimiter: i.delimiter.map(encode),
        encoding_type: i.encoding_type,
        max_keys: Some(n),
        key_count: Some(count as i32),
        is_truncated: Some(next.is_some()),
        next_continuation_token: next,
        continuation_token: i.continuation_token,
        start_after: i.start_after.map(encode),
        contents: Some(contents),
        common_prefixes: Some(
            prefixes
                .into_iter()
                .map(|p| CommonPrefix {
                    prefix: Some(encode(p)),
                })
                .collect(),
        ),
        ..Default::default()
    }))
}

pub(super) fn object_acl(b: &crate::app::Bucket, public: bool) -> GetObjectAclOutput {
    let mut grants = vec![Grant {
        grantee: Some(Grantee {
            type_: Type::from_static("CanonicalUser"),
            id: Some(b.id.to_string()),
            uri: None,
            display_name: None,
            email_address: None,
        }),
        permission: Some(Permission::from_static("FULL_CONTROL")),
    }];
    if public {
        grants.push(Grant {
            grantee: Some(Grantee {
                type_: Type::from_static("Group"),
                uri: Some("http://acs.amazonaws.com/groups/global/AllUsers".into()),
                id: None,
                display_name: None,
                email_address: None,
            }),
            permission: Some(Permission::from_static("READ")),
        });
    }
    GetObjectAclOutput {
        owner: Some(Owner {
            id: Some(b.id.to_string()),
            display_name: Some(b.name.clone()),
        }),
        grants: Some(grants),
        ..Default::default()
    }
}
