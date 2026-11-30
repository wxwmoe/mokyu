use super::{SignedUrlOptions, Streaming};
use crate::storage::relay::transport;
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures_util::{StreamExt, stream::BoxStream};
use object_store::{multipart::PartId, path::Path};
use reqwest::Method;
use std::time::Duration;
use uuid::Uuid;

pub(super) const OWNER: &str = "x-amz-meta-mokyu-transfer";

impl Streaming {
    pub(crate) async fn checked_part<'a>(
        &self,
        key: &Path,
        upload: &str,
        index: usize,
        length: u64,
        md5: &[u8; 16],
        sha: &str,
        input: impl FnMut() -> BoxStream<'a, Result<Bytes>>,
    ) -> Result<PartId> {
        let options = SignedUrlOptions::default()
            .with_query([
                ("partNumber", (index + 1).to_string()),
                ("uploadId", upload.to_owned()),
            ])
            .with_signed_header("x-amz-checksum-sha256".parse()?, sha.parse()?);
        self.upload(
            &self.client,
            key,
            length,
            md5,
            input,
            options,
            super::Proof::Part(sha, upload, (index + 1) as u16),
        )
        .await
    }

    pub(crate) async fn create_sealed(&self, key: &Path, operation: Uuid) -> Result<String> {
        let owner = operation.to_string();
        let options = SignedUrlOptions::default()
            .with_query([("uploads", "".to_owned())])
            .with_signed_header(OWNER.parse()?, owner.parse()?);
        let url = self
            .signer
            .signed_url_opts(Method::POST, key, Duration::from_secs(3600), &options)
            .await?;
        let response = self
            .control_call(
                Method::POST,
                url,
                [(OWNER, owner.as_str())].as_slice(),
                Bytes::new(),
                false,
            )
            .await?;
        ensure!(
            response.status().is_success(),
            "S3 failed to create multipart upload: {}",
            response.status()
        );
        let data = bounded(response).await?;
        let mut decoder = s3s::xml::Deserializer::new(&data);
        let mut id = None;
        decoder.element(|xml, root| {
            if root != b"InitiateMultipartUploadResult" {
                return Err(s3s::xml::DeError::UnexpectedTagName);
            }
            xml.for_each_element(|xml, tag| {
                if tag == b"UploadId" && id.is_none() {
                    id = Some(xml.content::<String>()?);
                } else {
                    let _: String = xml.content()?;
                }
                Ok(())
            })
        })?;
        decoder.expect_eof()?;
        id.filter(|value| !value.is_empty() && value.len() <= 2048)
            .context("S3 returned no upload ID")
    }

    pub(crate) async fn abort_sealed(&self, key: &Path, upload: &str) -> Result<()> {
        let options = SignedUrlOptions::default().with_query([("uploadId", upload.to_owned())]);
        let url = self
            .signer
            .signed_url_opts(Method::DELETE, key, Duration::from_secs(3600), &options)
            .await?;
        let reply = self
            .control_call(Method::DELETE, url, &[], Bytes::new(), true)
            .await?;
        ensure!(
            reply.status().is_success() || reply.status() == reqwest::StatusCode::NOT_FOUND,
            "S3 could not cancel multipart upload: {}",
            reply.status()
        );
        Ok(())
    }

    pub(crate) async fn confirm_sealed(
        &self,
        key: &Path,
        operation: Uuid,
        bytes: u64,
    ) -> Result<bool> {
        let url = self
            .signer
            .signed_url_opts(
                Method::HEAD,
                key,
                Duration::from_secs(3600),
                &SignedUrlOptions::default(),
            )
            .await?;
        let response = self
            .control_call(Method::HEAD, url, &[], Bytes::new(), true)
            .await?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(false);
        }
        ensure!(
            response.status().is_success(),
            "S3 could not confirm completed object: {}",
            response.status()
        );
        ensure!(
            response.headers().get(OWNER).and_then(|v| v.to_str().ok())
                == Some(&operation.to_string())
                && response
                    .headers()
                    .get("content-length")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<u64>().ok())
                    == Some(bytes),
            "S3 object does not match this upload"
        );
        Ok(true)
    }

    pub(super) async fn control_call(
        &self,
        method: Method,
        url: reqwest::Url,
        headers: &[(&str, &str)],
        body: Bytes,
        idempotent: bool,
    ) -> Result<reqwest::Response> {
        let begin = tokio::time::Instant::now();
        let retries = if self.route.is_some() {
            self.options.max_retries
        } else {
            0
        };
        for attempt in 0..=retries {
            let remaining = self.options.retry_timeout.saturating_sub(begin.elapsed());
            let mut request = self.client.request(method.clone(), url.clone());
            for &(k, v) in headers {
                request = request.header(k, v);
            }
            if !body.is_empty() {
                request = request.body(body.clone());
            }
            let result = transport::send(
                &self.client,
                self.route.as_ref(),
                request.build()?,
                body.len() as u64,
                remaining,
                None,
            )
            .await;
            let pause = match &result {
                Ok(response)
                    if idempotent
                        && (response.status().is_server_error()
                            || response.status().as_u16() == 429) =>
                {
                    crate::storage::relay::sender::retry_after(response.headers())
                        .unwrap_or_default()
                }
                Err(e)
                    if (idempotent
                        || e.downcast_ref::<reqwest::Error>()
                            .is_some_and(|e| e.is_connect()))
                        && !crate::storage::relay::sender::tls_error(e.as_ref()) =>
                {
                    Duration::ZERO
                }
                _ => return result,
            }
            .max(Duration::from_millis(100 << attempt.min(5)));
            if attempt == retries
                || begin.elapsed().saturating_add(pause) >= self.options.retry_timeout
            {
                return result;
            }
            tokio::time::sleep(pause).await;
        }
        unreachable!()
    }
}

async fn bounded(response: reqwest::Response) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(part) = stream.next().await {
        let part = part.map_err(reqwest::Error::without_url)?;
        ensure!(bytes.len() + part.len() <= 65536, "S3 reply is too large");
        bytes.extend_from_slice(&part);
    }
    Ok(bytes)
}
