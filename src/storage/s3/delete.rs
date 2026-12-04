use super::{SignedUrlOptions, Streaming};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::StreamExt;
use md5::{Digest, Md5};
use object_store::path::Path;
use reqwest::{Method, StatusCode};
use std::{collections::BTreeMap, time::Duration};

pub(crate) const BATCH: usize = 128;

impl Streaming {
    pub(crate) async fn delete_files(
        &self,
        paths: &[Path],
        check: impl Fn() -> Result<()>,
    ) -> Result<Vec<bool>> {
        ensure!(
            !paths.is_empty() && paths.len() <= BATCH,
            "invalid delete batch"
        );
        let keys: Vec<_> = paths
            .iter()
            .map(|path| {
                if self.prefix.as_ref().is_empty() {
                    path.to_string()
                } else {
                    format!("{}/{path}", self.prefix)
                }
            })
            .collect();
        let mut body = Vec::new();
        s3s::xml::Serializer::new(&mut body).element("Delete", |xml| {
            for key in &keys {
                xml.element("Object", |xml| xml.content("Key", key))?;
            }
            xml.content("Quiet", &false)
        })?;
        let md5 = STANDARD.encode(Md5::digest(&body));
        let options = SignedUrlOptions::default()
            .with_query([("delete", String::new())])
            .with_signed_header("content-md5".parse()?, md5.parse()?);
        let url = self
            .bucket_signer
            .signed_url_opts(
                Method::POST,
                &Path::from(""),
                Duration::from_secs(3600),
                &options,
            )
            .await?;
        check()?;
        let response = self
            .control_call(
                Method::POST,
                url,
                &[("content-md5", &md5), ("content-type", "application/xml")],
                body.into(),
                true,
            )
            .await?;
        if matches!(
            response.status(),
            StatusCode::NOT_IMPLEMENTED
                | StatusCode::METHOD_NOT_ALLOWED
                | StatusCode::BAD_REQUEST
                | StatusCode::FORBIDDEN
        ) {
            let mut results = Vec::with_capacity(paths.len());
            for path in paths {
                check()?;
                let url = self
                    .signer
                    .signed_url(Method::DELETE, path, Duration::from_secs(3600))
                    .await?;
                let result = self
                    .control_call(Method::DELETE, url, &[], Bytes::new(), true)
                    .await;
                results.push(
                    result.is_ok_and(|r| {
                        r.status().is_success() || r.status() == StatusCode::NOT_FOUND
                    }),
                );
            }
            return Ok(results);
        }
        ensure!(
            response.status().is_success(),
            "S3 batch delete returned {}",
            response.status()
        );
        let mut bytes = Vec::new();
        let mut body = response.bytes_stream();
        while let Some(part) = body.next().await {
            let part = part.map_err(reqwest::Error::without_url)?;
            ensure!(
                bytes.len() + part.len() <= 1024 * 1024,
                "S3 delete receipt too large"
            );
            bytes.extend_from_slice(&part);
        }
        receipts(&keys, &bytes)
    }
}

fn receipts(keys: &[String], body: &[u8]) -> Result<Vec<bool>> {
    let mut entries = BTreeMap::new();
    let mut xml = s3s::xml::Deserializer::new(body);
    xml.named_element("DeleteResult", |xml| {
        xml.for_each_element(|xml, tag| {
            if !matches!(tag, b"Deleted" | b"Error") {
                return Err(s3s::xml::DeError::UnexpectedTagName);
            }
            let mut key = None;
            xml.for_each_element(|xml, field| {
                let text: String = xml.content()?;
                if field == b"Key" && key.replace(text).is_some() {
                    return Err(s3s::xml::DeError::UnexpectedTagName);
                }
                Ok(())
            })?;
            if let Some(key) = key {
                let ok = tag == b"Deleted";
                entries
                    .entry(key)
                    .and_modify(|old| *old = false)
                    .or_insert(ok);
            }
            Ok(())
        })
    })?;
    xml.expect_eof().context("invalid S3 delete receipt")?;
    Ok(keys
        .iter()
        .map(|key| entries.get(key) == Some(&true))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn require_a_positive_receipt_for_each_key() -> Result<()> {
        let keys = ["a", "b", "c", "d"].map(str::to_owned);
        let body = b"<DeleteResult><Deleted><Key>d</Key></Deleted><Error><Key>b</Key><Code>AccessDenied</Code></Error><Deleted><Key>a</Key></Deleted><Error><Key>a</Key></Error></DeleteResult>";
        assert_eq!(receipts(&keys, body)?, [false, false, false, true]);
        assert!(receipts(&keys, &body[..body.len() - 3]).is_err());
        Ok(())
    }
}
