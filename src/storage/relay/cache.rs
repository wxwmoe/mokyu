use super::{Operation, Record};
use crate::{
    model::{Error, Id, raw::RawSource},
    storage::{
        location::Layout,
        profile::{ReadCache, StorageProfile},
    },
};
use anyhow::{Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};
use uuid::Uuid;

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Reference {
    Pending(Id),
    Write(Uuid),
}

pub(crate) struct Context {
    pub storage: Uuid,
    pub address: Uuid,
    pub reader_hint: Option<Uuid>,
    pub reference: Reference,
}
impl Context {
    pub(crate) fn pending(source: &RawSource) -> Self {
        Self {
            storage: source.storage_id,
            address: source.address(),
            reader_hint: Some(source.location_id),
            reference: Reference::Pending(source.id),
        }
    }
    pub(crate) fn writing(storage: Uuid, address: Uuid, operation: Uuid) -> Self {
        Self {
            storage,
            address,
            reader_hint: None,
            reference: Reference::Write(operation),
        }
    }
}
tokio::task_local! { pub(crate) static SOURCE: Context; }

// A read is only a hint. The receiver must pin all bytes needed by the signed request.
#[derive(Default)]
pub(crate) struct Readers(Mutex<HashMap<Uuid, Vec<(Uuid, Instant)>>>);

impl Readers {
    const TTL: Duration = Duration::from_secs(600);

    pub(crate) fn saw(&self, source: Uuid, node: Uuid) {
        let mut readers = self.0.lock().unwrap();
        if readers.len() >= 4096 && !readers.contains_key(&source) {
            readers.retain(|_, nodes| nodes.last().is_some_and(|(_, at)| at.elapsed() < Self::TTL));
            if readers.len() >= 4096 {
                return;
            }
        }
        let nodes = readers.entry(source).or_default();
        nodes.retain(|(id, at)| *id != node && at.elapsed() < Self::TTL);
        if nodes.len() == 4 {
            nodes.remove(0);
        }
        nodes.push((node, Instant::now()));
    }

    pub(crate) fn get(&self, source: Uuid) -> Vec<Uuid> {
        self.0
            .lock()
            .unwrap()
            .get(&source)
            .into_iter()
            .flatten()
            .rev()
            .filter(|(_, at)| at.elapsed() < Self::TTL)
            .map(|(node, _)| *node)
            .collect()
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub reference: Reference,
    pub preferred: Vec<Uuid>,
    pub only: bool,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Source {
    pub raw: RawSource,
    pub policy: ReadCache,
    pub start: u64,
    pub md5: [u8; 16],
}

impl Source {
    pub(super) async fn body(
        &self,
        mut file: crate::storage::raw::RawFile,
        length: u64,
    ) -> Result<axum::body::Body> {
        use md5::{Digest, Md5};
        let mut left = length;
        let mut hash = Md5::new();
        let mut data = vec![0; 256 * 1024];
        file.seek(std::io::SeekFrom::Start(self.start)).await?;
        while left > 0 {
            let n = left.min(data.len() as u64) as usize;
            file.read_exact(&mut data[..n]).await?;
            hash.update(&data[..n]);
            left -= n as u64;
        }
        ensure!(
            <[u8; 16]>::from(hash.finalize()) == self.md5,
            "cached upload checksum differs"
        );
        file.seek(std::io::SeekFrom::Start(self.start)).await?;
        let stream =
            futures_util::stream::try_unfold((file, length), |(mut file, left)| async move {
                if left == 0 {
                    return Ok::<_, anyhow::Error>(None);
                }
                let n = left.min(256 * 1024) as usize;
                let mut buf = vec![0; n];
                file.read_exact(&mut buf).await?;
                Ok(Some((bytes::Bytes::from(buf), (file, left - n as u64))))
            });
        Ok(axum::body::Body::from_stream(stream))
    }

    pub(super) fn checked(
        raw: RawSource,
        profile: &StorageProfile,
        op: &Operation,
        record: &Record,
    ) -> Result<Self> {
        let pending = matches!(
            op.cache.as_ref().map(|hint| hint.reference),
            Some(Reference::Pending(_))
        );
        if pending {
            raw.validate()?;
            ensure!(
                raw.pending_upload && raw.medium == "local",
                Error::NodeAuthentication
            );
        } else {
            ensure!(
                !raw.pending_upload && raw.medium == "shared" && raw.quarantine_code.is_none(),
                Error::NodeAuthentication
            );
        }
        let size = u64::try_from(raw.size)?;
        let url = reqwest::Url::parse(&op.url)?;
        let path = object_store::path::Path::from_url_path(url.path())?;
        ensure!(
            op.method == "PUT"
                && raw.storage_id == record.id
                && path
                    .as_ref()
                    .ends_with(&format!("/{}", Layout::S3.object(raw.address()))),
            Error::NodeAuthentication
        );
        let md5: [u8; 16] = STANDARD
            .decode(
                op.headers
                    .get("content-md5")
                    .ok_or(Error::NodeAuthentication)?,
            )?
            .try_into()
            .map_err(|_| Error::NodeAuthentication)?;
        let start = if let Some((_, number)) = url.query_pairs().find(|(k, _)| k == "partNumber") {
            ensure!(pending, Error::NodeAuthentication);
            let width = crate::storage::resume::width(size);
            let part: u64 = number.parse()?;
            ensure!(
                (1..=size.div_ceil(width)).contains(&part),
                Error::NodeAuthentication
            );
            let start = (part - 1) * width;
            ensure!(
                op.bytes == width.min(size - start)
                    && op.headers.contains_key("x-amz-checksum-sha256"),
                Error::NodeAuthentication
            );
            start
        } else {
            ensure!(
                op.bytes == size && raw.digest.as_deref() == Some(md5.as_slice()),
                Error::NodeAuthentication
            );
            0
        };
        Ok(Self {
            raw,
            policy: ReadCache::from_profile(profile)?,
            start,
            md5,
        })
    }
}
