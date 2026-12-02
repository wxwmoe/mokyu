use super::{raw_request::file_range, s3::Streaming};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use md5::{Digest, Md5};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::{collections::BTreeMap, io::ErrorKind, path::Path};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use uuid::Uuid;

const PART: u64 = 32 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case", deny_unknown_fields)]
enum Entry {
    Source {
        storage: Uuid,
        location: Uuid,
        bytes: u64,
        md5: String,
        width: u64,
        operation: Uuid,
    },
    Creating,
    Open {
        upload: String,
    },
    Receipt {
        part: u16,
        bytes: u64,
        sha256: String,
        etag: String,
    },
}

struct Journal {
    file: Option<tokio::fs::File>,
    operation: Uuid,
    creating: bool,
    upload: Option<String>,
    parts: BTreeMap<u16, (u64, String, String)>,
}

impl Journal {
    async fn append(&mut self, entry: &Entry) -> Result<()> {
        let mut data = serde_json::to_vec(entry)?;
        ensure!(data.len() <= 8192, "S3 receipt exceeds the journal limit");
        data.push(b'\n');
        if let Some(file) = &mut self.file {
            file.write_all(&data).await?;
            file.sync_data().await?;
        }
        Ok(())
    }

    async fn load(
        path: &Path,
        storage: Uuid,
        location: Uuid,
        bytes: u64,
        digest: &[u8; 16],
        width: u64,
    ) -> Result<Self> {
        let journal = path.with_extension("upload");
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&journal)?;
        fs2::FileExt::try_lock_exclusive(&file).context("S3 upload is already active")?;
        let mut file = tokio::fs::File::from_std(file);
        ensure!(
            file.metadata().await?.len() <= 64 * 1024 * 1024,
            "S3 receipt journal is too large"
        );
        let mut data = Vec::new();
        file.read_to_end(&mut data).await?;
        let good = data.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
        if good != data.len() {
            file.set_len(good as u64).await?;
            data.truncate(good);
        }
        file.seek(std::io::SeekFrom::End(0)).await?;
        let mut state = Self {
            file: Some(file),
            operation: Uuid::new_v4(),
            creating: false,
            upload: None,
            parts: Default::default(),
        };
        if data.is_empty() {
            state
                .append(&Entry::Source {
                    storage,
                    location,
                    bytes,
                    md5: hex::encode(digest),
                    width,
                    operation: state.operation,
                })
                .await?;
            tokio::fs::File::open(
                journal
                    .parent()
                    .context("S3 receipt directory is missing")?,
            )
            .await?
            .sync_all()
            .await?;
        } else {
            for (index, line) in data[..data.len() - 1].split(|b| *b == b'\n').enumerate() {
                match serde_json::from_slice::<Entry>(line)? {
                    Entry::Source {
                        storage: s,
                        location: l,
                        bytes: b,
                        md5,
                        width: w,
                        operation,
                    } if index == 0
                        && s == storage
                        && l == location
                        && b == bytes
                        && w == width
                        && md5 == hex::encode(digest) =>
                    {
                        state.operation = operation
                    }
                    Entry::Creating if index > 0 => {
                        state.creating = true;
                        state.upload = None;
                        state.parts.clear();
                    }
                    Entry::Open { upload }
                        if index > 0 && !upload.is_empty() && upload.len() <= 2048 =>
                    {
                        state.creating = false;
                        state.upload = Some(upload);
                        state.parts.clear();
                    }
                    Entry::Receipt {
                        part,
                        bytes,
                        sha256,
                        etag,
                    } if state.upload.is_some()
                        && (1..=10000).contains(&part)
                        && !etag.is_empty() =>
                    {
                        state.parts.insert(part, (bytes, sha256, etag));
                    }
                    _ => anyhow::bail!("S3 receipt belongs to another upload"),
                }
            }
        }
        Ok(state)
    }
}

pub(crate) async fn forget(path: &Path) -> std::io::Result<()> {
    match tokio::fs::remove_file(path.with_extension("upload")).await {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

pub(crate) fn needed(size: u64) -> bool {
    size > PART
}

pub(crate) fn width(bytes: u64) -> u64 {
    PART.max(bytes.div_ceil(10000).next_multiple_of(1024 * 1024))
}

pub(crate) async fn flush(
    s3: &Streaming,
    source: &Path,
    storage: Uuid,
    location: Uuid,
    bytes: u64,
    md5: &[u8; 16],
    hash: Option<&[u8; 32]>,
) -> Result<()> {
    flush_with(s3, source, storage, location, bytes, md5, hash, None)
        .await
        .map(|_| ())
}

use crate::model::node_work::{UploadCheckpoint, UploadProgress};
pub(crate) struct Coordinator<'a> {
    pub node: &'a crate::node::NodeContext,
    pub run: &'a crate::rpc::wire::Run,
    pub work: Uuid,
    pub task: Uuid,
    pub state: Option<UploadCheckpoint>,
}

impl Coordinator<'_> {
    async fn record(&mut self, next: UploadCheckpoint) -> Result<bool> {
        if self.state.as_ref() == Some(&next) {
            return Ok(false);
        }
        self.checkpoint(next, self.node.stopping()).await
    }

    async fn checkpoint(&mut self, next: UploadCheckpoint, leaving: bool) -> Result<bool> {
        let progress = UploadProgress {
            task: self.task,
            previous: self.state.clone(),
            next: next.clone(),
            leaving,
        };
        let reply = self
            .node
            .client
            .checkpoint_upload(crate::rpc::wire::TransferCheckpointRequest {
                run: Some(self.run.clone()),
                operation_id: self.work.to_string(),
                progress_json: serde_json::to_vec(&progress)?,
            })
            .await?;
        self.state = Some(next);
        Ok(reply.handoff)
    }
}

// Bind opaque provider ETags to the order and size of the parts already acknowledged.
fn receipt(previous: &[u8; 32], number: u16, bytes: u64, sha256: &str, etag: &str) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(previous);
    hash.update(&number.to_be_bytes());
    hash.update(&bytes.to_be_bytes());
    hash.update(sha256.as_bytes());
    hash.update(etag.as_bytes());
    *hash.finalize().as_bytes()
}

pub(crate) async fn flush_with(
    s3: &Streaming,
    source: &Path,
    storage: Uuid,
    location: Uuid,
    bytes: u64,
    md5: &[u8; 16],
    hash: Option<&[u8; 32]>,
    mut coordinator: Option<Coordinator<'_>>,
) -> Result<bool> {
    super::raw::remote_size(bytes)?;
    let width = width(bytes);
    let key = super::raw::remote_path(location);
    let mut journal = if let Some(owner) = &mut coordinator {
        let prior = owner.state.clone();
        let state = prior.clone().unwrap_or_else(|| UploadCheckpoint {
            operation: Uuid::new_v4(),
            upload: None,
            confirmed: 0,
            receipts: [0; 32],
        });
        owner.record(state.clone()).await?;
        Journal {
            file: None,
            operation: state.operation,
            creating: prior.is_some() && state.upload.is_none(),
            upload: state.upload,
            parts: BTreeMap::new(),
        }
    } else {
        Journal::load(source, storage, location, bytes, md5, width).await?
    };
    let mut remote = BTreeMap::new();
    if let Some(upload) = &journal.upload {
        let mut after = 0;
        loop {
            let Some(page) = s3.parts(&key, upload, after).await? else {
                ensure!(after == 0, "S3 upload disappeared during listing");
                if s3.confirm_sealed(&key, journal.operation, bytes).await? {
                    return Ok(true);
                }
                journal.upload = None;
                journal.parts.clear();
                break;
            };
            for item in page.items {
                let n = item.number;
                ensure!(
                    remote
                        .insert(n, (item, page.sha256.get(&n).cloned()))
                        .is_none(),
                    "duplicate S3 part"
                );
            }
            match page.next {
                Some(next) => {
                    ensure!(next > after, "S3 listing did not advance");
                    after = next
                }
                None => break,
            }
        }
    }
    if journal.upload.is_none() {
        // A lost Create reply leaves no ID, but this pinned physical key has only one writer.
        if journal.creating {
            if s3.confirm_sealed(&key, journal.operation, bytes).await? {
                return Ok(true);
            }
            let (stale, more) = s3.pending_multipart(&key).await?;
            for upload in stale {
                s3.abort_sealed(&key, &upload).await?;
            }
            ensure!(!more, "more abandoned uploads remain for this source");
        }
        if let Some(owner) = &mut coordinator {
            owner
                .record(UploadCheckpoint {
                    operation: journal.operation,
                    upload: None,
                    confirmed: 0,
                    receipts: [0; 32],
                })
                .await?;
        }
        journal.append(&Entry::Creating).await?;
        let upload = s3.create_sealed(&key, journal.operation).await?;
        journal
            .append(&Entry::Open {
                upload: upload.clone(),
            })
            .await?;
        if let Some(owner) = &mut coordinator {
            owner
                .record(UploadCheckpoint {
                    operation: journal.operation,
                    upload: Some(upload.clone()),
                    confirmed: 0,
                    receipts: [0; 32],
                })
                .await?;
        }
        journal.upload = Some(upload);
    }
    let upload = journal.upload.clone().unwrap();
    let mut source_file = tokio::fs::File::open(source).await?;
    ensure!(
        source_file.metadata().await?.len() == bytes,
        crate::content::codec::IntegrityError::Length
    );
    let mut buffer = vec![0u8; 256 * 1024];
    let mut trusted = 0;
    let mut chain = [0; 32];
    let mut whole = Md5::new();
    let mut content = hash.map(|_| blake3::Hasher::new());
    let mut done = Vec::new();
    if let Some(state) = coordinator.as_ref().and_then(|owner| owner.state.as_ref()) {
        for number in 1..=state.confirmed {
            let Some((part, _)) = remote.get(&number) else {
                break;
            };
            let length = width.min(bytes - (u64::from(number) - 1) * width);
            if part.size != length {
                break;
            }
            let mut sha = Sha256::new();
            let mut left = length;
            while left > 0 {
                let n = left.min(buffer.len() as u64) as usize;
                source_file.read_exact(&mut buffer[..n]).await?;
                sha.update(&buffer[..n]);
                whole.update(&buffer[..n]);
                if let Some(content) = &mut content {
                    content.update(&buffer[..n]);
                }
                left -= n as u64;
            }
            chain = receipt(
                &chain,
                number,
                length,
                &STANDARD.encode(sha.finalize()),
                &part.etag,
            );
            done.push((i32::from(number), part.etag.clone()));
            if number == state.confirmed && chain == state.receipts {
                trusted = number;
            }
        }
        if trusted != state.confirmed {
            source_file.rewind().await?;
            done.clear();
            chain = [0; 32];
            whole = Md5::new();
            content = hash.map(|_| blake3::Hasher::new());
        }
    }
    for index in u64::from(trusted)..bytes.div_ceil(width) {
        let number = (index + 1) as u16;
        let start = index * width;
        let length = width.min(bytes - start);
        let mut left = length;
        let mut sha = Sha256::new();
        let mut part_md5 = Md5::new();
        while left > 0 {
            let n = buffer.len().min(left as usize);
            source_file.read_exact(&mut buffer[..n]).await?;
            if let Some(content) = &mut content {
                content.update(&buffer[..n]);
            }
            whole.update(&buffer[..n]);
            sha.update(&buffer[..n]);
            part_md5.update(&buffer[..n]);
            left -= n as u64;
        }
        let sha = STANDARD.encode(sha.finalize());
        let part_md5: [u8; 16] = part_md5.finalize().into();
        let recorded = journal.parts.get(&number);
        let verified = remote
            .get(&number)
            .filter(|(part, checksum)| {
                part.size == length
                    && (checksum.as_ref() == Some(&sha)
                        || recorded.is_some_and(|(l, h, etag)| {
                            *l == length && *h == sha && *etag == part.etag
                        }))
            })
            .map(|(part, _)| part.etag.clone());
        let etag = if let Some(etag) = verified {
            etag
        } else {
            // Recheck only between acknowledged parts. An outstanding S3 write keeps its lease.
            if let Some(owner) = &mut coordinator
                && index > 0
                && owner.node.stopping()
                && let Some(state) = owner
                    .state
                    .as_ref()
                    .filter(|s| u64::from(s.confirmed) == index)
                && owner.checkpoint(state.clone(), true).await?
            {
                return Ok(false);
            }
            s3.checked_part(
                &key,
                &upload,
                index as usize,
                length,
                &part_md5,
                &sha,
                || file_range(source, bytes, start..start + length),
            )
            .await?
            .content_id
        };
        if journal.file.is_some()
            && recorded.is_none_or(|(l, h, e)| *l != length || *h != sha || *e != etag)
        {
            journal
                .append(&Entry::Receipt {
                    part: number,
                    bytes: length,
                    sha256: sha.clone(),
                    etag: etag.clone(),
                })
                .await?;
        }
        if let Some(owner) = &mut coordinator {
            chain = receipt(&chain, number, length, &sha, &etag);
            if owner.state.as_ref().is_none_or(|s| number >= s.confirmed) {
                let handoff = owner
                    .record(UploadCheckpoint {
                        operation: journal.operation,
                        upload: Some(upload.clone()),
                        confirmed: number,
                        receipts: chain,
                    })
                    .await?;
                #[cfg(feature = "fault-injection")]
                if number == 1 && trusted == 0 {
                    crate::faults::point("node-cache-after-part").await;
                }
                if handoff {
                    tracing::info!(target: "mokyu::s3::upload", %location, confirmed=number, "released multipart upload at part boundary");
                    return Ok(false);
                }
            }
        }
        done.push((i32::from(number), etag));
    }
    ensure!(
        whole.finalize().as_slice() == md5,
        crate::content::codec::IntegrityError::Hash
    );
    if let (Some(content), Some(hash)) = (content, hash) {
        ensure!(
            content.finalize().as_bytes() == hash,
            crate::content::codec::IntegrityError::Hash
        );
    }
    match s3.complete(&key, &upload, &done).await {
        Ok(true) => Ok(true),
        result => {
            if s3.confirm_sealed(&key, journal.operation, bytes).await? {
                Ok(true)
            } else {
                result?;
                anyhow::bail!("S3 multipart completion is unconfirmed")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receipt_binds_the_source_and_opaque_provider_result() {
        let base = receipt(&[0; 32], 1, 10, "first hash", "opaque");
        assert_ne!(base, receipt(&[0; 32], 1, 10, "another hash", "opaque"));
        assert_ne!(base, receipt(&[0; 32], 1, 10, "first hash", "another etag"));
        assert_ne!(
            receipt(&base, 2, 5, "last hash", "last etag"),
            receipt(&[0; 32], 2, 5, "last hash", "last etag")
        );
    }

    #[tokio::test]
    async fn durable_receipts_survive_a_torn_append_and_fence_other_uploads() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("pending");
        let storage = Uuid::new_v4();
        let address = Uuid::new_v4();
        let digest = [7; 16];
        let mut first = Journal::load(&path, storage, address, 1024, &digest, PART).await?;
        ensure!(
            Journal::load(&path, storage, address, 1024, &digest, PART)
                .await
                .is_err()
        );
        first
            .append(&Entry::Open {
                upload: "session-a".into(),
            })
            .await?;
        first
            .append(&Entry::Receipt {
                part: 2,
                bytes: 512,
                sha256: "digest".into(),
                etag: "opaque".into(),
            })
            .await?;
        let operation = first.operation;
        first
            .file
            .as_mut()
            .unwrap()
            .write_all(b"{\"event\":\"receipt\"")
            .await?;
        first.file.as_ref().unwrap().sync_data().await?;
        drop(first);
        let second = Journal::load(&path, storage, address, 1024, &digest, PART).await?;
        assert_eq!(second.operation, operation);
        assert_eq!(second.upload.as_deref(), Some("session-a"));
        assert_eq!(second.parts[&2].2, "opaque");
        drop(second);
        ensure!(
            Journal::load(&path, storage, Uuid::new_v4(), 1024, &digest, PART)
                .await
                .is_err()
        );
        forget(&path).await?;
        forget(&path).await?;
        Ok(())
    }
}
