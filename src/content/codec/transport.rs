use super::{Chunk, FILE_HEADER, KeySource};
use crate::{
    content::fragment::Header,
    rpc::transport::records::{Binding, Mark},
};
use anyhow::Result;
use bytes::Bytes;
use std::{
    collections::VecDeque,
    future::Future,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

#[derive(Clone)]
pub(crate) struct Evidence {
    source: Uuid,
    body: Bytes,
}

pub(crate) struct Encoded {
    pub bytes: Bytes,
    pub evidence: Option<Evidence>,
}

impl Encoded {
    fn authenticated(chunk: &Chunk, bytes: Bytes) -> Self {
        let evidence =
            (chunk.block_key_id.is_some() && chunk.algorithm != "none").then(|| Evidence {
                source: chunk.location_id,
                body: bytes.slice(FILE_HEADER.len()..),
            });
        Self { bytes, evidence }
    }

    pub(crate) fn seal(chunk: &Chunk, body: Vec<u8>, keys: &dyn KeySource) -> Result<Self> {
        Ok(Self::authenticated(
            chunk,
            Bytes::from(super::seal(chunk, body, keys)?),
        ))
    }

    pub(crate) fn encode(
        chunk: Chunk,
        raw: Vec<u8>,
        keys: &dyn KeySource,
        threshold: u8,
        compression: &crate::content::compression::Pool,
        compress: bool,
    ) -> Result<(Chunk, Self, Bytes)> {
        let (chunk, file, cache) =
            super::encode(chunk, raw, keys, threshold, compression, compress)?;
        let file = Self::authenticated(&chunk, Bytes::from(file));
        Ok((chunk, file, cache))
    }

    pub(crate) fn verify(
        chunk: &Chunk,
        file: Bytes,
        keys: &dyn KeySource,
        compression: &crate::content::compression::Pool,
    ) -> Result<Self> {
        super::decode_read(chunk, file.to_vec(), keys, 0, compression, true)?;
        Ok(Self::authenticated(chunk, file))
    }
}

#[derive(Clone, Default)]
pub(crate) struct Members(Arc<Mutex<VecDeque<Evidence>>>);

tokio::task_local! { static ACTIVE: Members; }

impl Members {
    pub(crate) fn retain(&self, evidence: Option<Evidence>) {
        if let Some(evidence) = evidence {
            let mut members = self.0.lock().unwrap();
            // A slow stream may fall back to AEAD once the producer moves on.
            if members.len() == 2 {
                members.pop_front();
            }
            members.push_back(evidence);
        }
    }

    pub(crate) async fn scope<T>(&self, future: impl Future<Output = T>) -> T {
        ACTIVE.scope(self.clone(), future).await
    }

    pub(crate) async fn single<T>(
        evidence: Option<Evidence>,
        future: impl Future<Output = T>,
    ) -> T {
        if evidence.is_none() {
            return future.await;
        }
        let members = Self::default();
        members.retain(evidence);
        members.scope(future).await
    }

    pub(crate) fn find(header: &Header, offset: u64, data: &[u8]) -> Option<Mark> {
        ACTIVE
            .try_with(|members| {
                // Both slices own or borrow immutable Bytes. Pointer overlap proves these are bytes of
                // the exact encoding retained by the encoder, including when erasure coding slices it.
                let start = data.as_ptr() as usize;
                let end = start.checked_add(data.len())?;
                let members = members.0.lock().unwrap();
                members.iter().find_map(|item| {
                    let base = item.body.as_ptr() as usize;
                    let low = start.max(base);
                    let high = end.min(base.checked_add(item.body.len())?);
                    if high <= low {
                        return None;
                    }
                    Some(Mark {
                        binding: Binding {
                            source: item.source,
                            operation: header.operation,
                            fragment: header.fragment,
                            revision: header.revision,
                            source_offset: (low - base) as u64,
                            fragment_offset: offset.checked_add((low - start) as u64)?,
                        },
                        from_end: end - low,
                        length: high - low,
                    })
                })
            })
            .ok()
            .flatten()
    }
}
