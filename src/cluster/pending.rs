pub(crate) mod io;
use super::{
    NodeState,
    certificate::{self, Claims},
};
use crate::{
    content::codec::{Key, MAX},
    model::{
        Id,
        node_read::{self as read, Source},
    },
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::ops::Range;
use uuid::Uuid;

const DOMAIN: &[u8] = b"mokyu/node/pending-read/v1\0";
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum File {
    Chunk {
        id: Uuid,
        size: u64,
    },
    Raw {
        id: Uuid,
        size: u64,
        page: u64,
    },
    Fragment {
        id: Uuid,
        size: u64,
        candidate: Option<Uuid>,
        raw_part: Option<Uuid>,
        at: u64,
    },
}
impl File {
    pub fn id(&self) -> Uuid {
        match self {
            Self::Chunk { id, .. } | Self::Raw { id, .. } | Self::Fragment { id, .. } => *id,
        }
    }
    pub fn size(&self) -> u64 {
        match self {
            Self::Chunk { size, .. } | Self::Raw { size, .. } | Self::Fragment { size, .. } => {
                *size
            }
        }
    }
    pub fn from_source(source: &Source) -> Result<Option<(Uuid, Self)>> {
        Ok(match source {
            Source::Local { node, chunk } => Some((
                *node,
                Self::Chunk {
                    id: if chunk.location_id.is_nil() {
                        chunk.uuid
                    } else {
                        chunk.location_id
                    },
                    size: chunk.raw_size.try_into()?,
                },
            )),
            Source::Raw {
                owner: Some(node),
                source,
            } if source.pending_upload => Some((
                *node,
                Self::Raw {
                    id: source.location_id,
                    size: source.size.try_into()?,
                    page: source.page_size as u64,
                },
            )),
            Source::Fragment { node, source } => Some((*node, Self::fragment(source)?)),
            _ => None,
        })
    }
    pub fn fragment(f: &crate::model::FragmentSource) -> Result<Self> {
        Ok(Self::Fragment {
            id: f.location_id,
            size: f.size.try_into()?,
            candidate: f.file_id,
            raw_part: f.raw_source,
            at: f.file_offset.unwrap_or(0).try_into()?,
        })
    }
    pub fn scope(&self, range: Range<u64>) -> Result<Range<u64>> {
        ensure!(
            !self.id().is_nil() && range.start < range.end && range.end <= self.size(),
            "invalid pending source range"
        );
        Ok(match self {
            Self::Raw { size, page, .. } => {
                ensure!(
                    [262144, 1048576].contains(page),
                    "invalid source page length"
                );
                range.start / page * page..(range.end.div_ceil(*page) * page).min(*size)
            }
            _ => {
                ensure!(
                    self.size() <= MAX as u64,
                    "pending source exceeds chunk limit"
                );
                0..self.size()
            }
        })
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Grant {
    pub deployment: Uuid,
    pub reader: Uuid,
    pub generation: i64,
    pub holder: Uuid,
    pub lease: Uuid,
    pub window: Uuid,
    pub window_start: i64,
    pub stream: Id,
    pub revision: i64,
    pub file: File,
    pub range: Range<u64>,
    pub expires: i64,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Permit {
    pub grant: Grant,
    signature: String,
}
impl Permit {
    pub fn sign(grant: Grant, key: &Key) -> Result<Self> {
        let signer = certificate::signer(key, grant.deployment)?;
        Ok(Self {
            signature: certificate::sign(&signer, DOMAIN, &grant)?,
            grant,
        })
    }
    pub fn check(
        &self,
        authority: &str,
        peer: &Claims,
        local: &Claims,
        requested: &Range<u64>,
    ) -> Result<()> {
        let g = &self.grant;
        let now = chrono::Utc::now().timestamp();
        ensure!(
            peer.deployment_id == g.deployment
                && local.deployment_id == g.deployment
                && local.node_id == g.holder
                && peer.node_id == g.reader
                && peer.credential_generation == g.generation
                && !g.window.is_nil()
                && !g.lease.is_nil()
                && g.expires > now
                && g.expires <= now + read::READ_SECONDS + 5
                && requested.start >= g.range.start
                && requested.end <= g.range.end
                && requested.start < requested.end
                && requested.end - requested.start <= MAX as u64
                && g.range == g.file.scope(g.range.clone())?,
            "pending read authorization is invalid or expired"
        );
        if !matches!(g.file, File::Raw { .. }) {
            ensure!(
                requested == &g.range,
                "pending chunk must be verified as a whole"
            );
        }
        certificate::verify(authority, DOMAIN, g, &self.signature)
    }
}
pub(crate) fn estimate(map: &read::Mapping, reader: Uuid) -> usize {
    map.segments
        .iter()
        .filter(|s| match &s.source {
            Source::Local { node, .. } | Source::Fragment { node, .. } => *node != reader,
            Source::Raw { owner: Some(n), .. } => *n != reader,
            _ => false,
        })
        .count()
        * 800
}
pub(crate) fn issue(
    state: &NodeState,
    key: &Key,
    map: &read::Mapping,
    lease: Uuid,
    window: Uuid,
    lifetime: i64,
) -> Result<Vec<Vec<u8>>> {
    let mut permits = Vec::new();
    for segment in &map.segments {
        let Some((holder, file)) = File::from_source(&segment.source)? else {
            continue;
        };
        if holder == state.node_id {
            continue;
        }
        let start = u64::try_from(segment.source_offset)?;
        let range = file.scope(
            start
                ..start
                    .checked_add(segment.length.try_into()?)
                    .context("pending read overflow")?,
        )?;
        let grant = Grant {
            deployment: state.deployment_id,
            reader: state.node_id,
            generation: state.credential_generation,
            holder,
            lease,
            window,
            window_start: map.start,
            stream: map.stream,
            revision: map.revision,
            file,
            range,
            expires: chrono::Utc::now().timestamp()
                + lifetime.div_euclid(1000).min(read::READ_SECONDS),
        };
        permits.push(serde_json::to_vec(&Permit::sign(grant, key)?)?);
    }
    Ok(permits)
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Unavailable {
    pub window: Uuid,
}
impl std::fmt::Display for Unavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("pending source is temporarily unavailable")
    }
}
impl std::error::Error for Unavailable {}
pub(crate) fn unavailable_response() -> s3s::S3Error {
    let mut error = s3s::s3_error!(SlowDown, "pending source is temporarily unavailable");
    error.set_headers(
        [
            (
                hyper::header::RETRY_AFTER,
                hyper::header::HeaderValue::from_static("60"),
            ),
            (
                hyper::header::CACHE_CONTROL,
                hyper::header::HeaderValue::from_static("no-store"),
            ),
        ]
        .into_iter()
        .collect(),
    );
    error
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pending_ranges_bind_both_nodes_and_the_source_page_geometry() -> Result<()> {
        let key = Key::new("aes-256-gcm", [19; 32])?;
        let deployment = Uuid::new_v4();
        let reader = Claims {
            deployment_id: deployment,
            node_id: Uuid::new_v4(),
            role: "data".into(),
            credential_generation: 3,
            public_key: String::new(),
        };
        let local = Claims {
            node_id: Uuid::new_v4(),
            ..reader.clone()
        };
        let (authority, _) = certificate::Certificate::issue(&key, reader.clone())?;
        for page in [262144, 1048576] {
            let file = File::Raw {
                id: Uuid::new_v4(),
                size: 3 * page + 37,
                page,
            };
            let range = file.scope(3 * page + 1..3 * page + 17)?;
            assert_eq!(range, 3 * page..3 * page + 37);
            let permit = Permit::sign(
                Grant {
                    deployment,
                    reader: reader.node_id,
                    generation: 3,
                    holder: local.node_id,
                    lease: Uuid::new_v4(),
                    window: Uuid::new_v4(),
                    window_start: 0,
                    stream: 1i64.into(),
                    revision: 7,
                    file,
                    range: range.clone(),
                    expires: chrono::Utc::now().timestamp() + 30,
                },
                &key,
            )?;
            permit.check(&authority, &reader, &local, &range)?;
            assert!(
                permit
                    .check(&authority, &reader, &local, &(range.start - 1..range.end))
                    .is_err()
            );
            assert!(permit.check(&authority, &local, &reader, &range).is_err());
            assert!(
                permit
                    .check(
                        &authority,
                        &Claims {
                            credential_generation: 4,
                            ..reader.clone()
                        },
                        &local,
                        &range
                    )
                    .is_err()
            );
            let mut changed = permit.clone();
            changed.grant.revision += 1;
            assert!(changed.check(&authority, &reader, &local, &range).is_err());
            let mut expired = permit.grant;
            expired.expires = chrono::Utc::now().timestamp() - 1;
            assert!(
                Permit::sign(expired, &key)?
                    .check(&authority, &reader, &local, &range)
                    .is_err()
            );
        }
        Ok(())
    }
}
