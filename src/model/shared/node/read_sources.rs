use super::node_requests::Connection;
use crate::{
    app::{Extent, StoredStream},
    model::{
        Error, Id,
        node_read::{Mapping, Segment, Source},
    },
};
use anyhow::{Context, Result, ensure};
use std::collections::HashMap;
use uuid::Uuid;

use crate::{content::codec::Chunk, model::FragmentSource};

#[derive(sqlx::FromRow)]
pub(in super::super) struct NodeReadChunk {
    #[sqlx(flatten)]
    pub chunk: Chunk,
    pub pack_id: Option<Id>,
}

#[derive(sqlx::FromRow)]
pub(in super::super) struct NodeReadFragment {
    pub id: Id,
    #[sqlx(flatten)]
    pub source: FragmentSource,
    pub node_id: Option<Uuid>,
}

#[derive(sqlx::FromRow)]
pub(in super::super) struct NodeReadRaw {
    #[sqlx(flatten)]
    pub range: crate::model::raw::RawRange,
    pub node_id: Option<Uuid>,
}

#[derive(Default)]
pub(in super::super) struct Sources {
    raw: HashMap<Id, Vec<super::NodeReadRaw>>,
    extents: HashMap<Id, Vec<Extent>>,
    chunks: HashMap<Id, super::NodeReadChunk>,
    encodings: HashMap<Id, crate::content::codec::Chunk>,
    packs: HashMap<Id, crate::content::pack::Pack>,
    members: HashMap<Id, crate::content::pack::frame::Entry>,
    pending: HashMap<Id, (Uuid, Option<Uuid>)>,
    fragments: HashMap<Id, super::NodeReadFragment>,
}

impl Sources {
    pub(in super::super) async fn load(
        db: &mut Connection,
        raw: Vec<(Id, super::NodeReadRaw)>,
        extents: Vec<Extent>,
    ) -> Result<Self> {
        let mut raw_by_stream: HashMap<Id, Vec<super::NodeReadRaw>> = HashMap::new();
        for (id, row) in raw {
            raw_by_stream.entry(id).or_default().push(row);
        }
        if extents.is_empty() {
            return Ok(Self {
                raw: raw_by_stream,
                ..Self::default()
            });
        }
        let ids: Vec<_> = extents.iter().filter_map(|row| row.chunk_id).collect();
        let chunks: HashMap<_, _> = super::node_read_chunks(&ids)
            .fetch_all(&mut *db)
            .await?
            .into_iter()
            .map(|row| (row.chunk.id, row))
            .collect();
        let encodings: HashMap<_, _> = super::node_read_encodings(&ids)
            .fetch_all(&mut *db)
            .await?
            .into_iter()
            .map(|chunk| (chunk.id, chunk))
            .collect();
        let pack_ids: Vec<_> = chunks
            .values()
            .filter(|row| !encodings.contains_key(&row.chunk.id))
            .filter_map(|row| row.pack_id)
            .collect();
        let packs: HashMap<_, _> = if pack_ids.is_empty() {
            HashMap::new()
        } else {
            super::node_read_packs(&pack_ids)
                .fetch_all(&mut *db)
                .await?
                .into_iter()
                .map(|pack| (pack.id, pack))
                .collect()
        };
        let members = if packs.is_empty() {
            HashMap::new()
        } else {
            super::node_pack_members(&ids)
                .fetch_all(&mut *db)
                .await?
                .into_iter()
                .map(crate::model::physical::PackMemberRow::entry)
                .collect::<Result<HashMap<_, _>>>()?
        };
        let local_ids: Vec<_> = chunks
            .values()
            .filter(|row| {
                !encodings.contains_key(&row.chunk.id)
                    && row.pack_id.is_none_or(|id| !packs.contains_key(&id))
            })
            .map(|row| row.chunk.id)
            .collect();
        let pending: HashMap<_, _> = if local_ids.is_empty() {
            HashMap::new()
        } else {
            super::node_read_pending(&local_ids)
                .fetch_all(&mut *db)
                .await?
                .into_iter()
                .filter_map(|(id, owner, key)| {
                    let file = match key {
                        Some(key) => Some(crate::storage::parse_upload_cache_name(&key)?),
                        None => None,
                    };
                    Some((id, (owner?, file)))
                })
                .collect()
        };
        let fragment_ids: Vec<_> = extents.iter().filter_map(|row| row.fragment_id).collect();
        let fragments: HashMap<_, _> = if fragment_ids.is_empty() {
            HashMap::new()
        } else {
            super::node_read_fragments(&fragment_ids)
                .fetch_all(&mut *db)
                .await?
                .into_iter()
                .map(|row| (row.id, row))
                .collect()
        };

        let mut by_stream: HashMap<Id, Vec<Extent>> = HashMap::new();
        for row in extents {
            by_stream.entry(row.stream_id).or_default().push(row);
        }
        Ok(Self {
            raw: raw_by_stream,
            extents: by_stream,
            chunks,
            encodings,
            members,
            packs,
            pending,
            fragments,
        })
    }

    pub(in super::super) fn mapping(
        &self,
        node: Uuid,
        stream: &StoredStream,
        start: i64,
        end: i64,
        local_journal: bool,
    ) -> Result<Mapping> {
        let mut segments = Vec::new();
        if stream.payload_type == "raw" {
            for row in self.raw.get(&stream.id).into_iter().flatten() {
                row.range.validate()?;
                ensure!(
                    (!row.range.source.pending_upload
                        && (row.range.source.medium == "shared"
                            || local_journal && row.range.source.medium == "local"))
                        || (row.range.source.pending_upload
                            && row.node_id.is_some()
                            && (!local_journal || row.node_id == Some(node))),
                    Error::SourceUnavailable
                );
                segments.push(Segment {
                    page_revision: None,
                    offset: row.range.offset_bytes,
                    length: row.range.length,
                    source_offset: row.range.source_offset,
                    source: Source::Raw {
                        owner: row.node_id.filter(|_| row.range.source.pending_upload),
                        source: row.range.source.clone(),
                    },
                });
            }
        } else {
            ensure!(stream.payload_type == "chunks", Error::SourceUnavailable);
            for row in self.extents.get(&stream.id).into_iter().flatten() {
                let source = if let Some(id) = row.chunk_id {
                    let chunk = self.chunks.get(&id).ok_or(Error::SourceUnavailable)?;
                    ensure!(
                        i64::from(row.source_offset) + i64::from(row.length)
                            <= i64::from(chunk.chunk.raw_size),
                        Error::SourceUnavailable
                    );
                    if let Some(chunk) = self.encodings.get(&id) {
                        Source::Chunk {
                            chunk: chunk.clone(),
                        }
                    } else if let Some(pack) = chunk.pack_id.and_then(|id| self.packs.get(&id)) {
                        let mut member = self
                            .members
                            .get(&id)
                            .ok_or(Error::SourceUnavailable)?
                            .clone();
                        pack.resolve_entry(&mut member)?;
                        let mut physical = chunk.chunk.clone();
                        ensure!(
                            member.uuid == physical.uuid
                                && member.hash.as_slice() == physical.hash
                                && member.raw_size == physical.raw_size,
                            Error::SourceUnavailable
                        );
                        member.position.encoding.apply(&mut physical)?;
                        physical.encoding_id = member.position.encoding.location_id.into();
                        member.position.range(
                            physical.raw_size,
                            u64::try_from(pack.stored_size.ok_or(Error::SourceUnavailable)?)?,
                            pack.member_count,
                        )?;
                        let mut location = pack.clone();
                        location.tier_index = None;
                        Source::Pack {
                            pack: location,
                            chunk: physical,
                            ordinal: member.position.ordinal,
                            offset: member.position.offset,
                        }
                    } else if let Some((owner, file)) = self
                        .pending
                        .get(&id)
                        .copied()
                        .filter(|(owner, _)| !local_journal || *owner == node)
                    {
                        let mut physical = chunk.chunk.clone();
                        if let Some(file) = file {
                            physical.location_id = file;
                        }
                        Source::Local {
                            node: owner,
                            chunk: physical,
                        }
                    } else {
                        return Err(Error::SourceUnavailable.into());
                    }
                } else {
                    let Some(id) = row.fragment_id else {
                        return Err(Error::SourceUnavailable.into());
                    };
                    let fragment = self.fragments.get(&id).ok_or(Error::SourceUnavailable)?;
                    ensure!(
                        row.source_offset >= 0
                            && row.source_offset + row.length <= fragment.source.size,
                        Error::SourceUnavailable
                    );
                    if let (Some(storage), Some(key)) = (
                        fragment.source.staging_storage_id,
                        &fragment.source.staging_object_key,
                    ) {
                        Source::Staged {
                            fragment: fragment.source.location_id,
                            storage,
                            key: key.clone(),
                            size: i64::from(fragment.source.size),
                            hash: fragment.source.hash.clone(),
                        }
                    } else {
                        let owner = fragment
                            .node_id
                            .filter(|owner| !local_journal || *owner == node)
                            .ok_or(Error::SourceUnavailable)?;
                        Source::Fragment {
                            node: owner,
                            source: fragment.source.clone(),
                        }
                    }
                };
                segments.push(Segment {
                    page_revision: None,
                    offset: row.offset_bytes,
                    length: i64::from(row.length),
                    source_offset: i64::from(row.source_offset),
                    source,
                });
            }
        }
        let mut position = start;
        for segment in &mut segments {
            let source_end = segment
                .offset
                .checked_add(segment.length)
                .context("read extent overflow")?;
            ensure!(
                segment.offset <= position && source_end > position,
                Error::SourceUnavailable
            );
            segment.source_offset += position - segment.offset;
            segment.offset = position;
            segment.length = source_end.min(end) - position;
            position += segment.length;
        }
        ensure!(
            position > start && position <= end,
            Error::SourceUnavailable
        );
        Ok(Mapping {
            stream: stream.id,
            revision: stream.payload_revision,
            start,
            end: position,
            segments,
        })
    }
}
