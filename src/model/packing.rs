use crate::model::Id;
use crate::model::task::Execution;
use crate::{
    content::{codec::Chunk, pack::Pack},
    model::Mapping,
};
use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;
use uuid::Uuid;
pub(crate) struct PackOutput {
    pub(crate) entries: Vec<(Id, crate::content::pack::frame::Entry)>,
    pub(crate) chunks: Vec<Id>,
    pub(crate) pack: Option<Pack>,
    pub(crate) independent: Option<Chunk>,
}
impl PackOutput {
    pub(crate) fn size(&self) -> i64 {
        self.pack
            .as_ref()
            .and_then(|p| p.stored_size)
            .or_else(|| {
                self.independent.as_ref().and_then(|c| {
                    c.stored_size.map(|size| {
                        i64::from(size) + crate::content::codec::FILE_HEADER.len() as i64
                    })
                })
            })
            .unwrap_or(0)
    }
}

// lock_pack_layout returns rows in ascending chunk ID order on every backend.
// Keep the original order for the pack itself.
pub(crate) fn ordered_inputs(rows: &[Mapping]) -> (Vec<Id>, Vec<&Mapping>) {
    let mut ordered: Vec<_> = rows.iter().collect();
    ordered.sort_unstable_by_key(|row| row.chunk.id);
    let ids = ordered.iter().map(|row| row.chunk.id).collect();
    (ids, ordered)
}

pub(crate) fn removed_members(ids: &[Id], outputs: &[PackOutput]) -> Result<Vec<Id>> {
    let mut kept: Vec<_> = outputs
        .iter()
        .flat_map(|output| output.chunks.iter().copied())
        .collect();
    kept.sort_unstable();
    let mut kept = kept.into_iter().peekable();
    let mut removed = Vec::new();
    for &id in ids {
        if kept.next_if_eq(&id).is_none() {
            removed.push(id);
        }
    }
    // Unmatched output IDs are duplicates or did not belong to the inputs.
    anyhow::ensure!(
        !ids.is_empty() && ids.windows(2).all(|pair| pair[0] < pair[1]) && kept.next().is_none(),
        "invalid pack output members"
    );
    Ok(removed)
}

pub(crate) fn repack_decision(stream: Id, gain: i64, reason: &str, rows: &[Mapping]) -> Value {
    let estimated: i64 = rows
        .iter()
        .map(|m| i64::from(m.chunk.stored_size.unwrap_or(m.chunk.raw_size)))
        .sum();
    serde_json::json!({"stream_id":stream,"reason":reason,"estimated_payload_bytes":estimated,"estimated_saved_gets":gain})
}

pub(crate) struct PackCandidate {
    pub(crate) row: Mapping,
    pub(crate) eligible: bool,
    pub(crate) shared: bool,
}

pub(crate) fn select_members(
    rows: Vec<PackCandidate>,
    repack: bool,
    maximum: u64,
) -> (Vec<Mapping>, i64) {
    let mut selected = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    let mut bytes = 0;
    let mut cursor = -1;
    for candidate in rows {
        let row = candidate.row;
        let end = row.offset_bytes + i64::from(row.chunk.raw_size);
        if !candidate.eligible
            || (!repack && (row.pack_id.is_some() || candidate.shared))
            || !seen.insert(row.chunk.id)
        {
            cursor = end;
            continue;
        }
        if bytes + row.chunk.raw_size as u64 > maximum
            || selected.len() == crate::content::pack::MAX_MEMBERS
        {
            if selected.is_empty() {
                cursor = end;
                continue;
            }
            break;
        }
        bytes += row.chunk.raw_size as u64;
        cursor = end;
        selected.push(row);
    }
    (selected, cursor)
}

#[derive(sqlx::FromRow)]
pub(crate) struct ReadPlacement {
    pub(crate) offset_bytes: i64,
    pub(crate) length: i32,
    pub(crate) chunk_id: Id,
    pub(crate) pack_id: Option<Id>,
    pub(crate) physical_offset: Option<i64>,
    pub(crate) encoded_size: Option<i32>,
}

pub(crate) type ProposedRanges = std::collections::BTreeMap<Id, std::ops::Range<u64>>;

pub(crate) fn proposed_ranges(
    rows: &[ReadPlacement],
    selected: &[Mapping],
) -> Option<ProposedRanges> {
    let lengths: std::collections::BTreeMap<_, _> = rows
        .iter()
        .filter_map(|r| Some((r.chunk_id, u64::try_from(r.encoded_size?).ok()?)))
        .collect();
    let mut offset = 8;
    selected
        .iter()
        .map(|member| {
            let length = *lengths.get(&member.chunk.id)?;
            let range = offset..offset + length;
            offset += length;
            Some((member.chunk.id, range))
        })
        .collect()
}

pub(crate) fn read_savings(rows: &[ReadPlacement], proposed: &ProposedRanges) -> Option<i64> {
    let mut old = Vec::new();
    let mut new = Vec::new();
    for row in rows {
        let length = u64::try_from(row.encoded_size?).ok()?;
        let place = if let Some(pack) = row.pack_id {
            let pos = u64::try_from(row.physical_offset?).ok()?;
            ((1, pack), pos..pos + length)
        } else {
            ((0, row.chunk_id), 0..length)
        };
        new.push(if let Some(range) = proposed.get(&row.chunk_id) {
            ((2, Id::default()), range.clone())
        } else {
            place.clone()
        });
        old.push(place);
    }
    let mut delta = 0i64;
    crate::storage::pack_ranges::runs(old, |_, _| delta += 1);
    crate::storage::pack_ranges::runs(new, |_, _| delta -= 1);
    Some(delta)
}

#[async_trait]
pub(crate) trait PackingStore: Send + Sync {
    async fn in_storage(&self, pack: Id, storage: Uuid) -> Result<bool>;

    async fn scoped_page(
        &self,
        principal: &Principal,
        scope: &ScopeQuery,
        after: Id,
        limit: i64,
        state: Option<&str>,
    ) -> Result<Vec<PackSummary>>;
    async fn scoped_detail(
        &self,
        principal: &Principal,
        scope: &ScopeQuery,
        id: Id,
        after: Id,
        limit: i64,
    ) -> Result<(PackSummary, Vec<PackMember>, bool)>;
    async fn scoped_objects(
        &self,
        principal: &Principal,
        scope: &ScopeQuery,
        id: Id,
        cursor: Option<(Uuid, String)>,
    ) -> Result<Vec<PackObject>>;

    async fn page(&self, after: Id, limit: i64) -> Result<Vec<Value>>;
    async fn detail(&self, id: Id) -> Result<(Value, Vec<Value>)>;
    async fn rewrite_counts(
        &self,
        storage: Uuid,
        algorithm: &str,
        key: Option<Uuid>,
    ) -> Result<(i64, i64)>;
    async fn start_rewrite(&self, job: &RewriteTask, node: Option<Uuid>) -> Result<(Uuid, bool)>;
    async fn rewrite_candidates(
        &self,
        after: Id,
        job: &RewriteTask,
    ) -> Result<(Option<Chunk>, Option<(Id, Id)>)>;
    async fn rewrite_pack_inputs(&self, pack: Id) -> Result<(Pack, Vec<Chunk>, Vec<Id>)>;
    async fn commit_rewrite_chunk(
        &self,
        task: Uuid,
        token: Uuid,
        source: &Chunk,
        physical: &Chunk,
    ) -> Result<()>;
    async fn commit_rewrite_pack(
        &self,
        task: Uuid,
        token: Uuid,
        old: &Pack,
        new: &Pack,
        current: &[Id],
        members: &[(Id, crate::content::pack::frame::Entry)],
        first: Id,
    ) -> Result<()>;
    async fn complete_rewrite(&self, task: Uuid, token: Uuid, after: Id) -> Result<()>;

    async fn pack_totals(&self) -> Result<Vec<Value>>;
    async fn unpack_totals(&self, pack: Option<Id>) -> Result<(i64, i64)>;
    async fn unpack_identity(&self, pack: Option<Id>) -> Result<(String, String)>;
    async fn preparing_packs(&self) -> Result<bool>;
    async fn ready_encoding(&self, chunk: Id) -> Result<Option<(Id, Uuid, i32)>>;
    async fn prepare_encoding(&self, physical: &Chunk, task: Execution) -> Result<Id>;
    async fn restore_encoding(&self, physical: &Chunk, task: Execution) -> Result<Id>;
    async fn encoding_metadata(&self, physical: &Chunk) -> Result<()>;
    async fn prepare_pack(
        &self,
        storage: Uuid,
        algorithm: &str,
        key: Option<Uuid>,
        bytes: i64,
        count: i32,
        task: Execution,
    ) -> Result<Pack>;
    async fn discard_pack(&self, pack: Id) -> Result<()>;
    async fn pack_metadata(&self, pack: &Pack) -> Result<()>;
    async fn pack_has_pending(&self, pack: Id) -> Result<bool>;
    async fn pack_layout(&self, pack: Id) -> Result<Vec<Mapping>>;
    async fn pack_has_writers(&self, pack: Id) -> Result<bool>;
    async fn pack_raw_size(&self, pack: Id) -> Result<i64>;
    async fn chunk_has_references(&self, chunk: Id) -> Result<bool>;
    async fn pack_stored_size(&self, pack: Id) -> Result<i64>;
    async fn pack_candidates(
        &self,
        stream: Id,
        offset: i64,
        cooldown: f64,
    ) -> Result<Vec<PackCandidate>>;
    async fn pack_member_count(&self, pack: Id) -> Result<i64>;
    async fn pack_stream_metadata(&self, stream: Id) -> Result<(Value, String)>;
    async fn physical_bytes(&self, ids: &[Id]) -> Result<i64>;
    async fn pause_pack_task(&self, task: Execution) -> Result<()>;
    async fn next_pack(
        &self,
        after: Id,
        pack: Option<Id>,
        upper: Option<DateTime<Utc>>,
        storage: Option<Uuid>,
    ) -> Result<Option<Id>>;
    async fn next_pack_stream(
        &self,
        after: Id,
        offset: i64,
        upper: DateTime<Utc>,
        storage: Option<Uuid>,
    ) -> Result<Option<Id>>;
    async fn reclaim_estimate(&self, pack: Id, groups: &[Vec<Mapping>]) -> Result<i64>;
    async fn note_repack_decision(&self, task: Execution, detail: Value) -> Result<()>;
    async fn repack_benefit(&self, stream: Id, rows: &[Mapping]) -> Result<i64>;
    async fn next_repack_stream(
        &self,
        task: Uuid,
        after: Id,
        offset: i64,
        upper: DateTime<Utc>,
        storage: Uuid,
    ) -> Result<Option<Id>>;
    async fn advance_pack_task(
        &self,
        task: Execution,
        next: &Option<String>,
        processed: i64,
    ) -> Result<()>;
    async fn next_pack_change(
        &self,
        cutoff: DateTime<Utc>,
        policy: &str,
        storage: Option<Uuid>,
    ) -> Result<Option<(Id, i64)>>;
    async fn finish_pack_change(&self, task: Execution, pack: Id, generation: i64) -> Result<()>;
    async fn next_pack_queue(
        &self,
        cutoff: DateTime<Utc>,
        policy: &str,
        storage: Option<Uuid>,
    ) -> Result<Option<(Id, i64, i64)>>;
    async fn stream_repack_after(&self, stream: Id, cooldown: f64)
    -> Result<Option<DateTime<Utc>>>;
    async fn defer_pack_queue(
        &self,
        task: Execution,
        stream: Id,
        generation: i64,
        later: DateTime<Utc>,
    ) -> Result<()>;
    async fn finish_pack_queue(&self, task: Execution, stream: Id, generation: i64) -> Result<()>;
    async fn advance_pack_queue(
        &self,
        task: Execution,
        stream: Id,
        generation: i64,
        cursor: i64,
    ) -> Result<()>;
    async fn pin_pack_inputs(&self, task: Execution, rows: &[Mapping]) -> Result<()>;

    async fn start_pack(&self, policy: &str, automatic: bool, node: Option<Uuid>) -> Result<Value>;
    async fn start_unpack(&self, pack: Option<Id>, all: bool, node: Option<Uuid>) -> Result<Value>;
    async fn insert_pack_members(
        &self,
        pack: Id,
        rows: &[Mapping],
        entries: &[(Id, crate::content::pack::frame::Entry)],
    ) -> Result<()>;
    async fn commit_pack_outputs(
        &self,
        task: Execution,
        rows: &[Mapping],
        outputs: &[PackOutput],
        split: bool,
        settings: &crate::content::pack::Config,
    ) -> Result<()>;
    async fn pack_dimensions(&self, pack: Id) -> Result<(i64, i64, i32)>;
}

#[derive(Clone, serde::Deserialize)]
pub(crate) struct RewriteTask {
    pub(crate) storage_id: Uuid,
    #[serde(default)]
    pub(crate) upper_chunk_id: Id,
    #[serde(default)]
    pub(crate) shard: i64,
    #[serde(default = "one_shard")]
    pub(crate) shards: i64,
    #[serde(default)]
    pub(crate) profile_revision: i64,
    pub(crate) target_key_id: Option<Uuid>,
    pub(crate) target_key: String,
    pub(crate) target_algorithm: String,
}

fn one_shard() -> i64 {
    1
}

#[derive(Serialize, Deserialize, ToSchema)]
pub(crate) struct PackSummary {
    pub(crate) id: String,
    #[serde(rename = "status")]
    pub(crate) state: String,
    pub(crate) compressed: bool,
    pub(crate) raw_size: Option<String>,
    pub(crate) stored_size: Option<String>,
    pub(crate) member_count: Option<i32>,
    pub(crate) created_at: DateTime<Utc>,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct PackMember {
    pub(crate) chunk_id: String,
    pub(crate) ordinal: Option<i32>,
    pub(crate) raw_size: Option<i32>,
    pub(crate) visible_bytes: String,
    pub(crate) current_source: bool,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct PackObject {
    pub(crate) bucket_id: Uuid,
    pub(crate) bucket_name: String,
    pub(crate) key: String,
    pub(crate) version: Id,
    pub(crate) size: String,
    pub(crate) content_type: String,
    pub(crate) public_read: bool,
}

use crate::{authorization::Principal, model::metrics::ScopeQuery};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pack_outputs_may_reorder_or_drop_members_once() -> Result<()> {
        let ids = [Id::Integer(1), Id::Integer(2), Id::Integer(3)];
        let output = |chunks| PackOutput {
            entries: Vec::new(),
            chunks,
            pack: None,
            independent: None,
        };
        assert_eq!(removed_members(&ids, &[])?, ids);
        assert_eq!(
            removed_members(&ids, &[output(vec![ids[2]]), output(vec![ids[0]])])?,
            [ids[1]]
        );
        assert!(removed_members(&ids, &[output(vec![ids[2], ids[0], ids[1]])])?.is_empty());
        assert!(removed_members(&ids, &[output(vec![ids[1]]), output(vec![ids[1]])]).is_err());
        assert!(removed_members(&ids, &[output(vec![Id::Integer(4)])]).is_err());
        assert!(removed_members(&[ids[0], ids[0]], &[]).is_err());
        assert!(removed_members(&[], &[]).is_err());
        Ok(())
    }
}
