use super::{node_read, session::Run};
use anyhow::{Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use uuid::Uuid;

// A missing target refers to ordinary shared work.
pub(crate) type RecoveredTargets = BTreeSet<Option<Uuid>>;

pub(crate) const MAX_ITEMS: usize = 64;
pub(crate) const SCAN_ITEMS: usize = 32;
pub(crate) type Member = crate::content::pack::frame::Entry;

#[derive(Serialize, Deserialize)]
pub(crate) struct Materials {
    pub storage: node_read::Storage,
    #[serde(default)]
    pub additional: Vec<node_read::Storage>,
    pub keys: Vec<node_read::BlockKey>,
}

// These values are persisted in storages.gc_next_kind.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(i16)]
pub(crate) enum CollectionKind {
    Chunk,
    Pack,
    Raw,
    Staging,
    Native,
}

impl CollectionKind {
    const ALL: [Self; 5] = [
        Self::Chunk,
        Self::Pack,
        Self::Raw,
        Self::Staging,
        Self::Native,
    ];

    pub(crate) fn order(first: i16) -> impl Iterator<Item = Self> {
        let start = usize::try_from(first).unwrap_or_default() % Self::ALL.len();
        Self::ALL[start..]
            .iter()
            .chain(&Self::ALL[..start])
            .copied()
    }

    pub(crate) fn next(self) -> i16 {
        (self as i16 + 1) % Self::ALL.len() as i16
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Physical {
    Chunk,
    Pack,
    Raw { upload: Option<String> },
    Staging { key: String },
    Native { operation: Uuid },
}

impl Physical {
    pub(crate) fn packed(&self) -> bool {
        matches!(self, Self::Pack)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Deletion {
    pub source: Physical,
    pub identity: super::Id,
    pub location: Uuid,
    pub inspect_age: bool,
}

impl Deletion {
    pub(crate) fn gc_file(&self, storage: Uuid) -> Option<super::maintenance::GcFile<'_>> {
        use super::maintenance::GcFile;
        match &self.source {
            Physical::Chunk => Some(GcFile::Encoding(self.identity)),
            Physical::Pack => Some(GcFile::Pack(self.identity)),
            Physical::Raw { .. } => Some(GcFile::Raw(self.identity)),
            Physical::Staging { key } => Some(GcFile::Staging(storage, key)),
            Physical::Native { .. } => None,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum AuditTarget {
    Chunk {
        id: super::Id,
    },
    Raw {
        bucket: Uuid,
        key: String,
        stream: super::Id,
        offset: i64,
    },
}

pub(crate) struct RawPages {
    pub run: super::session::Run,
    pub operation: Uuid,
    pub source: Uuid,
    pub group: Option<crate::content::raw_pages::Group>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Inspection {
    #[serde(default)]
    pub raw_pages: bool,
    pub location: Uuid,
    pub snapshot: Option<Box<super::source::SourceSnapshot>>,
    pub members: Vec<Member>,
    pub targets: Vec<AuditTarget>,
    pub previous: Option<Outcome>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ListedObject {
    pub path: String,
    pub size: u64,
    pub modified: DateTime<Utc>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "payload", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Rewrite {
    Chunk {
        location: Uuid,
        source: crate::content::codec::Chunk,
        target: crate::content::codec::Chunk,
    },
    Pack {
        location: Uuid,
        source: crate::content::pack::Pack,
        target: crate::content::pack::Pack,
        members: Vec<Member>,
        replacements: Vec<Member>,
        current: Vec<super::Id>,
        cursor: super::Id,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RawHash {
    pub source: super::raw::RawSource,
    pub hash: Option<Vec<u8>>,
}
impl Rewrite {
    pub(crate) fn storage(&self) -> Option<Uuid> {
        match self {
            Self::Chunk { source, .. } => source.storage_id,
            Self::Pack { source, .. } => source.storage_id,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UploadCheckpoint {
    pub operation: Uuid,
    pub upload: Option<String>,
    pub confirmed: u16,
    pub receipts: [u8; 32],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UploadProgress {
    pub task: Uuid,
    pub previous: Option<UploadCheckpoint>,
    pub next: UploadCheckpoint,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub leaving: bool,
}

impl UploadProgress {
    pub(crate) fn validate(&self, plan: &Plan) -> anyhow::Result<()> {
        let Plan::UploadRaw { items, .. } = plan else {
            anyhow::bail!(super::Error::NodeOperationConflict)
        };
        let item = items
            .iter()
            .find(|i| i.task == self.task && !i.hashing)
            .ok_or(super::Error::NodeOperationConflict)?;
        let bytes = u64::try_from(item.source.size)?;
        anyhow::ensure!(
            bytes > 0
                && self.next.confirmed as u64
                    <= bytes.div_ceil(crate::storage::resume::width(bytes))
                && self
                    .next
                    .upload
                    .as_ref()
                    .is_none_or(|id| !id.is_empty() && id.len() <= 2048)
                && (self.next.confirmed == 0 || self.next.upload.is_some())
                && (self.next.confirmed != 0 || self.next.receipts == [0; 32])
                && self
                    .previous
                    .as_ref()
                    .is_none_or(|old| old.operation == self.next.operation),
            super::Error::NodeOperationConflict
        );
        Ok(())
    }

    fn unfinished<'a>(&self, plan: &'a Plan) -> Option<&'a UploadFile> {
        let Plan::UploadRaw { items, .. } = plan else {
            return None;
        };
        items.iter().find(|i| {
            i.task == self.task
                && self.next.confirmed > 0
                && (self.next.confirmed as u64)
                    < (i.source.size as u64)
                        .div_ceil(crate::storage::resume::width(i.source.size as u64))
        })
    }

    pub(crate) fn successor(&self, plan: &Plan, detail: &serde_json::Value) -> Option<Uuid> {
        if !self.leaving {
            return None;
        }
        let item = self.unfinished(plan)?;
        if let Some(owner) = item.original_node {
            return Some(owner);
        }
        if self.handoff(plan, detail) {
            Uuid::parse_str(detail["cached_by"].as_str()?).ok()
        } else {
            None
        }
    }

    pub(crate) fn handoff(&self, plan: &Plan, detail: &serde_json::Value) -> bool {
        self.unfinished(plan)
            .is_some_and(|i| i.original_node.is_none())
            && detail["cached_until"]
                .as_i64()
                .is_some_and(|until| until > chrono::Utc::now().timestamp())
    }

    pub(crate) fn apply(&self, detail: &mut serde_json::Value) -> anyhow::Result<()> {
        let current: Option<UploadCheckpoint> =
            serde_json::from_value(detail["s3_upload"].clone())?;
        anyhow::ensure!(
            current.as_ref() == Some(&self.next) || current == self.previous,
            super::Error::NodeOperationConflict
        );
        detail["s3_upload"] = serde_json::to_value(&self.next)?;
        Ok(())
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UploadFile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_node: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub multipart: Option<UploadCheckpoint>,
    pub task: Uuid,
    pub source: super::raw::RawSource,
    pub hashing: bool,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Plan {
    Replicate(super::storage_native::Fill),
    Tier {
        storage: Uuid,
        work: Box<super::tiering::Work>,
        source_permits: [Uuid; 2],
    },
    Mirror {
        task: Uuid,
    },
    ExternalTest(super::external_test::Plan),
    ExternalTransfer(Box<super::replication::external::Plan>),
    Migrate {
        storage: Uuid,
        write: Uuid,
        size: u64,
        sealed: bool,
    },
    UploadRaw {
        storage: Uuid,
        items: Vec<UploadFile>,
    },
    ConvertRaw {
        storage: Uuid,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        original_node: Option<Uuid>,
        source: super::raw::RawSource,
        write: Uuid,
        etag: String,
        checksums: serde_json::Value,
        sealed: bool,
        part: bool,
    },
    ScanTransfer(super::transfer::Scan),
    CopyTransfer {
        storage: Uuid,
        transfer: Box<super::transfer::Work>,
        batch: Box<super::node_pack::Batch>,
        source_permits: Vec<Uuid>,
    },
    RawTransfer {
        storage: Uuid,
        transfer: Box<super::transfer::RawCopy>,
        source_permits: Vec<Uuid>,
    },
    HashRaw {
        storage: Uuid,
        items: Vec<RawHash>,
    },
    Collect {
        storage: Uuid,
        delete_before: DateTime<Utc>,
        retention: u64,
        metadata_count: usize,
        items: Vec<Deletion>,
    },
    Inspect {
        snapshot: Box<super::source::SourceSnapshot>,
        location: Uuid,
        members: Vec<Member>,
        inspect: bool,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        source_permits: Vec<Uuid>,
    },
    Audit {
        storage: Uuid,
        mode: crate::worker::integrity::Mode,
        cursor: String,
        items: Vec<Inspection>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        source_permits: Vec<Uuid>,
    },
    SweepScan {
        storage: Uuid,
        after: Option<String>,
        limit: usize,
        bytes: Option<u64>,
    },
    SweepDelete {
        storage: Uuid,
        before: DateTime<Utc>,
        items: Vec<ListedObject>,
    },
    Rewrite {
        storage: Uuid,
        items: Vec<Rewrite>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        source_permits: Vec<Uuid>,
    },
    Pack {
        storage: Uuid,
        batch: Box<super::node_pack::Batch>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        source_permits: Vec<Uuid>,
    },
}

impl Plan {
    pub(crate) fn inspection_storages(&self) -> Result<BTreeSet<Uuid>> {
        match self {
            Self::Inspect {
                snapshot,
                inspect: true,
                ..
            } => Ok(BTreeSet::from([snapshot.physical.storage()?])),
            Self::Audit { items, .. } => items
                .iter()
                .filter(|item| item.previous.is_none())
                .filter_map(|item| item.snapshot.as_deref())
                .map(|snapshot| snapshot.physical.storage())
                .collect(),
            _ => Ok(BTreeSet::new()),
        }
    }

    pub(crate) fn source_permits(&self) -> &[Uuid] {
        match self {
            Self::Pack { source_permits, .. }
            | Self::Inspect { source_permits, .. }
            | Self::Audit { source_permits, .. }
            | Self::Rewrite { source_permits, .. }
            | Self::CopyTransfer { source_permits, .. }
            | Self::RawTransfer { source_permits, .. } => source_permits,
            Self::Tier { source_permits, .. } => source_permits,
            _ => &[],
        }
    }
    pub(crate) fn storage(&self) -> Option<Uuid> {
        match self {
            Self::Replicate(value) => Some(value.storage),
            Self::Mirror { .. } | Self::ExternalTest(_) | Self::ExternalTransfer(_) => None,
            Self::ScanTransfer(value) => Some(value.source.storage_id),
            Self::ConvertRaw { storage, .. }
            | Self::Tier { storage, .. }
            | Self::CopyTransfer { storage, .. }
            | Self::RawTransfer { storage, .. }
            | Self::Migrate { storage, .. }
            | Self::UploadRaw { storage, .. }
            | Self::HashRaw { storage, .. }
            | Self::Collect { storage, .. }
            | Self::Audit { storage, .. }
            | Self::SweepScan { storage, .. }
            | Self::SweepDelete { storage, .. }
            | Self::Rewrite { storage, .. }
            | Self::Pack { storage, .. } => Some(*storage),
            Self::Inspect { snapshot, .. } => Some(snapshot.scope.storage_id),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Outcome {
    Replicated,
    Tier(Box<super::tiering::Outcome>),
    ExternalTest(super::external_test::Report),
    ExternalTransfer(super::replication::external::Outcome),
    Mirrored {
        size: Option<u64>,
        missing: bool,
    },
    Uploaded,
    HandedOff,
    CacheLost,
    Converted,
    Migrated,
    Scanned(super::transfer::Scanned),
    Hashed {
        hash: Vec<u8>,
    },
    Deleted {
        stored_at: Option<DateTime<Utc>>,
    },
    Retained {
        stored_at: DateTime<Utc>,
    },
    Retry,
    Inspected {
        code: Option<String>,
    },
    Listed {
        items: Vec<ListedObject>,
    },
    Packed(super::node_pack::Encoded),
    Transferred {
        digest: Vec<u8>,
    },
    Encoded {
        size: i64,
        compressed: bool,
        digest: Option<Vec<u8>>,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Completion {
    pub operation: Uuid,
    pub outcomes: Vec<Outcome>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CachedUpload {
    pub source: super::Id,
    pub location: Uuid,
    pub digest: [u8; 16],
}

pub(crate) struct Exchange {
    pub cached_upload: Option<CachedUpload>,
    pub transfer_memory_mib: Option<u32>,
    pub protected: Vec<super::Id>,
    pub run: Run,
    pub operation: Uuid,
    pub completion: Option<Completion>,
    pub class: u32,
    pub max_items: usize,
    pub cached: Vec<node_read::Version>,
}

pub(crate) struct ReadMigration {
    pub run: Run,
    pub operation: Uuid,
    pub cached: Vec<node_read::Version>,
}

pub(crate) struct ReadTransfer {
    pub run: Run,
    pub operation: Uuid,
    pub read: Uuid,
    pub offset: u64,
    pub length: u32,
    pub cached: Vec<node_read::Version>,
}

impl Exchange {
    pub(crate) fn transfer_limit(&self) -> super::transfer::BatchLimit {
        super::transfer::BatchLimit::Worker(self.transfer_memory_mib)
    }

    pub(crate) fn hash(&self) -> Result<Vec<u8>> {
        ensure!(
            self.transfer_memory_mib != Some(0)
                && self.class <= 2
                && (self.max_items <= MAX_ITEMS
                    && (self.max_items > 0 || self.completion.is_some())),
            "invalid work bounds"
        );
        if let Some(completion) = &self.completion {
            ensure!(
                completion.operation != self.operation
                    && !completion.operation.is_nil()
                    && completion.outcomes.len() <= MAX_ITEMS,
                "invalid work result"
            );
        }
        if let Some(offer) = &self.cached_upload {
            ensure!(
                self.class == 2 && self.max_items > 0 && !offer.location.is_nil(),
                "invalid cached upload offer"
            );
            return super::node_chunk::hash(&(self.class, self.max_items, &self.completion, offer));
        }
        super::node_chunk::hash(&(self.class, self.max_items, &self.completion))
    }
}

pub(crate) struct Reply {
    pub check_again: bool,
    pub wake_shared: bool,
    pub wake_owner: Option<Uuid>,
    pub revisit_cache: bool,
    pub operation: Uuid,
    pub plan: Option<Plan>,
    pub materials: Vec<node_read::Material>,
    pub grants: Vec<node_read::Grant>,
    pub external: Option<serde_json::Value>,
}

pub(crate) fn materialize(
    node: &crate::cluster::NodeState,
    key: &crate::content::codec::Key,
    input: &Exchange,
    plan: Option<Plan>,
    encrypted: Option<&[u8]>,
    token: Uuid,
    ttl: i64,
) -> Result<Reply> {
    use crate::{content::codec, model::Error};
    use anyhow::Context as _;
    let mut materials = vec![];
    let mut grants = vec![];
    let mut external = None;
    if let Some(plan) = &plan {
        let material = codec::unprotect(
            encrypted.context("work storage is missing")?,
            key,
            token.as_bytes(),
        )?;
        if let Some(storage) = plan.storage() {
            let values: Materials = serde_json::from_str(&material)?;
            ensure!(
                values.storage.profile.storage_id == storage,
                Error::NodeOperationConflict
            );
            for value in std::iter::once(values.storage).chain(values.additional) {
                node_read::material(
                    &mut materials,
                    node.deployment_id,
                    node_read::MaterialType::Storage,
                    value.profile.storage_id.to_string(),
                    &value,
                    &input.cached,
                )?;
            }
            for block in values.keys {
                node_read::material(
                    &mut materials,
                    node.deployment_id,
                    node_read::MaterialType::Key,
                    block.id.to_string(),
                    &block,
                    &input.cached,
                )?;
            }
        } else {
            external = Some(serde_json::from_str(&material)?);
        }
        grants.push(node_read::Grant {
            r#type: node_read::GrantType::Work,
            id: token,
            valid_for_ms: ttl as u64,
            storage: plan.storage(),
        });
    }
    Ok(Reply {
        check_again: false,
        wake_shared: false,
        wake_owner: None,
        revisit_cache: false,
        operation: input.operation,
        plan,
        materials,
        grants,
        external,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn leaving_multipart_uses_a_known_holder_between_parts() -> Result<()> {
        let original = Uuid::new_v4();
        let holder = Uuid::new_v4();
        let task = Uuid::new_v4();
        let mut item = UploadFile {
            source: serde_json::from_value(serde_json::json!({
                "id": "1", "location_id": task, "storage_id": task, "size": 72 << 20,
                "state": "ready", "medium": "local", "pending_upload": true, "revision": 1
            }))?,
            task,
            hashing: false,
            multipart: None,
            original_node: None,
        };
        let plan = |item| Plan::UploadRaw {
            storage: task,
            items: vec![item],
        };
        let mut progress = UploadProgress {
            task,
            leaving: true,
            previous: None,
            next: UploadCheckpoint {
                operation: task,
                confirmed: 1,
                upload: Some("u".into()),
                receipts: [1; 32],
            },
        };
        let offer = serde_json::json!({"cached_by": holder, "cached_until": i64::MAX});
        assert_eq!(
            progress.successor(&plan(item.clone()), &offer),
            Some(holder)
        );
        let stale = serde_json::json!({"cached_by": holder, "cached_until": 0});
        assert_eq!(progress.successor(&plan(item.clone()), &stale), None);
        item.original_node = Some(original);
        let delegated = plan(item);
        assert_eq!(progress.successor(&delegated, &stale), Some(original));
        progress.leaving = false;
        assert_eq!(progress.successor(&delegated, &offer), None);
        progress.leaving = true;
        for confirmed in [0, 3] {
            progress.next.confirmed = confirmed;
            assert_eq!(progress.successor(&delegated, &offer), None);
        }
        Ok(())
    }

    #[test]
    fn exchange_identity_covers_results_and_limits() -> Result<()> {
        let mut input = Exchange {
            cached_upload: None,
            transfer_memory_mib: None,
            protected: vec![],
            run: Run {
                boot: Uuid::new_v4(),
                fence: Uuid::new_v4(),
            },
            operation: Uuid::now_v7(),
            completion: None,
            class: 0,
            max_items: 64,
            cached: vec![],
        };
        let first = input.hash()?;
        input.completion = Some(Completion {
            operation: Uuid::now_v7(),
            outcomes: vec![Outcome::Retry],
        });
        assert_ne!(input.hash()?, first);
        input.max_items = 0;
        input.hash()?;
        let completion = input.completion.take();
        assert!(input.hash().is_err());
        input.completion = completion;
        input.max_items = 65;
        assert!(input.hash().is_err());
        input.max_items = 64;
        input.completion.as_mut().unwrap().operation = input.operation;
        assert!(input.hash().is_err());
        Ok(())
    }
}

#[cfg(test)]
mod upload_checkpoint_tests {
    use super::*;

    #[test]
    fn repeated_receipts_are_idempotent_and_old_writers_cannot_rewind_progress() -> Result<()> {
        let empty = UploadCheckpoint {
            operation: Uuid::new_v4(),
            upload: None,
            confirmed: 0,
            receipts: [0; 32],
        };
        let mut detail = serde_json::json!({"source_id":1});
        let first = UploadProgress {
            leaving: false,
            task: Uuid::new_v4(),
            previous: None,
            next: empty.clone(),
        };
        first.apply(&mut detail)?;
        let open = UploadProgress {
            leaving: false,
            task: first.task,
            previous: Some(empty.clone()),
            next: UploadCheckpoint {
                upload: Some("opaque-upload".into()),
                ..empty
            },
        };
        open.apply(&mut detail)?;
        open.apply(&mut detail)?;
        assert!(first.apply(&mut detail).is_err());
        assert_eq!(detail["source_id"], 1);
        Ok(())
    }
}
