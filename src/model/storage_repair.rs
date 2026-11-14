use super::{storage_payload::Receipt, storage_transfer::Completion};
use crate::{
    authorization::Principal,
    content::{
        codec::Key,
        fragment::{Digest, Header},
    },
};
use anyhow::Result;
use uuid::Uuid;

pub(crate) fn delete_deadline() -> i64 {
    chrono::Utc::now().timestamp_micros() + 60_000_000
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct ShardProof {
    pub digest: Digest,
    pub root: Digest,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Reconstruction {
    Pending,
    Verified(ShardProof),
}

pub(crate) enum Inspection {
    Earlier {
        candidate: Uuid,
        before: Uuid,
    },
    Peers {
        target: Uuid,
        shard: u16,
        before: Uuid,
    },
    Checked(bool),
    Derived(ShardProof),
}

// An unconfirmed slot may have a file on disk, but is never a readable receipt.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub(crate) enum Origin {
    Durable(Receipt),
    Planned {
        header: Header,
        peer: Receipt,
    },
    Erasure {
        header: Header,
        reconstruction: Reconstruction,
    },
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct StoredOrigin {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub damaged: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub retained_read_failed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub move_id: Option<Uuid>,
    #[serde(flatten)]
    pub original: Origin,
}

impl Origin {
    pub fn header(&self) -> &Header {
        match self {
            Self::Durable(r) => &r.header,
            Self::Planned { header, .. } | Self::Erasure { header, .. } => header,
        }
    }

    pub fn receipt(&self) -> Option<&Receipt> {
        match self {
            Self::Durable(r) => Some(r),
            Self::Planned { .. } | Self::Erasure { .. } => None,
        }
    }

    pub fn proof(&self) -> Option<ShardProof> {
        match self {
            Self::Durable(r) | Self::Planned { peer: r, .. } => Some(ShardProof {
                digest: r.header.digest,
                root: r.root,
            }),
            Self::Erasure {
                reconstruction: Reconstruction::Verified(proof),
                ..
            } => Some(*proof),
            Self::Erasure {
                reconstruction: Reconstruction::Pending,
                ..
            } => None,
        }
    }

    pub fn can_restore_from(&self, receipt: &Receipt) -> Result<bool> {
        if self.header().copy == receipt.header.copy {
            return match self.receipt() {
                Some(current) => current.newer_than(receipt),
                None => Ok(false),
            };
        }
        let Some(proof) = self.proof() else {
            return Ok(false);
        };
        Ok(receipt.matches_mirror(self.header())?
            && receipt.header.digest == proof.digest
            && receipt.root == proof.root)
    }

    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Durable(receipt) => return receipt.validate(),
            Self::Erasure { header, .. } => {
                header.validate()?;
                anyhow::ensure!(
                    header.layout.parity_shards > 0
                        && self
                            .proof()
                            .is_none_or(|p| header.digest == [0; 32] || p.digest == header.digest),
                    "invalid reconstructed shard"
                );
            }
            Self::Planned { header, peer } => {
                anyhow::ensure!(
                    peer.matches_mirror(header)?,
                    "unwritten fragment has no matching durable peer"
                );
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct Repair {
    pub damaged: bool,
    pub original: Origin,
    pub candidate: Option<Header>,
    pub retained_sources: Vec<Receipt>,
    pub retained_before: Option<Uuid>,
    pub movement: Option<(Uuid, i64)>,
    pub owner: Option<Uuid>,
    pub state: String,
    pub original_removed: bool,
    pub candidate_removed: bool,
    pub protected_until: i64,
    pub collecting: bool,
}

#[async_trait::async_trait]
pub(crate) trait Repairs: Send + Sync {
    async fn observe_damage(&self, receipt: &Receipt) -> Result<()>;
    async fn request_repair(
        &self,
        principal: &Principal,
        cluster: Uuid,
        fragment: Uuid,
    ) -> Result<Uuid>;
    async fn repair(&self, id: Uuid) -> Result<Repair>;
    async fn resume_repair(
        &self,
        id: Uuid,
        until: i64,
    ) -> Result<Option<super::storage_payload::Mapping>>;
    /// A pending inspection may only start a copy for the fragment's active layout slot.
    async fn prepare_repair(&self, id: Uuid, inspection: Option<Inspection>) -> Result<Repair>;
    async fn accept_repair(&self, key: &Key, id: Uuid, receipt: &Completion) -> Result<()>;
}
