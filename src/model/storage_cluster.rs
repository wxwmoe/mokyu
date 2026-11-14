use crate::{authorization::Principal, cluster::NodeState, content::codec::Key};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

pub(crate) mod placement;

pub(crate) const FORMAT: u32 = 1;
pub(crate) const MEMBER_LIMIT: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = StorageClusterLayout)]
pub(crate) struct Layout {
    pub data_shards: u16,
    pub parity_shards: u16,
    pub extra_copies: u16,
    /// Bytes per data shard in each stripe; default 1 MiB (64 KiB to 16 MiB, powers of two).
    pub stripe_bytes: u32,
}

impl Default for Layout {
    fn default() -> Self {
        Self {
            data_shards: 1,
            parity_shards: 0,
            extra_copies: 1,
            stripe_bytes: 1024 * 1024,
        }
    }
}

#[derive(Clone, Serialize, Deserialize, ToSchema)]
#[schema(as = StorageLayoutPreset)]
pub(crate) struct Preset {
    pub data: u16,
    pub parity: u16,
    pub copies: u16,
    pub members: u16,
    pub factor: f64,
    pub tolerance: u16,
    pub featured: bool,
}

impl Layout {
    pub const PLAN_MEMBERS: usize = 24;

    pub fn supported(&self) -> bool {
        self.width() <= Self::PLAN_MEMBERS
            && match self.parity_shards {
                0 => (1..=8).contains(&self.data_shards),
                1..=4 => (2..=20).contains(&self.data_shards),
                _ => false,
            }
    }

    fn preset(&self, featured: bool) -> Preset {
        let members = self.width() as u16;
        Preset {
            data: self.data_shards,
            parity: self.parity_shards,
            copies: self.extra_copies,
            members,
            factor: f64::from(members) / f64::from(self.data_shards),
            tolerance: (self.parity_shards + 1) * (self.extra_copies + 1) - 1,
            featured,
        }
    }

    pub fn catalog() -> Vec<Preset> {
        let mut presets = Vec::new();
        for data in 1..=20 {
            for parity in 0..=4 {
                for copies in 0..Self::PLAN_MEMBERS as u16 {
                    let layout = Self {
                        data_shards: data,
                        parity_shards: parity,
                        extra_copies: copies,
                        ..Self::default()
                    };
                    if layout.supported() {
                        presets.push(layout.preset(matches!(
                            (data, parity, copies),
                            (1, 0, 1..=2)
                                | (4, 0, 0)
                                | (2, 1..=2, 0)
                                | (2, 2, 1)
                                | (4, 2, 0)
                                | (5, 1, 0)
                                | (6, 3, 0)
                                | (10, 2, 0)
                                | (15, 3, 0)
                                | (20, 4, 0)
                        )));
                    }
                }
            }
        }
        presets
    }

    pub fn width(&self) -> usize {
        (usize::from(self.data_shards) + usize::from(self.parity_shards))
            * (usize::from(self.extra_copies) + 1)
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.data_shards > 0 && self.width() <= MEMBER_LIMIT,
            "layout requires 1..256 primary storage members"
        );
        ensure!(
            self.stripe_bytes.is_power_of_two()
                && (65536..=16 * 1024 * 1024).contains(&self.stripe_bytes),
            "stripe_bytes must be a power of two from 64 KiB to 16 MiB"
        );
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
#[schema(as = StorageClusterAcknowledgement)]
pub(crate) enum Acknowledgement {
    All,
    DataAndParity,
    Data,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(default, deny_unknown_fields)]
#[schema(as = StorageClusterPolicy)]
pub(crate) struct Policy {
    /// Layout for new writes. Defaults to one data shard with one extra copy.
    pub layout: Layout,
    /// Maximum concurrent shard reads per request, independent of the layout; default 4.
    pub read_parallelism: u16,
    pub acknowledgement: Acknowledgement,
    pub degraded_acknowledgement: Option<Acknowledgement>,
    pub data_regions: String,
    pub parity_regions: String,
    pub replica_regions: String,
    pub node_priority: String,
    pub placement_order: String,
    pub backup_copies: u16,
    pub backup_bytes_per_second: u64,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            layout: Layout::default(),
            read_parallelism: 4,
            acknowledgement: Acknowledgement::All,
            degraded_acknowledgement: None,
            data_regions: "same_region".into(),
            parity_regions: "spread".into(),
            replica_regions: "different_region".into(),
            node_priority: "idle".into(),
            placement_order: "region_first".into(),
            backup_copies: 0,
            backup_bytes_per_second: 16 * 1024 * 1024,
        }
    }
}

impl Policy {
    pub fn validate(&self) -> Result<()> {
        self.layout.validate()?;
        ensure!(
            (1..=256).contains(&self.read_parallelism)
                && self.backup_copies <= 256
                && (1..=1_099_511_627_776).contains(&self.backup_bytes_per_second),
            "invalid read parallelism, backup count or backup rate"
        );
        for (field, value, allowed) in [
            (
                "data_regions",
                &self.data_regions,
                &["same_region", "any"][..],
            ),
            (
                "parity_regions",
                &self.parity_regions,
                &["spread", "data_region", "any"][..],
            ),
            (
                "replica_regions",
                &self.replica_regions,
                &["different_region", "same_region", "original", "any"][..],
            ),
            (
                "node_priority",
                &self.node_priority,
                &["none", "idle", "free", "fill"][..],
            ),
            (
                "placement_order",
                &self.placement_order,
                &["simple", "region_first", "node_first"][..],
            ),
        ] {
            ensure!(allowed.contains(&value.as_str()), "invalid {field}");
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = StorageClusterMedia)]
pub(crate) struct Media {
    pub format_version: u32,
    pub media_id: Uuid,
}

impl Media {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.format_version == FORMAT && !self.media_id.is_nil(),
            "invalid or unsupported storage media"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = StorageClusterTopology)]
pub(crate) struct Topology {
    pub url: String,
    pub region: Option<String>,
    pub storage_group: String,
    pub purpose: String,
}

impl Topology {
    pub fn validate(&self) -> Result<()> {
        crate::cluster::directory::address(&self.url)?;
        crate::config::storage::label(&self.storage_group, "storage_group")?;
        if let Some(region) = &self.region {
            crate::config::storage::label(region, "region")?;
        }
        ensure!(
            matches!(self.purpose.as_str(), "primary" | "backup"),
            "invalid storage purpose"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = StorageClusterCapacity)]
pub(crate) struct Capacity {
    #[serde(default)]
    pub accounting_ready: bool,
    #[serde(default)]
    pub accounting: Option<Accounting>,
    pub limit: Option<u64>,
    pub used_bytes: u64,
    pub reserved_bytes: u64,
    pub available_bytes: u64,
    pub min_free_space: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = StorageClusterAccounting)]
pub(crate) struct Accounting {
    pub boot: Uuid,
    pub revision: u64,
}

impl Accounting {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.boot.is_nil() && self.revision < i64::MAX as u64,
            "invalid storage accounting stamp"
        );
        Ok(())
    }
}

impl Capacity {
    pub fn writable(&self) -> u64 {
        if !self.accounting_ready {
            return 0;
        }
        self.limit
            .map_or(u64::MAX, |limit| {
                limit
                    .saturating_sub(self.used_bytes)
                    .saturating_sub(self.reserved_bytes)
            })
            .min(
                self.available_bytes
                    .saturating_sub(self.min_free_space)
                    .saturating_sub(self.reserved_bytes),
            )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = StorageClusterMember)]
pub(crate) struct Member {
    pub media_id: Uuid,
    pub node_id: Uuid,
    pub topology: Topology,
    pub state: String,
}

impl Member {
    pub fn conflicts_with(&self, other: &Self, layout: &Layout) -> bool {
        self.media_id == other.media_id
            || (layout.parity_shards > 0 || layout.extra_copies > 0)
                && self.topology.storage_group == other.topology.storage_group
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = StorageClusterGroup)]
pub(crate) struct Group {
    pub id: Uuid,
    pub layout: Layout,
    pub members: Vec<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replacing: Option<Replacement>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = StorageClusterReplacement)]
pub(crate) struct Replacement {
    pub source: Uuid,
    pub target: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retained_slot: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub additional_slots: Vec<Uuid>,
    /// The destination already owned data or recovery history when this move started.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub retained_target: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = StorageClusterManifest)]
pub(crate) struct Manifest {
    pub format_version: u32,
    pub record_id: Uuid,
    pub cluster_id: Uuid,
    pub deployment_id: Uuid,
    pub publication_key: [u8; 32],
    pub takeover_epoch: u64,
    pub revision: i64,
    pub previous: Option<String>,
    pub members: Vec<Member>,
    pub groups: Vec<Group>,
}

impl Replacement {
    pub fn reversible(&self) -> bool {
        self.retained_slot.is_none() && self.additional_slots.is_empty() && !self.retained_target
    }

    pub fn covers(&self, slot: Uuid) -> bool {
        self.retained_slot.unwrap_or(self.source) == slot
            || self.additional_slots.binary_search(&slot).is_ok()
    }
}

impl Manifest {
    pub fn transfer_for(&self, slot: Uuid) -> Option<&Replacement> {
        self.groups
            .iter()
            .filter_map(|g| g.replacing.as_ref())
            .find(|r| r.covers(slot))
    }

    pub fn permits_transfer(&self, group: Uuid, source: Uuid, target: Uuid) -> bool {
        let transfer = self
            .groups
            .iter()
            .filter_map(|g| g.replacing.as_ref())
            .find(|r| {
                (r.source == source && r.target == target)
                    || (r.reversible() && r.target == source && r.source == target)
            });
        transfer.is_some_and(|r| {
            self.groups
                .iter()
                .find(|g| g.id == group)
                .is_some_and(|g| g.members.iter().any(|id| r.covers(*id)))
        })
    }

    pub fn replace_disk(
        &mut self,
        source: Uuid,
        target: Uuid,
        retained: &[Uuid],
        retained_target: bool,
    ) -> Result<Uuid> {
        self.assign_transfer(source, target, None, retained, retained_target)
    }

    pub fn begin_return(&mut self, source: Uuid, target: Uuid, slot: Uuid) -> Result<Uuid> {
        self.assign_transfer(source, target, Some(slot), &[], false)
    }

    fn assign_transfer(
        &mut self,
        source: Uuid,
        target: Uuid,
        retained_slot: Option<Uuid>,
        retained_slots: &[Uuid],
        retained_target: bool,
    ) -> Result<Uuid> {
        ensure!(
            !self.groups.iter().any(|g| g
                .replacing
                .as_ref()
                .is_some_and(|r| r.source == source || r.target == target)),
            "storage already has an active replacement"
        );
        let group = self
            .groups
            .iter_mut()
            .find(|g| g.members.contains(&retained_slot.unwrap_or(source)))
            .ok_or_else(|| s3s::s3_error!(InvalidRequest, "source has no active layout slot"))?;
        ensure!(
            group.replacing.is_none(),
            "layout group already has a replacement"
        );
        let id = group.id;
        group.replacing = Some(Replacement {
            source,
            target,
            retained_slot,
            additional_slots: retained_slots.to_vec(),
            retained_target,
        });
        self.validate()?;
        Ok(id)
    }

    pub fn finish_replacement(
        &mut self,
        group: Uuid,
        source: Uuid,
        target: Uuid,
        activate: bool,
    ) -> Result<()> {
        let slot = self
            .groups
            .iter_mut()
            .find(|g| g.id == group)
            .ok_or_else(|| anyhow::anyhow!("replacement group is missing"))?;
        ensure!(
            slot.replacing.as_ref().is_some_and(|r| r.source == source
                && r.target == target
                && (!activate || r.retained_slot.is_none())),
            "replacement slot changed"
        );
        if activate {
            *slot
                .members
                .iter_mut()
                .find(|m| **m == source)
                .ok_or_else(|| anyhow::anyhow!("replacement source is missing"))? = target;
            let new = self
                .members
                .iter_mut()
                .find(|m| m.media_id == target)
                .ok_or_else(|| anyhow::anyhow!("replacement target is missing"))?;
            new.state = "available".into();
        }
        slot.replacing = None;
        self.validate()
    }

    pub fn follows(&self, previous: &Self) -> Result<()> {
        self.validate()?;
        previous.validate()?;
        ensure!(
            self.cluster_id == previous.cluster_id
                && self.record_id != previous.record_id
                && previous.revision.checked_add(1) == Some(self.revision)
                && self.previous.as_deref() == Some(previous.digest()?.as_str())
                && (self.takeover_epoch == previous.takeover_epoch
                    && self.deployment_id == previous.deployment_id
                    && self.publication_key == previous.publication_key
                    || previous.takeover_epoch.checked_add(1) == Some(self.takeover_epoch)),
            "cluster history changed authority or has a gap"
        );
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.format_version == FORMAT
                && !self.record_id.is_nil()
                && !self.cluster_id.is_nil()
                && !self.deployment_id.is_nil()
                && self.publication_key != [0; 32]
                && self.takeover_epoch > 0
                && self.revision > 0
                && self.members.len() <= MEMBER_LIMIT,
            "invalid cluster manifest"
        );
        if let Some(hash) = &self.previous {
            ensure!(
                hash.len() == 64
                    && hash
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
                "invalid manifest predecessor"
            );
        }
        let mut identities = std::collections::HashSet::new();
        let mut nodes = std::collections::HashSet::new();
        for member in &self.members {
            ensure!(
                !member.media_id.is_nil()
                    && !member.node_id.is_nil()
                    && identities.insert(member.media_id)
                    && nodes.insert(member.node_id),
                "duplicate or missing storage identity"
            );
            member.topology.validate()?;
            ensure!(
                matches!(member.state.as_str(), "available" | "paused" | "spare"),
                "invalid member state"
            );
        }
        let mut assigned = std::collections::HashSet::new();
        let mut groups = std::collections::HashSet::new();
        for group in &self.groups {
            group.layout.validate()?;
            ensure!(
                !group.id.is_nil()
                    && groups.insert(group.id)
                    && group.members.len() == group.layout.width(),
                "invalid layout group"
            );
            let mut domains = std::collections::HashSet::new();
            for id in &group.members {
                let member = self
                    .members
                    .iter()
                    .find(|member| member.media_id == *id)
                    .ok_or_else(|| anyhow::anyhow!("layout member is missing"))?;
                ensure!(
                    assigned.insert(*id) && member.topology.purpose == "primary",
                    "layout member is already assigned or not primary"
                );
                ensure!(
                    domains.insert(&member.topology.storage_group)
                        || group.layout.parity_shards == 0 && group.layout.extra_copies == 0,
                    "layout requires independent storage groups"
                );
            }
        }
        let mut moving = std::collections::HashSet::new();
        let mut moving_groups = std::collections::HashSet::new();
        for group in &self.groups {
            if let Some(swap) = &group.replacing {
                ensure!(
                    moving.insert(swap.source) && moving.insert(swap.target),
                    "storage already has an active transfer"
                );
                let slot = swap.retained_slot.unwrap_or(swap.source);
                if swap.retained_slot.is_some() {
                    ensure!(
                        swap.source != slot
                            && self
                                .members
                                .iter()
                                .any(|m| m.media_id == swap.source
                                    && m.topology.purpose == "primary"),
                        "retained fragments must come from another primary member"
                    );
                }
                let target = self
                    .members
                    .iter()
                    .find(|m| m.media_id == swap.target)
                    .ok_or_else(|| anyhow::anyhow!("replacement member is missing"))?;
                ensure!(
                    group.members.contains(&slot)
                        && swap.source != swap.target
                        && (swap.target == slot || assigned.insert(swap.target))
                        && target.topology.purpose == "primary"
                        && matches!(target.state.as_str(), "available" | "spare"),
                    "replacement requires a primary target eligible for this slot"
                );
                ensure!(
                    swap.additional_slots.windows(2).all(|ids| ids[0] < ids[1])
                        && !swap.additional_slots.contains(&slot)
                        && (swap.retained_slot.is_none() || swap.additional_slots.is_empty()),
                    "invalid retained replacement slots"
                );
                let mut covered_groups = std::collections::HashSet::new();
                for &home in std::iter::once(&slot).chain(&swap.additional_slots) {
                    let owner = self
                        .groups
                        .iter()
                        .find(|g| g.members.contains(&home))
                        .ok_or_else(|| anyhow::anyhow!("replacement slot is no longer assigned"))?;
                    covered_groups.insert(owner.id);
                    ensure!(
                        owner.members.iter().filter(|id| **id != home).all(|id| {
                            self.members.iter().any(|m| {
                                m.media_id == *id && !target.conflicts_with(m, &owner.layout)
                            })
                        }),
                        "replacement would reuse a failure domain"
                    );
                }
                ensure!(
                    covered_groups
                        .into_iter()
                        .all(|id| moving_groups.insert(id)),
                    "layout group already has an active transfer"
                );
            }
        }
        ensure!(
            serde_json::to_vec(self)?.len() <= 128 * 1024,
            "cluster manifest exceeds 128 KiB"
        );
        Ok(())
    }

    pub fn digest(&self) -> Result<String> {
        self.validate()?;
        Ok(blake3::hash(&serde_json::to_vec(self)?)
            .to_hex()
            .to_string())
    }
}

#[derive(Clone, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = StorageClusterAnnouncement)]
pub(crate) struct Announcement {
    pub media: Media,
    pub topology: Topology,
    pub capacity: Capacity,
    #[serde(default)]
    pub load: Option<WriteLoad>,
    pub manifest: Option<Manifest>,
    pub pending_manifest: Option<Manifest>,
    pub history_after: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = StorageClusterWriteLoad)]
pub(crate) struct WriteLoad {
    pub slots: u32,
    pub admitting: u32,
    pub active: Vec<Uuid>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CapacitySample {
    pub media: Uuid,
    pub observed_us: i64,
    pub revision: Option<i64>,
    pub pending: Option<i64>,
    pub history_after: i64,
    pub capacity: Capacity,
    pub load: WriteLoad,
}

impl WriteLoad {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.slots > 0
                && self.active.len() <= self.slots as usize
                && self.admitting <= self.slots - self.active.len() as u32,
            "invalid storage write load"
        );
        Ok(())
    }
}
impl Announcement {
    pub fn validate(&self) -> Result<()> {
        ensure!(self.history_after >= 0, "invalid history cursor");
        self.media.validate()?;
        self.topology.validate()?;
        if let Some(stamp) = self.capacity.accounting {
            stamp.validate()?;
        }
        if let Some(load) = &self.load {
            load.validate()?;
        }
        for manifest in self.manifest.iter().chain(self.pending_manifest.iter()) {
            manifest.validate()?;
            ensure!(
                manifest
                    .members
                    .iter()
                    .any(|member| member.media_id == self.media.media_id),
                "manifest does not contain this media"
            );
        }
        Ok(())
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Registration {
    pub manifest: Option<Manifest>,
    pub history: Vec<Manifest>,
}

#[derive(Clone, Serialize, Deserialize, ToSchema)]
#[schema(as = StorageClusterDevice)]
pub(crate) struct Device {
    pub node_id: Uuid,
    pub media_id: Uuid,
    pub cluster_id: Option<Uuid>,
    pub observed_at: i64,
    pub announcement: Announcement,
}

// Credentials remain on control; wire plans contain only destination grants.
pub(crate) struct Target {
    pub device: Device,
    pub run: Option<super::session::Run>,
    pub expires: i64,
    pub credential: Option<Vec<u8>>,
    pub generation: i64,
}

#[derive(Clone, Serialize, Deserialize, ToSchema)]
#[schema(as = StorageClusterCluster)]
pub(crate) struct Cluster {
    pub id: Uuid,
    pub name: String,
    pub revision: i64,
    pub policy: Policy,
    pub manifest: Manifest,
    pub state: String,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = StorageClusterCreate)]
pub(crate) struct Create {
    pub name: String,
    #[serde(default)]
    pub policy: Policy,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = StorageClusterUpdate)]
pub(crate) struct Update {
    pub revision: i64,
    pub name: String,
    pub policy: Policy,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = StorageClusterMembers)]
pub(crate) struct Members {
    pub revision: i64,
    pub media_ids: Vec<Uuid>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = StorageClusterMemberState)]
pub(crate) struct MemberState {
    pub revision: i64,
    pub state: String,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = StorageClusterTakeover)]
pub(crate) struct Takeover {
    pub name: String,
    pub media_ids: Vec<Uuid>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[schema(as = StorageClusterOverview)]
pub(crate) struct Overview {
    pub defaults: Policy,
    pub layouts: Vec<Preset>,
    pub backups: Vec<BackupGroup>,
    pub member_moves: Vec<MemberMove>,
    pub runs: Vec<ClusterRun>,
    pub clusters: Vec<Cluster>,
    pub devices: Vec<Device>,
}

#[derive(Clone, Serialize, Deserialize, ToSchema)]
#[schema(as = StorageClusterRun)]
#[derive(sqlx::FromRow)]
pub(crate) struct ClusterRun {
    pub id: Uuid,
    pub cluster: Uuid,
    pub revision: i64,
    pub backup_group: Option<String>,
    pub media_id: Option<Uuid>,
    pub kind: String,
    pub state: String,
    pub checked: i64,
    pub byte_count: i64,
    pub bytes_per_second: i64,
    pub last_error: Option<String>,
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = StorageClusterRunInput)]
pub(crate) struct RunInput {
    pub revision: i64,
    pub backup_group: Option<String>,
    pub media_id: Option<Uuid>,
    pub kind: String,
    pub bytes_per_second: Option<i64>,
}

pub(crate) struct RunObject {
    pub job: ClusterRun,
    pub token: Uuid,
    pub intent: super::storage_payload::Intent,
    pub path: String,
}

#[async_trait::async_trait]
pub(crate) trait ClusterRuns: Send + Sync {
    async fn start_run(
        &self,
        principal: &Principal,
        cluster: Uuid,
        input: RunInput,
    ) -> Result<ClusterRun>;
    async fn cancel_run(
        &self,
        principal: &Principal,
        cluster: Uuid,
        id: Uuid,
        revision: i64,
    ) -> Result<ClusterRun>;
    async fn next_run(&self) -> Result<Option<RunObject>>;
    async fn rebuild_source(
        &self,
        run: Uuid,
        token: Uuid,
        op: Uuid,
        sequence: u32,
        shard: u16,
    ) -> Result<(Uuid, super::storage_payload::Receipt)>;
    async fn renew_run(&self, id: Uuid, token: Uuid) -> Result<()>;
    async fn run_error(&self, id: Uuid, token: Uuid, error: &str) -> Result<()>;
    async fn finish_run_object(&self, item: &RunObject, replacement: Option<Uuid>) -> Result<()>;
    async fn scrub_damage(
        &self,
        item: &RunObject,
        mapping: &super::storage_payload::Mapping,
    ) -> Result<()>;
}

#[derive(Clone, Serialize, Deserialize, ToSchema)]
#[schema(as = StorageClusterMemberMove)]
pub(crate) struct MemberMove {
    pub id: Uuid,
    pub cluster: Uuid,
    pub group: Uuid,
    pub source: Uuid,
    pub target: Uuid,
    pub state: String,
    pub bytes_per_second: i64,
}

pub(crate) enum MoveStep {
    Advanced,
    Backup {
        job: MemberMove,
        slot: Uuid,
        receipt: super::storage_payload::Receipt,
        remove: bool,
    },
    Evidence {
        job: Uuid,
        media: Uuid,
        namespace: Uuid,
        after: u64,
        through: u64,
        rollback: Option<(Uuid, super::storage_payload::Receipt)>,
    },
    Collect {
        namespace: Uuid,
        operation: Uuid,
        area: crate::content::fragment::Area,
    },
}

impl MoveStep {
    pub(crate) fn storage_io_key(&self) -> Option<Uuid> {
        match self {
            Self::Backup {
                job, remove: false, ..
            } => Some(job.id),
            Self::Evidence { job, .. } => Some(*job),
            Self::Collect { operation, .. } => Some(*operation),
            Self::Advanced | Self::Backup { remove: true, .. } => None,
        }
    }
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = StorageClusterMoveInput)]
pub(crate) struct MoveInput {
    pub revision: i64,
    pub source: Uuid,
    pub target: Option<Uuid>,
    pub bytes_per_second: Option<i64>,
}

#[derive(Default, Serialize, Deserialize, ToSchema)]
#[schema(as = StorageGroupPreview)]
pub(crate) struct GroupPreview {
    pub groups: usize,
    pub logical_bytes: u64,
    pub reason: Option<String>,
    pub media: Option<Uuid>,
}

impl GroupPreview {
    pub fn denied(reason: &str, media: Option<Uuid>) -> Self {
        Self {
            reason: Some(reason.into()),
            media,
            ..Self::default()
        }
    }
}

pub(crate) type ProtectionCounts = (i64, i64, i64, i64, Option<i64>);

struct ProtectionSample {
    revision: i64,
    members: Vec<(Uuid, Uuid)>,
    counts: ProtectionCounts,
    checked_at: i64,
    sampled: std::time::Instant,
}

#[derive(Default)]
pub(crate) struct ProtectionSamples {
    locks: crate::runtime::locks::Locks<Uuid>,
    entries: std::sync::Mutex<std::collections::HashMap<Uuid, ProtectionSample>>,
}

impl ProtectionSamples {
    const MAX_AGE: std::time::Duration = std::time::Duration::from_secs(120);

    pub(crate) async fn lock(&self, id: Uuid) -> tokio::sync::OwnedMutexGuard<()> {
        self.locks.get(id).lock_owned().await
    }

    pub(crate) fn get(
        &self,
        id: Uuid,
        revision: i64,
        members: &[(Uuid, Uuid)],
    ) -> Option<(ProtectionCounts, i64)> {
        let entries = self.entries.lock().unwrap();
        let sample = entries.get(&id)?;
        (sample.revision == revision
            && sample.members == members
            && sample.sampled.elapsed() < Self::MAX_AGE)
            .then_some((sample.counts, sample.checked_at))
    }

    pub(crate) fn record(
        &self,
        id: Uuid,
        revision: i64,
        members: Vec<(Uuid, Uuid)>,
        counts: ProtectionCounts,
        checked_at: i64,
    ) {
        let mut entries = self.entries.lock().unwrap();
        if entries.len() >= 256 && !entries.contains_key(&id) {
            entries.retain(|_, entry| entry.sampled.elapsed() < Self::MAX_AGE);
            if entries.len() >= 256 {
                if let Some(oldest) = entries
                    .iter()
                    .min_by_key(|(_, v)| v.sampled)
                    .map(|(id, _)| *id)
                {
                    entries.remove(&oldest);
                }
            }
        }
        entries.insert(
            id,
            ProtectionSample {
                revision,
                members,
                counts,
                checked_at,
                sampled: std::time::Instant::now(),
            },
        );
    }
}

#[cfg(test)]
#[test]
fn protection_sample_tracks_topology_and_age() {
    let samples = ProtectionSamples::default();
    let cluster = Uuid::new_v4();
    let disk = Uuid::new_v4();
    let online = [(disk, disk)];
    let counts = (5, 4, 3, 2, Some(1));
    samples.record(cluster, 1, online.to_vec(), counts, 7);
    assert_eq!(samples.get(cluster, 1, &online), Some((counts, 7)));
    assert!(samples.get(cluster, 2, &online).is_none());
    assert!(samples.get(cluster, 1, &[]).is_none());
    samples
        .entries
        .lock()
        .unwrap()
        .get_mut(&cluster)
        .unwrap()
        .sampled -= std::time::Duration::from_secs(31);
    assert_eq!(samples.get(cluster, 1, &online), Some((counts, 7)));
    samples
        .entries
        .lock()
        .unwrap()
        .get_mut(&cluster)
        .unwrap()
        .sampled -= ProtectionSamples::MAX_AGE;
    assert!(samples.get(cluster, 1, &online).is_none());
}

#[derive(Serialize, Deserialize, ToSchema)]
#[schema(as = StorageClusterHealth)]
pub(crate) struct Health {
    pub state: String,
    pub checked_at: i64,
    pub tracked: i64,
    pub readable: i64,
    pub fully_protected: i64,
    pub pending_bytes: i64,
    pub complete_copies: Option<i64>,
    pub online_members: usize,
    pub total_members: usize,
    pub online_primary: usize,
    pub primary_domains: usize,
    pub effective_acknowledgement: Option<Acknowledgement>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[schema(as = StorageClusterSpace)]
pub(crate) struct Space {
    pub groups: usize,
    pub writable_groups: usize,
    pub logical_bytes: u64,
    pub primary_used_bytes: u64,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[schema(as = StorageClusterBackupGroup)]
pub(crate) struct BackupGroup {
    pub cluster: Uuid,
    pub storage_group: Option<String>,
    pub pending: i64,
    pub verified: i64,
    pub pending_bytes: i64,
    pub oldest_pending: Option<i64>,
    pub last_verified: Option<i64>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[schema(as = StorageClusterBackupPoints)]
pub(crate) struct BackupPoints {
    pub entries: Vec<BackupPoint>,
    pub after: Option<Uuid>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[schema(as = StorageClusterBackupPoint)]
pub(crate) struct BackupPoint {
    pub storage: Uuid,
    pub name: String,
    pub group: String,
    pub missing_bodies: i64,
    pub missing_metadata: i64,
    pub published_revision: i64,
    pub evidence_revision: i64,
    pub recoverable_through: Option<u64>,
}

#[async_trait::async_trait]
pub(crate) trait StorageClusters:
    super::storage_recovery::RecoveryCatalog + ClusterRuns + Send + Sync
{
    async fn takeover_targets(&self, principal: &Principal, media: &[Uuid]) -> Result<Vec<Target>>;
    async fn takeover(
        &self,
        principal: &Principal,
        key: &Key,
        catalog: Uuid,
        anchor: &Manifest,
        input: Takeover,
    ) -> Result<Cluster>;
    async fn overview(&self) -> Result<Overview>;
    async fn backup_points(
        &self,
        principal: &Principal,
        id: Uuid,
        after: Option<Uuid>,
    ) -> Result<BackupPoints>;
    async fn verify_backups(&self, principal: &Principal, id: Uuid, revision: i64) -> Result<()>;
    async fn knows_layout(&self, anchor: &Manifest) -> Result<bool>;
    async fn placement_snapshot(&self, id: Uuid) -> Result<(Cluster, Vec<Target>)>;
    async fn health(&self, principal: &Principal, id: Uuid) -> Result<Health> {
        self.sample_health(principal, id, None).await
    }
    async fn sample_health(
        &self,
        principal: &Principal,
        id: Uuid,
        samples: Option<&ProtectionSamples>,
    ) -> Result<Health>;
    async fn space(&self, principal: &Principal, id: Uuid) -> Result<Space>;
    async fn start_move(
        &self,
        principal: &Principal,
        id: Uuid,
        input: MoveInput,
    ) -> Result<MemberMove>;
    async fn move_state(
        &self,
        principal: &Principal,
        id: Uuid,
        job: Uuid,
        revision: i64,
        action: &str,
    ) -> Result<MemberMove>;
    async fn poll_move(&self, allow_io: bool, active: &[Uuid]) -> Result<Option<MoveStep>>;
    #[cfg(test)]
    async fn next_move_step(&self, allow_io: bool) -> Result<Option<MoveStep>> {
        self.poll_move(allow_io, &[]).await
    }
    #[cfg(test)]
    async fn advance_move(&self) -> Result<Option<MoveStep>> {
        self.next_move_step(true).await
    }
    async fn claim_move_copy(
        &self,
        job: &MemberMove,
        slot: Uuid,
        receipt: &super::storage_payload::Receipt,
    ) -> Result<Option<Uuid>>;
    async fn renew_move_copy(&self, job: Uuid, token: Uuid) -> Result<bool>;
    async fn release_move_copy(&self, job: Uuid, token: Uuid) -> Result<()>;
    async fn move_rate(&self, cluster: Uuid, source: Uuid) -> Result<Option<u64>>;
    async fn move_live(&self, id: Uuid, source: Uuid, target: Uuid) -> Result<bool>;
    async fn redirect_failed_backup(
        &self,
        retained: Uuid,
        slot: Uuid,
        failed: Uuid,
        unreadable: bool,
        receipt: &super::storage_payload::Receipt,
    ) -> Result<()>;
    async fn retained_backups(
        &self,
        job: Uuid,
        slot: Uuid,
        receipt: &super::storage_payload::Receipt,
        borrow: Option<Uuid>,
    ) -> Result<Vec<Uuid>>;
    async fn retain_rollback_backup(
        &self,
        job: Uuid,
        original: Uuid,
        slot: Uuid,
        receipt: &super::storage_payload::Receipt,
        token: Option<Uuid>,
    ) -> Result<bool>;
    async fn moved_backup(
        &self,
        key: &crate::content::codec::Key,
        job: Uuid,
        slot: Uuid,
        receipt: &super::storage_payload::Receipt,
        completion: Option<&super::storage_transfer::Completion>,
        token: Option<Uuid>,
    ) -> Result<()>;
    async fn move_evidence(
        &self,
        id: Uuid,
        media: Uuid,
        namespace: Uuid,
        proof: Option<&super::storage_recovery::Proof>,
        token: Option<Uuid>,
    ) -> Result<()>;
    async fn create(&self, principal: &Principal, key: &Key, input: Create) -> Result<Cluster>;
    async fn update(&self, principal: &Principal, id: Uuid, input: Update) -> Result<Cluster>;
    async fn add_members(&self, principal: &Principal, id: Uuid, input: Members)
    -> Result<Cluster>;
    async fn preview_groups(
        &self,
        principal: &Principal,
        id: Uuid,
        input: Members,
    ) -> Result<GroupPreview>;
    async fn enable_groups(
        &self,
        principal: &Principal,
        id: Uuid,
        input: Members,
    ) -> Result<Cluster>;
    async fn member_state(
        &self,
        principal: &Principal,
        id: Uuid,
        media: Uuid,
        input: MemberState,
    ) -> Result<Cluster>;
    async fn announce(
        &self,
        node: &NodeState,
        key: &Key,
        run: super::session::Run,
        input: Announcement,
    ) -> Result<Registration> {
        self.announce_at(node, key, run, input, None).await
    }
    async fn announce_at(
        &self,
        node: &NodeState,
        key: &Key,
        run: super::session::Run,
        input: Announcement,
        observed: Option<i64>,
    ) -> Result<Registration>;
    async fn sample_capacity(
        &self,
        node: &NodeState,
        key: &Key,
        run: super::session::Run,
        sample: CapacitySample,
    ) -> Result<bool>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_matches_admission_and_guaranteed_tolerance() {
        let rows = Layout::catalog();
        let unique: std::collections::HashSet<_> =
            rows.iter().map(|p| (p.data, p.parity, p.copies)).collect();
        assert_eq!(rows.len(), unique.len());
        for k in 0..=25 {
            for m in 0..=6 {
                for e in 0..=25 {
                    let layout = Layout {
                        data_shards: k,
                        parity_shards: m,
                        extra_copies: e,
                        ..Layout::default()
                    };
                    assert_eq!(layout.supported(), unique.contains(&(k, m, e)));
                }
            }
        }
        for p in rows {
            assert!(p.members as usize <= Layout::PLAN_MEMBERS);
            assert_eq!(p.members, (p.data + p.parity) * (p.copies + 1));
            assert_eq!(p.tolerance, (p.parity + 1) * (p.copies + 1) - 1);
        }
        assert!(unique.contains(&(1, 0, 23)) && !unique.contains(&(1, 0, 24)));
    }

    #[test]
    fn region_names_do_not_create_failure_domains() {
        let members: Vec<_> = ["a", "b"]
            .into_iter()
            .map(|region| Member {
                media_id: Uuid::new_v4(),
                node_id: Uuid::new_v4(),
                state: "available".into(),
                topology: Topology {
                    url: "tcp://storage.example:9003".into(),
                    region: Some(region.into()),
                    storage_group: "host".into(),
                    purpose: "primary".into(),
                },
            })
            .collect();
        let mut manifest = Manifest {
            record_id: Uuid::now_v7(),
            format_version: FORMAT,
            cluster_id: Uuid::new_v4(),
            deployment_id: Uuid::new_v4(),
            publication_key: [1; 32],
            takeover_epoch: 1,
            revision: 1,
            previous: None,
            groups: vec![Group {
                replacing: None,
                id: Uuid::new_v4(),
                layout: Layout::default(),
                members: members.iter().map(|m| m.media_id).collect(),
            }],
            members,
        };
        assert!(manifest.validate().is_err());
        manifest.members[1].topology.storage_group = "host-2".into();
        assert!(manifest.validate().is_ok());
        let mut swap = manifest.clone();
        let from = swap.members[0].media_id;
        let mut spare = swap.members[0].clone();
        spare.media_id = Uuid::now_v7();
        spare.node_id = Uuid::now_v7();
        spare.state = "spare".into();
        let to = spare.media_id;
        swap.members.push(spare);
        assert!(
            swap.clone()
                .replace_disk(from, swap.members[1].media_id, &[], false)
                .is_err()
        );
        let id = swap.replace_disk(from, to, &[], false).unwrap();
        assert!(swap.clone().replace_disk(from, to, &[], false).is_err());
        swap.finish_replacement(id, from, to, true).unwrap();
        assert_eq!(swap.groups[0].members[0], to);
        manifest.members[1].topology.storage_group = "host".into();
        manifest.groups[0].layout.data_shards = 2;
        manifest.groups[0].layout.extra_copies = 0;
        assert!(manifest.validate().is_ok());
    }
}
