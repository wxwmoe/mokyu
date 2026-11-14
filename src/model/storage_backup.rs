use super::{
    storage_cluster::{Member, placement::Status},
    storage_payload::Receipt,
    storage_transfer::Completion,
};
use crate::content::codec::Key;
use anyhow::Result;
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

#[derive(Clone, Debug)]
pub(crate) struct File {
    pub media: Uuid,
    pub receipt: Receipt,
    pub verified: bool,
    pub recheck: bool,
    pub verify_since: i64,
}

pub(crate) fn choose<'a>(
    members: &'a [Member],
    status: &HashMap<Uuid, Status>,
    group: Option<&str>,
    occupied: &HashSet<String>,
    bytes: u64,
) -> Option<&'a Member> {
    members
        .iter()
        .filter(|m| {
            m.topology.purpose == "backup"
                && m.state == "available"
                && group.map_or_else(
                    || !occupied.contains(&m.topology.storage_group),
                    |g| g == m.topology.storage_group,
                )
                && status
                    .get(&m.media_id)
                    .is_some_and(|s| s.online && !s.draining && s.free >= bytes)
        })
        .min_by(|a, b| {
            a.topology
                .storage_group
                .cmp(&b.topology.storage_group)
                .then_with(|| status[&b.media_id].free.cmp(&status[&a.media_id].free))
                .then_with(|| a.media_id.cmp(&b.media_id))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::storage_cluster::Topology;

    #[test]
    fn copies_use_distinct_groups_and_keep_their_assigned_group() {
        let nodes: Vec<_> = [("a", 4), ("a", 9), ("b", 7)]
            .into_iter()
            .enumerate()
            .map(|(index, (group, free))| {
                let id = Uuid::from_u128(1 + index as u128);
                (
                    Member {
                        node_id: id,
                        media_id: id,
                        state: "available".into(),
                        topology: Topology {
                            url: "tcp://test:9003".into(),
                            region: None,
                            storage_group: group.into(),
                            purpose: "backup".into(),
                        },
                    },
                    free,
                )
            })
            .collect();
        let status = nodes
            .iter()
            .map(|(m, free)| {
                (
                    m.media_id,
                    Status {
                        online: true,
                        draining: false,
                        free: *free,
                        requests: None,
                    },
                )
            })
            .collect();
        let members: Vec<_> = nodes.into_iter().map(|(m, _)| m).collect();
        let taken = ["a".to_owned()].into_iter().collect();
        assert_eq!(
            choose(&members, &status, None, &HashSet::new(), 3)
                .unwrap()
                .media_id,
            members[1].media_id
        );
        assert_eq!(
            choose(&members, &status, None, &taken, 3).unwrap().media_id,
            members[2].media_id
        );
        assert!(choose(&members, &status, Some("b"), &taken, 8).is_none());
        let mut draining = status.clone();
        for member in &members[..2] {
            draining.get_mut(&member.media_id).unwrap().draining = true;
        }
        assert_eq!(
            choose(&members, &draining, None, &HashSet::new(), 3)
                .unwrap()
                .media_id,
            members[2].media_id
        );
    }
}

#[derive(Clone, Copy)]
pub(crate) struct DiscardKey {
    pub media: Uuid,
    pub fragment: Uuid,
}

#[derive(Clone, Debug)]
pub(crate) struct Discard {
    pub media: Uuid,
    pub receipt: Receipt,
    pub token: Uuid,
    pub expires: i64,
}

#[async_trait::async_trait]
pub(crate) trait Backups: Send + Sync {
    async fn backfill_backups(&self) -> Result<bool>;
    async fn find_backup_discard(&self, busy: &[Uuid]) -> Result<Option<DiscardKey>>;
    async fn take_backup_discard(&self, key: DiscardKey, busy: &[Uuid]) -> Result<Option<Discard>>;
    #[cfg(test)]
    async fn claim_backup_discard(&self, busy: &[Uuid]) -> Result<Option<Discard>> {
        let Some(key) = self.find_backup_discard(busy).await? else {
            return Ok(None);
        };
        self.take_backup_discard(key, busy).await
    }
    async fn renew_discard_witness(&self, item: &Discard, slot: Uuid, media: Uuid) -> Result<i64>;
    // A relocated file needs a fresh proof from its current owner before removal.
    async fn discard_witness(
        &self,
        item: &Discard,
        proof: Option<(&Key, &Completion)>,
    ) -> Result<Option<(Uuid, Uuid)>>;
    async fn defer_backup_discard(&self, item: &Discard, retry_at: Option<i64>) -> Result<()>;
    async fn can_quarantine_discard(&self, item: &Discard) -> Result<bool>;
    async fn finish_backup_discard(&self, item: &Discard) -> Result<()>;
    async fn backup_file(&self, id: Uuid, sequence: u32, shard: u16) -> Result<File>;
    async fn backup_link(&self, id: Uuid) -> Result<super::storage_recovery::Link>;
    async fn reset_evidence(&self, id: Uuid, media: Uuid, sequence: u32, shard: u16) -> Result<()>;
    async fn backup_evidence(
        &self,
        id: Uuid,
        media: Uuid,
    ) -> Result<
        Option<(
            super::storage_recovery::Proof,
            super::storage_cluster::Manifest,
        )>,
    >;
    async fn backup_published(
        &self,
        id: Uuid,
        media: Uuid,
        sequence: u32,
        shard: u16,
        revision: u64,
        link: &super::storage_recovery::Link,
    ) -> Result<()>;
    async fn backup_accept(&self, key: &Key, id: Uuid, proof: &Completion) -> Result<()>;
}
