use super::*;
use crate::{
    content::fragment::Area,
    model::{
        storage_cluster::Manifest,
        storage_recovery::{Link, Proof, verify},
        storage_transfer::{Action, Destination, SignedGrant},
    },
    storage::native::{
        control::{Control, Snapshot},
        transport::{Inventory, Pool, Renewal},
    },
};
use std::sync::Arc;

pub(crate) struct Scanner {
    pub(super) clusters: Arc<dyn StorageClusters>,
    control: Arc<Control>,
    pub(super) pool: Arc<Pool>,
    pub anchor: Manifest,
    accepted: tokio::sync::Mutex<Option<Uuid>>,
    pub(super) backup_group: Option<String>,
}

#[async_trait::async_trait]
impl Renewal for Scanner {
    async fn renew(&self, signed: &SignedGrant) -> Result<SignedGrant> {
        let view = self.view(None).await?;
        Ok(self
            .grant(
                &view,
                signed.grant.media,
                signed.grant.action.clone(),
                Some(signed),
            )?
            .authorization)
    }
}

impl Scanner {
    pub async fn open(
        clusters: Arc<dyn StorageClusters>,
        control: Arc<Control>,
        cluster: Uuid,
        backup_group: Option<String>,
    ) -> Result<Arc<Self>> {
        let (value, _) = clusters.placement_snapshot(cluster).await?;
        Ok(Arc::new(Self {
            clusters,
            control: control.clone(),
            pool: Arc::new(Pool::routed(Duration::from_secs(90), control.routes())),
            anchor: value.manifest,
            backup_group,
            accepted: Default::default(),
        }))
    }

    pub(super) async fn view(&self, refresh: Option<Uuid>) -> Result<Arc<Snapshot>> {
        self.control.recovery_view(
                &self.anchor,
                self.backup_group.is_some(),
                &self.accepted,
                refresh,
            )
            .await
    }

    pub(super) fn grant(
        &self,
        view: &Snapshot,
        media: Uuid,
        action: Action,
        previous: Option<&SignedGrant>,
    ) -> Result<Destination> {
        if let Some(group) = &self.backup_group {
            let belongs = |manifest: &Manifest| {
                manifest.members.iter().any(|m| {
                    m.media_id == media
                        && m.topology.purpose == "backup"
                        && &m.topology.storage_group == group
                })
            };
            ensure!(
                belongs(&view.cluster.manifest)
                    && (matches!(&action, Action::BackupRead { .. }) || belongs(&self.anchor)),
                "media is outside the selected recovery group"
            );
        }
        self.control
            .recovery_target(view, media, action, previous)
    }

    async fn target(&self, media: Uuid, action: Action) -> Result<Destination> {
        let view = self.view(None).await?;
        self.grant(&view, media, action, None)
    }

    pub async fn namespaces(
        self: &Arc<Self>,
        media: Uuid,
    ) -> Result<
        futures_util::stream::BoxStream<
            'static,
            Result<crate::model::storage_recovery::EvidenceEntry>,
        >,
    > {
        let target = self.target(media, Action::Namespaces).await?;
        let mut pages = self.pool.inventory(target, self.clone()).await?;
        Ok(Box::pin(async_stream::try_stream! {
            while let Some(page) = pages.try_next().await? {
                let page = match page { Inventory::Evidence(page) => page,
                    _ => Err(anyhow::anyhow!("expected namespace evidence"))?, };
                for entry in page.entries { yield entry; }
            }
        }))
    }

    async fn cursor(&self, id: Uuid, media: Uuid, scope: &str) -> Result<(i64, u16)> {
        let mut after = None;
        loop {
            let page = self.clusters.catalog_cursors(id, after).await?;
            if page.is_empty() {
                return Ok((0, 0));
            }
            for (revision, cursor) in &page {
                if cursor.media == media && cursor.scope == scope {
                    return Ok((*revision, if cursor.complete { 0 } else { cursor.prefix }));
                }
            }
            let last = &page.last().unwrap().1;
            after = Some((last.media, last.scope.clone()));
        }
    }

    async fn scan(
        self: &Arc<Self>,
        id: Uuid,
        namespace: Uuid,
        media: Uuid,
        scope: &str,
    ) -> Result<Option<Link>> {
        let (mut revision, prefix) = self.cursor(id, media, scope).await?;
        let action = match scope {
            "layouts" => Action::Layouts,
            "history" => Action::History { namespace },
            "recovery" => Action::Scan {
                area: Area::Recovery,
                prefix,
            },
            _ => anyhow::bail!("invalid recovery scan scope"),
        };
        let target = self.target(media, action).await?;
        let mut cursor = Cursor {
            media,
            boot: target.authorization.grant.boot,
            fence: target.authorization.grant.fence,
            manifest: self.anchor.digest()?,
            scan: Uuid::now_v7(),
            scope: scope.into(),
            page: 0,
            prefix,
            complete: false,
        };
        let mut pages = self.pool.inventory(target, self.clone()).await?;
        let mut head = None;
        while let Some(page) = pages.try_next().await? {
            let mut entries = Vec::new();
            match page {
                Inventory::Evidence(page) => {
                    cursor.page = page.number;
                    cursor.complete = page.complete;
                    if cursor.page > 0 {
                        ensure!(page.head == head, "recovery head changed during scan");
                    }
                    head = page.head;
                    for entry in page.entries {
                        if entry.pending || entry.error.is_some() {
                            continue;
                        }
                        if let Some(proof) = entry.proof {
                            entries.push(CatalogEntry::Proof(proof));
                        }
                        if let Some(manifest) = entry.manifest {
                            entries.push(CatalogEntry::Manifest(manifest));
                        }
                    }
                }
                Inventory::Fragments(page) => {
                    cursor.page = page.number;
                    cursor.prefix = page.restart_prefix;
                    cursor.complete = page.complete;
                    for entry in page.entries {
                        if entry.pending || entry.error.is_some() {
                            continue;
                        }
                        if let Some(receipt) = entry.receipt
                            && receipt.header.namespace == namespace
                        {
                            ensure!(
                                (receipt.header.media == media
                                    || self
                                        .anchor
                                        .members
                                        .iter()
                                        .any(|m| m.media_id == media
                                            && m.topology.purpose == "backup"))
                                    && entry.header.as_ref() == Some(&receipt.header),
                                "recovery fragment belongs to another source"
                            );
                            if receipt.header.media != media {
                                entries.push(CatalogEntry::BackupLocation {
                                    fragment: receipt.header.fragment,
                                    media,
                                    namespace,
                                    cluster: self.anchor.cluster_id,
                                });
                            }
                            entries.push(CatalogEntry::Fragment(receipt));
                        }
                    }
                }
            }
            revision = self
                .clusters
                .catalog_checkpoint(id, revision, &cursor, &entries)
                .await?;
        }
        Ok(head)
    }

    pub async fn collect(
        self: &Arc<Self>,
        id: Uuid,
        namespace: Uuid,
        media: &[Uuid],
    ) -> Result<Proof> {
        ensure!(
            !media.is_empty()
                && media.len() <= 256
                && media.iter().collect::<std::collections::HashSet<_>>().len() == media.len(),
            "select distinct recovery members"
        );
        self.clusters
            .catalog_open(id, namespace, &self.anchor)
            .await?;
        let mut heads = Vec::new();
        for member in media {
            self.scan(id, namespace, *member, "layouts").await?;
            if let Some(head) = self.scan(id, namespace, *member, "history").await? {
                heads.push(head);
            }
            self.scan(id, namespace, *member, "recovery").await?;
        }
        let head = verify::rooted_chain(self.clusters.as_ref(), id, &self.anchor, &heads).await?;
        self.clusters.catalog_bind(id, &head).await?;
        let mut after = 0;
        let mut previous = None;
        loop {
            let proofs = self
                .clusters
                .catalog_proofs(id, after, head.publication.revision)
                .await?;
            if proofs.is_empty() {
                break;
            }
            for proof in proofs {
                ensure!(
                    proof.publication.revision == after + 1,
                    "competing or missing recovery publication"
                );
                proof.follows(previous.as_ref())?;
                self.clusters.catalog_index(id, &proof).await?;
                after = proof.publication.revision;
                previous = Some(proof);
            }
        }
        ensure!(
            previous.as_ref() == Some(&head),
            "recovery file index did not reach its head"
        );
        Ok(head)
    }
}
