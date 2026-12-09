use super::{connection::Connection, noise::Lane, pool::Pool};
use crate::{
    cluster::{IdentityFile, directory::Endpoint},
    model::cluster::NodeSessions,
    rpc::client::Client,
};
use anyhow::{Context, Result, ensure};
use futures_util::StreamExt;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock, Weak},
    time::{Duration, Instant},
};
use uuid::Uuid;

pub(crate) struct Local {
    pub file: IdentityFile,
    pub pool: Arc<Pool>,
    pub nodes: Arc<dyn NodeSessions>,
}
#[derive(Clone)]
pub(crate) enum Routes {
    Control(Arc<OnceLock<Local>>),
    Node(Weak<Client>),
    #[cfg(test)]
    Fixture,
}

#[derive(Clone)]
enum Resolver {
    Control(Arc<dyn NodeSessions>),
    Node(Weak<Client>),
}

impl Resolver {
    async fn resolve(&self, id: Uuid) -> Result<Option<Endpoint>> {
        match self {
            Self::Control(nodes) => nodes.node_endpoint(id).await,
            Self::Node(node) => {
                match node
                    .upgrade()
                    .context("local node stopped")?
                    .resolve_peer(id, None)
                    .await
                {
                    Err(status) if status.code() == tonic::Code::NotFound => Ok(None),
                    result => Ok(result?),
                }
            }
        }
    }
}

struct Cached {
    checked: Instant,
    revision: i64,
    endpoint: Endpoint,
}

type Cache = Mutex<HashMap<Uuid, Cached>>;
const FRESH: Duration = Duration::from_secs(15);

#[derive(Default)]
pub(crate) struct Contacts {
    routes: OnceLock<Routes>,
    recent: Arc<Cache>,
    lookups: crate::runtime::locks::Locks<Uuid>,
    follow: OnceLock<tokio::task::AbortHandle>,
}

impl Drop for Contacts {
    fn drop(&mut self) {
        if let Some(task) = self.follow.get() {
            task.abort();
        }
    }
}

impl Contacts {
    pub(crate) fn bind(&self, routes: Routes) {
        self.routes.get_or_init(|| routes);
    }
    pub(crate) fn different_region(&self, id: Uuid, local: &str) -> bool {
        self.recent.lock().unwrap().get(&id).is_some_and(|entry| {
            entry
                .endpoint
                .region
                .as_deref()
                .is_some_and(|region| region != local)
        })
    }
    pub(crate) fn connection<'a>(
        &'a self,
        id: Uuid,
        url: &'a str,
        lane: Lane,
    ) -> futures_util::future::BoxFuture<'a, Result<Connection>> {
        self.lookup(id, Some(url), lane)
    }
    pub(crate) fn by_id(
        &self,
        id: Uuid,
        lane: Lane,
    ) -> futures_util::future::BoxFuture<'_, Result<Connection>> {
        self.lookup(id, None, lane)
    }
    fn lookup<'a>(
        &'a self,
        id: Uuid,
        url: Option<&'a str>,
        lane: Lane,
    ) -> futures_util::future::BoxFuture<'a, Result<Connection>> {
        Box::pin(async move {
            let routes = self.routes.get();
            #[cfg(test)]
            if matches!(routes, None | Some(Routes::Fixture))
                || matches!(routes,Some(Routes::Control(local)) if local.get().is_none())
            {
                return crate::node::storage::server::tests::connection(
                    id,
                    url.context("fixture peer requires a URL")?,
                    lane,
                )
                .await;
            }
            let routes = routes.context("node transport is not configured")?;
            let node;
            let (file, pool, resolver) = match routes {
                Routes::Node(remote) => {
                    node = remote.upgrade().context("local node stopped")?;
                    (&node.file, node.pool()?, Resolver::Node(remote.clone()))
                }
                Routes::Control(local) => {
                    let local = local.get().context("control transport not ready")?;
                    (
                        &local.file,
                        &local.pool,
                        Resolver::Control(local.nodes.clone()),
                    )
                }
                #[cfg(test)]
                Routes::Fixture => unreachable!(),
            };
            let deployment = file.certificate.claims.deployment_id;
            self.follow.get_or_init(|| {
                let pool = Arc::downgrade(pool);
                let recent = Arc::downgrade(&self.recent);
                let resolver = resolver.clone();
                let authority = file.authority.clone();
                let mut revision = pool.upgrade().unwrap().revision.subscribe();
                tokio::spawn(async move {
                    while revision.changed().await.is_ok() {
                        let version = *revision.borrow_and_update();
                        let (Some(pool), Some(recent)) = (pool.upgrade(), recent.upgrade()) else {
                            break;
                        };
                        let ids: Vec<_> = recent.lock().unwrap().keys().copied().collect();
                        futures_util::stream::iter(ids)
                            .for_each_concurrent(8, |id| {
                                let refresh = Self::refresh(
                                    &recent, &pool, &resolver, &authority, deployment, id, version,
                                );
                                async move {
                                    let _ = refresh.await;
                                }
                            })
                            .await;
                    }
                })
                .abort_handle()
            });
            let revision = *pool.revision.borrow();
            let cached = || {
                self.recent
                    .lock()
                    .unwrap()
                    .get(&id)
                    .filter(|e| e.checked.elapsed() < FRESH && e.revision == revision)
                    .map(|e| e.endpoint.clone())
            };
            let endpoint = match cached() {
                Some(endpoint) => endpoint,
                None => {
                    let _lookup = self.lookups.get(id).lock_owned().await;
                    match cached() {
                        Some(endpoint) => endpoint,
                        None => Self::refresh(
                            &self.recent,
                            pool,
                            &resolver,
                            &file.authority,
                            deployment,
                            id,
                            revision,
                        )
                        .await?
                        .context("peer has no current endpoint")?,
                    }
                }
            };
            ensure!(
                url.is_none_or(|u| endpoint.url == u),
                "peer address differs from its authorization"
            );
            let connection = pool
                .connection_at(file, &endpoint, lane, Some(revision))
                .await?;
            ensure!(
                *pool.revision.borrow() == revision,
                "peer directory changed while connecting"
            );
            Ok(connection)
        })
    }

    async fn refresh(
        recent: &Cache,
        pool: &Pool,
        resolver: &Resolver,
        authority: &str,
        deployment: Uuid,
        id: Uuid,
        revision: i64,
    ) -> Result<Option<Endpoint>> {
        let next = resolver.resolve(id).await?;
        if let Some(e) = &next {
            ensure!(
                e.certificate.claims.node_id == id,
                "unexpected peer identity"
            );
            e.validate(authority, deployment)?;
        }
        let mut entries = recent.lock().unwrap();
        ensure!(
            *pool.revision.borrow() == revision,
            "peer directory changed during lookup"
        );
        if let Some(previous) = entries.get(&id) {
            if !next.as_ref().is_some_and(|e| {
                e.certificate == previous.endpoint.certificate && e.url == previous.endpoint.url
            }) {
                pool.retire_endpoint(
                    &previous.endpoint.certificate,
                    next.as_ref()
                        .is_some_and(|e| e.certificate == previous.endpoint.certificate),
                );
            }
        }
        if let Some(e) = &next {
            if entries.len() >= 1024 && !entries.contains_key(&id) {
                entries.retain(|_, v| v.checked.elapsed() < FRESH);
            }
            if entries.len() < 1024 || entries.contains_key(&id) {
                entries.insert(
                    id,
                    Cached {
                        checked: Instant::now(),
                        revision,
                        endpoint: e.clone(),
                    },
                );
            }
        } else {
            entries.remove(&id);
        }
        Ok(next)
    }
}
