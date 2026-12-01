use super::{connection::Connection, noise::Lane, pool::Pool};
use crate::{
    cluster::{IdentityFile, directory::Endpoint},
    model::cluster::NodeSessions,
    rpc::client::Client,
};
use anyhow::{Context, Result, ensure};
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

#[derive(Default)]
pub(crate) struct Contacts {
    routes: OnceLock<Routes>,
    recent: Mutex<HashMap<Uuid, (Instant, Endpoint)>>,
}
impl Contacts {
    pub(crate) fn bind(&self, routes: Routes) {
        self.routes.get_or_init(|| routes);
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
            let cached = self
                .recent
                .lock()
                .unwrap()
                .get(&id)
                .filter(|(seen, e)| {
                    seen.elapsed() < Duration::from_secs(15) && url.is_none_or(|u| e.url == u)
                })
                .map(|(_, e)| e.clone());
            let node;
            let (file, pool, endpoint) = match routes {
                Routes::Node(remote) => {
                    node = remote.upgrade().context("local node stopped")?;
                    let endpoint = match cached {
                        Some(e) => e,
                        None => node
                            .resolve_peer(id, None)
                            .await?
                            .context("peer endpoint missing")?,
                    };
                    (&node.file, node.pool()?, endpoint)
                }
                Routes::Control(local) => {
                    let local = local.get().context("control transport not ready")?;
                    let endpoint = match cached {
                        Some(e) => e,
                        None => local
                            .nodes
                            .node_endpoint(id)
                            .await?
                            .context("peer endpoint missing")?,
                    };
                    (&local.file, &local.pool, endpoint)
                }
                #[cfg(test)]
                Routes::Fixture => unreachable!(),
            };
            ensure!(
                endpoint.certificate.claims.node_id == id && url.is_none_or(|u| endpoint.url == u),
                "peer address differs from its authorization"
            );
            endpoint.validate(&file.authority, file.certificate.claims.deployment_id)?;
            {
                let mut cache = self.recent.lock().unwrap();
                if cache.len() >= 1024 {
                    cache.retain(|_, (ts, _)| ts.elapsed() < Duration::from_secs(15));
                }
                if cache.len() < 1024
                    && cache.get(&id).is_none_or(|(ts, e)| {
                        ts.elapsed() >= Duration::from_secs(15) || e != &endpoint
                    })
                {
                    cache.insert(id, (Instant::now(), endpoint.clone()));
                }
            }
            pool.connection(file, &endpoint, lane).await
        })
    }
}
