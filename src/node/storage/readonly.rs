use super::frozen::{Medium, Scope};
use crate::{
    config::{Budget, node::NodeConfig},
    rpc::{
        transport::{
            connection::{Connection, Stream},
            control, message, noise,
        },
        wire::{self, storage_recovery_server::StorageRecovery},
    },
};
use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, TryStreamExt, stream::BoxStream};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::{io::AsyncReadExt, net::TcpListener, task::JoinSet};
use tonic::{Request, Response, Status};
use uuid::Uuid;

pub(crate) const CREDENTIAL_ENV: &str = "MOKYU_STORAGE_RECOVERY_TOKEN_FILE";

pub(crate) async fn credential(path: &Path) -> Result<String> {
    let bytes = crate::storage::local::read_bounded(path, 4096).await?;
    let text = std::str::from_utf8(&bytes)?.trim_end_matches(['\r', '\n']);
    ensure!(
        text.len() >= 32 && text.bytes().all(|b| b.is_ascii_graphic()),
        "invalid recovery credential file"
    );
    Ok(text.to_owned())
}

struct Service {
    medium: Arc<Medium>,
    fingerprint: String,
    slots: Arc<Semaphore>,
    inspections: Arc<Semaphore>,
}

impl Service {
    fn permit(&self, slots: &Arc<Semaphore>) -> Result<OwnedSemaphorePermit, Status> {
        slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("recovery reader is busy"))
    }

    fn medium(&self, id: &str) -> Result<Arc<Medium>, Status> {
        if Uuid::parse_str(id).ok() != Some(self.medium.identity.media.media_id) {
            return Err(Status::failed_precondition("source medium changed"));
        }
        Ok(self.medium.clone())
    }
}

#[tonic::async_trait]
impl StorageRecovery for Service {
    async fn identify(
        &self,
        _request: Request<wire::RecoveryIdentify>,
    ) -> Result<Response<wire::StorageInspection>, Status> {
        let permit = self.permit(&self.inspections)?;
        let m = self.medium.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            m.check()
        })
        .await
        .map_err(error)?
        .map_err(error)?;
        Ok(Response::new(wire::StorageInspection {
            identity_json: serde_json::to_vec(&self.medium.identity).map_err(error)?,
        }))
    }

    type InventoryStream = BoxStream<'static, Result<wire::StorageResult, Status>>;
    async fn inventory(
        &self,
        request: Request<wire::RecoveryScan>,
    ) -> Result<Response<Self::InventoryStream>, Status> {
        let permit = self.permit(&self.slots)?;
        let request = request.into_inner();
        let medium = self.medium(&request.medium)?;
        if Uuid::parse_str(&request.view).ok() != Some(medium.identity.view) {
            return Err(Status::failed_precondition("frozen inventory view changed"));
        }
        let namespace = Uuid::parse_str(&request.namespace)
            .map_err(|_| Status::invalid_argument("invalid namespace"))?;
        let scope = match request.scope.as_str() {
            "layouts" => Scope::Layouts,
            "history" => Scope::History,
            "recovery" => Scope::Recovery,
            _ => return Err(Status::invalid_argument("invalid recovery scope")),
        };
        let prefix = request
            .prefix
            .try_into()
            .map_err(|_| Status::invalid_argument("invalid directory prefix"))?;
        let mut pages = medium.pages(namespace, scope, prefix);
        Ok(Response::new(async_stream::try_stream! {
            let _permit=permit;
            while let Some(page)=pages.try_next().await.map_err(error)? {
                yield wire::StorageResult {result_json:serde_json::to_vec(&page).map_err(error)?};
            }
        }.boxed()))
    }

    async fn read(
        &self,
        request: Request<wire::RecoveryRead>,
    ) -> Result<Response<wire::RecoveryBytes>, Status> {
        let permit = self.permit(&self.slots)?;
        let request = request.into_inner();
        let medium = self.medium(&request.medium)?;
        let receipt = serde_json::from_slice(&request.receipt_json)
            .map_err(|_| Status::invalid_argument("invalid fragment receipt"))?;
        let read = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            medium.range(&receipt, request.offset, request.length)
        })
        .await
        .map_err(error)?
        .map_err(error)?;
        Ok(Response::new(read))
    }
}

fn error(e: impl std::fmt::Display) -> Status {
    tracing::debug!(error=%e,"offline recovery read failed");
    Status::failed_precondition("source data is unavailable or failed validation")
}

async fn dispatch(service: Arc<Service>, mut stream: Stream) {
    let result = async {
        let method = async {
            let number = stream.read_u16().await.map_err(message::io)?;
            wire::NodeMethod::try_from(i32::from(number))
                .map_err(|_| Status::unimplemented("unknown recovery operation"))
        };
        let method = tokio::time::timeout(Duration::from_secs(5), method)
            .await
            .map_err(|_| Status::deadline_exceeded("recovery operation timed out"))??;
        macro_rules! input {
            () => {
                Request::new(
                    tokio::time::timeout(
                        Duration::from_secs(10),
                        control::input(&mut stream, 32 * 1024),
                    )
                    .await
                    .map_err(|_| Status::deadline_exceeded("recovery request timed out"))??,
                )
            };
        }
        macro_rules! send {
            ($reply:expr) => {
                tokio::time::timeout(
                    Duration::from_secs(60),
                    message::send_message(&mut stream, &$reply, 8 * 1024 * 1024),
                )
                .await
                .map_err(|_| Status::deadline_exceeded("recovery reply timed out"))?
                .map_err(|_| Status::unavailable("recovery connection lost"))?
            };
        }
        match method {
            wire::NodeMethod::StorageRecoveryIdentify => {
                let reply = service.identify(input!()).await?.into_inner();
                send!(reply);
            }
            wire::NodeMethod::StorageRecoveryRead => {
                let reply = service.read(input!()).await?.into_inner();
                send!(reply);
            }
            wire::NodeMethod::StorageRecoveryInventory => {
                let mut pages = service.inventory(input!()).await?.into_inner();
                while let Some(page) = pages.try_next().await? {
                    send!(page);
                }
            }
            _ => {
                return Err(Status::permission_denied(
                    "operation unavailable on recovery listener",
                ));
            }
        }
        message::finish(&mut stream)
            .await
            .map_err(|_| Status::unavailable("recovery connection lost"))
    }
    .await;
    if let Err(status) = result {
        let _ = message::status(&mut stream, &status).await;
    }
}

async fn read_secret(path: &Path, source: &Path) -> Result<std::path::PathBuf> {
    let real = tokio::fs::canonicalize(path).await?;
    ensure!(
        !real.starts_with(source),
        "recovery credentials must be outside the source directory"
    );
    Ok(real)
}

pub(crate) async fn serve(config: NodeConfig, budget: Budget) -> Result<()> {
    use crate::cluster::{certificate, directory};
    let source = tokio::fs::canonicalize(&config.instance.data_path).await?;
    let path = std::env::var_os(CREDENTIAL_ENV).context("set MOKYU_STORAGE_RECOVERY_TOKEN_FILE")?;
    let token = Arc::new(zeroize::Zeroizing::new(
        credential(&read_secret(Path::new(&path), &source).await?).await?,
    ));
    let private = if let Some(path) = std::env::var_os("MOKYU_STORAGE_RECOVERY_KEY_FILE") {
        let key = crate::storage::local::read_bounded(
            &read_secret(Path::new(&path), &source).await?,
            256,
        )
        .await?;
        certificate::decode::<32>(std::str::from_utf8(&key)?.trim_end_matches(['\r', '\n']))?
    } else {
        certificate::generate_static()?
    };
    let private = Arc::new(zeroize::Zeroizing::new(private));
    let fingerprint = noise::fingerprint(&certificate::static_public(&private)?);
    let medium = Medium::open(source)?;
    let listener = TcpListener::bind(directory::listen(&config.instance)?).await?;
    let status_addr = crate::storage::native::recovery::probe::address(&config.instance)?;
    let status_listener = TcpListener::bind(status_addr).await?;
    let service = Arc::new(Service {
        medium,
        fingerprint,
        slots: Arc::new(Semaphore::new(budget.storage_read_slots)),
        inspections: Arc::new(Semaphore::new(budget.storage_control_slots)),
    });
    let current = service.clone();
    let router=axum::Router::new().route("/status", axum::routing::get(move || {
        let service=current.clone();
        async move {
            let ready=service.identify(Request::new(wire::RecoveryIdentify{})).await.is_ok();
            axum::Json(serde_json::json!({"version":env!("CARGO_PKG_VERSION"),"role":"storage","work":"recovery","ready":ready,
                "media_id":service.medium.identity.media.media_id,"cluster_id":service.medium.identity.manifest.cluster_id,"peer_fingerprint":service.fingerprint}))
        }
    }));
    let (_stop, stopping) = tokio::sync::watch::channel(false);
    let status = crate::runtime::listeners::serve_http(
        status_listener,
        router,
        Arc::new(Semaphore::new(4)),
        4,
        stopping,
    );
    let connections = Arc::new(Semaphore::new(budget.request_connections));
    let streams = Arc::new(Semaphore::new(
        budget.storage_control_slots + budget.storage_read_slots,
    ));
    let mut tasks = JoinSet::new();
    let shutdown = crate::runtime::roles::shutdown_signal();
    tokio::pin!(status, shutdown);
    loop {
        tokio::select! {
            stopped= &mut status=>return stopped,
            _=&mut shutdown=>return Ok(()),
            accepted=listener.accept()=>{
                let (tcp,_)=accepted?;
                let Ok(permit)=connections.clone().try_acquire_owned() else {continue;};
                let (private,token,service,streams)=(private.clone(),token.clone(),service.clone(),streams.clone());
                tasks.spawn(async move {
                    let Ok(socket)=noise::recovery_accept(tcp,&private,&token).await else{return};
                    let (_conn,mut incoming)=Connection::from_socket(socket,false,16,streams,Some(permit));
                    let mut calls=JoinSet::new();
                    loop {tokio::select!{
                        stream=incoming.recv()=>match stream{Some(stream)=>{calls.spawn(dispatch(service.clone(),stream));},None=>break},
                        _=calls.join_next(),if !calls.is_empty()=>{}
                    }}
                });
            }
            _=tasks.join_next(),if !tasks.is_empty()=>{}
        }
    }
}
