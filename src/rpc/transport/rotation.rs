use super::{
    connection::{Connection, Stream},
    control,
    noise::Lane,
};
use crate::{
    app::App,
    cluster::{
        IdentityFile,
        certificate::{Certificate, Claims, decode, static_public},
        directory::{Discovery, Endpoint},
        identity::write_identity,
    },
    config::Instance,
    model::node_rotation::Change,
    rpc::wire,
};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use std::{path::Path, sync::Arc, time::Duration};
use tonic::Status;
use uuid::Uuid;

pub(super) async fn handle(
    app: &App,
    claims: &Claims,
    method: wire::NodeMethod,
    stream: &mut Stream,
) -> Result<wire::KeyRotationReply, Status> {
    let key = &app.secrets.credential_key;
    let request: wire::KeyRotation;
    let change = if method == wire::NodeMethod::NodeIdentityConfirm {
        let proof: wire::KeyProof = control::input(stream, 1024).await?;
        Change::Prove(parse(&proof.operation)?)
    } else {
        request = control::input(stream, 1024).await?;
        let operation = if request.operation.is_empty() {
            None
        } else {
            Some(parse(&request.operation)?)
        };
        match (operation, request.public_key.as_deref()) {
            (Some(op), Some(public)) => Change::Prepare(op, public),
            (op, None) => Change::Inspect(op),
            _ => return Err(Status::invalid_argument("rotation operation is required")),
        }
    };
    let row = app
        .node_sessions
        .advance_rekey(claims, change, key)
        .await
        .map_err(|_| Status::permission_denied("node rotation refused"))?;
    let Some(row) = row else {
        return Ok(wire::KeyRotationReply::default());
    };
    if method == wire::NodeMethod::NodeIdentityConfirm
        && matches!(row.phase.as_str(), "fencing" | "committed")
    {
        app.directory.changed.notify_one();
    }
    #[cfg(feature = "fault-injection")]
    if method == wire::NodeMethod::NodeIdentityConfirm {
        if row.phase == "fencing" {
            crate::faults::point("node-key-fenced").await;
        }
        if row.phase == "committed" {
            crate::faults::point("node-key-committed").await;
        }
    }
    let generation = row.expected_generation + 1;
    let certificate = if let Some(public) = &row.public_key {
        let mut next = claims.clone();
        next.credential_generation = generation;
        next.public_key.clone_from(public);
        let (_, certificate) = Certificate::issue(key, next)
            .map_err(|_| Status::internal("cannot sign node certificate"))?;
        serde_json::to_vec(&certificate)
            .map_err(|_| Status::internal("cannot encode node certificate"))?
    } else {
        Vec::new()
    };
    let credential = if method == wire::NodeMethod::NodeIdentityConfirm && row.phase == "committed"
    {
        Some(
            app.node_sessions
                .transport_identity(claims, key)
                .await
                .map_err(|_| Status::permission_denied("node has been revoked"))?
                .credential,
        )
    } else {
        None
    };
    Ok(wire::KeyRotationReply {
        operation: row.operation_id.to_string(),
        generation,
        phase: row.phase,
        certificate_json: certificate,
        retry_at: row.retire_after,
        credential,
    })
}

fn parse(value: &str) -> Result<Uuid, Status> {
    Uuid::parse_str(value)
        .ok()
        .filter(|op| !op.is_nil())
        .ok_or_else(|| Status::invalid_argument("invalid rotation operation"))
}

async fn advance(
    hosts: &crate::cluster::hosts::Hosts,
    path: &Path,
    file: &mut IdentityFile,
    endpoint: &Endpoint,
    conn: &Connection,
) -> Result<bool> {
    use wire::NodeMethod::NodeIdentityRotation;
    let pending = file.pending.as_ref().map(|p| p.operation);
    let row: wire::KeyRotationReply = control::unary(
        conn,
        NodeIdentityRotation,
        &wire::KeyRotation {
            operation: pending.map(|p| p.to_string()).unwrap_or_default(),
            public_key: None,
        },
    )
    .await?;
    if row.operation.is_empty()
        || (pending.is_none()
            && row.phase == "committed"
            && row.generation == file.certificate.claims.credential_generation)
    {
        ensure!(pending.is_none(), "control lost the pending node rotation");
        return Ok(false);
    }
    let operation = parse(&row.operation)?;
    ensure!(
        Some(row.generation) == file.certificate.claims.credential_generation.checked_add(1),
        "unexpected node key generation"
    );
    if pending.is_none() {
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-key-before-stage").await;
        file.stage(operation)?;
        write_identity(path, file).await?;
        #[cfg(feature = "fault-injection")]
        crate::faults::point("node-key-staged").await;
    }
    let staged = file
        .pending
        .as_ref()
        .context("pending identity is missing")?;
    ensure!(
        staged.operation == operation,
        "control selected a different rotation"
    );
    if staged.certificate.is_none() {
        let public = URL_SAFE_NO_PAD.encode(static_public(&decode(&staged.private_key)?)?);
        let prepared: wire::KeyRotationReply = control::unary(
            conn,
            NodeIdentityRotation,
            &wire::KeyRotation {
                operation: operation.to_string(),
                public_key: Some(public),
            },
        )
        .await?;
        ensure!(
            prepared.operation == row.operation && prepared.generation == row.generation,
            "different key preparation"
        );
        file.pending.as_mut().unwrap().certificate =
            Some(serde_json::from_slice(&prepared.certificate_json)?);
        write_identity(path, file).await?;
    }
    prove(hosts, path, file, endpoint).await
}

async fn prove(
    hosts: &crate::cluster::hosts::Hosts,
    path: &Path,
    file: &mut IdentityFile,
    endpoint: &Endpoint,
) -> Result<bool> {
    let operation = file
        .pending
        .as_ref()
        .context("missing pending rotation")?
        .operation;
    let candidate = file.candidate()?;
    let (new_connection, _incoming) =
        control::dial(hosts, &candidate, endpoint, Lane::Control).await?;
    let proof: wire::KeyRotationReply = control::unary(
        &new_connection,
        wire::NodeMethod::NodeIdentityConfirm,
        &wire::KeyProof {
            operation: operation.to_string(),
        },
    )
    .await?;
    ensure!(
        proof.operation == operation.to_string()
            && proof.generation == candidate.certificate.claims.credential_generation,
        "different key confirmation"
    );
    match proof.phase.as_str() {
        "committed" => {
            #[cfg(feature = "fault-injection")]
            crate::faults::point("node-key-before-activation").await;
            let next = file.activate(proof.credential.context("missing node credential")?)?;
            write_identity(path, &next).await?;
            *file = next;
            Ok(true)
        }
        "fencing" => Ok(false),
        _ => anyhow::bail!("invalid rotation confirmation"),
    }
}

async fn observe(
    instance: &Instance,
    file: &mut IdentityFile,
    discovery: Option<&Discovery>,
    local: Option<&Endpoint>,
    pool: Option<&Arc<super::pool::Pool>>,
    registered: &mut Option<super::connection::Connection>,
) -> Result<bool> {
    let path = instance.data_path.join("node.json");
    let mut failure = None;
    for refresh in [false, true] {
        let controls = match (local, discovery) {
            (Some(endpoint), _) if !refresh => vec![endpoint.clone()],
            (Some(_), _) => break,
            (_, Some(directory)) => directory.controls(file, refresh).await?,
            _ => anyhow::bail!("no control directory"),
        };
        for endpoint in controls
            .into_iter()
            .filter(|e| e.certificate.claims.role == "control")
        {
            let result = async {
                if file
                    .pending
                    .as_ref()
                    .is_some_and(|pending| pending.certificate.is_some())
                {
                    return prove(&instance.hosts, &path, file, &endpoint).await;
                }
                let conn = match pool {
                    Some(pool) => pool.connection(file, &endpoint, Lane::Control).await?,
                    None => {
                        control::dial(&instance.hosts, file, &endpoint, Lane::Control)
                            .await?
                            .0
                    }
                };
                if file.pending.is_none() && !registered.as_ref().is_some_and(|c| c.same(&conn)) {
                    let reply: wire::NodeRegistrationReply = control::unary(
                        &conn,
                        wire::NodeMethod::NodeIdentityRegister,
                        &wire::NodeRegistration {
                            url: instance.node_url.clone(),
                            region: instance.region.clone(),
                        },
                    )
                    .await?;
                    ensure!(
                        reply.control_id == endpoint.certificate.claims.node_id.to_string(),
                        "unexpected control identity"
                    );
                    if let Some(pool) = pool {
                        *registered = Some(conn.clone());
                        pool.warm_data(file, &endpoint);
                    }
                }
                if let Some(pool) = pool {
                    let probe = wire::NodeEcho {
                        nonce: u64::from_le_bytes(
                            Uuid::new_v4().as_bytes()[..8].try_into().unwrap(),
                        ),
                    };
                    let start = tokio::time::Instant::now();
                    let response: wire::NodeEcho =
                        control::unary(&conn, wire::NodeMethod::NodeTransportEcho, &probe).await?;
                    ensure!(response == probe, "node probe mismatch");
                    pool.probe(&endpoint.certificate, start.elapsed());
                }
                advance(&instance.hosts, &path, file, &endpoint, &conn).await
            }
            .await;
            match result {
                Ok(changed) => return Ok(changed),
                Err(error) => failure = Some(error),
            }
        }
    }
    Err(failure.unwrap_or_else(|| anyhow::anyhow!("no control is available")))
}

pub(crate) async fn monitor(
    instance: &Instance,
    mut file: IdentityFile,
    local: Option<Endpoint>,
    pool: Option<Arc<super::pool::Pool>>,
    discovery: Option<&Discovery>,
) -> Result<()> {
    let mut registered = None;
    loop {
        match observe(
            instance,
            &mut file,
            discovery,
            local.as_ref(),
            pool.as_ref(),
            &mut registered,
        )
        .await
        {
            Ok(true) => {
                tracing::info!(node=%file.certificate.claims.node_id, generation=file.certificate.claims.credential_generation, "node key rotation committed; restarting listeners");
                crate::runtime::reload_identity();
                return std::future::pending().await;
            }
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(%error, "node identity registration or rotation will be retried");
                file =
                    crate::cluster::identity::read_identity(&instance.data_path.join("node.json"))
                        .await?
                        .context("node identity disappeared")?;
            }
        }
        tokio::time::sleep(Duration::from_secs(if file.pending.is_some() {
            2
        } else {
            15
        }))
        .await;
    }
}

pub(super) fn loopback(instance: &Instance, file: &IdentityFile) -> Result<Endpoint> {
    let mut address = crate::cluster::directory::listen(instance)?;
    if address.ip().is_unspecified() {
        address.set_ip(if address.is_ipv4() {
            std::net::Ipv4Addr::LOCALHOST.into()
        } else {
            std::net::Ipv6Addr::LOCALHOST.into()
        });
    }
    Ok(Endpoint {
        certificate: file.certificate.clone(),
        region: instance.region.clone(),
        url: format!("tcp://{address}"),
    })
}

pub(crate) async fn resume_control(app: Arc<App>, mut file: IdentityFile) -> Result<IdentityFile> {
    if file.pending.is_none() {
        return Ok(file);
    }
    let endpoint = loopback(&app.config.instance, &file)?;
    let listener =
        tokio::net::TcpListener::bind(crate::cluster::directory::listen(&app.config.instance)?)
            .await?;
    let responder = Arc::new(file.clone());
    let mut tasks = tokio::task::JoinSet::new();
    let server = async {
        loop {
            tokio::select! {
                result = listener.accept(), if tasks.len() < 8 => {
                    let (socket, peer) = result?;
                    if !peer.ip().is_loopback() && peer.ip() != listener.local_addr()?.ip() { continue; }
                    tasks.spawn(control::incoming(app.clone(), socket, responder.clone()));
                }
                _ = tasks.join_next(), if !tasks.is_empty() => {}
            }
        }
        #[allow(unreachable_code)]
        Ok::<(), anyhow::Error>(())
    };
    let recover = async {
        loop {
            if observe(
                &app.config.instance,
                &mut file,
                None,
                Some(&endpoint),
                None,
                &mut None,
            )
            .await?
            {
                return Ok(file);
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    };
    tokio::select! { result = server => { result?; anyhow::bail!("control recovery listener stopped") }, result = recover => result }
}
