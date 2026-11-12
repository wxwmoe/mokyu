use super::identity::{IdentityFile, credential, node_state_path, role_name, write_identity};
use crate::app::App;
use anyhow::{Result, ensure};

pub async fn initialize(app: &std::sync::Arc<App>, role: &str) -> Result<()> {
    if app.ensure_mode().is_err() || !app.shared_storage_only() {
        return Ok(());
    }
    let embedded = role == "single";
    ensure!(
        embedded || role == "control",
        "local registration requires control"
    );
    let role = "control";
    let path = node_state_path(app);
    let file = if let Some(file) = super::identity::read_identity(&path).await? {
        file
    } else {
        let name = if embedded {
            app.config
                .instance
                .name
                .clone()
                .unwrap_or_else(|| "control".into())
        } else {
            role_name(app)?
        };
        let Some(state) = app
            .node_sessions
            .register(&name, role, credential()?, &app.secrets.credential_key)
            .await?
        else {
            app.recovery_required
                .store(true, std::sync::atomic::Ordering::Release);
            return Ok(());
        };
        let file = IdentityFile::issue(&state, &app.secrets.credential_key)?;
        write_identity(&path, &file).await?;
        file
    };
    let state = file.state()?;
    use aws_lc_rs::signature::KeyPair;
    use base64::Engine;
    let root = super::certificate::signer(&app.secrets.credential_key, state.deployment_id)?;
    ensure!(
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(root.public_key().as_ref())
            == file.authority,
        "control identity belongs to a different deployment authority"
    );
    let file = crate::rpc::transport::rotation::resume_control(app.clone(), file).await?;
    let state = file.state()?;
    app.node_sessions
        .pin_node_key(
            &state,
            &app.secrets.credential_key,
            &file.certificate.claims.public_key,
        )
        .await?;
    app.node_sessions
        .heartbeat(&state, role, &app.secrets.credential_key)
        .await?;
    let boot = uuid::Uuid::new_v4();
    if embedded {
        app.notices
            .control_consumer(
                crate::model::notification::Consumer {
                    node: state.node_id,
                    generation: boot,
                },
                true,
            )
            .await?;
    }
    app.node_inventory
        .begin_report(
            &state,
            role,
            &app.secrets.credential_key,
            boot,
            serde_json::from_value(app.statistics.runtime()["started_at"].clone())?,
        )
        .await?;
    ensure!(
        app.node_boot.set(boot).is_ok(),
        "node boot was already initialized"
    );
    ensure!(
        app.node.set(state).is_ok(),
        "node identity was already initialized"
    );
    app.storage
        .initialize_cache(app.node.get().unwrap().node_id)
        .await?;
    Ok(())
}

pub async fn recover(app: &std::sync::Arc<App>) -> Result<()> {
    let cluster = app.cluster()?;
    ensure!(
        app.role == "control",
        "only a local control node can recover"
    );
    let name = role_name(app)?;
    let role = "control";
    cluster.recover(&name, role).await?;
    let path = node_state_path(app);
    let _ = tokio::fs::remove_file(path).await;
    app.recovery_required
        .store(false, std::sync::atomic::Ordering::Release);
    initialize(app, &app.role).await
}
