use crate::config::Instance;
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};

pub(crate) fn address(instance: &Instance) -> Result<SocketAddr> {
    let configured: SocketAddr = instance.listen_control.parse()?;
    let ip = match configured.ip() {
        IpAddr::V4(_) => Ipv4Addr::LOCALHOST.into(),
        IpAddr::V6(_) => Ipv6Addr::LOCALHOST.into(),
    };
    Ok(SocketAddr::new(ip, configured.port()))
}

pub(crate) async fn status(instance: &Instance) -> Result<Value> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()?;
    let value: Value = client
        .get(format!("http://{}/status", address(instance)?))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    ensure!(
        value["role"] == "storage"
            && value["work"] == "recovery"
            && value["peer_fingerprint"]
                .as_str()
                .is_some_and(crate::rpc::transport::noise::valid_fingerprint),
        "recovery listener unavailable"
    );
    if value["ready"] == true {
        let configured = crate::cluster::directory::listen(instance)?;
        let direct = if configured.ip().is_unspecified() {
            SocketAddr::new(address(instance)?.ip(), configured.port())
        } else {
            configured
        };
        let token = std::env::var_os(crate::node::storage::readonly::CREDENTIAL_ENV)
            .context("missing recovery credential")?;
        let fingerprint = value["peer_fingerprint"]
            .as_str()
            .context("missing recovery key fingerprint")?;
        let (identity, _) = super::media::Source::remote(
            &format!("tcp://{direct}"),
            std::path::Path::new(&token),
            fingerprint,
        )
        .await
        .context("recovery credential or listener is invalid")?;
        ensure!(
            value["media_id"] == identity.media.media_id.to_string()
                && value["cluster_id"] == identity.manifest.cluster_id.to_string(),
            "recovery medium changed"
        );
    }
    Ok(value)
}
