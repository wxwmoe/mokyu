use super::*;
use crate::config::node::NodeConfig;
use crate::node::{NodeContext, Phase};

#[tokio::test]
#[ignore = "requires two isolated native controls and an issued data identity"]
async fn node_rpc_survives_connection_rotation() -> Result<()> {
    assert_eq!(
        std::env::var("MOKYU_TEST_ALLOW_STATE_CHANGES")?,
        "isolated-only"
    );
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let path = PathBuf::from(std::env::var("MOKYU_TEST_NODE_STATE")?);
    let identity_file = fixture_identity(&path).await?;

    let url = std::env::var("MOKYU_TEST_CONTROL_URL")?;
    let directory = path.parent().unwrap().join("rotation-runtime");
    tokio::fs::create_dir(&directory).await?;
    crate::cluster::identity::write_identity(&directory.join("node.json"), &identity_file).await?;
    let config = format!(
        "[instance]\ncontrol_url='{url}'\ndata_path='{}'\n",
        directory.display()
    );
    let controls = Controls::new().await?;
    let context = controls
        .context(NodeConfig::parse(&config, "data")?, "data")
        .await?;
    let mut states = context.subscribe();
    let driver = tokio::spawn(context.clone().run());
    node_state(&mut states, |state| state.phase == Phase::Ready).await?;
    for batch in 0..100 {
        if batch % 8 == 7 {
            for member in &controls.members {
                context.client.pool()?.retire(&member.certificate);
            }
        }
        let run = context.snapshot()?.lease.run.clone();
        for result in
            futures_util::future::join_all((0..8).map(|_| context.client.sync(run.clone(), vec![])))
                .await
        {
            result.inspect_err(|error| {
                eprintln!(
                    "rotation failure: retryable={}, metrics={}",
                    retryable(error),
                    context.client.statistics()
                );
            })?;
        }
    }
    context.stop();
    tokio::time::timeout(Duration::from_secs(10), driver).await???;
    println!("PASS concurrent RPCs across repeated native connection rotations");
    Ok(())
}
