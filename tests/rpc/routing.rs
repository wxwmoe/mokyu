use super::*;

async fn fixture() -> Result<(Controls, IdentityFile)> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let deployment = Uuid::new_v4();
    let key = Key::new("aes-256-gcm", [31; 32])?;
    let members = ["hk", "hk", "hk", "jp"]
        .iter()
        .enumerate()
        .map(|(i, region)| {
            Ok(Endpoint {
                certificate: routing_identity("control", deployment, &key)?.certificate,
                region: Some(region.to_string()),
                url: format!("tcp://127.0.0.1:{}", 9003 + i),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let file = routing_identity("node", deployment, &key)?;
    let controls = Controls::serve(members, key).await?;
    Ok((controls, file))
}

#[tokio::test]
async fn node_rpc_regional_selection() -> Result<()> {
    let (controls, file) = fixture().await?;
    let client = controls
        .client(&controls.origin, file.clone())?
        .with_region(Some("hk".into()));
    let none = HashSet::new();
    let request = Request::Unary(wire::NodeMethod::NodeControlSyncNode);
    let (session, reason) = client.select(&none, Request::Session, false).await?;
    assert_eq!(reason, Reason::SameRegion);
    let mut local = HashSet::new();
    for _ in 0..3 {
        let (peer, reason) = client.select(&none, request, false).await?;
        assert_eq!(reason, Reason::SameRegion);
        assert_eq!(peer.endpoint.region.as_deref(), Some("hk"));
        local.insert(peer.address);
    }
    assert_eq!(local.len(), 3);
    assert_eq!(
        client
            .select(&none, Request::Session, false)
            .await?
            .0
            .address,
        session.address
    );
    let mut per_method = [HashSet::new(), HashSet::new()];
    for _ in 0..3 {
        for (slot, method) in [
            wire::NodeMethod::NodeReadsOpenRead,
            wire::NodeMethod::NodeWritesPublishWrite,
        ]
        .into_iter()
        .enumerate()
        {
            per_method[slot].insert(
                client
                    .select(&none, Request::Unary(method), false)
                    .await?
                    .0
                    .address,
            );
        }
    }
    assert_eq!(per_method[0], local);
    assert_eq!(per_method[1], local);
    let two = local.iter().copied().take(2).collect();
    let (foreign, reason) = client.select(&two, request, true).await?;
    assert_eq!(reason, Reason::Fallback);
    assert_eq!(foreign.endpoint.region.as_deref(), Some("jp"));
    let peers = client.peers().await?;
    for peer in &peers {
        if local.contains(&peer.address) {
            peer.failed();
        }
    }
    assert_eq!(
        client.select(&none, request, false).await?.0.address,
        foreign.address
    );
    session.succeeded();
    assert_eq!(
        client.select(&none, request, false).await?.0.address,
        session.address
    );
    for region in [None, Some("unknown".into())] {
        let unlabeled = controls
            .client(&controls.origin, file.clone())?
            .with_region(region);
        let mut seen = HashSet::new();
        for _ in 0..4 {
            let (peer, reason) = unlabeled.select(&none, request, false).await?;
            assert_eq!(reason, Reason::Balanced);
            seen.insert(peer.address);
        }
        assert_eq!(seen.len(), 4);
    }
    controls.choose(&[0]);
    client.discovery.controls(&client.file, true).await?;
    client.addresses.lock().await.refresh_at = Instant::now();
    for kind in [Request::Session, request] {
        let (peer, reason) = client.select(&none, kind, true).await?;
        assert_eq!(reason, Reason::OnlyControl);
        assert_eq!(peer.address, controls.members[0].certificate.claims.node_id);
    }
    Ok(())
}

#[tokio::test]
async fn node_rpc_measured_routes_require_fresh_and_consistent_samples() -> Result<()> {
    let (controls, file) = fixture().await?;
    let client = controls
        .client(&controls.origin, file)?
        .with_region(Some("hk".into()));
    let peers = client.peers().await?;
    let foreign = peers
        .iter()
        .find(|p| p.endpoint.region.as_deref() == Some("jp"))
        .unwrap();
    let session = peers.iter().find(|p| p.address != foreign.address).unwrap();
    let mut pref = adaptive::Preference::default();
    let group: Vec<_> = peers.iter().collect();
    let now = Instant::now();
    for peer in &peers {
        let ms = if peer.address != foreign.address {
            80
        } else {
            20
        };
        for _ in 0..6 {
            peer.samples.lock().unwrap()[0].record(now, Duration::from_millis(ms));
        }
    }
    assert!(pref.choose(&group, "hk", 1, now).is_none());
    let record = |peer: &Peer, at: Instant, values: [u64; 6]| {
        for ms in values {
            peer.samples.lock().unwrap()[0].record(at, Duration::from_millis(ms));
        }
    };
    record(foreign, now, [5, 5, 5, 90, 90, 5]);
    let samples = (0..24)
        .filter_map(|_| pref.choose(&group, "hk", 0, now).map(|(_, r)| r))
        .collect::<Vec<_>>();
    assert_eq!(samples, vec![Reason::Sampling; 2]);
    record(foreign, now, [20; 6]);
    for _ in 0..3 {
        pref.choose(&group, "hk", 0, now);
    }
    let (fast, reason) = pref.choose(&group, "hk", 0, now).unwrap();
    assert_eq!(fast.address, foreign.address);
    assert_eq!(reason, Reason::Measured);
    let soon = now + Duration::from_secs(2);
    record(session, soon, [2; 6]);
    assert_eq!(
        pref.choose(&group, "hk", 0, soon).unwrap().1,
        Reason::Measured
    );
    let later = now + Duration::from_secs(31);
    assert!(pref.choose(&group, "hk", 0, later).is_none());
    assert!(
        pref.choose(&group, "hk", 0, later + Duration::from_secs(181))
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn node_rpc_sparse_business_samples_survive_unrelated_failures() -> Result<()> {
    let (controls, file) = fixture().await?;
    let client = controls.client(&controls.origin, file)?;
    let peers = client.peers().await?;
    let group: Vec<_> = peers.iter().collect();
    let remote = peers
        .iter()
        .find(|p| p.endpoint.region.as_deref() == Some("jp"))
        .unwrap();
    let start = Instant::now();
    for i in 0..6 {
        let now = start + Duration::from_secs(i * 45);
        for peer in &peers {
            let ms = if peer.address == remote.address {
                40
            } else {
                400
            };
            peer.samples.lock().unwrap()[0].record(now, Duration::from_millis(ms));
        }
        peers[0].failed();
        peers[0].succeeded();
    }
    let mut preference = adaptive::Preference::default();
    let now = start + Duration::from_secs(225);
    preference.choose(&group, "hk", 0, now);
    assert_eq!(
        preference.choose(&group, "hk", 0, now).unwrap().1,
        Reason::Measured
    );

    // The busy remote still has fresh results while its infrequently sampled alternatives age.
    for i in 1..=6 {
        remote.samples.lock().unwrap()[0]
            .record(now + Duration::from_secs(32 * i), Duration::from_millis(40));
    }
    let later = now + Duration::from_secs(192);
    assert_eq!(
        preference.choose(&group, "hk", 0, later).unwrap().1,
        Reason::Measured
    );
    assert!(
        preference
            .choose(&group, "hk", 0, later + Duration::from_secs(181))
            .is_none()
    );
    Ok(())
}
