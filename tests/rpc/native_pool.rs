use super::*;
use crate::{
    cluster::{NodeState, identity::credential},
    content::codec::Key,
    rpc::{
        transport::{channel, control, message},
        wire,
    },
};
use anyhow::Result;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::{JoinHandle, JoinSet},
};

fn identity(deployment: Uuid, role: &str) -> Result<IdentityFile> {
    IdentityFile::issue(
        &NodeState {
            format: 1,
            deployment_id: deployment,
            node_id: Uuid::new_v4(),
            role: role.to_owned(),
            credential_generation: 1,
            credential: credential()?,
        },
        &Key::new("aes-256-gcm", [37; 32])?,
    )
}

async fn listening(file: &IdentityFile, pool: &Arc<Pool>) -> Result<(Endpoint, JoinHandle<()>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = Endpoint {
        url: format!("tcp://{}", listener.local_addr()?),
        certificate: file.certificate.clone(),
        region: None,
    };
    let (file, pool) = (file.clone(), pool.clone());
    let task = tokio::spawn(async move {
        let mut tasks = JoinSet::new();
        loop {
            tokio::select! {
                socket = listener.accept() => {
                    let (file,pool)=(file.clone(),pool.clone());
                    tasks.spawn(async move {
                        let Ok(link)=noise::accept(socket?.0,&file).await else { return anyhow::Ok(()); };
                        pool.attach(link,&file,false,1).await?;
                        Ok(())
                    });
                }
                _ = tasks.join_next(), if !tasks.is_empty() => {}
            }
        }
    });
    Ok((endpoint, task))
}

async fn echo(mut call: Call) -> Result<()> {
    assert_eq!(
        call.stream.read_u16().await?,
        wire::NodeMethod::NodeTransportEcho as u16
    );
    super::super::participant::echo(&mut call.stream).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restarted_peer_reuses_only_closed_pool_slots() -> Result<()> {
    let deployment = Uuid::new_v4();
    let a = identity(deployment, "data")?;
    let b = identity(deployment, "data")?;
    // The lower node ID proposes the slot. Exercise both sides of admission.
    for (holder, reader) in [(&a, &b), (&b, &a)] {
        let (pool, mut calls) = Pool::bounded(1, 8);
        let (old_pool, mut old_calls) = Pool::bounded(1, 8);
        let (fresh_pool, _) = Pool::bounded(1, 8);
        let (endpoint, listener) = listening(holder, &pool).await?;
        let lane = Lane::Data;
        let old = old_pool.connection(reader, &endpoint, lane).await?;
        let mut sender = old.open().await?;
        sender.write_u8(12).await?;
        let mut receiver = calls
            .data
            .recv()
            .await
            .context("missing active stream")?
            .stream;
        assert_eq!(receiver.read_u8().await?, 12);
        assert!(
            fresh_pool
                .connection(reader, &endpoint, lane)
                .await
                .is_err()
        );
        sender.write_u8(13).await?;
        assert_eq!(receiver.read_u8().await?, 13);
        drop(sender);
        drop(receiver);
        timeout(Duration::from_secs(2), async {
            while pool
                .established(&reader.certificate, lane)
                .unwrap()
                .in_flight()
                > 0
            {
                tokio::task::yield_now().await;
            }
        })
        .await?;

        // A responsive idle connection remains available to its current owner.
        let (attempt, checked) =
            tokio::join!(fresh_pool.connection(reader, &endpoint, lane), async {
                let call = timeout(Duration::from_secs(3), old_calls.data.recv())
                    .await?
                    .context("missing idle probe")?;
                echo(call).await
            });
        checked?;
        assert!(attempt.is_err());
        assert!(!old.is_closed());

        // Model an idle TCP socket that reports disconnect only on the next write.
        let (replacement, closed) =
            tokio::join!(fresh_pool.connection(reader, &endpoint, lane), async {
                let mut probe = timeout(Duration::from_secs(3), old_calls.data.recv())
                    .await?
                    .context("missing stale probe")?
                    .stream;
                assert_eq!(
                    probe.read_u16().await?,
                    wire::NodeMethod::NodeTransportEcho as u16
                );
                old.close();
                anyhow::Ok(())
            });
        closed?;
        let replacement = replacement?;
        let ping = wire::NodeEcho { nonce: 93 };
        let (pong, echoed) = tokio::join!(
            control::unary::<_, wire::NodeEcho>(
                &replacement,
                wire::NodeMethod::NodeTransportEcho,
                &ping,
            ),
            async {
                let call = timeout(Duration::from_secs(3), calls.data.recv())
                    .await?
                    .context("missing new call")?;
                echo(call).await
            }
        );
        echoed?;
        assert_eq!(pong?, ping);
        assert_eq!(pool.statistics().connections[0].connections, 1);
        listener.abort();
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_pool_simultaneous_dials_and_worker_reverse_calls() -> Result<()> {
    let deployment = Uuid::new_v4();
    let (a, b) = (
        identity(deployment, "data")?,
        identity(deployment, "control")?,
    );
    let ((ap, mut ai), (bp, mut bi)) = (Pool::bounded(8, 32), Pool::bounded(8, 32));
    let ((ae, at), (be, bt)) = tokio::try_join!(listening(&a, &ap), listening(&b, &bp))?;
    for lane in [Lane::Control, Lane::Data] {
        let (ac, bc) =
            tokio::try_join!(ap.connection(&a, &be, lane), bp.connection(&b, &ae, lane))?;
        let a_rx = if lane == Lane::Control {
            &mut ai.control
        } else {
            &mut ai.data
        };
        let b_rx = if lane == Lane::Control {
            &mut bi.control
        } else {
            &mut bi.data
        };
        let reply = wire::NodeEcho { nonce: 43 };
        let (x, y, ()) = tokio::try_join!(
            control::unary::<_, wire::NodeEcho>(&ac, wire::NodeMethod::NodeTransportEcho, &reply),
            control::unary::<_, wire::NodeEcho>(&bc, wire::NodeMethod::NodeTransportEcho, &reply),
            async {
                let (a, b) = tokio::join!(a_rx.recv(), b_rx.recv());
                let (x, y) = tokio::join!(echo(a.unwrap()), echo(b.unwrap()));
                x.unwrap();
                y.unwrap();
                Ok(())
            }
        )?;
        assert_eq!((x, y), (reply, reply));
    }
    for pool in [&ap, &bp] {
        let s = pool.statistics();
        let rows = s.connections;
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|r| r.connections == 1));
    }
    at.abort();
    bt.abort();
    let worker = identity(deployment, "worker")?;
    let (wp, mut wi) = Pool::bounded(2, 2);
    let (control_endpoint, lt) = listening(&b, &bp).await?;
    wp.connection(&worker, &control_endpoint, Lane::Control)
        .await?;
    let incoming = bp
        .select(&worker.certificate, Lane::Control, false)
        .0
        .unwrap();
    let ping = wire::NodeEcho { nonce: 99 };
    let (pong, ()) = tokio::join!(
        control::unary::<_, wire::NodeEcho>(&incoming, wire::NodeMethod::NodeTransportEcho, &ping),
        async {
            echo(wi.control.recv().await.unwrap()).await.unwrap();
        }
    );
    assert_eq!(pong?, ping);
    lt.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_control_stream_budget_preserves_existing_streams() -> Result<()> {
    let deployment = Uuid::new_v4();
    let local = identity(deployment, "relay")?;
    let (sender, _) = Pool::bounded(1, STREAMS);
    let (receiver, mut calls) = Pool::bounded(1, STREAMS);
    let (target, listener) = listening(&identity(deployment, "control")?, &receiver).await?;
    let connection = sender.connection(&local, &target, Lane::Control).await?;
    timeout(Duration::from_secs(5), async {
        let mut held = Vec::new();
        for _ in 0..STREAMS {
            let mut stream = connection.open().await?;
            stream.write_u8(7).await?;
            let mut incoming = calls.control.recv().await.context("missing stream")?.stream;
            assert_eq!(incoming.read_u8().await?, 7);
            held.push((stream, incoming));
        }
        let error = connection
            .open()
            .await
            .err()
            .context("accepted extra stream")?;
        assert_eq!(error.code(), tonic::Code::ResourceExhausted);
        for (mut stream, mut incoming) in held {
            incoming.write_u8(11).await?;
            assert_eq!(stream.read_u8().await?, 11);
        }
        assert!(connection.open().await.is_ok());
        anyhow::Ok(())
    })
    .await??;
    listener.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relay_tunnels_share_control_connections_without_blocking_short_calls() -> Result<()> {
    let deployment = Uuid::new_v4();
    let relay = identity(deployment, "relay")?;
    let full = identity(deployment, "control")?;
    let (client, _) = Pool::bounded(4, 64);
    let (server, mut calls) = Pool::bounded(4, 64);
    let (endpoint, listener) = listening(&full, &server).await?;
    let mut tunnels = Vec::new();
    timeout(Duration::from_secs(10), async {
        for _ in 0..32 {
            let conn = client.connection(&relay, &endpoint, Lane::Control).await?;
            let mut stream = conn.open().await?;
            stream
                .write_u16(wire::NodeMethod::NodeIdentityForward as u16)
                .await?;
            let incoming = calls
                .control
                .recv()
                .await
                .context("missing forwarded stream")?;
            tunnels.push((stream, incoming));
        }
        let conn = client.connection(&relay, &endpoint, Lane::Control).await?;
        let ping = wire::NodeEcho { nonce: 32 };
        let (reply, ()) = tokio::try_join!(
            async {
                anyhow::Ok(
                    control::unary::<_, wire::NodeEcho>(
                        &conn,
                        wire::NodeMethod::NodeTransportEcho,
                        &ping,
                    )
                    .await?,
                )
            },
            async { echo(calls.control.recv().await.context("missing echo")?).await },
        )?;
        assert_eq!(reply, ping);
        anyhow::Ok(())
    })
    .await??;
    assert!((2..=4).contains(&client.statistics().connections[0].connections));
    listener.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_pool_slow_data_cancel_and_half_close_preserve_control() -> Result<()> {
    let deployment = Uuid::new_v4();
    let (a, b) = (
        identity(deployment, "worker")?,
        identity(deployment, "control")?,
    );
    let ((ap, _), (bp, mut bi)) = (Pool::bounded(4, 4), Pool::bounded(4, 4));
    let (be, bt) = listening(&b, &bp).await?;
    let (control_conn, data) = tokio::try_join!(
        ap.connection(&a, &be, Lane::Control),
        ap.connection(&a, &be, Lane::Data)
    )?;
    let mut blocked = data.open().await?;
    let sending = tokio::spawn(async move { blocked.write_all(&vec![19; 8 * 1024 * 1024]).await });
    let slow = bi.data.recv().await.unwrap();
    let ping = wire::NodeEcho { nonce: 137 };
    let (pong, ()) = tokio::join!(
        control::unary::<_, wire::NodeEcho>(
            &control_conn,
            wire::NodeMethod::NodeTransportEcho,
            &ping
        ),
        async {
            echo(bi.control.recv().await.unwrap()).await.unwrap();
        }
    );
    assert_eq!(pong?, ping);
    assert!(!sending.is_finished());
    drop(slow);
    sending.abort();
    let _ = sending.await;
    let (tx, mut rx) = channel::open::<wire::NodeEcho, wire::NodeEcho>(
        &data,
        wire::NodeMethod::NodeTransportEcho,
        16,
        16,
    )
    .await?;
    let server = tokio::spawn(async move {
        let call = bi.data.recv().await.unwrap();
        let (mut reader, mut writer) = tokio::io::split(call.stream);
        assert_eq!(
            reader.read_u16().await?,
            wire::NodeMethod::NodeTransportEcho as u16
        );
        while let Some(m) = message::receive::<_, wire::NodeEcho>(&mut reader, 16).await? {
            message::send_message(&mut writer, &m, 16).await?;
        }
        message::finish(&mut writer).await?;
        anyhow::Ok(())
    });
    for n in 0..5 {
        tx.send(wire::NodeEcho { nonce: n }).await?;
        assert_eq!(rx.message().await?.unwrap().nonce, n);
    }
    drop(tx);
    assert!(rx.message().await?.is_none());
    server.await??;
    drop(rx);
    bt.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_pool_pair_caps_global_budget_and_idle_shrink() -> Result<()> {
    let deployment = Uuid::new_v4();
    let (a, b, c) = (
        identity(deployment, "data")?,
        identity(deployment, "control")?,
        identity(deployment, "worker")?,
    );
    let ((ap, _), (bp, _)) = (Pool::bounded(8, 4), Pool::bounded(8, 4));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    for lane in [Lane::Control, Lane::Data] {
        for i in 0..=lane.ceiling() {
            let (out, inc) = tokio::join!(
                async {
                    let tcp = TcpStream::connect(addr).await?;
                    let link = noise::connect_pool(tcp, &a, &b.certificate, lane).await?;
                    ap.attach(link, &a, true, lane.ceiling()).await
                },
                async {
                    let link = noise::accept(listener.accept().await?.0, &b).await?;
                    bp.attach(link, &b, false, lane.ceiling()).await
                }
            );
            assert_eq!(out?.is_some(), i < lane.ceiling());
            assert_eq!(inc?.is_some(), i < lane.ceiling());
        }
        for pool in [&ap, &bp] {
            let groups = pool.groups.lock().unwrap();
            let g = groups
                .values()
                .find(|g| g.slots.len() == lane.ceiling())
                .unwrap();
            assert_eq!(g.sockets().count(), lane.ceiling());
        }
    }
    assert!(
        ap.reserve(&c.certificate, Lane::Data, Uuid::new_v4(), 1, None)
            .is_none()
    );
    for g in ap.groups.lock().unwrap().values_mut() {
        g.used = Instant::now() - IDLE;
        g.since = Instant::now() - SAMPLE;
    }
    ap.maintain();
    for g in ap.groups.lock().unwrap().values() {
        assert_eq!(g.target, 1);
        assert_eq!(g.sockets().count(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn native_truncated_stream_and_lost_reply_never_confirm() -> Result<()> {
    for payload in [&[1, 0, 0, 0, 9, 1, 42][..], &[0xff], &[], &[3, 0, 0, 0]] {
        let (mut tx, rx) = tokio::io::duplex(64);
        tx.write_all(payload).await?;
        tx.shutdown().await?;
        let mut incoming = channel::receive::<wire::NodeEcho>(rx, 16);
        assert!(incoming.message().await.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn native_pool_error_carries_the_business_result_and_retry_delay() -> Result<()> {
    let (mut tx, mut rx) = tokio::io::duplex(1024);
    let mut original = tonic::Status::aborted("operation changed");
    original
        .metadata_mut()
        .insert("mokyu-s3-code", "OperationAborted".parse()?);
    original.metadata_mut().insert("retry-after", "60".parse()?);
    original
        .metadata_mut()
        .insert("mokyu-retryable", "source-pending".parse()?);
    message::status(&mut tx, &original).await?;
    let error = message::receive::<_, wire::NodeEcho>(&mut rx, 16)
        .await
        .unwrap_err();
    assert_eq!(error.code(), original.code());
    assert_eq!(
        error.metadata().get("mokyu-retryable"),
        original.metadata().get("mokyu-retryable")
    );
    assert_eq!(
        error.metadata().get("mokyu-s3-code"),
        original.metadata().get("mokyu-s3-code")
    );
    assert_eq!(
        error.metadata().get("retry-after"),
        original.metadata().get("retry-after")
    );
    Ok(())
}
