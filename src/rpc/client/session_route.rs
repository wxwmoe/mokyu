use super::{ATTEMPT, Client, Connection, Reason, Session, SessionLink, control, wire};
use std::time::Duration;
use tokio::time::{Instant, timeout};
use tonic::{Code, Status};
use uuid::Uuid;

async fn echo(connection: &Connection) -> Result<Duration, Status> {
    let probe = wire::NodeEcho {
        nonce: Uuid::new_v4().as_u64_pair().0,
    };
    let sent = Instant::now();
    let reply: wire::NodeEcho =
        control::unary(connection, wire::NodeMethod::NodeTransportEcho, &probe).await?;
    if reply.nonce != probe.nonce {
        return Err(Status::data_loss("invalid node echo"));
    }
    Ok(sent.elapsed())
}

impl Client {
    pub(crate) async fn reopen_session(
        &self,
        boot: Uuid,
        connection: Uuid,
        epoch: u64,
        acknowledged: Option<Uuid>,
    ) -> Result<Session, Status> {
        match self.open(boot, connection, epoch).await {
            Err(status) if status.code() == Code::Aborted => {
                // A delayed retry of the last Hello can advance its epoch after Welcome.
                // The database still requires this exact boot and connection to match.
                let previous = acknowledged.ok_or(status)?;
                self.open(boot, previous, epoch).await
            }
            result => result,
        }
    }

    pub(crate) async fn follow_session(
        &self,
        active: SessionLink,
        boot: Uuid,
        connection: Uuid,
        epoch: u64,
    ) -> Result<Session, Status> {
        tokio::select! {
            result = self.prefer_local(&active,boot,connection,epoch) => result,
            error = self.monitor_session(&active) => Err(error),
        }
    }

    async fn prefer_local(
        &self,
        active: &SessionLink,
        boot: Uuid,
        connection: Uuid,
        epoch: u64,
    ) -> Result<Session, Status> {
        let Some(region) = self.region.as_deref().filter(|r| !r.is_empty()) else {
            return std::future::pending().await;
        };
        if active.peer.endpoint.region.as_deref() == Some(region) {
            return std::future::pending().await;
        }
        let mut changes = self.discovery.revision.subscribe();
        let jitter = Duration::from_millis(100 + active.peer.affinity % 400);
        loop {
            changes.borrow_and_update();
            if let Ok(peers) = self.peers().await {
                let candidate = peers
                    .iter()
                    .filter(|p| {
                        p.endpoint.region.as_deref() == Some(region)
                            && p.health.lock().unwrap().retry_at <= Instant::now()
                    })
                    .max_by_key(|p| p.affinity);
                if let Some(peer) = candidate {
                    let warm = timeout(ATTEMPT, async {
                        tokio::time::sleep(jitter).await;
                        let channel = self.connection(peer).await?;
                        echo(&channel).await?;
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        echo(&channel).await?;
                        Ok::<_, Status>(())
                    })
                    .await;
                    if matches!(warm, Ok(Ok(()))) && self.discovery.permits(&peer.endpoint) {
                        let started = Instant::now();
                        // Once Hello is sent, the same connection ID resolves a lost takeover receipt.
                        return timeout(
                            ATTEMPT,
                            self.session_at(
                                peer,
                                Reason::SameRegion,
                                boot,
                                connection,
                                epoch,
                                started,
                            ),
                        )
                        .await
                        .map_err(|_| {
                            Status::unavailable("session handoff acknowledgement timed out")
                        })?;
                    }
                    peer.failed();
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(3) + jitter) => {},
                _ = changes.changed() => {},
            }
        }
    }

    async fn monitor_session(&self, active: &SessionLink) -> Status {
        let directory = async {
            let mut updates = self.discovery.latest.subscribe();
            loop {
                let announcement = updates.borrow_and_update().clone();
                let Some(announcement) = announcement else {
                    break;
                };
                let current = &announcement.directory;
                let seconds = current
                    .expires_at
                    .saturating_sub(chrono::Utc::now().timestamp());
                if seconds <= 0
                    || !current.controls.contains(&active.peer.endpoint)
                    || !current.controls.contains(&active.executor)
                {
                    break;
                }
                if !matches!(
                    timeout(Duration::from_secs(seconds as u64), updates.changed()).await,
                    Ok(Ok(()))
                ) {
                    break;
                }
            }
            Status::unavailable("active control route changed or expired")
        };
        let ingress = async {
            let Some((socket, interval)) = &active.ingress else {
                return std::future::pending().await;
            };
            Self::monitor_link(active, socket, *interval, false).await;
            socket.close();
            Status::unavailable("relay stopped responding")
        };
        let failure = tokio::select! {
            status = directory => return status,
            status = ingress => status,
            _ = Self::monitor_link(active, &active.connection, active.interval, true) => Status::unavailable("executing control stopped responding"),
        };
        active.peer.failed();
        active.connection.close();
        failure
    }

    async fn monitor_link(
        active: &SessionLink,
        connection: &Connection,
        minimum: Duration,
        end_to_end: bool,
    ) {
        let mut interval = minimum;
        let limit = if minimum < Duration::from_secs(1) {
            3
        } else {
            4
        };
        let mut misses = 0;
        let mut tick = Instant::now() + interval;
        loop {
            tokio::time::sleep_until(tick).await;
            let sent = Instant::now();
            let mut rtt = None;
            if sent.saturating_duration_since(*active.last_reply.lock().unwrap()) < interval {
                misses = 0;
            } else {
                match timeout(interval, echo(connection)).await {
                    Ok(Ok(elapsed)) => {
                        rtt = Some(elapsed.as_micros().min(u128::from(u64::MAX)) as u64);
                        if end_to_end {
                            *active.last_reply.lock().unwrap() = Instant::now();
                        }
                        let observed = (elapsed * 4).clamp(minimum, Duration::from_secs(5));
                        interval = observed.max((interval * 3 + observed) / 4);
                        misses = 0;
                    }
                    Ok(Err(status)) if status.code() == Code::ResourceExhausted => {}
                    _ => {
                        misses += 1;
                    }
                }
            }
            let mut probes = active.probes.lock().unwrap();
            if end_to_end {
                probes.executor_misses = misses;
                probes.executor_rtt_us = rtt.or(probes.executor_rtt_us);
            } else {
                probes.ingress_misses = misses;
                probes.ingress_rtt_us = rtt.or(probes.ingress_rtt_us);
            }
            if connection.is_closed() || misses >= limit {
                return;
            }
            tick = sent + interval;
        }
    }
}
