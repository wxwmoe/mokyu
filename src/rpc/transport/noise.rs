use crate::cluster::{
    IdentityFile,
    certificate::{Certificate, decode},
};
use anyhow::{Context as _, Result, ensure};
use serde::{Deserialize, Serialize};
use snow::{Builder, StatelessTransportState};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use uuid::Uuid;

const SUITE: &str = "Noise_IK_25519_AESGCM_SHA256";
const PROLOGUE: &[u8] = b"mokyu/node/tcp/v1";
const HANDSHAKE_LIMIT: usize = 4096;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const RECORD_LIMIT: usize = 48 * 1024;
const TAG: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Lane {
    Control,
    Data,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Hello {
    certificate: Certificate,
    target: Uuid,
    generation: i64,
    lane: Lane,
    connection: Uuid,
    pooled: bool,
}

pub(crate) struct Link {
    pub(super) started: tokio::time::Instant,
    pub(super) remote_ip: Option<std::net::IpAddr>,
    pub(super) mapped: bool,
    pub(crate) peer: Certificate,
    pub(crate) lane: Lane,
    pub(crate) connection: Uuid,
    pub(crate) pooled: bool,
    pub(crate) congestion: Option<String>,
    pub(crate) reader: Reader,
    pub(crate) writer: Writer,
}

pub(crate) struct Reader {
    socket: BoxRead,
    noise: Arc<StatelessTransportState>,
    nonce: u64,
    encrypted: Vec<u8>,
}

pub(crate) struct Writer {
    socket: BoxWrite,
    noise: Arc<StatelessTransportState>,
    nonce: u64,
    encrypted: Vec<u8>,
}

async fn read_packet(socket: &mut (impl AsyncRead + Unpin), buffer: &mut [u8]) -> Result<usize> {
    let size = usize::from(socket.read_u16().await?);
    ensure!(
        size > 0 && size <= buffer.len(),
        "node record length out of bounds"
    );
    socket.read_exact(&mut buffer[..size]).await?;
    Ok(size)
}

async fn write_packet(socket: &mut (impl AsyncWrite + Unpin), buffer: &[u8]) -> Result<()> {
    socket.write_u16(u16::try_from(buffer.len())?).await?;
    socket.write_all(buffer).await?;
    Ok(())
}

impl Reader {
    pub(super) async fn read_ciphertext(&mut self, data: &mut [u8]) -> Result<()> {
        self.socket.read_exact(data).await?;
        Ok(())
    }

    pub(crate) async fn read(&mut self, plain: &mut [u8]) -> Result<usize> {
        let size = read_packet(&mut self.socket, &mut self.encrypted).await?;
        ensure!(
            size >= TAG && size - TAG <= plain.len(),
            "node record exceeds input budget"
        );
        let len = self
            .noise
            .read_message(self.nonce, &self.encrypted[..size], plain)?;
        self.nonce = self
            .nonce
            .checked_add(1)
            .context("node input nonce exhausted")?;
        Ok(len)
    }
}

impl Writer {
    pub(super) async fn write_ciphertext(&mut self, data: &[u8]) -> Result<()> {
        self.socket.write_all(data).await?;
        Ok(())
    }

    pub(crate) async fn write(&mut self, plain: &[u8]) -> Result<()> {
        ensure!(
            plain.len() <= RECORD_LIMIT,
            "node record exceeds output budget"
        );
        let size = self
            .noise
            .write_message(self.nonce, plain, &mut self.encrypted)?;
        self.nonce = self
            .nonce
            .checked_add(1)
            .context("node output nonce exhausted")?;
        write_packet(&mut self.socket, &self.encrypted[..size]).await
    }
}

pub(crate) async fn connect(
    socket: TcpStream,
    local: &IdentityFile,
    peer: &Certificate,
    lane: Lane,
) -> Result<Link> {
    timeout(
        HANDSHAKE_TIMEOUT,
        handshake(socket, local, Some((peer, lane, false))),
    )
    .await
    .context("outbound node handshake timed out")?
}

pub(crate) async fn connect_pool(
    socket: TcpStream,
    local: &IdentityFile,
    peer: &Certificate,
    lane: Lane,
) -> Result<Link> {
    let local = local.clone();
    let peer = peer.clone();
    // A cold dial can begin deep inside an object write. Keep its key exchange on its own task.
    let dial = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        timeout(
            HANDSHAKE_TIMEOUT,
            handshake(socket, &local, Some((&peer, lane, true))),
        )
        .await
        .context("outbound node handshake timed out")?
    }));
    dial.await.context("node handshake task stopped")?
}

pub(crate) async fn accept(socket: TcpStream, local: &IdentityFile) -> Result<Link> {
    timeout(HANDSHAKE_TIMEOUT, handshake(socket, local, None))
        .await
        .context("inbound node handshake timed out")?
}

type BoxRead = Box<dyn AsyncRead + Send + Unpin>;
type BoxWrite = Box<dyn AsyncWrite + Send + Unpin>;

trait Carrier: AsyncRead + AsyncWrite + Send + Unpin + Sized + 'static {
    fn prepare(&self) -> Result<(Option<std::net::IpAddr>, Option<String>)>;
    fn halves(self) -> (BoxRead, BoxWrite);
}

impl Carrier for TcpStream {
    fn prepare(&self) -> Result<(Option<std::net::IpAddr>, Option<String>)> {
        self.set_nodelay(true)?;
        Ok((Some(self.peer_addr()?.ip()), super::tcp::prefer_bbr(self)))
    }
    fn halves(self) -> (BoxRead, BoxWrite) {
        let (read, write) = self.into_split();
        (Box::new(read), Box::new(write))
    }
}

impl Carrier for super::connection::Stream {
    fn prepare(&self) -> Result<(Option<std::net::IpAddr>, Option<String>)> {
        Ok((None, None))
    }
    fn halves(self) -> (BoxRead, BoxWrite) {
        let (read, write) = tokio::io::split(self);
        (Box::new(read), Box::new(write))
    }
}

pub(super) async fn inner(
    stream: super::connection::Stream,
    local: &IdentityFile,
    executor: Option<&Certificate>,
) -> Result<Link> {
    timeout(
        HANDSHAKE_TIMEOUT,
        handshake(stream, local, executor.map(|c| (c, Lane::Control, false))),
    )
    .await
    .context("relay handshake timed out")?
}

async fn handshake(
    mut socket: impl Carrier,
    local: &IdentityFile,
    target: Option<(&Certificate, Lane, bool)>,
) -> Result<Link> {
    let started = tokio::time::Instant::now();
    let (remote_ip, congestion) = socket.prepare()?;
    let mine = &local.certificate.claims;
    let private = decode::<32>(&local.private_key)?;
    let builder = Builder::new(SUITE.parse()?)
        .local_private_key(&private)?
        .prologue(PROLOGUE)?;
    let mut packet = vec![0; HANDSHAKE_LIMIT];
    let mut payload = vec![0; HANDSHAKE_LIMIT];
    let (handshake, peer, lane, connection, pooled) = if let Some((expected, lane, pooled)) = target
    {
        let public = decode::<32>(&expected.claims.public_key)?;
        expected.authenticate(&local.authority, mine.deployment_id, &public)?;
        let mut noise = builder.remote_public_key(&public)?.build_initiator()?;
        let connection = Uuid::new_v4();
        let hello = Hello {
            certificate: local.certificate.clone(),
            target: expected.claims.node_id,
            generation: expected.claims.credential_generation,
            lane,
            connection,
            pooled,
        };
        let n = noise.write_message(&serde_json::to_vec(&hello)?, &mut packet)?;
        write_packet(&mut socket, &packet[..n]).await?;
        let n = read_packet(&mut socket, &mut packet).await?;
        let n = noise.read_message(&packet[..n], &mut payload)?;
        ensure!(
            payload[..n] == *connection.as_bytes(),
            "node handshake response mismatch"
        );
        (noise, expected.clone(), lane, connection, pooled)
    } else {
        let mut noise = builder.build_responder()?;
        let n = read_packet(&mut socket, &mut packet).await?;
        let n = noise.read_message(&packet[..n], &mut payload)?;
        let hello: Hello = serde_json::from_slice(&payload[..n])?;
        ensure!(
            hello.target == mine.node_id
                && hello.generation == mine.credential_generation
                && !hello.connection.is_nil(),
            "node handshake addresses another identity"
        );
        hello.certificate.authenticate(
            &local.authority,
            mine.deployment_id,
            noise
                .get_remote_static()
                .context("node handshake missing static key")?,
        )?;
        let n = noise.write_message(hello.connection.as_bytes(), &mut packet)?;
        write_packet(&mut socket, &packet[..n]).await?;
        (
            noise,
            hello.certificate,
            hello.lane,
            hello.connection,
            hello.pooled,
        )
    };
    let (reader, writer) = complete(socket, handshake, target.is_some()).await?;
    Ok(Link {
        started,
        remote_ip,
        mapped: false,
        peer,
        lane,
        connection,
        pooled,
        congestion,
        reader,
        writer,
    })
}

async fn complete(
    socket: impl Carrier,
    handshake: snow::HandshakeState,
    initiated: bool,
) -> Result<(Reader, Writer)> {
    let transcript = handshake.get_handshake_hash().to_vec();
    let noise = Arc::new(handshake.into_stateless_transport_mode()?);
    let (rx, tx) = socket.halves();
    let mut reader = Reader {
        socket: rx,
        noise: noise.clone(),
        nonce: 0,
        encrypted: vec![0; RECORD_LIMIT + TAG],
    };
    let mut writer = Writer {
        socket: tx,
        noise,
        nonce: 0,
        encrypted: vec![0; RECORD_LIMIT + TAG],
    };
    if initiated {
        writer.write(&transcript).await?;
    } else {
        let mut proof = [0u8; 32];
        let size = reader.read(&mut proof).await?;
        ensure!(
            proof[..size] == transcript,
            "node handshake confirmation mismatch"
        );
    }
    Ok((reader, writer))
}

const RECOVERY: &[u8] = b"mokyu/recovery/tcp/v1";

pub(crate) fn fingerprint(public: &[u8; 32]) -> String {
    let hash = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, public);
    format!("sha256:{}", hex::encode(hash.as_ref()))
}

pub(crate) fn valid_fingerprint(value: &str) -> bool {
    value.strip_prefix("sha256:").is_some_and(|s| {
        s.len() == 64
            && s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

pub(crate) struct Socket {
    pub reader: Reader,
    pub writer: Writer,
    pub congestion: Option<String>,
}

pub(crate) async fn recovery_connect(
    mut tcp: TcpStream,
    expected: &str,
    token: &str,
) -> Result<Socket> {
    ensure!(
        valid_fingerprint(expected),
        "invalid recovery key fingerprint"
    );
    timeout(HANDSHAKE_TIMEOUT, async {
        let congestion = super::tcp::prefer_bbr(&tcp);
        tcp.set_nodelay(true)?;
        tcp.write_all(RECOVERY).await?;
        let mut public = [0; 32];
        tcp.read_exact(&mut public).await?;
        ensure!(
            fingerprint(&public) == expected,
            "recovery key fingerprint mismatch"
        );
        let private = crate::cluster::certificate::generate_static()?;
        let mut handshake = Builder::new(SUITE.parse()?)
            .prologue(RECOVERY)?
            .local_private_key(&private)?
            .remote_public_key(&public)?
            .build_initiator()?;
        let mut packet = vec![0; HANDSHAKE_LIMIT];
        let n = handshake.write_message(&[], &mut packet)?;
        write_packet(&mut tcp, &packet[..n]).await?;
        let n = read_packet(&mut tcp, &mut packet).await?;
        ensure!(
            handshake.read_message(&packet[..n], &mut [])? == 0,
            "invalid recovery handshake"
        );
        let (mut reader, mut writer) = complete(tcp, handshake, true).await?;
        writer.write(token.as_bytes()).await?;
        let mut ack = [0u8; 1];
        ensure!(
            reader.read(&mut ack).await? == 1 && ack == [1],
            "recovery authorization refused"
        );
        anyhow::Ok(Socket {
            reader,
            writer,
            congestion,
        })
    })
    .await
    .context("recovery handshake timed out")?
}

pub(crate) async fn recovery_accept(
    mut tcp: TcpStream,
    private: &[u8; 32],
    token: &str,
) -> Result<Socket> {
    timeout(HANDSHAKE_TIMEOUT, async {
        let congestion = super::tcp::prefer_bbr(&tcp);
        tcp.set_nodelay(true)?;
        let mut prefix = vec![0; RECOVERY.len()];
        tcp.read_exact(&mut prefix).await?;
        ensure!(prefix == RECOVERY, "unsupported recovery protocol");
        tcp.write_all(&crate::cluster::certificate::static_public(private)?)
            .await?;
        let mut handshake = Builder::new(SUITE.parse()?)
            .prologue(RECOVERY)?
            .local_private_key(private)?
            .build_responder()?;
        let mut packet = vec![0; HANDSHAKE_LIMIT];
        let n = read_packet(&mut tcp, &mut packet).await?;
        ensure!(
            handshake.read_message(&packet[..n], &mut [])? == 0,
            "invalid recovery handshake"
        );
        let n = handshake.write_message(&[], &mut packet)?;
        write_packet(&mut tcp, &packet[..n]).await?;
        let (mut reader, mut writer) = complete(tcp, handshake, false).await?;
        let mut credential = zeroize::Zeroizing::new(vec![0u8; 4096]);
        let n = reader.read(&mut credential).await?;
        let valid =
            aws_lc_rs::constant_time::verify_slices_are_equal(&credential[..n], token.as_bytes())
                .is_ok();
        writer.write(&[u8::from(valid)]).await?;
        ensure!(valid, "recovery authorization refused");
        anyhow::Ok(Socket {
            reader,
            writer,
            congestion,
        })
    })
    .await
    .context("recovery handshake timed out")?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        cluster::{NodeState, identity::credential},
        content::codec::Key,
    };
    use tokio::net::TcpListener;

    fn issue(deployment: Uuid, role: &str) -> Result<IdentityFile> {
        IdentityFile::issue(
            &NodeState {
                format: 1,
                deployment_id: deployment,
                node_id: Uuid::new_v4(),
                role: role.into(),
                credential_generation: 1,
                credential: credential()?,
            },
            &Key::new("aes-256-gcm", [14; 32])?,
        )
    }

    #[tokio::test]
    async fn native_ik_authenticates_both_directions_and_bounds_records() -> Result<()> {
        let deployment = Uuid::new_v4();
        let (local, peer) = (issue(deployment, "data")?, issue(deployment, "control")?);
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let expected = peer.certificate.clone();
        let server = tokio::spawn(async move {
            let mut link = accept(listener.accept().await?.0, &peer).await?;
            ensure!(link.lane == Lane::Control && link.peer.claims.role == "data");
            let mut buf = [0; 32];
            let n = link.reader.read(&mut buf).await?;
            link.writer.write(&buf[..n]).await?;
            anyhow::Ok(link.connection)
        });
        let mut link = connect(
            TcpStream::connect(address).await?,
            &local,
            &expected,
            Lane::Control,
        )
        .await?;
        assert!(link.writer.write(&vec![0; RECORD_LIMIT + 1]).await.is_err());
        link.writer.write(b"read window").await?;
        let mut buf = [0; 32];
        let n = link.reader.read(&mut buf).await?;
        assert_eq!(&buf[..n], b"read window");
        assert_eq!(server.await??, link.connection);
        Ok(())
    }
    #[tokio::test]
    async fn cancelled_pending_response_releases_a_blocked_writer() -> Result<()> {
        use super::super::{channel, connection::Connection, control, message};
        use crate::rpc::wire::{NodeMethod, PendingData, PendingRead};
        let deploy = Uuid::new_v4();
        let reader = issue(deploy, "data")?;
        let holder = issue(deploy, "data")?;
        let expected = holder.certificate.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let (stalled, wait) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let link = accept(listener.accept().await?.0, &holder).await?;
            let (_conn, mut incoming) = Connection::start(link, false, 1);
            let mut stream = incoming.recv().await.context("missing request")?;
            assert_eq!(
                stream.read_u16().await?,
                NodeMethod::NodeTransportReadPending as u16
            );
            let _: PendingRead = control::input(&mut stream, 8192).await?;
            message::accept(&mut stream).await?;
            let part = PendingData {
                data: vec![0; 65_536],
                compressed: false,
            };
            loop {
                let send = message::send_message(&mut stream, &part, 65_568);
                tokio::pin!(send);
                match tokio::time::timeout(Duration::from_millis(100), &mut send).await {
                    Ok(result) => result?,
                    Err(_) => {
                        stalled.send(()).unwrap();
                        assert!(send.await.is_err());
                        return anyhow::Ok(());
                    }
                }
            }
        });
        let link = connect(
            TcpStream::connect(address).await?,
            &reader,
            &expected,
            Lane::Data,
        )
        .await?;
        let budget = Arc::new(tokio::sync::Semaphore::new(1));
        let occupied = budget.clone().acquire_owned().await?;
        let (conn, _incoming) = Connection::with_budget(link, true, 1, budget, None);
        let request = PendingRead::default();
        let read = |deadline| channel::pending_read(&conn, &request, 65_568, 8192, deadline);
        assert!(matches!(read(Duration::from_millis(20)).await,
            Err(e) if e.downcast_ref::<tonic::Status>().is_some_and(|s| s.code() == tonic::Code::DeadlineExceeded)
        ));
        assert_eq!(conn.in_flight(), 0);
        let queued = read(Duration::from_secs(5));
        tokio::pin!(queued);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut queued)
                .await
                .is_err()
        );
        assert!(matches!(conn.open_pending(true).await,
            Err(e) if e.code() == tonic::Code::ResourceExhausted
        ));
        drop(occupied);
        let response = queued.await?;
        tokio::time::timeout(Duration::from_secs(5), wait).await??;
        drop(response);
        tokio::time::timeout(Duration::from_secs(5), server).await???;
        Ok(())
    }

    #[tokio::test]
    async fn data_records_expose_only_verified_encoded_ranges() -> Result<()> {
        use super::super::{
            connection::Connection,
            records::{Binding, Mark},
        };
        let deploy = Uuid::new_v4();
        let local = issue(deploy, "data")?;
        let peer = issue(deploy, "storage")?;
        let expected = peer.certificate.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let target = listener.local_addr()?;
        let tap = TcpListener::bind("127.0.0.1:0").await?;
        let origin = tap.local_addr()?;
        let (sent, seen) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let (from, _) = tap.accept().await.unwrap();
            let to = TcpStream::connect(target).await.unwrap();
            let (mut a, mut b) = from.into_split();
            let (mut c, mut d) = to.into_split();
            tokio::spawn(async move {
                let _ = tokio::io::copy(&mut c, &mut b).await;
            });
            let mut record = Vec::new();
            let mut buf = [0; 8192];
            while let Ok(n) = a.read(&mut buf).await {
                if n == 0 || record.len() > 512 * 1024 {
                    break;
                }
                record.extend_from_slice(&buf[..n]);
                if d.write_all(&buf[..n]).await.is_err() {
                    break;
                }
            }
            let _ = sent.send(record);
        });
        let server = tokio::spawn(async move {
            let link = accept(listener.accept().await?.0, &peer).await?;
            let (conn, mut incoming) = Connection::start(link, false, 4);
            let mut stream = incoming.recv().await.context("missing transfer")?;
            let mut data = Vec::new();
            stream.read_to_end(&mut data).await?;
            stream.write_all(blake3::hash(&data).as_bytes()).await?;
            stream.shutdown().await?;
            anyhow::Ok((conn, data))
        });
        let link = connect(
            TcpStream::connect(origin).await?,
            &local,
            &expected,
            Lane::Data,
        )
        .await?;
        let (conn, _incoming) = Connection::start(link, true, 4);
        let mut stream = conn.open().await?;
        let secret = b"private application header and unencrypted member";
        stream.write_all(secret).await?;
        let mut encoded = (0..67073)
            .map(|i| (i * 1031 % 251) as u8)
            .collect::<Vec<_>>();
        let key = aws_lc_rs::aead::LessSafeKey::new(
            aws_lc_rs::aead::UnboundKey::new(&aws_lc_rs::aead::AES_256_GCM, &[12; 32]).unwrap(),
        );
        key.seal_in_place_append_tag(
            aws_lc_rs::aead::Nonce::assume_unique_for_key([31; 12]),
            aws_lc_rs::aead::Aad::empty(),
            &mut encoded,
        )
        .unwrap();
        stream.cursor.as_ref().unwrap().mark(
            Mark {
                from_end: encoded.len(),
                length: encoded.len(),
                binding: Binding {
                    source: Uuid::new_v4(),
                    operation: Uuid::new_v4(),
                    fragment: Uuid::new_v4(),
                    revision: 3,
                    source_offset: 0,
                    fragment_offset: 0,
                },
            },
            encoded.len(),
        );
        stream.write_all(&encoded).await?;
        stream.write_all(secret).await?;
        stream.shutdown().await?;
        let mut reply = [0; 32];
        stream.read_exact(&mut reply).await?;
        let (peer, data) = server.await??;
        assert_eq!(data, [secret.as_slice(), &encoded, secret].concat());
        assert_eq!(&reply, blake3::hash(&data).as_bytes());
        let sent_bytes = conn.ciphertext_bytes().0;
        assert_eq!(sent_bytes, peer.ciphertext_bytes().1);
        assert!(sent_bytes >= encoded.len() as u64 - 255);
        conn.close();
        peer.close();
        drop(stream);
        let wire = tokio::time::timeout(Duration::from_secs(5), seen).await??;
        assert!(wire.windows(64).any(|s| s == &encoded[512..576]));
        assert!(!wire.windows(secret.len()).any(|s| s == secret));
        Ok(())
    }
}
