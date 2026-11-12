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
    net::{
        TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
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
    pub(crate) peer: Certificate,
    pub(crate) lane: Lane,
    pub(crate) connection: Uuid,
    pub(crate) pooled: bool,
    pub(crate) congestion: Option<String>,
    pub(crate) reader: Reader,
    pub(crate) writer: Writer,
}

pub(crate) struct Reader {
    socket: OwnedReadHalf,
    noise: Arc<StatelessTransportState>,
    nonce: u64,
    encrypted: Vec<u8>,
}

pub(crate) struct Writer {
    socket: OwnedWriteHalf,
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
    timeout(
        HANDSHAKE_TIMEOUT,
        handshake(socket, local, Some((peer, lane, true))),
    )
    .await
    .context("outbound node handshake timed out")?
}

pub(crate) async fn accept(socket: TcpStream, local: &IdentityFile) -> Result<Link> {
    timeout(HANDSHAKE_TIMEOUT, handshake(socket, local, None))
        .await
        .context("inbound node handshake timed out")?
}

async fn handshake(
    mut socket: TcpStream,
    local: &IdentityFile,
    target: Option<(&Certificate, Lane, bool)>,
) -> Result<Link> {
    let congestion = super::tcp::prefer_bbr(&socket);
    socket.set_nodelay(true)?;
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
    let transcript = handshake.get_handshake_hash().to_vec();
    let noise = Arc::new(handshake.into_stateless_transport_mode()?);
    let (rx, tx) = socket.into_split();
    let mut link = Link {
        peer,
        lane,
        connection,
        pooled,
        congestion,
        reader: Reader {
            socket: rx,
            noise: noise.clone(),
            nonce: 0,
            encrypted: vec![0; RECORD_LIMIT + TAG],
        },
        writer: Writer {
            socket: tx,
            noise,
            nonce: 0,
            encrypted: vec![0; RECORD_LIMIT + TAG],
        },
    };
    // An IK first message can be replayed. Admit calls only after the initiator
    // has demonstrated possession of this connection's transport key.
    if target.is_some() {
        link.writer.write(&transcript).await?;
    } else {
        let n = link.reader.read(&mut payload).await?;
        ensure!(
            payload[..n] == transcript,
            "node handshake confirmation mismatch"
        );
    }
    Ok(link)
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
}
