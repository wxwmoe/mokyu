use super::{receiver::Receiver, sender::Passage};
use crate::rpc::{
    transport::{channel, control, message, noise::Lane, peers::Contacts, pool::Call},
    wire::{self, NodeMethod, relay_frame::Frame},
};
use anyhow::{Result, ensure};
use axum::{
    body::Body,
    http::{Response, StatusCode},
};
use futures_util::StreamExt;
use std::time::Duration;
use tonic::Status;

const CHUNK: usize = 64 * 1024;
const LIMIT: usize = CHUNK + 32;
const HEAD: usize = 32 * 1024;
const IDLE: Duration = Duration::from_secs(60);

fn header(response: &axum::response::Response) -> wire::RelayStatus {
    wire::RelayStatus {
        status: u32::from(response.status().as_u16()),
        headers: response
            .headers()
            .iter()
            .map(|(k, v)| (k.to_string(), v.as_bytes().to_vec()))
            .collect(),
    }
}

pub(super) enum Reservation {
    Accepted { cached: bool },
    Busy,
    Unavailable,
}

pub(super) async fn reserve(contacts: &Contacts, p: &Passage) -> Result<Reservation> {
    let connection = contacts
        .connection(p.peer, &p.target, Lane::Control)
        .await?;
    let reply: wire::RelayStatus = control::unary(
        &connection,
        NodeMethod::NodeTransportReserveRelay,
        &wire::RelayOpen {
            ticket: p.ticket.clone(),
            length: 0,
        },
    )
    .await?;
    Ok(
        match (
            reply.status,
            reply.headers.get("x-mokyu-relay").map(Vec::as_slice),
        ) {
            (204, Some(b"cached")) => Reservation::Accepted { cached: true },
            (204, Some(b"reserved")) => Reservation::Accepted { cached: false },
            (429, Some(b"busy")) => Reservation::Busy,
            _ => Reservation::Unavailable,
        },
    )
}

fn packet(frame: Frame) -> wire::RelayFrame {
    wire::RelayFrame { frame: Some(frame) }
}

fn outgoing(body: Body) -> impl futures_util::Stream<Item = wire::RelayFrame> {
    async_stream::stream! {
        let mut body=body.into_data_stream();
        while let Some(result)=body.next().await {
            let Ok(mut bytes)=result else {yield wire::RelayFrame{frame:None};return;};
            while !bytes.is_empty(){
                let length=bytes.len().min(CHUNK);
                yield packet(Frame::Body(bytes.split_to(length).to_vec()));
            }
        }
    }
}

fn incoming(
    mut source: channel::Receiver<wire::RelayFrame>,
) -> impl futures_util::Stream<Item = std::io::Result<bytes::Bytes>> + Send + 'static {
    async_stream::try_stream! {
        while let Some(item)=tokio::time::timeout(IDLE,source.message()).await.map_err(std::io::Error::other)?.map_err(std::io::Error::other)?{
            match item.frame{
                Some(Frame::Body(bytes)) if bytes.len()<=CHUNK=>yield bytes.into(),
                _=>Err(std::io::Error::other("invalid relay body"))?,
            }
        }
    }
}

pub(super) async fn transfer(
    contacts: &Contacts,
    p: &Passage,
    body: Body,
    length: u64,
) -> Result<Response<reqwest::Body>> {
    let conn = contacts.connection(p.peer, &p.target, Lane::Data).await?;
    let first = packet(Frame::Open(wire::RelayOpen {
        ticket: p.ticket.clone(),
        length,
    }));
    let body = if p.cached { Body::empty() } else { body };
    let source = futures_util::stream::once(async move { first }).chain(outgoing(body));
    let mut output = channel::exchange(
        &conn,
        NodeMethod::NodeTransportTransferRelay,
        source,
        LIMIT,
        LIMIT,
        IDLE,
    )
    .await?;
    let Some(Frame::Status(head)) = tokio::time::timeout(IDLE, output.message())
        .await??
        .and_then(|f: wire::RelayFrame| f.frame)
    else {
        anyhow::bail!("missing relay response status")
    };
    ensure!(
        prost::Message::encoded_len(&head) <= HEAD,
        "relay response headers exceed limit"
    );
    let mut res = Response::builder().status(StatusCode::from_u16(u16::try_from(head.status)?)?);
    for (name, value) in head.headers {
        res = res.header(name, value);
    }
    Ok(res.body(reqwest::Body::wrap_stream(incoming(output)))?)
}

impl Receiver {
    pub(crate) async fn serve(&self, method: NodeMethod, call: Call) {
        let (mut rd, mut wr) = tokio::io::split(call.stream);
        let result = async {
            let sender = call.peer.claims.node_id;
            if !matches!(
                call.peer.claims.role.as_str(),
                "node" | "data" | "single_control" | "control" | "worker"
            ) {
                return Err(Status::permission_denied(
                    "role cannot initiate S3 transfers",
                ));
            }
            match (method, call.lane) {
                (NodeMethod::NodeTransportReserveRelay, Lane::Control) => {
                    let open: wire::RelayOpen =
                        tokio::time::timeout(Duration::from_secs(5), control::input(&mut rd, HEAD))
                            .await
                            .map_err(|_| {
                                Status::deadline_exceeded("relay reservation timed out")
                            })??;
                    let reply = self.reserve(sender, &open.ticket).await;
                    message::send_message(&mut wr, &header(&reply), HEAD)
                        .await
                        .map_err(disconnected)?;
                }
                (NodeMethod::NodeTransportTransferRelay, Lane::Data) => {
                    let mut input = channel::receive(rd, LIMIT);
                    let Some(Frame::Open(open)) =
                        tokio::time::timeout(Duration::from_secs(5), input.message())
                            .await
                            .map_err(|_| Status::deadline_exceeded("missing relay ticket"))??
                            .and_then(|f: wire::RelayFrame| f.frame)
                    else {
                        return Err(Status::invalid_argument("missing relay ticket"));
                    };
                    if open.ticket.len() > HEAD {
                        return Err(Status::resource_exhausted("relay ticket exceeds limit"));
                    }
                    message::accept(&mut wr).await?;
                    let reply = self
                        .forward(
                            sender,
                            &open.ticket,
                            open.length,
                            Body::from_stream(incoming(input)),
                        )
                        .await;
                    message::send_message(&mut wr, &packet(Frame::Status(header(&reply))), HEAD)
                        .await
                        .map_err(disconnected)?;
                    let mut body = std::pin::pin!(outgoing(reply.into_body()));
                    while let Some(frame) = body.next().await {
                        tokio::time::timeout(IDLE, message::send_message(&mut wr, &frame, LIMIT))
                            .await
                            .map_err(|_| Status::deadline_exceeded("relay response timed out"))?
                            .map_err(disconnected)?;
                    }
                }
                _ => return Err(Status::permission_denied("wrong relay connection class")),
            }
            message::finish(&mut wr).await.map_err(disconnected)
        }
        .await;
        if let Err(error) = result {
            let _ = message::status(&mut wr, &error).await;
        }
    }
}
fn disconnected(_: anyhow::Error) -> Status {
    Status::unavailable("relay disconnected")
}
