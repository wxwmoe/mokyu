use super::wire::Client;
use crate::{
    content::fragment::{Header, UNIT},
    model::storage_transfer::{RESUME_UNIT, SignedGrant},
    rpc::{transport::records::Mark, wire},
};
use anyhow::{Context, Result};
use futures_util::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesOrdered};
use tokio::sync::mpsc;

tokio::task_local! { pub(crate) static SPLIT: bool; }

type Sender = mpsc::Sender<(wire::StorageInput, Option<Mark>)>;
struct Piece {
    offset: u64,
    data: Vec<u8>,
    mark: Option<Mark>,
}

impl Piece {
    fn extends(&self, next: Option<Mark>, size: usize) -> bool {
        match (self.mark, next) {
            (None, None) => true,
            (Some(a), Some(b)) => {
                a.binding.source == b.binding.source
                    && a.from_end == a.length
                    && b.from_end == size
                    && b.length == size
                    && a.binding.source_offset + a.length as u64 == b.binding.source_offset
                    && a.binding.fragment_offset + a.length as u64 == b.binding.fragment_offset
            }
            _ => false,
        }
    }
}

pub(super) struct Ranges {
    client: Client,
    active: Option<Piece>,
    flights: FuturesOrdered<BoxFuture<'static, Result<(Piece, Option<wire::StorageRangeRef>)>>>,
}

impl Ranges {
    pub fn new(client: Client) -> Self {
        Self {
            client,
            active: None,
            flights: FuturesOrdered::new(),
        }
    }
    pub async fn push(
        &mut self,
        header: &Header,
        grant: &SignedGrant,
        mut offset: u64,
        mut bytes: &[u8],
        sender: &Sender,
    ) -> Result<()> {
        while !bytes.is_empty() {
            let take = bytes
                .len()
                .min(RESUME_UNIT - (offset % RESUME_UNIT as u64) as usize);
            let data = &bytes[..take];
            let marked = crate::content::codec::transport::Members::find(header, offset, data);
            if self
                .active
                .as_ref()
                .is_some_and(|p| !p.extends(marked, data.len()))
            {
                self.seal(grant, sender).await?;
            }
            let part = self.active.get_or_insert_with(|| Piece {
                offset,
                data: Vec::new(),
                mark: None,
            });
            if let Some(mark) = marked {
                match &mut part.mark {
                    Some(first) => {
                        first.length += mark.length;
                        first.from_end += data.len();
                    }
                    None => part.mark = Some(mark),
                }
            }
            part.data.extend_from_slice(data);
            offset += take as u64;
            bytes = &bytes[take..];
            if offset % RESUME_UNIT as u64 == 0 {
                self.seal(grant, sender).await?;
            }
        }
        Ok(())
    }
    async fn seal(&mut self, grant: &SignedGrant, sender: &Sender) -> Result<()> {
        let Some(piece) = self.active.take() else {
            return Ok(());
        };
        let grant_json = serde_json::to_vec(grant)?;
        let client = self.client.clone();
        self.flights.push_back(
            async move {
                if piece.data.len() < UNIT {
                    return Ok((piece, None));
                }
                let digest = blake3::hash(&piece.data);
                let offset = piece.offset;
                let length = piece.data.len() as u32;
                let msg = wire::StorageRangePiece {
                    grant_json,
                    offset,
                    data: piece.data.clone(),
                };
                let ticket = match client.stage_range(msg, piece.mark).await {
                    Ok(ticket) => ticket,
                    Err(status)
                        if matches!(
                            status.code(),
                            tonic::Code::ResourceExhausted
                                | tonic::Code::Unavailable
                                | tonic::Code::DeadlineExceeded
                        ) =>
                    {
                        return Ok((piece, None));
                    }
                    Err(status) => return Err(status.into()),
                };
                Ok((
                    piece,
                    Some(wire::StorageRangeRef {
                        offset,
                        length,
                        digest: digest.as_bytes().to_vec(),
                        ticket: ticket.as_bytes().to_vec(),
                    }),
                ))
            }
            .boxed(),
        );
        if self.flights.len() >= 3 {
            self.next(sender).await?;
        }
        Ok(())
    }
    async fn next(&mut self, sender: &Sender) -> Result<()> {
        let (part, reference) = self
            .flights
            .next()
            .await
            .context("missing storage range")??;
        if let Some(range) = reference {
            sender
                .send((
                    wire::StorageInput {
                        reuse: Some(range),
                        ..Default::default()
                    },
                    None,
                ))
                .await
                .context("storage writer stopped")?;
        } else {
            for bytes in part.data.chunks(UNIT) {
                sender
                    .send((
                        wire::StorageInput {
                            data: bytes.to_vec(),
                            ..Default::default()
                        },
                        None,
                    ))
                    .await
                    .context("storage writer stopped")?;
            }
        }
        Ok(())
    }
    pub async fn finish(&mut self, grant: &SignedGrant, sender: &Sender) -> Result<()> {
        self.seal(grant, sender).await?;
        while !self.flights.is_empty() {
            self.next(sender).await?;
        }
        Ok(())
    }
}
