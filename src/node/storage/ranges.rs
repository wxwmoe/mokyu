use super::transfer::Authorization;
use crate::{
    config::Budget,
    model::storage_transfer::{Action, Grant, RESUME_UNIT},
    rpc::wire,
};
use bytes::Bytes;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::Status;
use uuid::Uuid;

struct Piece {
    peer: Uuid,
    expires: tokio::time::Instant,
    grant: Arc<Authorization>,
    offset: u64,
    digest: blake3::Hash,
    data: Bytes,
}

pub(super) struct Staging {
    pub consumed: std::sync::atomic::AtomicU64,
    slots: Arc<Semaphore>,
    pieces: Mutex<HashMap<Uuid, Piece>>,
}

impl Staging {
    pub fn new(budget: &Budget) -> Arc<Self> {
        // Each admitted stream holds at most one MiB until the ordered writer consumes it.
        let slots = budget
            .storage_upload_slots
            .saturating_mul(3)
            .min((budget.memory_bytes / (64 * RESUME_UNIT as u64)) as usize)
            .clamp(1, 24);
        let staging = Arc::new(Self {
            consumed: Default::default(),
            slots: Arc::new(Semaphore::new(slots)),
            pieces: Mutex::default(),
        });
        let weak = Arc::downgrade(&staging);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(2)).await;
                let Some(staging) = weak.upgrade() else {
                    break;
                };
                let now = tokio::time::Instant::now();
                staging
                    .pieces
                    .lock()
                    .unwrap()
                    .retain(|_, p| p.expires > now);
            }
        });
        staging
    }
    pub fn reserve(&self) -> Result<OwnedSemaphorePermit, Status> {
        self.slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("storage range buffers are full"))
    }
    pub fn insert(
        self: &Arc<Self>,
        peer: Uuid,
        auth: Arc<Authorization>,
        piece: wire::StorageRangePiece,
    ) -> Result<Uuid, Status> {
        let grant = auth.value();
        let Action::Write { header } = &grant.action else {
            return Err(Status::permission_denied("a write grant is required"));
        };
        if piece.data.is_empty()
            || piece.data.len() > RESUME_UNIT
            || piece
                .offset
                .checked_add(piece.data.len() as u64)
                .is_none_or(|end| end > header.shard_bytes)
        {
            return Err(Status::invalid_argument(
                "storage range exceeds the fragment",
            ));
        }
        let id = Uuid::new_v4();
        let lifetime = Duration::from_secs(
            grant
                .expires
                .saturating_sub(chrono::Utc::now().timestamp())
                .clamp(1, 90) as u64,
        );
        self.pieces.lock().unwrap().insert(
            id,
            Piece {
                peer,
                expires: tokio::time::Instant::now() + lifetime,
                grant: auth,
                offset: piece.offset,
                digest: blake3::hash(&piece.data),
                data: piece.data.into(),
            },
        );
        Ok(id)
    }
    pub fn take(
        &self,
        peer: Uuid,
        grant: &Grant,
        range: &wire::StorageRangeRef,
    ) -> anyhow::Result<(Bytes, Arc<Authorization>)> {
        let id = Uuid::from_slice(&range.ticket)?;
        let mut pieces = self.pieces.lock().unwrap();
        let piece = pieces
            .get(&id)
            .ok_or_else(|| Status::failed_precondition("storage range has expired"))?;
        let signed = piece.grant.value();
        anyhow::ensure!(
            piece.peer == peer
                && signed.id == grant.id
                && signed.action == grant.action
                && piece.offset == range.offset
                && piece.data.len() == range.length as usize
                && piece.digest.as_bytes().as_slice() == range.digest,
            Status::permission_denied("storage range differs from the write grant")
        );
        piece.grant.check()?;
        let piece = pieces.remove(&id).unwrap();
        self.consumed.fetch_add(
            piece.data.len() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
        Ok((piece.data, piece.grant))
    }
}
