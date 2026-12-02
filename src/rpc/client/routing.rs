use super::{Peer, wire};
use std::sync::Arc;
use uuid::Uuid;

#[derive(Clone, Copy)]
pub(super) enum Request {
    Session,
    Unary(wire::NodeMethod),
}

#[derive(Clone, Copy, Debug, serde::Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Reason {
    OnlyControl,
    Balanced,
    SameRegion,
    Fallback,
    Measured,
    Sampling,
}

pub(super) fn affinity(node: Uuid, control: Uuid) -> u64 {
    let mut input = [0; 32];
    input[..16].copy_from_slice(node.as_bytes());
    input[16..].copy_from_slice(control.as_bytes());
    u64::from_le_bytes(blake3::hash(&input).as_bytes()[..8].try_into().unwrap())
}

pub(super) fn choose<'a>(
    ready: &[&'a Arc<Peer>],
    region: Option<&str>,
    has_local: bool,
    total: usize,
    request: Request,
    cursor: u64,
    reserve_remote: bool,
) -> Option<(&'a Arc<Peer>, Reason)> {
    let local = |peer: &&Arc<Peer>| region.is_some() && region == peer.endpoint.region.as_deref();
    let local_count = ready.iter().copied().filter(local).count();
    let fallback = has_local && (local_count == 0 || (reserve_remote && ready.len() > local_count));
    let same_region = has_local && !fallback;
    let reason = if total == 1 {
        Reason::OnlyControl
    } else if fallback {
        Reason::Fallback
    } else if same_region {
        Reason::SameRegion
    } else {
        Reason::Balanced
    };
    let mut choices = ready.iter().copied().filter(|peer| {
        if fallback {
            !local(peer)
        } else {
            !same_region || local(peer)
        }
    });
    let selected = match request {
        Request::Session if same_region => choices.max_by_key(|peer| peer.affinity),
        _ => {
            let count = if fallback {
                ready.len() - local_count
            } else if same_region {
                local_count
            } else {
                ready.len()
            };
            if count == 0 {
                return None;
            }
            choices.nth((cursor % count as u64) as usize)
        }
    };
    selected.map(|peer| (peer, reason))
}
