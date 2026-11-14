use super::{
    Backend,
    queries::{
        node_rotation as q,
        storage_cluster::{admin, begin_sample},
    },
};
use crate::{
    authorization::Principal,
    cluster::{
        certificate::{Claims, decode},
        credential_binding,
    },
    content::codec::{Key, protect},
    model::{
        Error,
        node_rotation::{Change, Rotation},
    },
};
use anyhow::{Context, Result, ensure};
use uuid::Uuid;

pub(super) async fn request(
    backend: &Backend,
    principal: &Principal,
    id: Uuid,
    generation: i64,
) -> Result<Rotation> {
    let mut tx = begin_sample(backend).await?;
    admin(&mut tx, principal).await?;
    let member = q::member(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::NodeInactive)?;
    if let Some(existing) = q::row(id).fetch_optional(&mut *tx).await?
        && existing.current(&member)
    {
        if existing.expected_generation == generation {
            return Ok(existing);
        }
        ensure!(existing.phase == "committed", Error::OperationAborted);
    }
    let public = member
        .node_public_key
        .as_deref()
        .context(Error::NodeInactive)?;
    ensure!(
        member.matches(generation, public) && generation < i64::MAX,
        Error::OperationAborted
    );
    q::remove(id).execute(&mut *tx).await?;
    q::create(id, Uuid::now_v7(), generation, public)
        .execute(&mut *tx)
        .await?;
    let rotation = q::row(id).fetch_one(&mut *tx).await?;
    tx.commit().await?;
    Ok(rotation)
}

pub(super) async fn advance(
    backend: &Backend,
    claims: &Claims,
    action: Change<'_>,
    key: &Key,
) -> Result<Option<Rotation>> {
    let id = claims.node_id;
    let mut tx = begin_sample(backend).await?;
    let member = q::member(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::NodeInactive)?;
    let rotation = q::row(id)
        .fetch_optional(&mut *tx)
        .await?
        .filter(|r| r.current(&member));
    let Some(rotation) = rotation else {
        ensure!(
            matches!(action, Change::Inspect(None))
                && member.role == claims.role
                && member.deployment_id == claims.deployment_id
                && member.matches(claims.credential_generation, &claims.public_key),
            Error::NodeAuthentication
        );
        return Ok(None);
    };
    let new_key = rotation.authorize(&member, claims)?;
    let operation = match action {
        Change::Inspect(op) => {
            ensure!(
                op.is_none_or(|op| op == rotation.operation_id),
                Error::OperationAborted
            );
            return Ok(Some(rotation));
        }
        Change::Prepare(op, _) | Change::Prove(op) => op,
    };
    ensure!(operation == rotation.operation_id, Error::OperationAborted);
    match action {
        Change::Prepare(_, public) => {
            ensure!(
                !new_key && rotation.previous_key != public,
                Error::NodeAuthentication
            );
            decode::<32>(public)?;
            if let Some(saved) = &rotation.public_key {
                ensure!(saved == public, Error::OperationAborted);
            } else {
                ensure!(rotation.phase == "requested", Error::OperationAborted);
                q::prepare(public, id).execute(&mut *tx).await?;
            }
        }
        Change::Prove(_) => {
            ensure!(new_key, Error::NodeAuthentication);
            let now = q::now().fetch_one(&mut *tx).await?;
            match rotation.phase.as_str() {
                "prepared" => {
                    let secret = crate::cluster::identity::credential()?;
                    let encrypted =
                        protect(secret.as_bytes(), key, credential_binding(id).as_bytes())?;
                    q::set_key(
                        claims.credential_generation,
                        &claims.public_key,
                        &encrypted,
                        id,
                    )
                    .execute(&mut *tx)
                    .await?;
                    q::retire(&mut tx, id).await?;
                    // Disconnected executors can still hold an issued grant for the rest of their run lease.
                    let grace = crate::model::session::LEASE_SECONDS
                        .max(crate::model::node_write::LEASE_SECONDS)
                        + 1;
                    q::fence(id, now + grace).execute(&mut *tx).await?;
                }
                "fencing"
                    if rotation
                        .retire_after
                        .is_some_and(|deadline| now >= deadline) =>
                {
                    q::commit(id).execute(&mut *tx).await?;
                }
                "fencing" | "committed" => {}
                _ => return Err(Error::OperationAborted.into()),
            }
        }
        Change::Inspect(_) => unreachable!(),
    }
    let result = q::row(id).fetch_one(&mut *tx).await?;
    tx.commit().await?;
    Ok(Some(result))
}
