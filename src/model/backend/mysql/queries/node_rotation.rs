use super::super::Backend;
use crate::{authorization::Principal, model::Error};
use anyhow::{Result, ensure};
pub(in super::super) type Tx<'a> = sqlx::Transaction<'a, sqlx::MySql>;
pub(in super::super) async fn begin_sample(backend: &Backend) -> Result<Tx<'_>> {
    let mut tx = super::node_registry::begin(backend).await?;
    check_mode(&mut tx).await?;
    Ok(tx)
}

async fn check_mode(tx: &mut Tx<'_>) -> Result<()> {
    let mode: String = sqlx::query_scalar("SELECT deployment_mode FROM mokyu_meta WHERE id=1")
        .fetch_one(&mut **tx)
        .await?;
    ensure!(
        matches!(mode.as_str(), "single_control" | "cluster"),
        Error::NodeInactive
    );
    Ok(())
}

pub(in super::super) async fn admin(tx: &mut Tx<'_>, principal: &Principal) -> Result<()> {
    ensure!(
        super::validate_identity(principal, &mut **tx, true).await?,
        s3s::s3_error!(AccessDenied)
    );
    Ok(())
}

use super::{Rows, Scalar, Statement};
use crate::model::node_rotation::{Member, Rotation};
use uuid::Uuid;

pub(in super::super) fn member(id: Uuid) -> Rows<'static, Member> {
    sqlx::query_as("SELECT n.role,n.enabled,n.credential_generation,n.key_generation,n.node_public_key,(SELECT deployment_id FROM mokyu_meta WHERE id=1) AS deployment_id FROM nodes n WHERE n.id=? FOR UPDATE").bind(id)
}

pub(in super::super) fn row(id: Uuid) -> Rows<'static, Rotation> {
    sqlx::query_as("SELECT operation_id,expected_generation,phase,previous_key,public_key,retire_after FROM node_key_rotations WHERE node_id=? FOR UPDATE").bind(id)
}

pub(in super::super) fn remove(id: Uuid) -> Statement<'static> {
    sqlx::query("DELETE FROM node_key_rotations WHERE node_id=?").bind(id)
}

pub(in super::super) fn create(
    id: Uuid,
    operation: Uuid,
    generation: i64,
    public: &str,
) -> Statement<'_> {
    sqlx::query("INSERT INTO node_key_rotations(node_id,operation_id,expected_generation,phase,previous_key) VALUES(?,?,?,'requested',?)").bind(id).bind(operation).bind(generation).bind(public)
}

pub(in super::super) fn prepare(public: &str, id: Uuid) -> Statement<'_> {
    sqlx::query("UPDATE node_key_rotations SET public_key=?,phase='prepared' WHERE node_id=?")
        .bind(public)
        .bind(id)
}

pub(in super::super) fn set_key<'a>(
    generation: i64,
    public: &'a str,
    credential: &'a [u8],
    id: Uuid,
) -> Statement<'a> {
    sqlx::query("UPDATE nodes SET credential_generation=?,key_generation=?,node_public_key=?,credential_encrypted=?,run_state=NULL WHERE id=?").bind(generation).bind(generation).bind(public).bind(credential).bind(id)
}

pub(in super::super) fn fence(id: Uuid, deadline: i64) -> Statement<'static> {
    sqlx::query("UPDATE node_key_rotations SET retire_after=?,phase='fencing' WHERE node_id=?")
        .bind(deadline)
        .bind(id)
}

pub(in super::super) fn commit(id: Uuid) -> Statement<'static> {
    sqlx::query("UPDATE node_key_rotations SET phase='committed' WHERE node_id=?").bind(id)
}

pub(in super::super) fn fenced(id: Uuid, generation: i64) -> Scalar<'static, bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM node_key_rotations WHERE node_id=? AND phase='fencing' AND expected_generation=?)").bind(id).bind(generation - 1)
}

pub(in super::super) fn now() -> Scalar<'static, i64> {
    sqlx::query_scalar("SELECT CAST(UNIX_TIMESTAMP() AS SIGNED)")
}

pub(in super::super) async fn retire(
    tx: &mut Tx<'_>,
    id: Uuid,
) -> anyhow::Result<()> {
    super::node_registry::forget_boots(id)
        .execute(&mut **tx)
        .await?;
    Ok(())
}
