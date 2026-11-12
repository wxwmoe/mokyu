use crate::cluster::certificate::Claims;
use crate::model::Error;
use anyhow::{Result, ensure};
use uuid::Uuid;

#[derive(sqlx::FromRow, Clone, serde::Serialize, utoipa::ToSchema)]
pub(crate) struct Rotation {
    pub operation_id: Uuid,
    pub expected_generation: i64,
    pub phase: String,
    #[serde(skip)]
    pub previous_key: String,
    pub public_key: Option<String>,
    pub retire_after: Option<i64>,
}

#[derive(sqlx::FromRow)]
pub(crate) struct Member {
    pub role: String,
    pub enabled: bool,
    pub credential_generation: i64,
    pub key_generation: Option<i64>,
    pub node_public_key: Option<String>,
    pub deployment_id: Uuid,
}

impl Member {
    pub fn matches(&self, generation: i64, public: &str) -> bool {
        self.enabled
            && self.credential_generation == generation
            && self.key_generation == Some(generation)
            && self.node_public_key.as_deref() == Some(public)
    }
}

impl Rotation {
    pub fn current(&self, member: &Member) -> bool {
        match self.phase.as_str() {
            "requested" | "prepared" => {
                member.matches(self.expected_generation, &self.previous_key)
            }
            "fencing" | "committed" => self
                .public_key
                .as_ref()
                .is_some_and(|k| member.matches(self.expected_generation + 1, k)),
            _ => false,
        }
    }

    pub fn authorize(&self, member: &Member, claims: &Claims) -> Result<bool> {
        ensure!(
            self.current(member)
                && claims.deployment_id == member.deployment_id
                && claims.role == member.role,
            Error::NodeAuthentication
        );
        if matches!(self.phase.as_str(), "requested" | "prepared")
            && claims.credential_generation == self.expected_generation
            && claims.public_key == self.previous_key
        {
            return Ok(false);
        }
        ensure!(
            claims.credential_generation == self.expected_generation + 1
                && self.public_key.as_ref() == Some(&claims.public_key),
            Error::NodeAuthentication
        );
        Ok(true)
    }
}

pub(crate) enum Change<'a> {
    Inspect(Option<Uuid>),
    Prepare(Uuid, &'a str),
    Prove(Uuid),
}
