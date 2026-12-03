use super::{node_write, session::Run};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub(crate) const REQUEST_LIMIT: usize = 2 * 1024 * 1024;

#[derive(Clone, Serialize)]
pub(crate) struct Change {
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub batch_delete: bool,
    pub access: String,
    pub credential_revision: i64,
    pub bucket: String,
    pub keys: Vec<String>,
    pub versions: Vec<String>,
    pub versioning: Option<super::history::Versioning>,
    pub public: Option<bool>,
    pub if_match: Option<String>,
}

impl Change {
    pub(crate) fn items(&self) -> Vec<(String, String)> {
        let mut items: Vec<_> = self
            .keys
            .iter()
            .enumerate()
            .map(|(i, key)| {
                (
                    key.clone(),
                    self.versions.get(i).cloned().unwrap_or_default(),
                )
            })
            .collect();
        items.sort_unstable();
        items.dedup();
        items
    }
    pub(crate) fn hash(&self) -> Result<Vec<u8>> {
        let name =
            |value: &str, limit| !value.is_empty() && value.len() <= limit && !value.contains('\0');
        ensure!(
            name(&self.access, 256)
                && self.credential_revision >= 0
                && name(&self.bucket, 255)
                && self
                    .versioning
                    .is_none_or(|v| v != super::history::Versioning::Off
                        && self.keys.is_empty()
                        && self.public.is_none()
                        && self.if_match.is_none())
                && (self.versions.is_empty()
                    || self.versions.len() == self.keys.len()
                        && self.public.is_none()
                        && self
                            .versions
                            .iter()
                            .all(|v| v.is_empty() || super::history::valid_id(v)))
                && (!self.batch_delete
                    || (self.public.is_none()
                        && self.if_match.is_none()
                        && self.versioning.is_none()
                        && self.keys.len() == self.versions.len()))
                && self.keys.len() <= 1000
                && self.keys.iter().all(|key| name(key, 1024))
                && (self.public.is_none() || self.keys.len() == 1)
                && (self.if_match.is_none() || (self.public.is_none() && self.keys.len() == 1)),
            "invalid object change"
        );
        if let Some(value) = &self.if_match {
            ensure!(value.len() <= 256, "invalid object condition");
            s3s::dto::ETagCondition::parse_http_header(value.as_bytes())?;
        }
        Ok(blake3::hash(&serde_json::to_vec(self)?).as_bytes().to_vec())
    }
}

pub(crate) struct Request {
    pub run: Run,
    pub operation: Uuid,
    pub change: Change,
}

impl Request {
    pub(crate) fn validate(&self) -> Result<Vec<u8>> {
        node_write::operation_time(self.operation)?;
        self.change.hash()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Removed {
    pub key: String,
    pub version_id: String,
    pub marker: bool,
}
impl From<super::history::Version> for Removed {
    fn from(v: super::history::Version) -> Self {
        Self {
            key: v.key,
            version_id: v.version_id,
            marker: v.size.is_none(),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Outcome {
    Applied,
    Removed(Vec<Removed>),
    DeletedBatch(Vec<DeleteItem>),
    NoSuchKey,
    PreconditionFailed,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DeleteItem {
    pub marker: Option<String>,
    pub error: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn changes_bind_order_authority_and_acl_with_bounded_keys() -> Result<()> {
        let mut change = Change {
            batch_delete: false,
            access: "writer".into(),
            credential_revision: 1,
            bucket: "bucket".into(),
            versions: vec![],
            versioning: None,
            keys: vec!["a".into(), "b".into()],
            public: None,
            if_match: None,
        };
        let hash = change.hash()?;
        change.keys.reverse();
        assert_ne!(hash, change.hash()?);
        change.public = Some(true);
        assert!(change.hash().is_err());
        change.keys.truncate(1);
        change.hash()?;
        change.if_match = Some("*".into());
        assert!(change.hash().is_err());
        change.public = None;
        let conditional = change.hash()?;
        change.if_match = Some("\"etag\"".into());
        assert_ne!(conditional, change.hash()?);
        change.if_match = Some("bad\r\ncondition".into());
        assert!(change.hash().is_err());
        change.if_match = None;
        change.credential_revision = -1;
        assert!(change.hash().is_err());
        change.credential_revision = 1;
        change.keys = vec!["x".repeat(1025)];
        assert!(change.hash().is_err());
        change.public = None;
        change.keys = vec!["x".repeat(1024); 1000];
        change.hash()?;
        change.keys.push("x".into());
        assert!(change.hash().is_err());
        Ok(())
    }
}
