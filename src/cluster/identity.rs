use super::certificate::{Certificate, Claims, decode, generate_static, static_public};
use crate::{app::App, content::codec::Key};
use anyhow::{Context, Result, ensure};
use base64::Engine;
use std::path::Path;
use tokio::io::AsyncReadExt;
use uuid::Uuid;

#[derive(Clone, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct NodeState {
    pub(crate) format: u32,
    pub(crate) deployment_id: Uuid,
    pub(crate) node_id: Uuid,
    pub(crate) role: String,
    pub(crate) credential_generation: i64,
    pub(crate) credential: String,
}

impl NodeState {
    pub(crate) fn authenticate(
        &self,
        role: &str,
        generation: i64,
        deployment: Uuid,
        encrypted: Option<&[u8]>,
        key: &crate::content::codec::Key,
    ) -> Result<()> {
        use crate::model::Error;
        ensure!(
            self.format == 1
                && self.role == role
                && self.credential_generation == generation
                && self.deployment_id == deployment,
            Error::NodeAuthentication
        );
        let secret = crate::content::codec::unprotect(
            encrypted.ok_or(Error::NodeAuthentication)?,
            key,
            credential_binding(self.node_id).as_bytes(),
        )?;
        ensure!(
            aws_lc_rs::constant_time::verify_slices_are_equal(
                secret.as_bytes(),
                self.credential.as_bytes()
            )
            .is_ok(),
            Error::NodeAuthentication
        );
        Ok(())
    }

    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(self.format == 1, "unsupported node identity format");
        ensure!(
            !self.deployment_id.is_nil()
                && !self.node_id.is_nil()
                && self.credential_generation > 0
                && matches!(
                    self.role.as_str(),
                    "control" | "data" | "worker" | "node" | "storage" | "relay"
                ),
            "invalid node identity"
        );
        ensure!(
            self.credential.len() == 64
                && base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .decode(&self.credential)
                    .is_ok_and(|bytes| bytes.len() == 48),
            "invalid node credential"
        );
        Ok(())
    }
}

pub(crate) fn authorized_state(
    claims: &Claims,
    role: &str,
    generation: i64,
    deployment: Uuid,
    encrypted: Option<&[u8]>,
    key: &Key,
) -> Result<NodeState> {
    use crate::model::Error;
    ensure!(
        role == claims.role
            && generation == claims.credential_generation
            && deployment == claims.deployment_id,
        Error::NodeAuthentication
    );
    let credential = crate::content::codec::unprotect(
        encrypted.context(Error::NodeAuthentication)?,
        key,
        credential_binding(claims.node_id).as_bytes(),
    )?;
    Ok(NodeState {
        format: 1,
        deployment_id: deployment,
        node_id: claims.node_id,
        role: role.to_owned(),
        credential_generation: generation,
        credential,
    })
}

pub(crate) fn credential_binding(node_id: Uuid) -> String {
    format!("node-credential-{node_id}")
}

pub(crate) fn verify_deployment_key(app: &crate::app::App, value: &str) -> Result<()> {
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(value.as_bytes())
        .map_err(|_| anyhow::anyhow!("invalid deployment key"))?;
    ensure!(raw.len() == 48, "invalid deployment key");
    ensure!(
        aws_lc_rs::constant_time::verify_slices_are_equal(
            blake3::hash(&raw).as_bytes(),
            &app.secrets.credential_key.material,
        )
        .is_ok(),
        "invalid deployment key"
    );
    Ok(())
}

pub(super) fn node_state_path(app: &App) -> std::path::PathBuf {
    app.config.instance.data_path.join("node.json")
}

#[derive(Clone, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct PendingKey {
    pub operation: Uuid,
    pub private_key: String,
    pub certificate: Option<Certificate>,
}

#[derive(Clone, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct IdentityFile {
    pub(crate) format: u32,
    pub(crate) authority: String,
    pub(crate) certificate: Certificate,
    pub(crate) private_key: String,
    credential: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) pending: Option<PendingKey>,
}

impl IdentityFile {
    pub(crate) async fn provision(app: &App, state: NodeState) -> Result<Self> {
        let file = Self::issue(&state, &app.secrets.credential_key)?;
        app.node_sessions
            .pin_node_key(
                &state,
                &app.secrets.credential_key,
                &file.certificate.claims.public_key,
            )
            .await?;
        app.directory.changed.notify_one();
        Ok(file)
    }

    pub(crate) fn issue(state: &NodeState, key: &Key) -> Result<Self> {
        state.validate()?;
        let private_key = generate_static()?;
        let public_key = static_public(&private_key)?;
        let (authority, certificate) = Certificate::issue(
            key,
            Claims {
                deployment_id: state.deployment_id,
                node_id: state.node_id,
                role: state.role.clone(),
                credential_generation: state.credential_generation,
                public_key: base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(public_key),
            },
        )?;
        Ok(Self {
            format: 2,
            pending: None,
            private_key: base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(private_key),
            credential: state.credential.clone(),
            authority,
            certificate,
        })
    }

    pub(crate) fn stage(&mut self, operation: Uuid) -> Result<()> {
        ensure!(!operation.is_nil(), "invalid rotation operation");
        if let Some(pending) = &self.pending {
            ensure!(
                pending.operation == operation,
                "different rotation is pending"
            );
        } else {
            self.pending = Some(PendingKey {
                operation,
                private_key: base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .encode(generate_static()?),
                certificate: None,
            });
        }
        Ok(())
    }

    pub(crate) fn candidate(&self) -> Result<Self> {
        let pending = self.pending.as_ref().context("missing pending key")?;
        let certificate = pending
            .certificate
            .clone()
            .context("missing pending certificate")?;
        let old = &self.certificate.claims;
        let next = &certificate.claims;
        ensure!(
            next.node_id == old.node_id
                && next.role == old.role
                && next.deployment_id == old.deployment_id
                && Some(next.credential_generation) == old.credential_generation.checked_add(1),
            "rotation changed node identity"
        );
        certificate.authenticate(
            &self.authority,
            old.deployment_id,
            &static_public(&decode::<32>(&pending.private_key)?)?,
        )?;
        Ok(Self {
            format: 2,
            authority: self.authority.clone(),
            certificate,
            private_key: pending.private_key.clone(),
            credential: self.credential.clone(),
            pending: None,
        })
    }

    pub(crate) fn activate(&self, credential: String) -> Result<Self> {
        let mut file = self.candidate()?;
        file.credential = credential;
        file.state()?;
        Ok(file)
    }

    pub(crate) fn state(&self) -> Result<NodeState> {
        ensure!(self.format == 2, "unsupported node identity format");
        let claims = &self.certificate.claims;
        self.certificate.authenticate(
            &self.authority,
            claims.deployment_id,
            &static_public(&decode::<32>(&self.private_key)?)?,
        )?;
        let state = NodeState {
            format: 1,
            deployment_id: claims.deployment_id,
            node_id: claims.node_id,
            role: claims.role.clone(),
            credential_generation: claims.credential_generation,
            credential: self.credential.clone(),
        };
        state.validate()?;
        if let Some(pending) = &self.pending {
            ensure!(!pending.operation.is_nil(), "invalid pending operation");
            decode::<32>(&pending.private_key)?;
            if pending.certificate.is_some() {
                self.candidate()?;
            }
        }
        Ok(state)
    }
}

pub(crate) async fn read_identity(path: &Path) -> Result<Option<IdentityFile>> {
    let file = match tokio::fs::File::open(path).await {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let mut bytes = Vec::new();
    file.take(4097).read_to_end(&mut bytes).await?;
    ensure!(bytes.len() <= 4096, "node identity file is too large");
    let file: IdentityFile = serde_json::from_slice(&bytes)
        .context("invalid node identity file; administrator recovery is required")?;
    file.state()?;
    Ok(Some(file))
}

pub(crate) async fn read_state(path: &Path) -> Result<Option<NodeState>> {
    read_identity(path)
        .await?
        .map(|file| file.state())
        .transpose()
}

pub(crate) async fn write_identity(path: &Path, identity: &IdentityFile) -> Result<()> {
    identity.state()?;
    atomic_write(path, serde_json::to_vec(identity)?).await
}

pub(super) async fn atomic_write(path: &Path, data: Vec<u8>) -> Result<()> {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || -> Result<()> {
        use std::io::Write;
        let parent = path
            .parent()
            .context("node identity needs a parent directory")?;
        let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
        temporary.write_all(&data)?;
        temporary.as_file().sync_all()?;
        temporary.persist(path.as_path())?;
        std::fs::File::open(parent)?.sync_all()?;
        Ok(())
    })
    .await?
}

pub(super) fn role_name(app: &App) -> Result<String> {
    app.config
        .instance
        .name
        .clone()
        .context("instance.name is required for a split service role")
}

pub(crate) fn credential() -> Result<String> {
    let mut bytes = [0u8; 48];
    aws_lc_rs::rand::fill(&mut bytes).map_err(|_| anyhow::anyhow!("randomness unavailable"))?;
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[tokio::test]
    async fn node_credentials_remain_private_after_replacement() -> Result<()> {
        let root = std::env::temp_dir().join(format!("mokyu-identity-{}", Uuid::new_v4()));
        std::fs::create_dir(&root)?;
        let path = root.join("node.json");
        let state = NodeState {
            format: 1,
            deployment_id: Uuid::new_v4(),
            node_id: Uuid::new_v4(),
            role: "data".into(),
            credential_generation: 1,
            credential: credential()?,
        };
        let file = IdentityFile::issue(&state, &Key::new("aes-256-gcm", [11; 32])?)?;
        for _ in 0..2 {
            write_identity(&path, &file).await?;
            assert_eq!(
                std::fs::metadata(&path)?.permissions().mode() & 0o777,
                0o600
            );
            assert!(!path.with_extension("json.tmp").exists());
            assert_eq!(
                read_state(&path).await?.unwrap().credential,
                state.credential
            );
        }
        tokio::fs::write(
            &path,
            br#"{"node_id":"00000000-0000-0000-0000-000000000001","credential":"old"}"#,
        )
        .await?;
        assert!(read_state(&path).await.is_err());
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn pending_key_survives_restart_and_only_activates_its_signed_generation() -> Result<()> {
        let key = Key::new("aes-256-gcm", [16; 32])?;
        let state = NodeState {
            format: 1,
            deployment_id: Uuid::new_v4(),
            node_id: Uuid::new_v4(),
            role: "storage".into(),
            credential_generation: 3,
            credential: credential()?,
        };
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("node.json");
        let mut file = IdentityFile::issue(&state, &key)?;
        let op = Uuid::new_v4();
        file.stage(op)?;
        write_identity(&path, &file).await?;
        let mut file = read_identity(&path).await?.unwrap();
        let public = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(static_public(
            &decode(&file.pending.as_ref().unwrap().private_key)?,
        )?);
        file.stage(op)?;
        assert!(file.stage(Uuid::new_v4()).is_err());
        let new_claims = Claims {
            credential_generation: 4,
            public_key: public,
            ..file.certificate.claims.clone()
        };
        file.pending.as_mut().unwrap().certificate = Some(
            Certificate::issue(
                &key,
                Claims {
                    role: "control".into(),
                    ..new_claims.clone()
                },
            )?
            .1,
        );
        assert!(write_identity(&path, &file).await.is_err());
        file.pending.as_mut().unwrap().certificate = Some(Certificate::issue(&key, new_claims)?.1);
        write_identity(&path, &file).await?;
        let file = read_identity(&path).await?.unwrap();
        let next = file.activate(credential()?)?;
        write_identity(&path, &next).await?;
        let active = read_identity(&path).await?.unwrap();
        assert!(active.pending.is_none());
        assert_eq!(active.state()?.credential_generation, 4);
        assert_ne!(active.private_key, file.private_key);
        assert_eq!(active.state()?.node_id, state.node_id);
        assert_ne!(active.state()?.credential, state.credential);
        Ok(())
    }
}
