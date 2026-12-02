use crate::content::codec::Key;
use anyhow::{Result, anyhow, ensure};
use aws_lc_rs::{
    agreement::{PrivateKey, X25519},
    signature::{self, Ed25519KeyPair, KeyPair},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const CERTIFICATE: &[u8] = b"mokyu/node/certificate/v2\0";
pub(crate) const ANNOUNCEMENT: &[u8] = b"mokyu/node/controls/v1\0";

pub(crate) fn decode<const N: usize>(value: &str) -> Result<[u8; N]> {
    ensure!(
        value.len() == (N * 8).div_ceil(6),
        "invalid encoded key length"
    );
    URL_SAFE_NO_PAD
        .decode(value)?
        .try_into()
        .map_err(|_| anyhow!("invalid key length"))
}

pub(crate) fn signer(key: &Key, deployment: Uuid) -> Result<Ed25519KeyPair> {
    let root = blake3::derive_key("mokyu/node/deployment-authority/v1", &key.material);
    let seed = blake3::keyed_hash(&root, deployment.as_bytes());
    Ed25519KeyPair::from_seed_unchecked(seed.as_bytes())
        .map_err(|_| anyhow!("invalid node signing key"))
}

pub(crate) fn generate_static() -> Result<[u8; 32]> {
    let mut bytes = [0; 32];
    aws_lc_rs::rand::fill(&mut bytes).map_err(|_| anyhow!("cannot generate a node private key"))?;
    Ok(bytes)
}

pub(crate) fn static_public(private: &[u8; 32]) -> Result<[u8; 32]> {
    PrivateKey::from_private_key(&X25519, private)
        .map_err(|_| anyhow!("invalid node private key"))?
        .compute_public_key()
        .map_err(|_| anyhow!("invalid node transport key"))?
        .as_ref()
        .try_into()
        .map_err(|_| anyhow!("invalid node public key"))
}

fn message(domain: &[u8], payload: &impl Serialize) -> Result<Vec<u8>> {
    let mut bytes = domain.to_vec();
    serde_json::to_writer(&mut bytes, payload)?;
    Ok(bytes)
}

pub(crate) fn sign(
    signer: &Ed25519KeyPair,
    domain: &[u8],
    payload: &impl Serialize,
) -> Result<String> {
    Ok(URL_SAFE_NO_PAD.encode(signer.sign(&message(domain, payload)?).as_ref()))
}

pub(crate) fn verify(
    authority: &str,
    domain: &[u8],
    payload: &impl Serialize,
    signature: &str,
) -> Result<()> {
    let key = decode::<32>(authority)?;
    let signature = decode::<64>(signature)?;
    signature::UnparsedPublicKey::new(&signature::ED25519, key)
        .verify(&message(domain, payload)?, &signature)
        .map_err(|_| anyhow!("invalid node signature"))
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Claims {
    pub(crate) deployment_id: Uuid,
    pub(crate) node_id: Uuid,
    pub(crate) role: String,
    pub(crate) credential_generation: i64,
    pub(crate) public_key: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Certificate {
    pub(crate) claims: Claims,
    pub(crate) signature: String,
}

impl Certificate {
    pub(crate) fn issue(key: &Key, claims: Claims) -> Result<(String, Self)> {
        let signer = signer(key, claims.deployment_id)?;
        let signature = sign(&signer, CERTIFICATE, &claims)?;
        let authority = URL_SAFE_NO_PAD.encode(signer.public_key().as_ref());
        Ok((authority, Self { claims, signature }))
    }

    pub(crate) fn authenticate(
        &self,
        authority: &str,
        deployment: Uuid,
        public_key: &[u8],
    ) -> Result<()> {
        let claims = &self.claims;
        ensure!(
            !deployment.is_nil()
                && deployment == claims.deployment_id
                && !claims.node_id.is_nil()
                && claims.credential_generation > 0
                && matches!(
                    claims.role.as_str(),
                    "control" | "node" | "worker" | "data" | "storage" | "relay"
                )
                && decode::<32>(&claims.public_key)?.as_slice() == public_key,
            "node identity does not match its transport key"
        );
        verify(authority, CERTIFICATE, claims, &self.signature)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn certificate_binds_the_deployment_role_generation_and_noise_key() -> Result<()> {
        let deployment = Uuid::new_v4();
        let key = Key::new("aes-256-gcm", [7; 32])?;
        let public_key = static_public(&generate_static()?)?;
        let (authority, certificate) = Certificate::issue(
            &key,
            Claims {
                deployment_id: deployment,
                node_id: Uuid::new_v4(),
                role: "data".into(),
                credential_generation: 1,
                public_key: URL_SAFE_NO_PAD.encode(public_key),
            },
        )?;
        certificate.authenticate(&authority, deployment, &public_key)?;
        assert!(
            certificate
                .authenticate(&authority, Uuid::new_v4(), &public_key)
                .is_err()
        );
        assert!(
            certificate
                .authenticate(&authority, deployment, &[0; 32])
                .is_err()
        );
        for role in ["control", "storage"] {
            let mut changed = certificate.clone();
            changed.claims.role = role.into();
            assert!(
                changed
                    .authenticate(&authority, deployment, &public_key)
                    .is_err()
            );
        }
        let mut changed = certificate.clone();
        changed.claims.credential_generation += 1;
        assert!(
            changed
                .authenticate(&authority, deployment, &public_key)
                .is_err()
        );
        assert!(
            verify(
                &authority,
                ANNOUNCEMENT,
                &certificate.claims,
                &certificate.signature
            )
            .is_err()
        );
        Ok(())
    }
}
