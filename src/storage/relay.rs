mod admission;
pub(crate) mod cache;
mod native;
mod probe;
pub(crate) mod receiver;
pub(crate) mod sender;
pub(crate) mod transport;

use super::{location::Layout, model::Record};
use crate::model::multipart::RemoteUpload;
use crate::{
    cluster::NodeState,
    content::codec,
    model::{Error, StorageProfileStore, StorageRecordStore, cluster::NodeSessions},
};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Verification {
    upload: Uuid,
    source: Uuid,
    bytes: u64,
}

tokio::task_local! { static VERIFY: Verification; }

pub(crate) async fn verifying<F: std::future::Future>(
    upload: &RemoteUpload,
    bytes: u64,
    request: F,
) -> F::Output {
    VERIFY
        .scope(
            Verification {
                upload: upload.upload,
                source: upload.source,
                bytes,
            },
            request,
        )
        .await
}

impl Verification {
    fn matches(self, upload: &RemoteUpload, storage: Uuid) -> bool {
        upload.upload == self.upload
            && upload.source == self.source
            && upload.storage == storage
            && upload.state == "completing"
            && upload.manifest.is_some()
    }
}

const VALID_SECONDS: i64 = 30;
const MAX_CONTROL_BYTES: usize = 16 * 1024;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Operation {
    pub storage: Uuid,
    pub method: String,
    pub url: String,
    pub headers: BTreeMap<String, String>,
    pub bytes: u64,
    pub checksum: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification: Option<Verification>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<cache::Request>,
    pub attempt: Uuid,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Claim {
    pub operation: Operation,
    pub proof: String,
    pub skip: Vec<Uuid>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Grant {
    pub peer: Uuid,
    pub url: String,
    pub ticket: String,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Ticket {
    pub cache: Option<cache::Source>,
    pub deployment: Uuid,
    pub sender: Uuid,
    pub receiver: Uuid,
    pub boot: Uuid,
    pub fence: Uuid,
    pub epoch: i64,
    pub expires: i64,
    pub operation: Operation,
}

fn sign(secret: &str, domain: &'static str, data: &[u8]) -> blake3::Hash {
    blake3::keyed_hash(&blake3::derive_key(domain, secret.as_bytes()), data)
}

impl Claim {
    pub fn new(operation: Operation, secret: &str, sender: Uuid, skip: Vec<Uuid>) -> Result<Self> {
        let proof = sign(
            secret,
            "Mokyu S3 relay source v1",
            &serde_json::to_vec(&(sender, &operation))?,
        );
        Ok(Self {
            operation,
            proof: B64.encode(proof.as_bytes()),
            skip,
        })
    }
}

impl Operation {
    // Accept only requests for payloads inside this managed backend and its Multipart sessions.
    fn check(&self, record: &Record) -> Result<()> {
        let invalid = || anyhow::Error::from(Error::NodeAuthentication);
        ensure!(
            record.r#type == "s3" && record.id == self.storage && !self.attempt.is_nil(),
            invalid()
        );
        let target = reqwest::Url::parse(&self.url).map_err(|_| invalid())?;
        let endpoint = reqwest::Url::parse(record.endpoint_url.as_deref().ok_or_else(invalid)?)
            .map_err(|_| invalid())?;
        ensure!(
            matches!(target.scheme(), "https" | "http")
                && target.origin() == endpoint.origin()
                && target.username().is_empty()
                && target.password().is_none()
                && target.fragment().is_none(),
            invalid()
        );
        let decoded =
            object_store::path::Path::from_url_path(target.path()).map_err(|_| invalid())?;
        let mut query = BTreeMap::new();
        for (key, value) in target.query_pairs() {
            ensure!(
                matches!(
                    key.as_ref(),
                    "X-Amz-Algorithm"
                        | "X-Amz-Credential"
                        | "X-Amz-Date"
                        | "X-Amz-Expires"
                        | "X-Amz-SignedHeaders"
                        | "X-Amz-Security-Token"
                        | "X-Amz-Signature"
                        | "uploads"
                        | "uploadId"
                        | "partNumber"
                        | "prefix"
                        | "max-uploads"
                        | "max-parts"
                        | "part-number-marker"
                ),
                invalid()
            );
            ensure!(
                query.insert(key.into_owned(), value.into_owned()).is_none(),
                invalid()
            );
        }
        let bucket = object_store::path::Path::from_url_path(endpoint.path())
            .map_err(|_| invalid())?
            .child(record.remote_bucket_name.as_deref().ok_or_else(invalid)?);
        let base = if record.prefix.is_empty() {
            bucket.clone()
        } else {
            let path = object_store::path::Path::parse(&record.prefix).map_err(|_| invalid())?;
            bucket.parts().chain(path.parts()).collect()
        };
        let bucket_listing = self.method == "GET"
            && decoded == bucket
            && query.get("uploads").is_some_and(String::is_empty);
        let key = if bucket_listing {
            let scope = query.get("prefix").ok_or_else(invalid)?;
            ensure!(
                query
                    .get("max-uploads")
                    .is_some_and(|s| s.parse::<u16>().is_ok_and(|v| (1..=128).contains(&v))),
                invalid()
            );
            if record.prefix.is_empty() {
                scope.as_str()
            } else {
                scope
                    .strip_prefix(&record.prefix)
                    .and_then(|suffix| suffix.strip_prefix('/'))
                    .ok_or_else(invalid)?
            }
        } else {
            ensure!(
                !query.contains_key("prefix") && !query.contains_key("max-uploads"),
                invalid()
            );
            decoded
                .as_ref()
                .strip_prefix(base.as_ref())
                .and_then(|key| key.strip_prefix('/'))
                .ok_or_else(invalid)?
        };
        let physical = key.split_once('/').is_some_and(|(dir, name)| {
            matches!(dir, "chunks" | "packs" | "objects") && Layout::S3.parse_name(name).is_some()
        }) || super::is_fragment_key(key);
        let marker = key == "mokyu.json" && self.method == "GET" && self.bytes == 0;
        ensure!(physical || marker, invalid());
        ensure!(
            self.headers.len() <= 32
                && self.headers.iter().all(|(name, value)| {
                    matches!(
                        name.as_str(),
                        "authorization"
                            | "host"
                            | "content-length"
                            | "content-md5"
                            | "content-type"
                            | "x-amz-date"
                            | "x-amz-content-sha256"
                            | "x-amz-security-token"
                            | "x-amz-checksum-sha256"
                            | "x-amz-meta-mokyu-transfer"
                            | "x-amz-checksum-algorithm"
                            | "x-amz-sdk-checksum-algorithm"
                            | "if-match"
                            | "if-none-match"
                            | "accept"
                            | "user-agent"
                    ) && value.len() <= 4096
                        && reqwest::header::HeaderValue::from_str(value).is_ok()
                }),
            invalid()
        );
        if let Some(host) = self.headers.get("host") {
            let uri: hyper::Uri = target.as_str().parse().map_err(|_| invalid())?;
            ensure!(
                uri.authority().is_some_and(|a| a.as_str() == host),
                invalid()
            );
        }
        if let Some(length) = self.headers.get("content-length") {
            ensure!(length.parse::<u64>().ok() == Some(self.bytes), invalid());
        }
        ensure!(
            self.headers
                .get("authorization")
                .is_some_and(|v| v.starts_with("AWS4-HMAC-SHA256 "))
                || query.contains_key("X-Amz-Signature"),
            invalid()
        );
        let uploaded = query
            .get("uploadId")
            .is_some_and(|s| !s.is_empty() && s.len() <= 2048);
        let part = query.contains_key("partNumber");
        let create = query.contains_key("uploads");
        let listing = query.contains_key("part-number-marker") || query.contains_key("max-parts");
        if let Some(v) = self.verification {
            ensure!(
                matches!(self.method.as_str(), "HEAD" | "GET")
                    && !uploaded
                    && !part
                    && !create
                    && !listing
                    && self.bytes == 0
                    && !v.upload.is_nil()
                    && v.bytes <= 5 * 1024_u64.pow(4)
                    && key == Layout::S3.object(v.source).as_ref(),
                invalid()
            );
        }
        let allowed = match self.method.as_str() {
            "PUT" => {
                !create
                    && !listing
                    && if part {
                        uploaded
                            && query["partNumber"]
                                .parse::<u32>()
                                .is_ok_and(|n| (1..=10000).contains(&n))
                    } else {
                        !uploaded
                    }
            }
            "POST" => {
                !part
                    && !listing
                    && (uploaded ^ create)
                    && (uploaded || self.bytes == 0)
                    && self.bytes <= 4 * 1024 * 1024
            }
            "GET" => {
                !part
                    && self.bytes == 0
                    && ((!create
                        && (uploaded || ((marker || self.verification.is_some()) && !listing)))
                        || (bucket_listing && !uploaded && !listing && physical))
            }
            "DELETE" => uploaded && !part && !create && !listing && self.bytes == 0,
            "HEAD" => !uploaded && !part && !create && !listing && self.bytes == 0,
            _ => false,
        };
        ensure!(allowed, invalid());
        Ok(())
    }
}

pub(crate) async fn issue(
    records: &dyn StorageRecordStore,
    profiles: &dyn StorageProfileStore,
    sessions: &dyn NodeSessions,
    writes: &dyn crate::model::cluster::NodeWrites,
    raw: &dyn crate::model::raw::RawStore,
    key: &codec::Key,
    deployment: Uuid,
    sender: Uuid,
    claim: Claim,
) -> Result<Option<Grant>> {
    ensure!(
        claim.skip.len() <= 16 && serde_json::to_vec(&claim)?.len() <= MAX_CONTROL_BYTES,
        Error::NodeLimit
    );
    let op = &claim.operation;
    let record: Record = records
        .enabled_by_id(op.storage)
        .await?
        .ok_or(Error::NodeInactive)?
        .into();
    op.check(&record)?;
    let secret = codec::unprotect(
        record
            .secret_key_encrypted
            .as_deref()
            .ok_or(Error::NodeAuthentication)?,
        key,
        format!("storage-{}-secret", op.storage).as_bytes(),
    )?;
    let tag = sign(
        &secret,
        "Mokyu S3 relay source v1",
        &serde_json::to_vec(&(sender, op))?,
    );
    verify(&claim.proof, tag)?;
    let profile = profiles.load(op.storage).await?;
    let Some(region) = &profile.relay_region else {
        return Ok(None);
    };
    let cache = if let Some(request) = op.cache.as_ref().filter(|_| profile.cache_enabled) {
        let source = match request.reference {
            cache::Reference::Pending(id) => raw.current(id).await?,
            cache::Reference::Write(operation) => raw.relay_write(sender, operation).await?,
        };
        // An expired source hint cannot authorize cache access. A normal relay may still forward the body.
        source.and_then(|source| cache::Source::checked(source, &profile, op, &record).ok())
    } else {
        None
    };
    if cache.is_none() && op.cache.as_ref().is_some_and(|c| c.only) {
        return Ok(None);
    }
    if let Some(v) = op.verification {
        let upload = writes
            .remote_upload(v.upload)
            .await?
            .ok_or(Error::NodeAuthentication)?;
        ensure!(v.matches(&upload, record.id), Error::NodeAuthentication);
    }
    let peers = sessions.relay_peers(region, sender).await?;
    let mut eligible: Vec<_> = peers
        .into_iter()
        .filter(|p| !claim.skip.contains(&p.id))
        .collect();
    if eligible.is_empty() {
        return Ok(None);
    }
    let nearby = op.cache.as_ref().and_then(|c| {
        c.preferred
            .iter()
            .take(4)
            .find_map(|id| eligible.iter().position(|peer| peer.id == *id))
    });
    if op.cache.as_ref().is_some_and(|c| c.only) && nearby.is_none() {
        return Ok(None);
    }
    let index = nearby.unwrap_or_else(|| (op.attempt.as_u128() % eligible.len() as u128) as usize);
    let peer = eligible.swap_remove(index);
    let credential = codec::unprotect(
        &peer.credential,
        key,
        crate::cluster::credential_binding(peer.id).as_bytes(),
    )?;
    let ticket = Ticket {
        cache,
        deployment,
        sender,
        receiver: peer.id,
        boot: peer.boot,
        fence: peer.fence,
        epoch: peer.epoch,
        expires: Utc::now().timestamp() + VALID_SECONDS,
        operation: claim.operation,
    };
    Ok(Some(Grant {
        peer: peer.id,
        url: peer.url,
        ticket: ticket.encode(&credential)?,
    }))
}

fn verify(input: &str, expected: blake3::Hash) -> Result<()> {
    let provided = B64.decode(input).map_err(|_| Error::NodeAuthentication)?;
    ensure!(
        aws_lc_rs::constant_time::verify_slices_are_equal(&provided, expected.as_bytes()).is_ok(),
        Error::NodeAuthentication
    );
    Ok(())
}

impl Ticket {
    fn encode(&self, credential: &str) -> Result<String> {
        let data = serde_json::to_vec(self)?;
        let tag = sign(credential, "Mokyu S3 relay ticket v1", &data);
        Ok(format!(
            "{}.{}",
            B64.encode(data),
            B64.encode(tag.as_bytes())
        ))
    }

    pub fn open(
        token: &str,
        node: &NodeState,
        run: &crate::rpc::wire::Run,
        epoch: u64,
    ) -> Result<Self> {
        ensure!(token.len() <= MAX_CONTROL_BYTES * 2, Error::NodeLimit);
        let (payload, signature) = token.split_once('.').context(Error::NodeAuthentication)?;
        let data = B64.decode(payload).map_err(|_| Error::NodeAuthentication)?;
        verify(
            signature,
            sign(&node.credential, "Mokyu S3 relay ticket v1", &data),
        )?;
        let ticket: Self = serde_json::from_slice(&data)?;
        let now = Utc::now().timestamp();
        ensure!(
            ticket.deployment == node.deployment_id
                && ticket.receiver == node.node_id
                && ticket.sender != node.node_id
                && ticket.boot.to_string() == run.boot_id
                && ticket.fence.to_string() == run.fence
                && i64::try_from(epoch)? == ticket.epoch
                && (now + 1..=now + VALID_SECONDS + 5).contains(&ticket.expires),
            Error::NodeAuthentication
        );
        Ok(ticket)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target() -> (Record, Operation) {
        let id = Uuid::new_v4();
        let record = Record {
            id,
            name: "origin".into(),
            r#type: "s3".into(),
            cluster_id: None,
            path: None,
            endpoint_url: Some("https://origin.test/s3".into()),
            remote_bucket_name: Some("media".into()),
            region: Some("us-east-1".into()),
            prefix: "backups/one".into(),
            access_key_encrypted: None,
            secret_key_encrypted: None,
            identity_marker: serde_json::Value::Null,
            enabled: true,
        };
        let url = format!(
            "https://origin.test/s3/media/backups/one/{}?uploadId=xyz&partNumber=2&X-Amz-Signature=sample",
            Layout::S3.object(Uuid::new_v4())
        );
        (
            record,
            Operation {
                storage: id,
                method: "PUT".into(),
                url,
                headers: BTreeMap::new(),
                bytes: 1024,
                checksum: Some("sample".into()),
                verification: None,
                cache: None,
                attempt: Uuid::new_v4(),
            },
        )
    }

    #[test]
    fn multipart_listing_requires_one_physical_key_in_its_own_namespace() {
        let (record, mut op) = target();
        let url = reqwest::Url::parse(&op.url).unwrap();
        let (bucket_path, key) = url.path().split_once("/backups/").unwrap();
        let key = format!("backups/{key}");
        let mut root = url.clone();
        root.set_path(bucket_path);
        root.set_query(None);
        root.query_pairs_mut()
            .append_pair("X-Amz-Signature", "test")
            .append_pair("uploads", "")
            .append_pair("max-uploads", "128")
            .append_pair("prefix", &key);
        op.method = "GET".into();
        op.bytes = 0;
        op.url = root.to_string();
        assert!(op.check(&record).is_ok());
        root.query_pairs_mut()
            .clear()
            .append_pair("X-Amz-Signature", "test")
            .append_pair("uploads", "")
            .append_pair("prefix", "")
            .append_pair("max-uploads", "128");
        op.url = root.to_string();
        assert!(op.check(&record).is_err());
    }

    #[test]
    fn verification_only_reads_the_frozen_upload_source() {
        let (record, mut op) = target();
        let source = Uuid::new_v4();
        let v = Verification {
            upload: Uuid::new_v4(),
            source,
            bytes: 3145728,
        };
        op.url = format!(
            "https://origin.test/s3/media/backups/one/{}?X-Amz-Signature=test",
            Layout::S3.object(source)
        );
        op.method = "GET".into();
        op.bytes = 0;
        assert!(op.check(&record).is_err());
        op.verification = Some(v);
        op.check(&record).unwrap();
        op.verification = Some(Verification {
            source: Uuid::new_v4(),
            ..v
        });
        assert!(op.check(&record).is_err());
        let mut upload = RemoteUpload {
            upload: v.upload,
            state: "completing".into(),
            source,
            storage: op.storage,
            page_size: Default::default(),
            profile: 1,
            upstream: Some("session".into()),
            manifest: Some("frozen".into()),
        };
        assert!(v.matches(&upload, op.storage));
        assert!(!v.matches(&upload, Uuid::new_v4()));
        upload.state = "active".into();
        assert!(!v.matches(&upload, op.storage));
        upload.state = "completing".into();
        upload.manifest = None;
        assert!(!v.matches(&upload, op.storage));
    }

    #[test]
    fn operations_stay_inside_the_configured_payload_namespace() {
        let (record, op) = target();
        op.check(&record).unwrap();
        for url in [
            op.url.replace("origin.test", "other.test"),
            op.url.replace("/one/", "/two/"),
            op.url.replace("objects/", "metadata/"),
            op.url.replace("partNumber=2", "partNumber=0"),
            format!("{}&versionId=old", op.url),
            format!("{}&partNumber=4", op.url),
        ] {
            assert!(Operation { url, ..op.clone() }.check(&record).is_err());
        }
        assert!(
            Operation {
                method: "GET".into(),
                ..op.clone()
            }
            .check(&record)
            .is_err()
        );
        let mut copied = op;
        copied
            .headers
            .insert("x-amz-copy-source".into(), "/other/file".into());
        assert!(copied.check(&record).is_err());
    }

    #[test]
    fn grants_bind_the_receiver_session_and_expire() {
        let (_, operation) = target();
        let node = NodeState {
            format: 1,
            deployment_id: Uuid::new_v4(),
            node_id: Uuid::new_v4(),
            role: "data".into(),
            credential_generation: 1,
            credential: "test-only".into(),
        };
        let mut ticket = Ticket {
            cache: None,
            operation,
            deployment: node.deployment_id,
            receiver: node.node_id,
            sender: Uuid::new_v4(),
            boot: Uuid::new_v4(),
            fence: Uuid::new_v4(),
            epoch: 42,
            expires: Utc::now().timestamp() + VALID_SECONDS,
        };
        let run = crate::rpc::wire::Run {
            boot_id: ticket.boot.to_string(),
            fence: ticket.fence.to_string(),
        };
        let token = ticket.encode(&node.credential).unwrap();
        assert!(Ticket::open(&token, &node, &run, 42).is_ok());
        assert!(Ticket::open(&token, &node, &run, 43).is_err());
        assert!(
            Ticket::open(
                &token,
                &NodeState {
                    node_id: Uuid::new_v4(),
                    ..node.clone()
                },
                &run,
                42
            )
            .is_err()
        );
        assert!(Ticket::open(&ticket.encode("wrong").unwrap(), &node, &run, 42).is_err());
        ticket.expires = Utc::now().timestamp();
        assert!(Ticket::open(&ticket.encode(&node.credential).unwrap(), &node, &run, 42).is_err());
    }
}
