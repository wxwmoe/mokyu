pub(crate) mod transport;
use crate::model::Id;
use anyhow::{Context, Result, bail, ensure};
use aws_lc_rs::aead::{AES_256_GCM, Aad, CHACHA20_POLY1305, LessSafeKey, Nonce, UnboundKey};
use bytes::Bytes;
use chrono::{DateTime, Datelike, Utc};
use serde::Serialize;
use std::sync::Arc;
use uuid::Uuid;

pub const MIN: usize = 256 * 1024;
pub const AVG: usize = 1024 * 1024;
pub const MAX: usize = 4 * 1024 * 1024;
pub(crate) const FILE_HEADER: &[u8; 8] = b"MOKYU\0\0\x03";
pub(crate) const MAX_FILE: usize = FILE_HEADER.len() + MAX + 16;

#[derive(Debug, Clone, Copy)]
pub enum IntegrityError {
    Length,
    FileHeader,
    Metadata,
    RawMetadata,
    MissingKey,
    Authentication,
    Decompression,
    Hash,
    RemoteMissing,
    PendingUnavailable,
}
impl IntegrityError {
    pub fn code(self) -> &'static str {
        match self {
            Self::Length => "length_mismatch",
            Self::FileHeader => "invalid_file_header",
            Self::Metadata => "chunk_metadata",
            Self::RawMetadata => "raw_metadata",
            Self::MissingKey => "missing_key",
            Self::Authentication => "authentication_failed",
            Self::Decompression => "decompression_failed",
            Self::Hash => "hash_mismatch",
            Self::RemoteMissing => "remote_missing",
            Self::PendingUnavailable => "pending_unavailable",
        }
    }
    pub fn from_code(code: &str) -> Option<Self> {
        [
            Self::Length,
            Self::FileHeader,
            Self::Metadata,
            Self::RawMetadata,
            Self::MissingKey,
            Self::Authentication,
            Self::Decompression,
            Self::Hash,
            Self::RemoteMissing,
            Self::PendingUnavailable,
        ]
        .into_iter()
        .find(|e| e.code() == code)
    }
}
impl std::fmt::Display for IntegrityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.code())
    }
}
impl std::error::Error for IntegrityError {}

pub fn validate_metadata(c: &Chunk, keys: &dyn KeySource) -> Result<()> {
    aad(c).context(IntegrityError::Metadata)?;
    let tag = if c.algorithm == "none" { 0 } else { 16 };
    ensure!(
        c.id.is_valid()
            && c.encoding_id.is_valid()
            && c.state == "ready"
            && c.stored_size
                .is_some_and(|n| n > tag && n <= MAX as i32 + tag),
        IntegrityError::Metadata
    );
    ensure!(
        c.compressed || c.stored_size == Some(c.raw_size + tag),
        IntegrityError::Metadata
    );
    if c.algorithm == "none" {
        ensure!(
            c.block_key_id.is_none() && c.nonce.is_none(),
            IntegrityError::Metadata
        );
    } else {
        let key = keys
            .key_for_id(c.block_key_id)
            .context(IntegrityError::MissingKey)?;
        ensure!(
            key.algorithm == c.algorithm && c.nonce.as_ref().is_some_and(|n| n.len() == 12),
            IntegrityError::Metadata
        );
    }
    Ok(())
}

pub(crate) mod digest {
    use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD};
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        if bytes.len() != 32 {
            return Err(serde::ser::Error::custom("invalid BLAKE3 length"));
        }
        serializer.serialize_str(&STANDARD_NO_PAD.encode(bytes))
    }

    pub fn deserialize<'de, D, T>(deserializer: D) -> Result<T, D::Error>
    where
        D: Deserializer<'de>,
        T: TryFrom<Vec<u8>>,
    {
        let value = String::deserialize(deserializer)?;
        if value.len() != 43 {
            return Err(D::Error::custom("invalid BLAKE3 length"));
        }
        let bytes = STANDARD_NO_PAD.decode(value).map_err(D::Error::custom)?;
        T::try_from(bytes).map_err(|_| D::Error::custom("invalid BLAKE3 digest"))
    }
}

#[derive(Clone, serde::Deserialize, Serialize)]
pub struct Chunk {
    pub id: Id,
    pub uuid: Uuid,
    pub encoding_id: Id,
    pub location_id: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub home_storage_id: Option<Uuid>,
    pub storage_id: Option<Uuid>,
    pub hash: Vec<u8>,
    pub raw_size: i32,
    pub stored_size: Option<i32>,
    pub algorithm: String,
    pub block_key_id: Option<Uuid>,
    pub compressed: bool,
    pub nonce: Option<Vec<u8>>,
    pub format: i32,
    pub state: String,
    pub created_at: DateTime<Utc>,
}

impl Chunk {
    pub(crate) fn file_size(&self) -> Result<usize> {
        let body = self
            .stored_size
            .filter(|n| (1..=(MAX as i32 + 16)).contains(n))
            .context(IntegrityError::Length)?;
        Ok(FILE_HEADER.len() + body as usize)
    }

    pub(crate) fn file_body<'a>(&self, file: &'a [u8]) -> Result<&'a [u8]> {
        ensure!(file.len() == self.file_size()?, IntegrityError::Length);
        file.strip_prefix(FILE_HEADER.as_slice())
            .context(IntegrityError::FileHeader)
    }

    pub fn home_storage(&self) -> Option<Uuid> {
        self.home_storage_id.or(self.storage_id)
    }

    pub fn address(&self) -> Uuid {
        self.address.unwrap_or(self.location_id)
    }
}

pub fn cut(input: &[u8]) -> usize {
    fastcdc::v2020::FastCDC::new(input, MIN, AVG, MAX)
        .next()
        .map(|c| c.length)
        .unwrap_or(0)
}
pub fn typed_nonce(date: DateTime<Utc>, id: i64, type_tag: u8) -> Result<[u8; 12]> {
    ensure!(id > 0, "nonce ID must be positive");
    let day = u32::try_from(date.year())?
        .checked_mul(10_000)
        .and_then(|n| n.checked_add(date.month() * 100 + date.day()))
        .context("invalid nonce date")?;
    ensure!(
        type_tag < 32 && day < (1 << 27),
        "nonce fields exceed format"
    );
    let mut result = [0; 12];
    result[..4].copy_from_slice(&((u32::from(type_tag) << 27) | day).to_be_bytes());
    result[4..].copy_from_slice(&(id as u64).to_be_bytes());
    Ok(result)
}
pub trait KeySource: Send + Sync {
    fn key_for_id(&self, id: Option<Uuid>) -> Option<Key>;
}

impl<T: KeySource + ?Sized> KeySource for Arc<T> {
    fn key_for_id(&self, id: Option<Uuid>) -> Option<Key> {
        (**self).key_for_id(id)
    }
}

impl KeySource for std::collections::BTreeMap<Uuid, Key> {
    fn key_for_id(&self, id: Option<Uuid>) -> Option<Key> {
        self.get(&id?).cloned()
    }
}

pub struct Key {
    pub algorithm: String,
    pub material: [u8; 32],
    cipher: Arc<LessSafeKey>,
}
impl Clone for Key {
    fn clone(&self) -> Self {
        Self {
            algorithm: self.algorithm.clone(),
            material: self.material,
            cipher: self.cipher.clone(),
        }
    }
}
impl Key {
    pub fn seal(&self, nonce: [u8; 12], aad: &[u8], data: &mut Vec<u8>) -> Result<()> {
        self.cipher
            .seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(aad), data)
            .map_err(|_| anyhow::anyhow!("encryption failed"))
    }
    pub fn open(&self, nonce: [u8; 12], aad: &[u8], data: &mut Vec<u8>) -> Result<()> {
        let len = self
            .cipher
            .open_in_place(Nonce::assume_unique_for_key(nonce), Aad::from(aad), data)
            .map_err(|_| IntegrityError::Authentication)?
            .len();
        data.truncate(len);
        Ok(())
    }
    pub fn new(algorithm: &str, material: [u8; 32]) -> Result<Self> {
        let a = match algorithm {
            "aes-256-gcm" => &AES_256_GCM,
            "chacha20-poly1305" => &CHACHA20_POLY1305,
            _ => bail!("unknown encryption algorithm"),
        };
        Ok(Self {
            algorithm: algorithm.into(),
            material,
            cipher: Arc::new(LessSafeKey::new(
                UnboundKey::new(a, &material)
                    .map_err(|_| anyhow::anyhow!("invalid encryption key"))?,
            )),
        })
    }
}
fn aad(c: &Chunk) -> Result<Vec<u8>> {
    ensure!(
        c.format == 2
            && !c.uuid.is_nil()
            && c.hash.len() == 32
            && (1..=MAX as i32).contains(&c.raw_size),
        "invalid chunk metadata"
    );
    let mut aad = Vec::with_capacity(128 + c.block_key_id.map_or(0, |id| id.to_string().len()));
    aad.extend_from_slice(FILE_HEADER);
    aad.extend_from_slice(c.uuid.as_bytes());
    aad.extend_from_slice(c.location_id.as_bytes());
    aad.extend_from_slice(&c.hash);
    aad.extend_from_slice(&c.raw_size.to_be_bytes());
    aad.extend_from_slice(&c.stored_size.context("missing encoded size")?.to_be_bytes());
    aad.push(u8::from(c.compressed));
    aad.push(match c.algorithm.as_str() {
        "none" => 0,
        "aes-256-gcm" => 1,
        "chacha20-poly1305" => 2,
        _ => bail!("unknown chunk algorithm"),
    });
    aad.extend_from_slice(
        &u16::try_from(c.block_key_id.map_or(0, |id| id.to_string().len()))?.to_be_bytes(),
    );
    if let Some(id) = c.block_key_id {
        aad.extend_from_slice(id.to_string().as_bytes());
    }
    Ok(aad)
}
pub fn cache_compressed(c: &Chunk, min_savings_percent: u8) -> bool {
    let tag = if c.algorithm == "none" { 0 } else { 16 };
    c.compressed
        && c.stored_size.is_some_and(|size| {
            (i64::from(size) - tag) * 100
                <= i64::from(c.raw_size) * (100 - i64::from(min_savings_percent))
        })
}
pub fn encode(
    mut c: Chunk,
    input: Vec<u8>,
    keys: &dyn KeySource,
    min_savings_percent: u8,
    compression: &crate::content::compression::Pool,
    should_compress: bool,
) -> Result<(Chunk, Vec<u8>, Bytes)> {
    ensure!(
        input.len() == c.raw_size as usize && blake3::hash(&input).as_bytes() == c.hash.as_slice(),
        "chunk input mismatch"
    );
    ensure!(
        (c.algorithm != "none") == c.block_key_id.is_some()
            && (c.algorithm != "none") == c.nonce.is_some(),
        "invalid encryption metadata"
    );
    let compressed = compression.compress(&input, should_compress)?;
    c.compressed = compressed.is_some();
    let tag_len = if c.algorithm == "none" { 0 } else { 16 };
    let encoded = compressed.unwrap_or_else(|| {
        let mut encoded = Vec::with_capacity(input.len() + tag_len);
        encoded.extend_from_slice(&input);
        encoded
    });
    c.stored_size = Some(i32::try_from(encoded.len() + tag_len)?);
    let cache = if cache_compressed(&c, min_savings_percent) {
        Bytes::copy_from_slice(&encoded)
    } else {
        Bytes::from(input)
    };
    let encoded = seal(&c, encoded, keys)?;
    Ok((c, encoded, cache))
}

pub(crate) fn seal(c: &Chunk, encoded: Vec<u8>, keys: &dyn KeySource) -> Result<Vec<u8>> {
    let body = seal_body(c, encoded, keys)?;
    let mut file = Vec::with_capacity(FILE_HEADER.len() + body.len());
    file.extend_from_slice(FILE_HEADER);
    file.extend_from_slice(&body);
    Ok(file)
}

pub(crate) fn seal_body(c: &Chunk, mut encoded: Vec<u8>, keys: &dyn KeySource) -> Result<Vec<u8>> {
    let tag_len = if c.algorithm == "none" { 0 } else { 16 };
    ensure!(
        encoded.len() <= MAX && c.stored_size == Some(i32::try_from(encoded.len() + tag_len)?),
        "chunk payload length mismatch"
    );
    ensure!(
        (c.algorithm != "none") == c.block_key_id.is_some()
            && (c.algorithm != "none") == c.nonce.is_some(),
        "invalid encryption metadata"
    );
    ensure!(
        c.compressed || encoded.len() == c.raw_size as usize,
        "chunk payload length mismatch"
    );
    if c.algorithm != "none" {
        let key = keys
            .key_for_id(c.block_key_id)
            .context("missing chunk key")?;
        ensure!(key.algorithm == c.algorithm, "chunk key algorithm mismatch");
        let n: [u8; 12] = c
            .nonce
            .as_deref()
            .context("missing reserved nonce")?
            .try_into()?;
        ensure!(
            crate::content::nonce::id(Some(&n)).is_some()
                && n[0] >> 3 == crate::content::nonce::CHUNK,
            "invalid reserved nonce"
        );
        #[cfg(feature = "fault-injection")]
        crate::faults::blocking("chunk-encrypting");
        key.cipher
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(n),
                Aad::from(aad(c)?),
                &mut encoded,
            )
            .map_err(|_| anyhow::anyhow!("chunk encryption failed"))?;
    }
    Ok(encoded)
}
pub fn decode(
    c: &Chunk,
    encoded: Vec<u8>,
    keys: &dyn KeySource,
    min_savings_percent: u8,
    compression: &crate::content::compression::Pool,
) -> Result<(Bytes, Bytes)> {
    decode_read(c, encoded, keys, min_savings_percent, compression, true)
}
pub fn decode_read(
    c: &Chunk,
    encoded: Vec<u8>,
    keys: &dyn KeySource,
    min_savings_percent: u8,
    compression: &crate::content::compression::Pool,
    verify: bool,
) -> Result<(Bytes, Bytes)> {
    decoded(
        c,
        open(c, encoded, keys)?,
        min_savings_percent,
        compression,
        verify,
    )
}

pub(crate) fn decode_member(
    c: &Chunk,
    body: Vec<u8>,
    keys: &dyn KeySource,
    min_savings_percent: u8,
    compression: &crate::content::compression::Pool,
    verify: bool,
) -> Result<(Bytes, Bytes)> {
    decoded(
        c,
        open_body(c, body, keys)?,
        min_savings_percent,
        compression,
        verify,
    )
}

fn decoded(
    c: &Chunk,
    encoded: Vec<u8>,
    min_savings_percent: u8,
    compression: &crate::content::compression::Pool,
    verify: bool,
) -> Result<(Bytes, Bytes)> {
    let plain = Bytes::from(encoded);
    let raw = decode_cache_read(c, plain.clone(), c.compressed, compression, verify)?;
    let cache = if cache_compressed(c, min_savings_percent) {
        plain
    } else {
        raw.clone()
    };
    Ok((raw, cache))
}
pub(crate) fn open(c: &Chunk, mut file: Vec<u8>, keys: &dyn KeySource) -> Result<Vec<u8>> {
    c.file_body(&file)?;
    file.drain(..FILE_HEADER.len());
    open_body(c, file, keys)
}

pub(crate) fn open_body(c: &Chunk, mut encoded: Vec<u8>, keys: &dyn KeySource) -> Result<Vec<u8>> {
    ensure!(
        encoded.len() <= MAX + 16 && Some(encoded.len() as i32) == c.stored_size,
        IntegrityError::Length
    );
    let metadata = aad(c).context(IntegrityError::Metadata)?;
    let plain_len = if c.algorithm == "none" {
        ensure!(
            c.block_key_id.is_none() && c.nonce.is_none(),
            "invalid unencrypted chunk metadata"
        );
        encoded.len()
    } else {
        let key = keys
            .key_for_id(c.block_key_id)
            .context(IntegrityError::MissingKey)?;
        ensure!(key.algorithm == c.algorithm, "chunk key algorithm mismatch");
        let n: [u8; 12] = c
            .nonce
            .as_deref()
            .context("missing nonce")?
            .try_into()
            .context("invalid nonce")?;
        key.cipher
            .open_in_place(
                Nonce::assume_unique_for_key(n),
                Aad::from(metadata),
                &mut encoded,
            )
            .map_err(|_| IntegrityError::Authentication)?
            .len()
    };
    encoded.truncate(plain_len);
    Ok(encoded)
}
pub fn decode_cache(
    c: &Chunk,
    data: Bytes,
    compressed: bool,
    compression: &crate::content::compression::Pool,
) -> Result<Bytes> {
    decode_cache_read(c, data, compressed, compression, true)
}
pub fn decode_cache_read(
    c: &Chunk,
    data: Bytes,
    compressed: bool,
    compression: &crate::content::compression::Pool,
    verify: bool,
) -> Result<Bytes> {
    ensure!(
        c.format == 2
            && !c.uuid.is_nil()
            && c.hash.len() == 32
            && (1..=MAX as i32).contains(&c.raw_size),
        "invalid chunk metadata"
    );
    let raw = if compressed {
        let tag = match c.algorithm.as_str() {
            "none" => 0,
            "aes-256-gcm" | "chacha20-poly1305" => 16,
            _ => bail!("unknown chunk algorithm"),
        };
        ensure!(
            c.compressed
                && data.len() <= MAX
                && data.len() + tag as usize <= c.raw_size as usize + 16,
            "compressed cache length mismatch"
        );
        Bytes::from(
            compression
                .decompress(&data, c.raw_size as usize)
                .context(IntegrityError::Decompression)?,
        )
    } else {
        data
    };
    ensure!(raw.len() == c.raw_size as usize, IntegrityError::Length);
    ensure!(
        !verify || blake3::hash(&raw).as_bytes() == c.hash.as_slice(),
        IntegrityError::Hash
    );
    Ok(raw)
}

pub fn protect(secret: &[u8], key: &Key, binding: &[u8]) -> Result<Vec<u8>> {
    let mut nonce = [0; 12];
    aws_lc_rs::rand::fill(&mut nonce).map_err(|_| anyhow::anyhow!("randomness unavailable"))?;
    let mut data = Vec::with_capacity(secret.len() + 16);
    data.extend_from_slice(secret);
    key.cipher
        .seal_in_place_append_tag(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(binding),
            &mut data,
        )
        .map_err(|_| anyhow::anyhow!("credential encryption failed"))?;
    let mut result = Vec::with_capacity(nonce.len() + data.len());
    result.extend_from_slice(&nonce);
    result.extend_from_slice(&data);
    Ok(result)
}
pub fn unprotect_bytes(data: &[u8], key: &Key, binding: &[u8]) -> Result<Vec<u8>> {
    ensure!(data.len() >= 28, "invalid protected credential");
    let nonce: [u8; 12] = data[..12].try_into()?;
    let mut data = data[12..].to_vec();
    let plain_len = key
        .cipher
        .open_in_place(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(binding),
            &mut data,
        )
        .map_err(|_| anyhow::anyhow!("credential authentication failed"))?
        .len();
    data.truncate(plain_len);
    Ok(data)
}
pub fn unprotect(data: &[u8], key: &Key, binding: &[u8]) -> Result<String> {
    Ok(String::from_utf8(unprotect_bytes(data, key, binding)?)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Secrets;
    use std::collections::BTreeMap;

    fn secrets_for(algorithm: &str) -> Secrets {
        Secrets {
            database_password: String::new(),
            replica_password: None,
            credential_key: Key::new("aes-256-gcm", [8; 32]).unwrap(),
            keys: if algorithm == "none" {
                BTreeMap::new()
            } else {
                BTreeMap::from([("test-key".into(), Key::new(algorithm, [7; 32]).unwrap())])
            },
            runtime_keys: std::sync::Arc::new(std::sync::RwLock::new(BTreeMap::new())),
            key_names: std::sync::Arc::new(std::sync::RwLock::new(if algorithm == "none" {
                BTreeMap::new()
            } else {
                BTreeMap::from([(Uuid::from_u128(0x100), "test-key".into())])
            })),
        }
    }
    fn nonce(date: DateTime<Utc>, id: i64) -> Result<[u8; 12]> {
        typed_nonce(date, id, crate::content::nonce::CHUNK)
    }
    #[test]
    fn fixed_format_vectors() {
        let compression = crate::content::compression::Pool::new(Default::default(), 1).unwrap();
        let input = b"mokyu-v1";
        for algorithm in ["none", "aes-256-gcm", "chacha20-poly1305"] {
            let secrets = secrets_for(algorithm);
            let c = Chunk {
                uuid: Uuid::from_u128(41),
                id: 42.into(),
                encoding_id: 42.into(),
                home_storage_id: None,
                address: None,
                location_id: Uuid::from_u128(42),
                storage_id: None,
                hash: blake3::hash(input).as_bytes().to_vec(),
                raw_size: input.len() as i32,
                stored_size: None,
                algorithm: algorithm.into(),
                block_key_id: (algorithm != "none").then_some(Uuid::from_u128(0x100)),
                compressed: false,
                nonce: (algorithm != "none").then(|| {
                    nonce("2026-09-21T00:00:00Z".parse().unwrap(), 42)
                        .unwrap()
                        .to_vec()
                }),
                format: 2,
                state: "preparing".into(),
                created_at: "2026-09-21T00:00:00Z".parse().unwrap(),
            };
            if algorithm != "none" {
                let mut missing = c.clone();
                missing.nonce = None;
                assert!(encode(missing, input.to_vec(), &secrets, 20, &compression, true).is_err());
                let mut independent = c.clone();
                independent.nonce = Some(nonce(c.created_at, 7000).unwrap().to_vec());
                let (independent, encoded, _) = encode(
                    independent,
                    input.to_vec(),
                    &secrets,
                    20,
                    &compression,
                    true,
                )
                .unwrap();
                assert_eq!(independent.encoding_id, 42.into());
                assert_eq!(
                    crate::content::nonce::id(independent.nonce.as_deref()),
                    Some(7000)
                );
                assert_eq!(
                    decode(&independent, encoded, &secrets, 20, &compression)
                        .unwrap()
                        .0
                        .as_ref(),
                    input
                );
                let mut wrong_domain = c.clone();
                wrong_domain.nonce = Some(
                    typed_nonce(c.created_at, 7000, crate::content::nonce::PACK)
                        .unwrap()
                        .to_vec(),
                );
                assert!(
                    encode(
                        wrong_domain,
                        input.to_vec(),
                        &secrets,
                        20,
                        &compression,
                        true
                    )
                    .is_err()
                );
            }
            let (c, encoded, cache) =
                encode(c, input.to_vec(), &secrets, 20, &compression, true).unwrap();
            assert_eq!(
                hex::encode(&c.hash),
                "3ae0295bf104287bf9e700f2af2a7cf56f403f4243fabf92e719947d4d87f750"
            );
            let expected = match algorithm {
                "none" => "6d6f6b79752d7631",
                "aes-256-gcm" => "9e5fc108be0795bc6000cec3c47a3a003ae287a5b76d34bc",
                _ => "c692b7da947c6766f31f607589ba734f9784cf667944313c",
            };
            assert_eq!(&aad(&c).unwrap()[..8], b"MOKYU\x00\x00\x03");
            assert_eq!(&encoded[..8], FILE_HEADER);
            assert_eq!(hex::encode(c.file_body(&encoded).unwrap()), expected);
            assert_eq!(encoded.len(), 8 + c.stored_size.unwrap() as usize);
            let mut wrong_header = encoded.clone();
            wrong_header[7] = 5;
            assert!(c.file_body(&wrong_header).is_err());
            let keys = c
                .block_key_id
                .into_iter()
                .map(|id| (id, secrets.key_for_id(Some(id)).unwrap()))
                .collect::<BTreeMap<_, _>>();
            assert_eq!(
                decode(&c, encoded.clone(), &keys, 20, &compression)
                    .unwrap()
                    .0
                    .as_ref(),
                input
            );
            if algorithm != "none" {
                assert!(
                    decode(
                        &c,
                        encoded.clone(),
                        &BTreeMap::<Uuid, Key>::new(),
                        20,
                        &compression
                    )
                    .is_err()
                );
            }

            assert_eq!(
                decode(&c, encoded, &secrets, 20, &compression)
                    .unwrap()
                    .0
                    .as_ref(),
                input
            );
            assert_eq!(
                decode_cache(&c, cache, false, &compression)
                    .unwrap()
                    .as_ref(),
                input
            );

            // Older writers stored even small gains, below the current default savings gate.
            let legacy = crate::content::compression::Pool::new(
                crate::content::compression::Config {
                    min_savings_percent: 0,
                    min_savings_bytes: 0,
                    ..Default::default()
                },
                1,
            )
            .unwrap();
            let small = vec![42; 128];
            let mut historical = c;
            historical.hash = blake3::hash(&small).as_bytes().to_vec();
            historical.raw_size = small.len() as i32;
            historical.nonce =
                (algorithm != "none").then(|| nonce(historical.created_at, 43).unwrap().to_vec());
            let (historical, encoded, cache) =
                encode(historical, small.clone(), &secrets, 20, &legacy, true).unwrap();
            assert!(historical.compressed);
            assert_eq!(
                decode(&historical, encoded, &secrets, 20, &compression)
                    .unwrap()
                    .0
                    .as_ref(),
                small
            );
            assert_eq!(
                decode_cache(&historical, cache, true, &compression)
                    .unwrap()
                    .as_ref(),
                small
            );
        }
    }
    #[test]
    fn key_registry_rejects_identity_or_material_reuse() {
        let secrets = secrets_for("aes-256-gcm");
        assert!(
            secrets
                .publish_key_with_id(
                    Some(Uuid::from_u128(0x100)),
                    "test-key".into(),
                    Key::new("aes-256-gcm", [7; 32]).unwrap()
                )
                .is_ok()
        );
        for (id, name, material) in [
            (0x101, "renamed-key", [7; 32]),
            (0x101, "test-key", [7; 32]),
            (0x100, "test-key", [9; 32]),
            (0x100, "renamed-key", [9; 32]),
        ] {
            assert!(
                secrets
                    .publish_key_with_id(
                        Some(Uuid::from_u128(id)),
                        name.into(),
                        Key::new("aes-256-gcm", material).unwrap()
                    )
                    .is_err()
            );
        }
        assert_eq!(
            secrets
                .key_for_id(Some(Uuid::from_u128(0x100)))
                .unwrap()
                .material,
            [7; 32]
        );
        assert!(secrets.key_for_id(Some(Uuid::from_u128(0x101))).is_none());
    }
    #[test]
    fn formats_authenticate_all_metadata_and_payload() {
        let compression = crate::content::compression::Pool::new(Default::default(), 1).unwrap();
        for algorithm in ["none", "aes-256-gcm", "chacha20-poly1305"] {
            let secrets = secrets_for(algorithm);
            for input in [vec![3; MIN - 1], {
                let mut v = vec![0; MAX];
                aws_lc_rs::rand::fill(&mut v).unwrap();
                v
            }] {
                let c = Chunk {
                    uuid: Uuid::now_v7(),
                    id: 42.into(),
                    encoding_id: 42.into(),
                    home_storage_id: None,
                    address: None,
                    location_id: Uuid::from_u128(42),
                    storage_id: None,
                    hash: blake3::hash(&input).as_bytes().to_vec(),
                    raw_size: input.len() as i32,
                    stored_size: None,
                    algorithm: algorithm.into(),
                    block_key_id: (algorithm != "none").then_some(Uuid::from_u128(0x100)),
                    compressed: false,
                    nonce: (algorithm != "none").then(|| {
                        nonce("2026-09-21T00:00:00Z".parse().unwrap(), 42)
                            .unwrap()
                            .to_vec()
                    }),
                    format: 2,
                    state: "preparing".into(),
                    created_at: "2026-09-21T00:00:00Z".parse().unwrap(),
                };
                let (c, stored, cache) =
                    encode(c, input.clone(), &secrets, 20, &compression, true).unwrap();
                let (raw, fetched_cache) =
                    decode(&c, stored.clone(), &secrets, 20, &compression).unwrap();
                assert_eq!(raw.as_ref(), input);
                assert_eq!(cache, fetched_cache);
                assert_eq!(
                    decode_cache(&c, cache.clone(), cache_compressed(&c, 20), &compression)
                        .unwrap()
                        .as_ref(),
                    input
                );
                let mut bad_cache = cache.to_vec();
                bad_cache[0] ^= 1;
                assert!(
                    decode_cache(
                        &c,
                        Bytes::from(bad_cache),
                        cache_compressed(&c, 20),
                        &compression
                    )
                    .is_err()
                );
                let mut oversized = c.clone();
                oversized.raw_size = MAX as i32 + 1;
                assert!(
                    decode_cache(
                        &oversized,
                        cache.clone(),
                        cache_compressed(&c, 20),
                        &compression
                    )
                    .is_err()
                );
                for threshold in [0, 100] {
                    let (c, encoded, cache) = encode(
                        c.clone(),
                        input.clone(),
                        &secrets,
                        threshold,
                        &compression,
                        true,
                    )
                    .unwrap();
                    assert_eq!(stored, encoded);
                    assert_eq!(
                        decode(&c, encoded, &secrets, threshold, &compression)
                            .unwrap()
                            .1,
                        cache
                    );
                    assert_eq!(
                        decode_cache(&c, cache, cache_compressed(&c, threshold), &compression)
                            .unwrap()
                            .as_ref(),
                        input
                    );
                }
                assert_eq!(
                    decode_read(&c, stored.clone(), &secrets, 20, &compression, false)
                        .unwrap()
                        .0
                        .as_ref(),
                    input
                );
                let mut wrong_hash = c.clone();
                wrong_hash.hash[0] ^= 1;
                assert!(
                    decode_cache(&wrong_hash, Bytes::from(input.clone()), false, &compression)
                        .is_err()
                );
                assert_eq!(
                    decode_cache_read(
                        &wrong_hash,
                        Bytes::from(input.clone()),
                        false,
                        &compression,
                        false
                    )
                    .unwrap()
                    .as_ref(),
                    input
                );
                assert!(
                    decode_cache_read(
                        &c,
                        Bytes::from(input[..input.len() - 1].to_vec()),
                        false,
                        &compression,
                        false
                    )
                    .is_err()
                );
                assert!(
                    decode_cache_read(
                        &oversized,
                        Bytes::from(input.clone()),
                        false,
                        &compression,
                        false
                    )
                    .is_err()
                );
                let mut extra = stored.clone();
                extra.push(0);
                assert!(decode_read(&c, extra, &secrets, 20, &compression, false).is_err());
                if algorithm != "none" {
                    let mut damaged = stored.clone();
                    damaged[0] ^= 1;
                    assert!(decode_read(&c, damaged, &secrets, 20, &compression, false).is_err());
                }
                let mut changed = stored.clone();
                changed[0] ^= 1;
                assert!(decode(&c, changed, &secrets, 20, &compression).is_err());
                let mut changed = c.clone();
                changed.hash[0] ^= 1;
                assert!(decode(&changed, stored.clone(), &secrets, 20, &compression).is_err());
                let mut changed = stored.clone();
                changed.push(0);
                assert!(decode(&c, changed, &secrets, 20, &compression).is_err());
                if algorithm != "none" {
                    let mut changed = c.clone();
                    changed.uuid = Uuid::now_v7();
                    assert!(decode(&changed, stored.clone(), &secrets, 20, &compression).is_err());
                    let mut changed = c.clone();
                    changed.location_id = Uuid::new_v4();
                    assert!(decode(&changed, stored, &secrets, 20, &compression).is_err());
                }
                let mut old = c.clone();
                old.format = 1;
                assert!(
                    decode_cache(&old, Bytes::from(input.clone()), false, &compression).is_err()
                );
                let mut boundary = c.clone();
                boundary.raw_size = 1000;
                boundary.compressed = true;
                let tag = if algorithm == "none" { 0 } else { 16 };
                for size in [799, 800, 801] {
                    boundary.stored_size = Some(size + tag);
                    assert_eq!(cache_compressed(&boundary, 20), size <= 800);
                }
            }
        }
        assert_eq!(
            hex::encode(nonce("2026-09-21T00:00:00Z".parse().unwrap(), 42).unwrap()),
            "01352839000000000000002a"
        );
    }
    #[test]
    fn shared_keys_keep_operations_independent() {
        let mut secrets = secrets_for("aes-256-gcm");
        secrets.keys.insert(
            "next-key".into(),
            Key::new("chacha20-poly1305", [9; 32]).unwrap(),
        );
        secrets
            .key_names
            .write()
            .unwrap()
            .insert(Uuid::from_u128(0x101), "next-key".into());
        let compression = crate::content::compression::Pool::new(Default::default(), 4).unwrap();
        std::thread::scope(|scope| {
            for worker in 0..4 {
                let (secrets, compression) = (&secrets, &compression);
                scope.spawn(move || {
                    for (i, (key_id, key)) in secrets.keys.iter().enumerate() {
                        let input = vec![worker as u8; MIN + i];
                        let c = Chunk {
                            uuid: Uuid::now_v7(),
                            id: (1 + worker * 2 + i as i64).into(),
                            encoding_id: (1 + worker * 2 + i as i64).into(),
                            home_storage_id: None,
                            address: None,
                            location_id: Uuid::new_v4(),
                            storage_id: None,
                            hash: blake3::hash(&input).as_bytes().to_vec(),
                            raw_size: input.len() as i32,
                            stored_size: None,
                            algorithm: key.algorithm.clone(),
                            block_key_id: Some(if key_id == "test-key" {
                                Uuid::from_u128(0x100)
                            } else {
                                Uuid::from_u128(0x101)
                            }),
                            compressed: false,
                            nonce: Some(
                                nonce(
                                    "2026-09-26T00:00:00Z".parse().unwrap(),
                                    1 + worker * 2 + i as i64,
                                )
                                .unwrap()
                                .to_vec(),
                            ),
                            format: 2,
                            state: "preparing".into(),
                            created_at: "2026-09-26T00:00:00Z".parse().unwrap(),
                        };
                        let (c, encoded, _) =
                            encode(c, input.clone(), secrets, 20, compression, true).unwrap();
                        assert_eq!(
                            decode(&c, encoded.clone(), secrets, 20, compression)
                                .unwrap()
                                .0
                                .as_ref(),
                            input
                        );
                        let mut wrong = c;
                        wrong.block_key_id =
                            Some(if wrong.block_key_id == Some(Uuid::from_u128(0x100)) {
                                Uuid::from_u128(0x101)
                            } else {
                                Uuid::from_u128(0x100)
                            });
                        assert!(decode(&wrong, encoded, secrets, 20, compression).is_err());
                        let binding = format!("access-{worker}-{i}");
                        let mut protected = protect(
                            b"credential-secret",
                            &secrets.credential_key,
                            binding.as_bytes(),
                        )
                        .unwrap();
                        assert_eq!(
                            unprotect(&protected, &secrets.credential_key, binding.as_bytes())
                                .unwrap(),
                            "credential-secret"
                        );
                        assert!(
                            unprotect(&protected, &secrets.credential_key, b"other-access")
                                .is_err()
                        );
                        protected[12] ^= 1;
                        assert!(
                            unprotect(&protected, &secrets.credential_key, binding.as_bytes())
                                .is_err()
                        );
                    }
                });
            }
        });
    }
    #[test]
    fn windows_keep_the_whole_file_boundaries() {
        let mut input = vec![0; MAX * 3 + MIN];
        aws_lc_rs::rand::fill(&mut input).unwrap();
        let expected: Vec<_> = fastcdc::v2020::FastCDC::new(&input, MIN, AVG, MAX)
            .map(|c| c.length)
            .collect();
        let mut actual = Vec::new();
        let mut offset = 0;
        while offset < input.len() {
            let len = cut(&input[offset..(offset + MAX).min(input.len())]);
            actual.push(len);
            offset += len;
        }
        assert_eq!(actual, expected);
        assert_eq!(cut(&[]), 0);
        assert_eq!(cut(&input[..MIN - 1]), MIN - 1);
    }
}
