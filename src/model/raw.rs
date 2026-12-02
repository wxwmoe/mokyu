use crate::model::Id;
use anyhow::{Result, ensure};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub(crate) type Processor<'a> = Option<(
    &'a crate::cluster::NodeState,
    &'a str,
    &'a crate::content::codec::Key,
)>;

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub(crate) struct RawSource {
    pub id: Id,
    pub location_id: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub home_storage_id: Option<Uuid>,
    pub storage_id: Uuid,
    pub size: i64,
    #[serde(
        default = "crate::content::raw_pages::Size::legacy",
        skip_serializing_if = "crate::content::raw_pages::Size::is_legacy"
    )]
    pub page_size: crate::content::raw_pages::Size,
    pub digest: Option<Vec<u8>>,
    pub state: String,
    pub medium: String,
    #[serde(default)]
    pub pending_upload: bool,
    pub revision: i64,
    pub quarantine_code: Option<String>,
}

macro_rules! raw_rows {
    ($($row:ty),+) => { $(impl<'r> sqlx::FromRow<'r, $row> for RawSource {
        fn from_row(row: &'r $row) -> sqlx::Result<Self> {
            use sqlx::Row;
            crate::model::physical::read_raw(Self {
                home_storage_id: None,
                address: None,
                id: row.try_get("raw_id")?,
                location_id: row.try_get("raw_location")?,
                storage_id: row.try_get("raw_storage")?,
                size: row.try_get("raw_size")?,
                page_size: row.try_get("raw_page_size")?,
                digest: row.try_get("raw_digest")?,
                state: row.try_get("raw_state")?,
                medium: row.try_get("raw_medium")?,
                pending_upload: row.try_get("raw_pending")?,
                revision: row.try_get("raw_revision")?,
                quarantine_code: row.try_get("raw_quarantine")?,
            },row.try_get("tier_material"))
        }
    })+ };
}
raw_rows!(
    sqlx::postgres::PgRow,
    sqlx::mysql::MySqlRow,
    sqlx::sqlite::SqliteRow
);

impl RawSource {
    pub fn home_storage(&self) -> Uuid {
        self.home_storage_id.unwrap_or(self.storage_id)
    }

    pub fn address(&self) -> Uuid {
        self.address.unwrap_or(self.location_id)
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.state == "ready" && self.quarantine_code.is_none(),
            crate::model::Error::SourceUnavailable
        );
        ensure!(
            self.size >= 0
                && self
                    .digest
                    .as_ref()
                    .is_some_and(|digest| digest.len() == 16),
            crate::content::codec::IntegrityError::RawMetadata
        );
        Ok(())
    }
}

#[derive(Clone, Debug, sqlx::FromRow)]
pub(crate) struct RawRange {
    #[sqlx(flatten)]
    pub source: RawSource,
    pub offset_bytes: i64,
    pub length: i64,
    pub source_offset: i64,
}

#[derive(Clone, Debug, sqlx::FromRow)]
pub(crate) struct RawProcessing {
    pub stream: Id,
    pub source: Id,
    pub bucket: Uuid,
    pub object_key: String,
    pub payload_revision: i64,
    pub content_hash: Option<Vec<u8>>,
    pub source_revision: Option<i64>,
    pub token: Uuid,
}

impl RawRange {
    pub fn validate(&self) -> Result<()> {
        self.source.validate()?;
        ensure!(
            self.offset_bytes >= 0
                && self.length >= 0
                && self.source_offset >= 0
                && self
                    .source_offset
                    .checked_add(self.length)
                    .is_some_and(|end| end <= self.source.size)
                && self.offset_bytes.checked_add(self.length).is_some(),
            crate::content::codec::IntegrityError::RawMetadata
        );
        Ok(())
    }
}

#[derive(Clone, Debug, sqlx::FromRow)]
pub(crate) struct RawUpload {
    #[sqlx(flatten)]
    pub source: RawSource,
    pub token: Option<Uuid>,
    pub deduplicate: bool,
    pub background: bool,
    pub content_hash: Option<Vec<u8>>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Conversion {
    pub stream: Id,
    pub source: Id,
    pub bucket: Uuid,
    pub object_key: String,
    pub payload_revision: i64,
    pub encoding: crate::model::cache::EncodingPolicy,
    pub target_key_id: Option<Uuid>,
}

pub(crate) fn copy_window(storage: Uuid, rows: &[RawRange]) -> Result<(i64, i64, Vec<Id>)> {
    ensure!(
        !rows.is_empty() && rows.len() <= 128,
        "invalid raw copy batch"
    );
    let start = rows[0].offset_bytes;
    let mut end = start;
    let mut sources = Vec::with_capacity(rows.len());
    for row in rows {
        row.validate()?;
        ensure!(
            row.source.home_storage() == storage
                && row.offset_bytes == end
                && (row.length > 0 || rows.len() == 1 && start == 0),
            "invalid raw copy mapping"
        );
        end = row.offset_bytes + row.length;
        sources.push(row.source.id);
    }
    sources.sort_unstable();
    sources.dedup();
    Ok((start, end, sources))
}

pub(crate) struct PageWrite {
    source: Id,
    builder: Box<crate::content::raw_pages::Builder>,
}

impl PageWrite {
    pub fn new(source: Id) -> Self {
        Self {
            source,
            builder: Default::default(),
        }
    }

    pub async fn feed(&mut self, store: &dyn RawStore, mut bytes: &[u8]) -> Result<()> {
        while let Some(group) = self.builder.feed(&mut bytes) {
            store.put_pages(self.source, &group).await?;
        }
        Ok(())
    }

    pub async fn finish(self, store: &dyn RawStore, size: i64, digest: &[u8]) -> Result<()> {
        store
            .seal_pages(self.source, size, digest, self.builder.finish().as_ref())
            .await
    }
}

#[async_trait]
pub(crate) trait RawStore: Send + Sync {
    async fn put_pages(&self, source: Id, group: &crate::content::raw_pages::Group) -> Result<()>;
    async fn seal_pages(
        &self,
        source: Id,
        size: i64,
        digest: &[u8],
        tail: Option<&crate::content::raw_pages::Group>,
    ) -> Result<()>;
    async fn page_hashes(
        &self,
        source: Id,
        size: i64,
        first: i64,
        count: usize,
    ) -> Result<Option<Vec<u8>>>;

    async fn recover_memory(&self, boot: Uuid) -> Result<()>;
    async fn buffer(&self, source: Id) -> Result<()>;
    async fn buffered_status(&self) -> Result<serde_json::Value>;
    async fn buffered(
        &self,
        after: Id,
        before: Option<chrono::DateTime<chrono::Utc>>,
        stream: Option<Id>,
        normal: bool,
        urgent: &[Uuid],
    ) -> Result<Vec<RawSource>>;
    async fn synced(&self, source: &RawSource, failure: Option<&str>) -> Result<()>;
    async fn buffered_source(&self, source: Id) -> Result<Option<RawSource>>;
    async fn buffered_duplicate(
        &self,
        storage: Uuid,
        hash: &[u8],
        size: i64,
    ) -> Result<Option<RawSource>>;
    async fn inline_conversion(
        &self,
        stream: Id,
        source: Id,
    ) -> Result<crate::model::cache::EncodingPolicy>;
    async fn begin_conversion(
        &self,
        stream: Id,
        storage: Uuid,
        revision: i64,
        encoding: &crate::model::cache::EncodingPolicy,
        buffered: bool,
    ) -> Result<(Id, Uuid)>;
    async fn conversion_duplicate(
        &self,
        task: crate::model::task::Execution,
        candidate: Id,
        chunk: Id,
        offset: i64,
        length: i32,
    ) -> Result<()>;
    async fn commit_conversion_batch(
        &self,
        task: crate::model::task::Execution,
        candidate: Id,
        rows: &[crate::model::Mapping],
        outputs: &[crate::model::packing::PackOutput],
    ) -> Result<()>;
    async fn finish_conversion(
        &self,
        task: crate::model::task::Execution,
        job: &Conversion,
        source: &RawSource,
        candidate: Id,
        lease: Option<Uuid>,
    ) -> Result<bool>;
    async fn claim_processing(
        &self,
        token: Uuid,
        node: Processor<'_>,
    ) -> Result<Option<RawProcessing>>;
    async fn renew_processing(&self, work: &RawProcessing, node: Processor<'_>) -> Result<bool>;
    async fn save_processing_hash(
        &self,
        work: &RawProcessing,
        revision: i64,
        hash: &[u8],
    ) -> Result<()>;
    async fn retry_processing(&self, work: &RawProcessing, error: Option<&str>) -> Result<()>;
    async fn cancel_processing(&self, work: &RawProcessing) -> Result<()>;
    async fn finish_processing(
        &self,
        work: &RawProcessing,
        source: &RawSource,
        hash: &[u8],
        lease: Option<Uuid>,
        node: Processor<'_>,
    ) -> Result<bool>;
    async fn processing_status(&self) -> Result<serde_json::Value>;
    async fn stage_upload(
        &self,
        stream: Id,
        source: Id,
        size: i64,
        digest: &[u8],
        revision: i64,
        deduplicate: bool,
        background: bool,
        boot: Option<Uuid>,
        node: Processor<'_>,
    ) -> Result<()>;
    async fn uploads(&self, after: Id, owner: Option<Uuid>) -> Result<Vec<RawUpload>>;
    async fn pending_uploads(&self, sources: &[Id]) -> Result<Vec<Id>>;
    async fn claim_upload(
        &self,
        token: Uuid,
        before: Option<chrono::DateTime<chrono::Utc>>,
        node: Processor<'_>,
        urgent: &[Uuid],
    ) -> Result<Option<RawUpload>>;
    async fn renew_upload(&self, _work: &RawUpload, _node: Processor<'_>) -> Result<bool> {
        anyhow::bail!("cluster raw uploads require PostgreSQL")
    }
    async fn retry_upload(&self, work: &RawUpload, error: Option<&str>) -> Result<()>;
    async fn set_pending_upload(&self, source: Id, token: Uuid, upload: Option<&str>)
    -> Result<()>;
    async fn upload_streams(&self, source: Id) -> Result<Vec<Id>>;
    async fn reuse_upload(
        &self,
        work: &RawUpload,
        hash: &[u8],
        streams: &[Id],
        node: Processor<'_>,
    ) -> Result<bool>;
    async fn complete_upload(
        &self,
        work: &RawUpload,
        hash: Option<&[u8]>,
        node: Processor<'_>,
    ) -> Result<()>;
    async fn current(&self, source: Id) -> Result<Option<RawSource>>;
    async fn relay_write(&self, node: Uuid, operation: Uuid) -> Result<Option<RawSource>>;
    async fn cached_checkpoint(&self, location: Uuid) -> Result<Option<Id>>;
    async fn cached_checkpoints(&self, after: Uuid) -> Result<Vec<(Uuid, Id)>>;
    async fn has_upload(&self, source: Id) -> Result<bool>;
    async fn upload_status(&self) -> Result<serde_json::Value>;
    async fn uploads_before(
        &self,
        before: chrono::DateTime<chrono::Utc>,
        owner: Option<Uuid>,
    ) -> Result<bool>;
    async fn abandon_upload(&self, work: &RawUpload, node: Processor<'_>) -> Result<bool>;

    async fn reuse(
        &self,
        stream: Id,
        source: Id,
        storage: Uuid,
        size: i64,
        digest: &[u8],
        hash: &[u8],
    ) -> Result<bool>;
    async fn begin(
        &self,
        stream: Id,
        storage: Uuid,
        profile_revision: i64,
        durability: &'static str,
    ) -> Result<(Id, Uuid)>;
    async fn finish(&self, stream: Id, source: Id, size: i64, digest: &[u8]) -> Result<()>;
    async fn set_upload(&self, source: Id, upload: &str) -> Result<()>;
    async fn upload_id(&self, source: Id) -> Result<Option<String>>;
    async fn deduplicate(&self, stream: Id, source: Id, hash: &[u8]) -> Result<bool>;
    async fn page(&self, stream: Id, start: i64, end: i64) -> Result<Vec<RawRange>>;
    async fn copyable(&self, stream: Id, storage: Uuid) -> Result<bool>;
    async fn copy_references(
        &self,
        destination: Id,
        source: Id,
        storage: Uuid,
        revision: i64,
        rows: &[RawRange],
    ) -> Result<()>;
    async fn quarantines(
        &self,
        storage: Uuid,
        after: Id,
        limit: i64,
    ) -> Result<Vec<crate::model::source::QuarantinedSource>>;
    async fn candidates(
        &self,
        storage: Uuid,
        grace: i64,
        minimum: i64,
        limit: i64,
    ) -> Result<Vec<RawSource>>;
    async fn claim(&self, source: Id, revision: i64, grace: i64, minimum: i64) -> Result<bool>;
    async fn removed(&self, source: Id) -> Result<()>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_unavailable_sources_and_overflowing_ranges() {
        let mut range = RawRange {
            source: RawSource {
                page_size: Default::default(),
                id: Id::from(1),
                home_storage_id: None,
                address: None,
                location_id: Uuid::now_v7(),
                storage_id: Uuid::new_v4(),
                size: 1024,
                digest: Some(vec![0; 16]),
                state: "ready".into(),
                medium: "local".into(),
                pending_upload: false,
                revision: 1,
                quarantine_code: None,
            },
            offset_bytes: 0,
            length: 1024,
            source_offset: 0,
        };
        assert!(range.validate().is_ok());
        let storage = range.source.storage_id;
        assert_eq!(
            copy_window(storage, std::slice::from_ref(&range)).unwrap(),
            (0, 1024, vec![range.source.id])
        );
        let mut sliced = range.clone();
        sliced.offset_bytes = 1024;
        sliced.source_offset = 7;
        sliced.length = 23;
        assert_eq!(
            copy_window(storage, &[range.clone(), sliced.clone()]).unwrap(),
            (0, 1047, vec![range.source.id])
        );
        sliced.offset_bytes += 1;
        assert!(copy_window(storage, &[range.clone(), sliced.clone()]).is_err());
        sliced.offset_bytes -= 2;
        assert!(copy_window(storage, &[range.clone(), sliced]).is_err());
        assert!(copy_window(Uuid::new_v4(), std::slice::from_ref(&range)).is_err());
        assert!(copy_window(storage, &[]).is_err());
        assert!(copy_window(storage, &vec![range.clone(); 129]).is_err());
        range.source_offset = 1;
        assert!(range.validate().is_err());
        range.source_offset = 0;
        range.offset_bytes = i64::MAX;
        assert!(range.validate().is_err());
        range.offset_bytes = 0;
        range.source.quarantine_code = Some("hash_mismatch".into());
        assert_eq!(
            crate::model::error(&range.validate().unwrap_err()),
            Some(crate::model::Error::SourceUnavailable)
        );
        range.source.quarantine_code = None;
        range.source.state = "deleting".into();
        assert!(range.validate().is_err());
        range.source.state = "ready".into();
        range.source.size = 0;
        range.length = 0;
        assert!(range.validate().is_ok());
        assert_eq!(
            copy_window(storage, std::slice::from_ref(&range)).unwrap(),
            (0, 0, vec![range.source.id])
        );
        range.source.digest = None;
        assert!(range.validate().is_err());
    }
}
