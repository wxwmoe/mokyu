use super::sender::Route;
use crate::storage::{model::Options, s3::Streaming};
use anyhow::Result;
use bytes::Bytes;
use futures_util::StreamExt;
use md5::{Digest, Md5};
use object_store::{aws::AmazonS3, path::Path, prefix::PrefixStore};
use std::{
    path::PathBuf,
    sync::{
        Arc, LazyLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::time::Instant;
use uuid::Uuid;

pub(super) const INTERVAL: Duration = Duration::from_secs(24);
const SIZE: usize = 256 * 1024;
static DATA: LazyLock<(Bytes, [u8; 16])> = LazyLock::new(|| {
    let mut bytes = vec![0; SIZE];
    blake3::Hasher::new().finalize_xof().fill(&mut bytes);
    let md5 = Md5::digest(&bytes).into();
    (Bytes::from(bytes), md5)
});
static LOCKS: LazyLock<crate::runtime::locks::Locks<Uuid>> = LazyLock::new(Default::default);

pub(super) struct Target {
    store: Weak<PrefixStore<AmazonS3>>,
    bucket: Weak<AmazonS3>,
    prefix: Path,
    client: reqwest::Client,
    options: Options,
    checked: AtomicBool,
}

impl Route {
    pub(crate) fn set_probe(
        &self,
        store: &Arc<PrefixStore<AmazonS3>>,
        bucket: &Arc<AmazonS3>,
        prefix: &Path,
        client: &reqwest::Client,
        options: Options,
    ) {
        let _ = self.sample.set(Target {
            store: Arc::downgrade(store),
            bucket: Arc::downgrade(bucket),
            prefix: prefix.clone(),
            client: client.clone(),
            options,
            checked: false.into(),
        });
    }
}

impl Target {
    pub(super) fn check(&self, route: &Arc<Route>) {
        if !self.checked.load(Ordering::Relaxed)
            && self
                .checked
                .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            && !self.launch(route, None)
        {
            self.checked.store(false, Ordering::Relaxed);
        }
    }

    pub(super) fn start(&self, route: &Arc<Route>, id: Uuid) -> bool {
        self.launch(route, Some(id))
    }

    fn launch(&self, route: &Arc<Route>, id: Option<Uuid>) -> bool {
        let Some((node, root)) = route.probe_owner() else {
            return false;
        };
        let Ok(guard) = LOCKS.get(route.storage_id()).try_lock_owned() else {
            return false;
        };
        let (Some(signer), Some(bucket_signer)) = (self.store.upgrade(), self.bucket.upgrade())
        else {
            return false;
        };
        let stream = Streaming {
            signer,
            bucket_signer,
            route: None,
            statistics: None,
            prefix: self.prefix.clone(),
            client: self.client.clone(),
            raw_client: self.client.clone(),
            options: Options {
                max_retries: 0,
                ..self.options
            },
        };
        let route = route.clone();
        tokio::spawn(async move {
            let storage = route.storage_id();
            let marker = root
                .join("pending/route-probes")
                .join(storage.simple().to_string());
            let key = Path::from(format!(
                "probes/{}/{}/sample",
                storage.simple(),
                node.simple()
            ));
            let result = run(&stream, &route, id, marker, &key).await;
            drop(guard);
            if result.is_err() {
                if let Some(id) = id {
                    route.sample_failed(id);
                }
                tracing::debug!(%storage, "S3 recovery sample did not finish");
                tokio::time::sleep(INTERVAL).await;
                if let Some(target) = route.sample.get() {
                    target.checked.store(false, Ordering::Relaxed);
                }
            }
        });
        true
    }
}

async fn run(
    stream: &Streaming,
    route: &Route,
    id: Option<Uuid>,
    marker: PathBuf,
    key: &Path,
) -> Result<()> {
    if tokio::fs::try_exists(&marker).await? {
        let (uploads, more) = stream.pending_multipart(key).await?;
        for upload in uploads {
            stream.abort_sealed(key, &upload).await?;
        }
        anyhow::ensure!(!more, "more S3 recovery samples to remove");
        tokio::fs::remove_file(&marker).await?;
    }
    let Some(id) = id else { return Ok(()) };
    let parent = marker.parent().unwrap();
    crate::storage::raw::directory(parent.parent().unwrap()).await?;
    crate::storage::raw::directory(parent).await?;
    tokio::fs::File::create(&marker).await?.sync_all().await?;
    crate::storage::raw::sync_directory(parent).await?;
    let upload = stream.create_sealed(key, id).await?;
    let (data, digest) = &*DATA;
    let start = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(4),
        stream.part(key, &upload, 0, SIZE as u64, digest, || {
            futures_util::stream::once(async { Ok(data.clone()) }).boxed()
        }),
    )
    .await;
    let elapsed = start.elapsed();
    let ok = matches!(result, Ok(Ok(_)));
    tracing::debug!(target: "mokyu::s3::upload", storage=%route.storage_id(), bytes=SIZE, elapsed_ms=elapsed.as_millis() as u64, ok, "S3 recovery sample");
    if ok {
        route.direct_ok(id, &reqwest::Method::PUT, SIZE as u64, elapsed);
    } else {
        route.sample_failed(id);
    }
    stream.abort_sealed(key, &upload).await?;
    tokio::fs::remove_file(marker).await?;
    Ok(())
}
