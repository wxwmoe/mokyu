use super::*;
use crate::storage::{Disk, Fifo};
use tokio::sync::Mutex;

struct TestShelf {
    disk: Arc<Disk>,
    fifo: Mutex<Fifo>,
    writes: Mutex<()>,
    fills: Locks<(Uuid, u64)>,
}

impl Shelf for TestShelf {
    fn files(&self) -> Files<'_> {
        Files {
            disk: &self.disk,
            root: &self.disk.root,
            fifo: &self.fifo,
            cache_writes: &self.writes,
        }
    }
    fn epoch(&self) -> u64 {
        0
    }
    fn fills(&self) -> &Locks<(Uuid, u64)> {
        &self.fills
    }
    fn promotion(&self, _: Uuid) -> Option<crate::storage::cache::CacheWork> {
        None
    }
}

fn cache_at(root: &Path, size: usize) -> (Arc<TestShelf>, Partial) {
    let shelf = Arc::new(TestShelf {
        disk: Disk::workspace(root.to_owned(), None, 0, 1),
        fifo: Default::default(),
        writes: Default::default(),
        fills: Default::default(),
    });
    let id = Uuid::new_v4();
    let source = RawSource {
        page_size: crate::content::raw_pages::Size::KiB256,
        id: 1.into(),
        location_id: id,
        home_storage_id: None,
        address: None,
        storage_id: Uuid::new_v4(),
        size: size as i64,
        digest: Some(vec![0; 16]),
        state: "ready".into(),
        medium: "local".into(),
        pending_upload: true,
        revision: 1,
        quarantine_code: None,
    };
    let policy = CachePolicy {
        enabled: true,
        cold: false,
        capacity: None,
        max_entries: 8,
        upload_cache: false,
        upload_capacity: None,
    };
    let cache = Partial::new(shelf.clone(), &source, policy).unwrap();
    (shelf, cache)
}

#[tokio::test]
async fn pinned_upload_survives_overlapping_fill_and_rejection() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let page = crate::content::raw_pages::Size::KiB256 as usize;
    let size = 3 * page;
    let (shelf, cache) = cache_at(directory.path(), size);
    let id = cache.source.location_id;
    let range = page as u64..(2 * page) as u64;
    let original = vec![7; page];
    cache.write(range.start, &original, true, None).await?;
    let mut reader = cache.verified_range(range.clone()).await.unwrap();
    cache.retain_part(1, &vec![9; size - 1]).await?;
    let bytes = tokio::fs::read(cache.path()).await?;
    assert_eq!(bytes[page - 1], 9);
    assert_eq!(bytes[2 * page], 9);
    assert_eq!(&bytes[page..2 * page], original.as_slice());
    assert!(cache.verified_range(0..size as u64).await.is_none());

    shelf.files().reject(id).await;
    cache.retain_part(range.start, &vec![8; page]).await?;
    assert!(cache.verified_range(range.clone()).await.is_none());
    reader.seek(std::io::SeekFrom::Start(range.start)).await?;
    let mut held = vec![0; page];
    reader.read_exact(&mut held).await?;
    assert_eq!(held, original);
    drop(reader);
    shelf.files().invalidate(id, None).await?;
    assert!(!cache.path().exists());
    Ok(())
}

#[tokio::test]
async fn queued_cold_readers_finish_the_same_pending_page() -> Result<()> {
    use futures_util::TryStreamExt;
    use tokio::time::{Duration, timeout};

    let directory = tempfile::tempdir()?;
    let data = Bytes::from(vec![7; 96 * 1024]);
    let size = data.len() as u64;
    let (shelf, cache) = cache_at(directory.path(), data.len());
    let proof = Arc::new(Proof::new(
        &(0..size),
        blake3::hash(&data).as_bytes().to_vec(),
        cache.source.page_size,
        Arc::new(tokio::sync::Semaphore::new(1)),
    )?);
    let hold = shelf
        .fills()
        .get((cache.source.location_id, 0))
        .lock_owned()
        .await;
    let fetches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let readers = (0..8).map(|_| {
        let fetches = fetches.clone();
        let bytes = data.clone();
        cache
            .clone()
            .stream_with(
                0..size,
                true,
                Some(proof.clone()),
                Arc::new(|_| Box::pin(async { Ok(Box::new(()) as raw_segments::Permit) })),
                true,
                move |_, _| {
                    fetches.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    Box::pin(futures_util::stream::iter([Ok(bytes.clone())]))
                },
            )
            .map_ok(|(bytes, _)| bytes)
            .try_collect::<Vec<_>>()
    });
    let mut results = Box::pin(futures_util::future::try_join_all(readers));
    assert!(
        timeout(Duration::from_millis(30), &mut results)
            .await
            .is_err()
    );
    drop(hold);
    for received in timeout(Duration::from_secs(3), results).await?? {
        assert_eq!(received.concat(), data[..]);
    }
    assert_eq!(fetches.load(std::sync::atomic::Ordering::Relaxed), 1);
    Ok(())
}

#[tokio::test]
async fn stalled_pending_reader_leaves_distant_seek_available() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let wire = crate::content::codec::MAX as u64;
    let (_, mut cache) = cache_at(directory.path(), (wire * 4) as usize);
    cache.policy.capacity = Some(1);
    let read = |range| {
        cache.clone().stream_with(
            range,
            true,
            None,
            Arc::new(|_| Box::pin(async { Ok(Box::new(()) as raw_segments::Permit) })),
            true,
            move |span, _| {
                Box::pin(async_stream::try_stream! {
                    let mut at = span.start;
                    while at < span.end {
                        let next = (at + wire).min(span.end);
                        yield Bytes::from(vec![0; (next - at) as usize]);
                        at = next;
                    }
                })
            },
        )
    };
    let mut first = read(0..4 * wire);
    assert_eq!(first.next().await.unwrap()?.0.len(), wire as usize);
    let mut seek = read(2 * wire..3 * wire);
    let head = tokio::time::timeout(std::time::Duration::from_secs(2), seek.next()).await?;
    assert_eq!(head.unwrap()?.0.len(), wire as usize);
    drop(first);
    Ok(())
}

#[tokio::test]
async fn pending_reader_uses_pages_filled_ahead_of_it() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let wire = crate::content::codec::MAX as u64;
    let size = 2 * wire;
    let (_, cache) = cache_at(directory.path(), size as usize);
    let page = cache.source.page_size;
    let digest = blake3::hash(&vec![7; page as usize]);
    let proof = Arc::new(Proof::new(
        &(0..size),
        digest.as_bytes().repeat((size / page as u64) as usize),
        page,
        Arc::new(tokio::sync::Semaphore::new(1)),
    )?);
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = requests.clone();
    let mut read = cache.clone().stream_with(
        0..size,
        true,
        Some(proof),
        Arc::new(|_| Box::pin(async { Ok(Box::new(()) as raw_segments::Permit) })),
        true,
        move |span, _| {
            observed.lock().unwrap().push(span.clone());
            Box::pin(futures_util::stream::once(async move {
                Ok(Bytes::from(vec![7; (span.end - span.start) as usize]))
            }))
        },
    );
    assert_eq!(read.next().await.unwrap()?.0.len(), wire as usize);
    let middle = wire + wire / 2;
    cache.write(middle, &vec![7; (size - middle) as usize], true, None).await?;
    let mut bytes = wire;
    while let Some(next) = read.next().await {
        bytes += next?.0.len() as u64;
    }
    assert_eq!(bytes, size);
    assert_eq!(*requests.lock().unwrap(), [0..wire, wire..middle]);
    Ok(())
}
