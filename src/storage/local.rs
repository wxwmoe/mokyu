use super::cache::UploadCharge;
use crate::content::codec::MAX;
use anyhow::{Context, Result, ensure};
use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::{Arc, Mutex, Weak},
};
use tokio::{io::AsyncReadExt, sync::Semaphore};
use uuid::Uuid;

#[derive(Clone, Copy)]
pub(crate) enum Area {
    Multipart = 0,
    Cache = 1,
    Images = 2,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_workspaces_do_not_evict_resident_images() -> Result<()> {
        let root = tempfile::tempdir()?;
        let disk = Disk::workspace(root.path().to_owned(), None, 0, 1);
        disk.account_existing(Area::Images, 1024);
        let first = disk.image_workspace(65536, root.path())?;
        let second = disk.image_workspace(65536, root.path())?;
        assert_eq!(disk.image_resident_bytes(), 1024);
        first.commit_written(512);
        assert_eq!(disk.image_resident_bytes(), 1536);
        drop(second);
        assert_eq!(disk.used()[Area::Images as usize], 1536);
        Ok(())
    }

    #[test]
    fn upload_limits_preserve_shared_and_per_storage_budgets() -> Result<()> {
        let root = std::env::temp_dir().join(format!("mokyu-upload-budget-{}", Uuid::new_v4()));
        std::fs::create_dir(&root)?;
        let disk = Arc::new(Disk {
            root: root.clone(),
            data: None,
            limits: [None, Some(8192), None],
            floor: 0,
            spaces: Mutex::default(),
            upload_limit: Some(4096),
            usage: Mutex::new(Usage::default()),
            io: Arc::new(Semaphore::new(1)),
            pending: Mutex::default(),
        });
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        let a = disk.claim_upload_with_limit(1024, first, Some(1024))?;
        assert!(disk.claim_upload_with_limit(1, first, Some(1024)).is_err());
        let b = disk.claim_upload_with_limit(3072, second, Some(8192))?;
        assert!(disk.claim_upload_with_limit(1, second, Some(8192)).is_err());
        drop(a);
        let a = disk.claim_upload_with_limit(1024, first, Some(1024))?;
        drop((a, b));
        assert_eq!(disk.usage.lock().unwrap().upload, 0);
        assert!(disk.usage.lock().unwrap().upload_by_storage.is_empty());
        let recovered = disk.restore_upload(first, 6144);
        assert_eq!(disk.usage.lock().unwrap().upload, 6144);
        assert!(disk.claim_upload_with_limit(1, second, None).is_err());
        drop(recovered);
        assert_eq!(disk.usage.lock().unwrap().upload, 0);
        std::fs::remove_dir(root)?;
        Ok(())
    }

    #[test]
    fn storage_namespaces_cannot_alias_disposable_cache_files() -> Result<()> {
        let root = std::env::temp_dir().join(format!("mokyu-paths-{}", Uuid::new_v4()));
        std::fs::create_dir_all(root.join("cache/objects"))?;
        for name in ["cache", "pending", "thumbnails", "node.json"] {
            assert!(validate_storage_path(&root, &root.join(name)).is_err());
            assert!(validate_storage_path(&root, &root.join(name).join("backend")).is_err());
        }
        assert!(validate_storage_path(&root, &root).is_err());
        assert!(validate_storage_path(&root, root.parent().unwrap()).is_err());
        validate_storage_path(&root, &root.join("storage"))?;
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(root.join("cache/objects"), root.join("alias"))?;
            assert!(validate_storage_path(&root, &root.join("alias/new")).is_err());
        }
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn multipart_accounts_allocated_blocks_and_shares_filesystem_reservations() -> Result<()>
    {
        let root = std::env::temp_dir().join(format!("mokyu-space-{}", Uuid::new_v4()));
        std::fs::create_dir_all(root.join("pending/multipart/candidate"))?;
        std::fs::create_dir(root.join("storage"))?;
        let disk = Arc::new(Disk {
            root: root.clone(),
            data: None,
            limits: [Some(1024 * 1024), None, None],
            floor: 0,
            spaces: Mutex::default(),
            upload_limit: None,
            usage: Mutex::new(Usage::default()),
            io: Arc::new(Semaphore::new(1)),
            pending: Mutex::default(),
        });
        let pending = disk.space_for(&root)?;
        assert!(Arc::ptr_eq(
            &pending,
            &disk.space_for(&root.join("storage"))?
        ));
        let space = Space::claim(&root, 0, 1, &pending)?;
        assert!(*pending.lock().unwrap() >= 1);
        drop(space);
        assert_eq!(*pending.lock().unwrap(), 0);
        let granularity = fs2::allocation_granularity(&root)?.max(1);
        assert!(Space::claim(&root, 0, u64::MAX / granularity * granularity, &pending).is_err());
        assert_eq!(*pending.lock().unwrap(), 0);

        let id = Uuid::new_v4();
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        let (_, lease, guard) = disk
            .append_candidate(id, &[7], lock.clone().lock_owned().await)
            .await?;
        let (_, second, guard) = disk.append_candidate(id, &[8], guard).await?;
        let metadata = std::fs::metadata(disk.candidate_path(id))?;
        assert_eq!(disk.used()[0], allocated(&metadata));
        assert_eq!(std::fs::read(disk.candidate_path(id))?, [7, 8]);
        assert_eq!(*pending.lock().unwrap(), 0);
        drop((guard, lease, second));
        disk.remove_candidate(id).await?;
        assert_eq!(disk.used()[0], 0);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }
}
pub async fn read_bounded(path: impl AsRef<std::path::Path>, max: usize) -> Result<Vec<u8>> {
    let f = tokio::fs::File::open(path).await?;
    let size = f.metadata().await?.len();
    ensure!(
        size <= max as u64,
        crate::content::codec::IntegrityError::Length
    );
    let mut bytes = Vec::with_capacity(size as usize);
    f.take(max as u64 + 1).read_to_end(&mut bytes).await?;
    ensure!(
        bytes.len() <= max,
        crate::content::codec::IntegrityError::Length
    );
    Ok(bytes)
}

pub(crate) async fn read_tail(path: &std::path::Path, size: i32, hash: &[u8]) -> Result<Vec<u8>> {
    use crate::model::node_native::SourceError;
    ensure!(
        (1..MAX as i32).contains(&size) && hash.len() == 32,
        "invalid tail work"
    );
    let meta = tokio::fs::symlink_metadata(path).await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            anyhow::Error::from(SourceError::Missing)
        } else {
            e.into()
        }
    })?;
    ensure!(
        meta.is_file() && meta.len() == size as u64,
        SourceError::Corrupt
    );
    let bytes = read_bounded(path, size as usize).await?;
    ensure!(
        blake3::hash(&bytes).as_bytes().as_slice() == hash,
        SourceError::Corrupt
    );
    Ok(bytes)
}
#[derive(Default)]
pub(crate) struct Usage {
    image_workspaces: u64,
    pub(crate) used: [u64; 3],
    pub(crate) upload: u64,
    pub(crate) upload_by_storage: HashMap<Uuid, u64>,
}
pub(crate) struct Disk {
    pub root: PathBuf,
    pub(crate) data: Option<Arc<super::data_space::Budget>>,
    pub(crate) limits: [Option<u64>; 3],
    pub(crate) floor: u64,
    pub(crate) spaces: Mutex<HashMap<String, Weak<Mutex<u64>>>>,
    pub(crate) upload_limit: Option<u64>,
    pub(crate) usage: Mutex<Usage>,
    pub(crate) io: Arc<Semaphore>,
    pub(crate) pending: Mutex<HashSet<Uuid>>,
}
pub(crate) struct Fragment {
    pub id: Uuid,
    pub(crate) disk: Arc<Disk>,
}
impl Drop for Fragment {
    fn drop(&mut self) {
        self.disk.pending.lock().unwrap().remove(&self.id);
    }
}
pub(crate) struct Reservation {
    pub(crate) disk: Arc<Disk>,
    pub(crate) area: Area,
    pub(crate) bytes: u64,
    pub(crate) committed: bool,
    workspace: bool,
    _space: Space,
}
impl Reservation {
    pub(crate) fn observe(&mut self, paths: Vec<PathBuf>) -> Result<()> {
        self._space.observe(paths)
    }

    pub(crate) fn commit(mut self) {
        self.committed = true;
    }
    pub(crate) fn commit_written(mut self, bytes: u64) {
        let mut usage = self.disk.usage.lock().unwrap();
        usage.used[self.area as usize] = usage.used[self.area as usize]
            .saturating_sub(self.bytes)
            .saturating_add(bytes);
        if self.workspace {
            usage.image_workspaces -= self.bytes;
            self.workspace = false;
        }
        if self._space.observed.is_none() {
            self._space.written(bytes);
        }
        self.committed = true;
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        if self.workspace || !self.committed {
            let mut usage = self.disk.usage.lock().unwrap();
            if self.workspace {
                usage.image_workspaces -= self.bytes;
            }
            if !self.committed {
                if self._space.observed.is_none() {
                    self._space.written(0);
                }
                usage.used[self.area as usize] -= self.bytes;
            }
        }
    }
}
pub(crate) fn allocated(metadata: &std::fs::Metadata) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        metadata.blocks().saturating_mul(512)
    }
    #[cfg(not(unix))]
    {
        metadata.len()
    }
}

pub(crate) fn validate_storage_path(
    data: &std::path::Path,
    storage: &std::path::Path,
) -> Result<()> {
    fn resolve(path: &std::path::Path) -> Result<PathBuf> {
        let mut path = std::path::absolute(path)?;
        let mut missing = Vec::new();
        loop {
            match std::fs::canonicalize(&path) {
                Ok(root) => {
                    path = root;
                    break;
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    missing.push(
                        path.file_name()
                            .context("storage path has no parent")?
                            .to_owned(),
                    );
                    ensure!(path.pop(), "storage path has no parent");
                }
                Err(error) => return Err(error.into()),
            }
        }
        for component in missing.into_iter().rev() {
            path.push(component);
        }
        Ok(path)
    }
    let storage = resolve(storage)?;
    for name in ["cache", "pending", "thumbnails", "node.json"] {
        let reserved = resolve(&data.join(name))?;
        ensure!(
            !storage.starts_with(&reserved) && !reserved.starts_with(&storage),
            "local storage overlaps the instance cache or temporary namespace"
        );
    }
    Ok(())
}

pub(crate) struct Space {
    pending: Arc<Mutex<u64>>,
    bytes: u64,
    data: Option<super::data_space::Reservation>,
    observed: Option<(Vec<PathBuf>, u64)>,
}
impl Space {
    pub(crate) fn claim(
        path: &std::path::Path,
        floor: u64,
        bytes: u64,
        pending: &Arc<Mutex<u64>>,
    ) -> Result<Self> {
        let mut reserved = pending.lock().unwrap();
        let stats = fs2::statvfs(path)?;
        let granularity = stats.allocation_granularity().max(1);
        let bytes = bytes
            .div_ceil(granularity)
            .checked_mul(granularity)
            .context("disk reservation overflow")?;
        let next = reserved
            .checked_add(bytes)
            .context("disk reservation overflow")?;
        ensure!(
            stats.available_space()
                >= next
                    .checked_add(floor)
                    .context("disk reservation overflow")?,
            std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                "filesystem free-space floor reached"
            )
        );
        *reserved = next;
        Ok(Self {
            pending: pending.clone(),
            bytes,
            data: None,
            observed: None,
        })
    }

    pub(crate) fn written(&mut self, bytes: u64) {
        self.observed = None;
        if let Some(data) = &mut self.data {
            data.written(bytes);
        }
    }

    pub(crate) fn observe(&mut self, paths: Vec<PathBuf>) -> Result<()> {
        if let Some(data) = &mut self.data {
            data.active(true);
            let before = super::data_space::allocated_files(&paths)?;
            data.written(self.bytes);
            self.observed = Some((paths, before));
        }
        Ok(())
    }

    pub(crate) fn defer(&mut self) {
        self.written(0);
        if let Some(data) = &mut self.data {
            data.active(false);
        }
    }

    pub(crate) fn materialized(&mut self) {
        *self.pending.lock().unwrap() -= self.bytes;
        self.bytes = 0;
    }
}
impl Drop for Space {
    fn drop(&mut self) {
        if let Some((paths, before)) = &self.observed
            && let Ok(after) = super::data_space::allocated_files(paths)
            && let Some(data) = &mut self.data
        {
            data.written(after.saturating_sub(*before));
        }
        *self.pending.lock().unwrap() -= self.bytes;
    }
}

impl Disk {
    pub(crate) fn storage_member(
        instance: &crate::config::Instance,
        budget: &crate::config::Budget,
    ) -> Result<Arc<Self>> {
        let data = super::data_space::Budget::deferred(
            &instance.data_path,
            instance
                .data_limit
                .as_deref()
                .map(crate::config::bytes)
                .transpose()?
                .unwrap_or(u64::MAX),
        )?;
        data.start();
        Ok(Self::workspace(
            instance.data_path.clone(),
            Some(data),
            crate::config::bytes(&instance.min_free_space)?,
            budget.cpu_jobs,
        ))
    }

    pub(crate) fn workspace(
        root: PathBuf,
        data: Option<Arc<super::data_space::Budget>>,
        floor: u64,
        slots: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            root,
            data,
            limits: [None; 3],
            floor,
            spaces: Mutex::default(),
            upload_limit: None,
            usage: Mutex::new(Usage::default()),
            io: Arc::new(Semaphore::new(slots)),
            pending: Mutex::default(),
        })
    }

    pub(crate) fn mutation(&self) -> Result<Option<super::data_space::Reservation>> {
        self.data.as_ref().map(|data| data.reserve(0)).transpose()
    }

    // Only use for previously accounted files after their writers and readers are fenced.
    pub(crate) async fn remove_committed(self: &Arc<Self>, path: PathBuf) -> std::io::Result<()> {
        if self.data.is_none() {
            return tokio::fs::remove_file(path).await;
        }
        let disk = self.clone();
        tokio::spawn(async move {
            let mut reservation = match &disk.data {
                Some(data)
                    if data
                        .contains(path.parent().unwrap())
                        .map_err(std::io::Error::other)? =>
                {
                    Some(data.reserve(0).map_err(std::io::Error::other)?)
                }
                _ => None,
            };
            let metadata = tokio::fs::symlink_metadata(&path).await?;
            let mut released = allocated(&metadata);
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                if metadata.nlink() != 1 {
                    released = 0;
                }
            }
            tokio::fs::remove_file(path).await?;
            if let Some(reservation) = &mut reservation {
                reservation.released(released);
            }
            Ok(())
        })
        .await
        .map_err(std::io::Error::other)?
    }

    pub(crate) fn snapshot(&self) -> serde_json::Value {
        let data = self.data.as_ref().map(|data| data.snapshot());
        serde_json::json!({
            "limit": data.map(|value| value.0),
            "used_bytes": data.map(|value| value.1),
            "reserved_bytes": data.map(|value| value.2),
            "available_bytes": fs2::available_space(&self.root).ok(),
            "min_free_space": self.floor,
        })
    }

    pub(crate) fn reserve_space(
        &self,
        path: &std::path::Path,
        floor: u64,
        bytes: u64,
    ) -> Result<Space> {
        let mut space = Space::claim(path, floor, bytes, &self.space_for(path)?)?;
        if let Some(data) = &self.data
            && data.contains(path)?
        {
            let mut reservation = data.reserve(space.bytes)?;
            reservation.written(space.bytes);
            space.data = Some(reservation);
        }
        Ok(space)
    }

    pub(crate) async fn initialize(&self) -> Result<()> {
        for directory in [
            "cache/chunks",
            "cache/objects",
            "pending/chunks",
            "pending/objects",
            "pending/multipart/fragment",
            "pending/multipart/candidate",
        ] {
            tokio::fs::create_dir_all(self.root.join(directory)).await?;
        }
        for directory in ["pending/multipart", "pending", "cache", ""] {
            tokio::fs::File::open(self.root.join(directory))
                .await?
                .sync_all()
                .await?;
        }
        Ok(())
    }
    pub(crate) fn space_for(&self, path: &std::path::Path) -> Result<Arc<Mutex<u64>>> {
        #[cfg(unix)]
        let key = {
            use std::os::unix::fs::MetadataExt;
            std::fs::metadata(path)?.dev().to_string()
        };
        #[cfg(not(unix))]
        let key = std::fs::canonicalize(path)?
            .components()
            .next()
            .context("filesystem root is missing")?
            .as_os_str()
            .to_string_lossy()
            .into_owned();
        let mut spaces = self.spaces.lock().unwrap();
        spaces.retain(|_, space| space.strong_count() > 0);
        if let Some(space) = spaces.get(&key).and_then(Weak::upgrade) {
            return Ok(space);
        }
        let space = Arc::new(Mutex::new(0));
        spaces.insert(key, Arc::downgrade(&space));
        Ok(space)
    }

    fn cache_capacity(&self, usage: &Usage) -> Result<u64> {
        let capacity = usage.used[1].saturating_add(
            fs2::available_space(&self.root)?
                .saturating_sub(self.floor)
                .saturating_sub(*self.space_for(&self.root)?.lock().unwrap()),
        );
        Ok(self.limits[1].map_or(capacity, |limit| limit.min(capacity)))
    }
    pub(crate) fn upload_capacity(&self) -> Result<(u64, u64, u64)> {
        let usage = self.usage.lock().unwrap();
        let total = self.cache_capacity(&usage)?;
        Ok((
            total,
            self.upload_limit.unwrap_or(total / 5).min(total),
            usage.upload,
        ))
    }
    pub(crate) fn claim_upload_with_limit(
        self: &Arc<Self>,
        size: u64,
        storage: Uuid,
        configured_limit: Option<u64>,
    ) -> Result<UploadCharge> {
        let mut usage = self.usage.lock().unwrap();
        let total = self.cache_capacity(&usage)?;
        let limit = self.upload_limit.unwrap_or(total / 5).min(total);
        let local = usage.upload_by_storage.get(&storage).copied().unwrap_or(0);
        ensure!(
            configured_limit.is_none_or(|limit| local.saturating_add(size) <= limit),
            "storage upload cache quota exhausted"
        );
        ensure!(
            usage.upload.saturating_add(size) <= limit,
            "upload cache quota exhausted"
        );
        usage.upload += size;
        *usage.upload_by_storage.entry(storage).or_default() += size;
        Ok(UploadCharge {
            disk: self.clone(),
            size,
            storage,
        })
    }
    pub(crate) fn restore_upload(self: &Arc<Self>, storage: Uuid, size: u64) -> UploadCharge {
        let mut usage = self.usage.lock().unwrap();
        usage.upload += size;
        *usage.upload_by_storage.entry(storage).or_default() += size;
        UploadCharge {
            disk: self.clone(),
            storage,
            size,
        }
    }
    #[cfg(test)]
    pub(crate) fn reserve(self: &Arc<Self>, area: Area, bytes: u64) -> Result<Reservation> {
        self.reserve_at(area, bytes, false, &self.root)
    }
    pub(crate) fn reserve_at(
        self: &Arc<Self>,
        area: Area,
        bytes: u64,
        existing: bool,
        path: &std::path::Path,
    ) -> Result<Reservation> {
        self.reserve_bound(area, bytes, existing, path, true)
    }
    pub(crate) fn image_workspace(
        self: &Arc<Self>,
        bytes: u64,
        path: &std::path::Path,
    ) -> Result<Reservation> {
        self.reserve_bound(
            Area::Images,
            bytes.div_ceil(65536) * 65536,
            false,
            path,
            false,
        )
    }
    fn reserve_bound(
        self: &Arc<Self>,
        area: Area,
        bytes: u64,
        existing: bool,
        path: &std::path::Path,
        retained: bool,
    ) -> Result<Reservation> {
        let mut usage = self.usage.lock().unwrap();
        let bytes = if matches!(area, Area::Multipart) {
            let granularity = fs2::allocation_granularity(path)?.max(1);
            bytes
                .div_ceil(granularity)
                .checked_mul(granularity)
                .context("disk accounting overflow")?
        } else {
            bytes
        };
        let next = usage.used[area as usize]
            .checked_add(bytes)
            .context("disk accounting overflow")?;
        ensure!(
            !retained || self.limits[area as usize].is_none_or(|n| next <= n),
            "local storage quota exhausted"
        );
        let space = self.reserve_space(path, self.floor, if existing { 0 } else { bytes })?;
        usage.used[area as usize] = next;
        if !retained {
            usage.image_workspaces += bytes;
        }
        Ok(Reservation {
            disk: self.clone(),
            area,
            bytes,
            committed: false,
            workspace: !retained,
            _space: space,
        })
    }
    pub(crate) fn image_resident_bytes(&self) -> u64 {
        let usage = self.usage.lock().unwrap();
        usage.used[Area::Images as usize] - usage.image_workspaces
    }
    pub(crate) fn used(&self) -> [u64; 3] {
        self.usage.lock().unwrap().used
    }
    pub(crate) fn account_existing(&self, area: Area, bytes: u64) {
        self.usage.lock().unwrap().used[area as usize] += bytes;
    }
    pub(crate) fn release(&self, area: Area, bytes: u64) {
        let mut u = self.usage.lock().unwrap();
        u.used[area as usize] = u.used[area as usize].saturating_sub(bytes);
    }
    pub(crate) fn fragment_path(&self, id: Uuid) -> PathBuf {
        self.root
            .join("pending/multipart/fragment")
            .join(id.simple().to_string())
    }
    pub(crate) fn candidate_path(&self, id: Uuid) -> PathBuf {
        self.root
            .join("pending/multipart/candidate")
            .join(id.simple().to_string())
    }
    pub(crate) fn pending(&self, id: Uuid) -> bool {
        self.pending.lock().unwrap().contains(&id)
    }
    pub(crate) async fn write_fragment(
        self: &Arc<Self>,
        id: Uuid,
        data: &[u8],
    ) -> Result<Fragment> {
        ensure!(
            !data.is_empty() && data.len() <= MAX,
            "invalid fragment length"
        );
        let permit = self.io.clone().acquire_owned().await?;
        let path = self.fragment_path(id);
        let ticket = self.reserve_at(
            Area::Multipart,
            data.len() as u64,
            false,
            path.parent().unwrap(),
        )?;
        self.pending.lock().unwrap().insert(id);
        let lease = Fragment {
            id,
            disk: self.clone(),
        };
        let data = data.to_vec();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            use std::io::Write;
            let result = (|| {
                let mut f = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&path)?;
                f.write_all(&data)?;
                f.sync_all()?;
                std::fs::File::open(path.parent().unwrap())?.sync_all()?;
                Ok::<_, std::io::Error>(())
            })();
            if let Err(e) = result {
                if e.kind() == std::io::ErrorKind::AlreadyExists {
                    return Err(e.into());
                }
                if std::fs::remove_file(&path).is_err() && path.try_exists().unwrap_or(true) {
                    ticket.commit_written(
                        std::fs::metadata(&path)
                            .map(|meta| allocated(&meta))
                            .unwrap_or(data.len() as u64),
                    );
                }
                return Err(e.into());
            }
            ticket.commit_written(allocated(&std::fs::metadata(&path)?));
            Ok(lease)
        })
        .await?
    }
    pub(crate) async fn remove_fragment(self: &Arc<Self>, id: Uuid) -> Result<()> {
        self.remove_part(self.fragment_path(id)).await
    }
    pub(crate) async fn remove_candidate(self: &Arc<Self>, id: Uuid) -> Result<()> {
        self.remove_part(self.candidate_path(id)).await
    }
    async fn remove_part(self: &Arc<Self>, path: PathBuf) -> Result<()> {
        match tokio::fs::metadata(&path).await {
            Ok(m) => {
                self.remove_committed(path).await?;
                self.release(Area::Multipart, allocated(&m));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        Ok(())
    }

    pub(crate) async fn append_candidate(
        self: &Arc<Self>,
        id: Uuid,
        data: &[u8],
        guard: tokio::sync::OwnedMutexGuard<()>,
    ) -> Result<(i64, Fragment, tokio::sync::OwnedMutexGuard<()>)> {
        ensure!(
            !data.is_empty() && data.len() <= MAX,
            "invalid fragment length"
        );
        let permit = self.io.clone().acquire_owned().await?;
        let path = self.candidate_path(id);
        let ticket = self.reserve_at(
            Area::Multipart,
            data.len() as u64,
            false,
            path.parent().unwrap(),
        )?;
        self.pending.lock().unwrap().insert(id);
        let lease = Fragment {
            id,
            disk: self.clone(),
        };
        let data = data.to_vec();
        tokio::task::spawn_blocking(move || {
            // Cancellation must not release the upload lock while the file is still changing.
            let guard = guard;
            let _permit = permit;
            use std::io::Write;
            let created = match std::fs::symlink_metadata(&path) {
                Ok(meta) => {
                    ensure!(meta.is_file(), "multipart file was replaced");
                    false
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
                Err(error) => return Err(error.into()),
            };
            let mut options = std::fs::OpenOptions::new();
            options.append(true).create_new(created);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o644);
            }
            let mut file = options.open(&path)?;
            let metadata = file.metadata()?;
            let offset = metadata.len();
            let before = allocated(&metadata);
            ensure!(
                offset <= i64::MAX as u64 - data.len() as u64,
                "multipart file is too large"
            );
            let result = (|| {
                file.write_all(&data)?;
                file.sync_all()?;
                if created {
                    std::fs::File::open(path.parent().unwrap())?.sync_all()?;
                }
                Ok::<_, std::io::Error>(())
            })();
            ticket.commit_written(allocated(&file.metadata()?).saturating_sub(before));
            result?;
            Ok((offset as i64, lease, guard))
        })
        .await?
    }
}
