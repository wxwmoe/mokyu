use super::files::Files;
use crate::{
    content::fragment::{self, Digest, FOOTER_SIZE, HEADER_SIZE, Header, UNIT},
    model::storage_payload::Receipt,
    storage::{Disk, local},
};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use std::{
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::mpsc;

pub(super) type Check = Arc<dyn Fn() -> Result<()> + Send + Sync>;

#[derive(Debug)]
pub(super) enum Input {
    Data(Bytes),
    Reuse(crate::rpc::wire::StorageRangeRef),
    Complete,
}

pub(super) use crate::model::storage_transfer::FragmentState as State;

pub(super) fn temporary(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".part");
    name.into()
}

pub(super) fn open(path: &Path, write: bool) -> Result<File> {
    #[cfg(test)]
    super::server::tests::fragment_open_fault(path, write)?;
    let mut options = OpenOptions::new();
    options.read(true).write(write);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options.open(path)?;
    ensure!(file.metadata()?.is_file(), "fragment is not a regular file");
    Ok(file)
}

fn path(files: &Files, header: &Header) -> Result<PathBuf> {
    header.validate()?;
    ensure!(
        header.media == files.media.media_id || files.backup,
        "fragment belongs to another media"
    );
    Ok(files.disk.root.join(header.area.path(header.fragment)))
}

pub(super) fn check_directories(root: &Path, destination: &Path) -> Result<()> {
    let mut directory = root.to_owned();
    for component in destination
        .parent()
        .context("fragment parent is missing")?
        .strip_prefix(root)?
        .components()
    {
        ensure!(
            matches!(component, std::path::Component::Normal(_)),
            "invalid fragment directory"
        );
        directory.push(component);
        match std::fs::symlink_metadata(&directory) {
            Ok(metadata) => ensure!(metadata.is_dir(), "fragment parent is not a directory"),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

fn same_plan(planned: &Header, actual: &Header) -> Result<()> {
    let mut expected = actual.clone();
    if planned.digest == [0; 32] {
        expected.digest = [0; 32];
    }
    ensure!(
        &expected == planned,
        "immutable fragment identity or content differs"
    );
    Ok(())
}

pub(super) fn inspect_file(file: &mut File) -> Result<Receipt> {
    file.seek(SeekFrom::Start(0))?;
    let mut bytes = [0; HEADER_SIZE];
    file.read_exact(&mut bytes)?;
    let header = Header::decode(&bytes).context(crate::content::codec::IntegrityError::Metadata)?;
    ensure!(
        file.metadata()?.len() == header.file_bytes(),
        crate::content::codec::IntegrityError::Length
    );
    file.seek(SeekFrom::End(-(FOOTER_SIZE as i64)))?;
    let mut footer = [0; FOOTER_SIZE];
    file.read_exact(&mut footer)?;
    let root = fragment::verify_footer(&header, &footer, None)
        .context(crate::content::codec::IntegrityError::Metadata)?;
    let receipt = Receipt {
        commitment: fragment::commitment(&header, &root)?,
        header,
        root,
    };
    receipt.validate()?;
    Ok(receipt)
}

fn inspect_partial(file: &mut File, planned: &Header) -> Result<u64> {
    let length = file.metadata()?.len();
    ensure!(
        length <= planned.file_bytes(),
        crate::content::codec::IntegrityError::Length
    );
    let initial = planned.encode()?;
    let mut prefix = vec![0; length.min(HEADER_SIZE as u64) as usize];
    file.seek(SeekFrom::Start(0))?;
    file.read_exact(&mut prefix)?;
    // Only the digest fields can change while finishing a known partial file.
    for (index, byte) in prefix.iter().enumerate() {
        if !(208..240).contains(&index) && index < 288 {
            ensure!(
                *byte == initial[index],
                crate::content::codec::IntegrityError::Metadata
            );
        }
    }
    Ok(length)
}

#[derive(Default)]
pub(super) struct ReadProof {
    nodes: Vec<usize>,
    pub(super) hashes: Vec<fragment::Digest>,
}

pub(super) fn unit(
    file: &mut File,
    receipt: &Receipt,
    index: usize,
    proof: &mut ReadProof,
) -> Result<Vec<u8>> {
    let header = &receipt.header;
    let mut bytes = vec![0; header.unit_bytes(index)?];
    file.seek(SeekFrom::Start(
        HEADER_SIZE as u64 + index as u64 * UNIT as u64,
    ))?;
    file.read_exact(&mut bytes)?;
    let nodes = fragment::proof_indices(header, index)?;
    proof.hashes.resize(nodes.len(), [0; 32]);
    for (level, &node) in nodes.iter().enumerate() {
        if proof.nodes.get(level) == Some(&node) {
            continue;
        }
        file.seek(SeekFrom::Start(
            HEADER_SIZE as u64 + header.shard_bytes + node as u64 * 32,
        ))?;
        file.read_exact(&mut proof.hashes[level])?;
    }
    fragment::verify_unit(header, index, &bytes, &proof.hashes, &receipt.root)
        .context(crate::content::codec::IntegrityError::Hash)?;
    proof.nodes = nodes;
    Ok(bytes)
}

fn io(disk: &Arc<Disk>, check: &Check) -> Result<tokio::sync::OwnedSemaphorePermit> {
    let permit = wait(disk.io.clone().acquire_owned(), check)??;
    check()?;
    Ok(permit)
}

fn validate_file(
    file: &mut File,
    receipt: &Receipt,
    disk: &Arc<Disk>,
    check: &Check,
    progressed: impl Fn() -> Result<()>,
) -> Result<()> {
    let mut hash = blake3::Hasher::new();
    let mut proof = ReadProof::default();
    for index in 0..receipt.header.leaves() {
        let _permit = io(disk, check)?;
        hash.update(&unit(file, receipt, index, &mut proof)?);
        progressed()?;
    }
    ensure!(
        hash.finalize().as_bytes() == &receipt.header.digest,
        crate::content::codec::IntegrityError::Hash
    );
    Ok(())
}

pub(super) fn directories(root: &Path, destination: &Path) -> Result<()> {
    let relative = destination
        .parent()
        .context("fragment parent is missing")?
        .strip_prefix(root)?;
    let mut parent = root.to_owned();
    for component in relative.components() {
        ensure!(
            matches!(component, std::path::Component::Normal(_)),
            "invalid fragment directory"
        );
        let next = parent.join(component);
        match std::fs::create_dir(&next) {
            Ok(()) => File::open(&parent)?.sync_all()?,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => (),
            Err(error) => return Err(error.into()),
        }
        ensure!(
            std::fs::symlink_metadata(&next)?.is_dir(),
            "fragment parent is not a directory"
        );
        parent = next;
    }
    Ok(())
}

fn exclusive(disk: &Arc<Disk>, header: &Header) -> Result<local::Fragment> {
    ensure!(
        disk.pending.lock().unwrap().insert(header.fragment),
        tonic::Status::resource_exhausted(crate::model::storage_transfer::BUSY_STORAGE_WRITE)
    );
    Ok(local::Fragment {
        disk: disk.clone(),
        id: header.fragment,
    })
}

pub(super) async fn checked<F: std::future::Future>(future: F, check: &Check) -> Result<F::Output> {
    tokio::pin!(future);
    let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
    loop {
        check()?;
        tokio::select! {
            biased;
            value = &mut future => return Ok(value),
            _ = interval.tick() => (),
        }
    }
}

fn wait<F: std::future::Future>(future: F, check: &Check) -> Result<F::Output> {
    tokio::runtime::Handle::current().block_on(checked(future, check))
}

pub(super) async fn ranges(
    files: &Files,
    header: Header,
    check: Check,
) -> Result<crate::model::storage_transfer::PresentRanges> {
    use crate::model::storage_transfer::{PresentRanges, RESUME_UNIT};
    let dest = path(files, &header)?;
    let disk = files.disk.clone();
    let permit = checked(disk.io.clone().acquire_owned(), &check).await??;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let _exclusive = exclusive(&disk, &header)?;
        check()?;
        check_directories(&disk.root, &dest)?;
        for candidate in [dest.clone(), temporary(&dest)] {
            let mut file = match open(&candidate, false) {
                Ok(file) => file,
                Err(error)
                    if error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
                {
                    continue;
                }
                Err(error) => return Err(error),
            };
            let length = inspect_partial(&mut file, &header)?
                .saturating_sub(HEADER_SIZE as u64)
                .min(header.shard_bytes);
            let bytes = if length == header.shard_bytes {
                length
            } else {
                length / RESUME_UNIT as u64 * RESUME_UNIT as u64
            };
            if bytes == 0 {
                return Ok(PresentRanges::default());
            }
            file.sync_data()?;
            file.seek(SeekFrom::Start(HEADER_SIZE as u64))?;
            let mut left = bytes;
            let mut hashes = Vec::new();
            let mut buffer = vec![0; RESUME_UNIT.min(bytes as usize)];
            while left > 0 {
                check()?;
                let n = left.min(RESUME_UNIT as u64) as usize;
                file.read_exact(&mut buffer[..n])?;
                hashes.push(blake3::hash(&buffer[..n]).to_hex().to_string());
                left -= n as u64;
            }
            return Ok(PresentRanges { bytes, hashes });
        }
        Ok(PresentRanges::default())
    })
    .await?
}

fn receive(
    input: &mut mpsc::Receiver<Input>,
    expected: u64,
    disk: &Arc<Disk>,
    check: &Check,
    mut existing: Option<&mut File>,
    mut consume: impl FnMut(&[u8]) -> Result<()>,
) -> Result<Digest> {
    let mut hash = blake3::Hasher::new();
    let mut length = 0u64;
    loop {
        check()?;
        match wait(input.recv(), check)? {
            Some(Input::Data(bytes)) => {
                let _permit = io(disk, check)?;
                ensure!(
                    !bytes.is_empty() && bytes.len() <= UNIT,
                    "invalid fragment stream frame"
                );
                length = length
                    .checked_add(bytes.len() as u64)
                    .context("fragment stream overflow")?;
                ensure!(length <= expected, "fragment stream is too long");
                consume(&bytes)?;
                hash.update(&bytes);
            }
            Some(Input::Reuse(range)) => {
                use crate::model::storage_transfer::RESUME_UNIT;
                let n = range.length as usize;
                ensure!(
                    range.offset == length
                        && length % RESUME_UNIT as u64 == 0
                        && n > 0
                        && n as u64 == (expected - length).min(RESUME_UNIT as u64)
                        && range.digest.len() == 32,
                    "invalid stored range reference"
                );
                let file = existing.as_mut().context("stored range is unavailable")?;
                let _permit = io(disk, check)?;
                file.seek(SeekFrom::Start(HEADER_SIZE as u64 + length))?;
                let mut data = vec![0; n];
                file.read_exact(&mut data)?;
                ensure!(
                    blake3::hash(&data).as_bytes().as_slice() == range.digest,
                    "stored range changed"
                );
                consume(&data)?;
                hash.update(&data);
                length += n as u64;
            }
            Some(Input::Complete) => {
                ensure!(length == expected, "fragment stream is truncated");
                return Ok(*hash.finalize().as_bytes());
            }
            None => anyhow::bail!("fragment stream was cancelled"),
        }
    }
}

pub(super) async fn write(
    files: &Files,
    header: Header,
    input: mpsc::Receiver<Input>,
    check: Check,
) -> Result<Receipt> {
    write_fragment(files, header, input, check, false).await
}

pub(super) async fn write_fragment(
    files: &Files,
    mut planned: Header,
    mut input: mpsc::Receiver<Input>,
    check: Check,
    repair: bool,
) -> Result<Receipt> {
    let destination = path(files, &planned)?;
    check()?;
    let replace = (files.backup || repair) && planned.digest != [0; 32];
    let disk = files.disk.clone();
    let lock = files.lock.clone();
    let permit = checked(disk.io.clone().acquire_owned(), &check).await??;
    let mutation = files
        .mutations
        .clone()
        .try_read_owned()
        .context("storage is frozen for inventory")?;
    tokio::task::spawn_blocking(move || {
        let (_lock, _mutation_scope) = (lock, mutation);
        let _mutation = exclusive(&disk, &planned)?;
        check()?;
        check_directories(&disk.root, &destination)?;
        let pending = temporary(&destination);
        let mut allocated = 0;
        let published = match open(&destination, false) {
            // A content-bound repair or backup preserves the final file until its replacement verifies.
            Ok(_) if replace => None,
            Err(e) if repair && replace && super::transfer::disk_read_error(&e) => {
                ensure!(
                    std::fs::symlink_metadata(&destination)?.is_file(),
                    "fragment is not a regular file"
                );
                None
            }
            Ok(mut file) => Some((inspect_file(&mut file)?, file, true)),
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
            {
                None
            }
            Err(error) => return Err(error),
        };
        let existing = match published {
            Some(stored) => Some(stored),
            None => match open(&pending, false) {
                Ok(mut file) => {
                    let length = match inspect_partial(&mut file, &planned) {
                        Ok(bytes) => Some(bytes),
                        Err(e)
                            if repair
                                && (e.is::<crate::content::codec::IntegrityError>()
                                    || super::transfer::disk_read_error(&e)) =>
                        {
                            None
                        }
                        Err(e) => return Err(e),
                    };
                    allocated = local::allocated(&file.metadata()?);
                    if length == Some(planned.file_bytes()) {
                        match inspect_file(&mut file) {
                            Ok(receipt)
                                if repair && same_plan(&planned, &receipt.header).is_err() =>
                            {
                                None
                            }
                            Ok(receipt) => Some((receipt, file, false)),
                            // The final header may not have been written before the crash.
                            Err(error)
                                if error.is::<crate::content::codec::IntegrityError>()
                                    || (repair && super::transfer::disk_read_error(&error)) =>
                            {
                                None
                            }
                            Err(error) => return Err(error),
                        }
                    } else {
                        None
                    }
                }
                Err(error)
                    if error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
                {
                    None
                }
                Err(e) if repair && replace && super::transfer::disk_read_error(&e) => {
                    let meta = std::fs::symlink_metadata(&pending)?;
                    ensure!(meta.is_file(), "partial fragment is not a regular file");
                    allocated = local::allocated(&meta);
                    None
                }
                Err(error) => return Err(error),
            },
        };
        let permit = if let Some((receipt, mut file, published)) = existing {
            same_plan(&planned, &receipt.header)?;
            drop(permit);
            match validate_file(&mut file, &receipt, &disk, &check, || Ok(())) {
                Ok(()) => {
                    let hash = receive(
                        &mut input,
                        planned.shard_bytes,
                        &disk,
                        &check,
                        Some(&mut file),
                        |_| Ok(()),
                    )?;
                    ensure!(
                        hash == receipt.header.digest,
                        "immutable fragment content differs"
                    );
                    if !published {
                        let _permit = io(&disk, &check)?;
                        let _accounting = disk.mutation()?;
                        file.sync_all()?;
                        check()?;
                        std::fs::rename(&pending, &destination)?;
                        File::open(destination.parent().unwrap())?.sync_all()?;
                    }
                    return Ok(receipt);
                }
                // A corrupt unpublished body can be rewritten from this same input stream.
                Err(error)
                    if !published
                        && (error.is::<crate::content::codec::IntegrityError>()
                            || (repair && super::transfer::disk_read_error(&error))) =>
                {
                    planned.digest = receipt.header.digest;
                    io(&disk, &check)?
                }
                Err(error) => return Err(error),
            }
        } else {
            permit
        };
        let initial = planned.encode()?;
        let mut space = disk.reserve_space(
            &disk.root,
            disk.floor,
            planned.file_bytes().saturating_sub(allocated) + 65536,
        )?;
        space.observe(vec![
            destination.clone(),
            pending.clone(),
            destination.parent().unwrap().to_owned(),
            disk.root.join(planned.area.directory()),
        ])?;
        directories(&disk.root, &destination)?;
        let mut file = match open(&pending, true) {
            Ok(file) => file,
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
            {
                OpenOptions::new()
                    .create_new(true)
                    .read(true)
                    .write(true)
                    .open(&pending)?
            }
            Err(error) => return Err(error),
        };
        let mut original = if file.metadata()?.len() > HEADER_SIZE as u64 {
            Some(open(&pending, false)?)
        } else {
            None
        };
        file.seek(SeekFrom::Start(0))?;
        file.write_all(&initial)?;
        #[cfg(feature = "fault-injection")]
        crate::faults::blocking("storage-fragment-header");
        drop(permit);
        let mut leaves = Vec::with_capacity(planned.leaves());
        let mut buffer = Vec::with_capacity(UNIT);
        let digest = receive(
            &mut input,
            planned.shard_bytes,
            &disk,
            &check,
            original.as_mut(),
            |mut bytes| {
                file.write_all(bytes)?;
                while !bytes.is_empty() {
                    let length = bytes.len().min(UNIT - buffer.len());
                    buffer.extend_from_slice(&bytes[..length]);
                    bytes = &bytes[length..];
                    if buffer.len() == UNIT {
                        leaves.push(fragment::leaf(leaves.len(), &buffer));
                        buffer.clear();
                    }
                }
                Ok(())
            },
        )?;
        let _permit = io(&disk, &check)?;
        if !buffer.is_empty() || leaves.is_empty() {
            leaves.push(fragment::leaf(leaves.len(), &buffer));
        }
        ensure!(
            planned.digest == [0; 32] || planned.digest == digest,
            "fragment body differs from its plan"
        );
        let header = Header { digest, ..planned };
        let tree = fragment::tree(&header, &leaves)?;
        file.write_all(tree.as_flattened())?;
        file.write_all(&fragment::footer(&header, &tree[0])?)?;
        file.set_len(header.file_bytes())?;
        #[cfg(feature = "fault-injection")]
        crate::faults::blocking("storage-fragment-content");
        file.seek(SeekFrom::Start(0))?;
        file.write_all(&header.encode()?)?;
        file.sync_all()?;
        #[cfg(feature = "fault-injection")]
        crate::faults::blocking("storage-fragment-synced");
        check()?;
        std::fs::rename(&pending, &destination)?;
        #[cfg(feature = "fault-injection")]
        crate::faults::blocking("storage-fragment-renamed");
        File::open(destination.parent().unwrap())?.sync_all()?;
        #[cfg(feature = "fault-injection")]
        crate::faults::blocking("storage-fragment-published");
        let receipt = Receipt {
            commitment: fragment::commitment(&header, &tree[0])?,
            header,
            root: tree[0],
        };
        receipt.validate()?;
        Ok(receipt)
    })
    .await?
}

fn verified_unit(progress: Option<&std::sync::atomic::AtomicU64>, _path: &Path) -> Result<()> {
    if let Some(counter) = progress {
        #[cfg(test)]
        super::server::tests::candidate_unit_delay(_path)?;
        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    Ok(())
}

pub(super) async fn verify_fragment(
    files: &Files,
    receipt: Receipt,
    progress: Option<Arc<std::sync::atomic::AtomicU64>>,
    check: Check,
) -> Result<Receipt> {
    let destination = path(files, &receipt.header)?;
    let disk = files.disk.clone();
    let lock = files.lock.clone();
    tokio::task::spawn_blocking(move || {
        let _lock = lock;
        let permit = io(&disk, &check)?;
        check_directories(&disk.root, &destination)?;
        let mut file = open(&destination, false)?;
        ensure!(
            inspect_file(&mut file)? == receipt,
            crate::content::codec::IntegrityError::Metadata
        );
        drop(permit);
        validate_file(&mut file, &receipt, &disk, &check, || {
            verified_unit(progress.as_deref(), &destination)
        })?;
        check()?;
        Ok(receipt)
    })
    .await?
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Inspection {
    Stat,
    Verify,
    Recover,
}

pub(super) async fn inspect(
    files: &Files,
    planned: Header,
    mode: Inspection,
    progress: Option<Arc<std::sync::atomic::AtomicU64>>,
    check: Check,
) -> Result<State> {
    let destination = path(files, &planned)?;
    let lock = files.lock.clone();
    let disk = files.disk.clone();
    let permit = checked(disk.io.clone().acquire_owned(), &check).await??;
    let mutation = if mode == Inspection::Recover {
        Some(
            files
                .mutations
                .clone()
                .try_read_owned()
                .context("storage is frozen for inventory")?,
        )
    } else {
        None
    };
    tokio::task::spawn_blocking(move || {
        let (_lock, _mutation) = (lock, mutation);
        let _writer = if mode != Inspection::Stat {
            Some(exclusive(&disk, &planned)?)
        } else {
            None
        };
        check()?;
        check_directories(&disk.root, &destination)?;
        let part = temporary(&destination);
        let read_at = |path: &Path,
                       staged: bool,
                       permit: tokio::sync::OwnedSemaphorePermit|
         -> Result<(File, State)> {
            let mut file = open(path, false)?;
            if staged {
                let bytes = inspect_partial(&mut file, &planned)?;
                if bytes < planned.file_bytes() {
                    return Ok((
                        file,
                        State::Pending {
                            bytes,
                            complete: None,
                        },
                    ));
                }
            }
            let receipt = inspect_file(&mut file)?;
            same_plan(&planned, &receipt.header)
                .context(crate::content::codec::IntegrityError::Metadata)?;
            if mode != Inspection::Stat {
                drop(permit);
                validate_file(&mut file, &receipt, &disk, &check, || {
                    verified_unit(progress.as_deref(), path)
                })?;
            }
            let state = if staged && mode != Inspection::Recover {
                State::Pending {
                    bytes: planned.file_bytes(),
                    complete: Some(receipt),
                }
            } else {
                State::Complete(receipt)
            };
            Ok((file, state))
        };
        let inspect_at = |path: &Path, staged, permit| -> Result<State> {
            let (file, state) = match read_at(path, staged, permit) {
                Err(e) if mode != Inspection::Stat && super::transfer::disk_read_error(&e) => {
                    wait(
                        tokio::time::sleep(std::time::Duration::from_millis(250)),
                        &check,
                    )?;
                    read_at(path, staged, io(&disk, &check)?).map_err(|e| {
                        if super::transfer::disk_read_error(&e) {
                            tonic::Status::data_loss(
                                "candidate is unreadable after reopening the file",
                            )
                            .into()
                        } else {
                            e
                        }
                    })?
                }
                result => result?,
            };
            if mode == Inspection::Recover
                && let State::Complete(receipt) = state
            {
                let _permit = io(&disk, &check)?;
                let mut accounting = disk.reserve_space(&disk.root, 0, 0)?;
                file.sync_all()?;
                check()?;
                if staged {
                    accounting.observe(vec![
                        destination.clone(),
                        path.to_owned(),
                        destination.parent().unwrap().to_owned(),
                    ])?;
                    std::fs::rename(path, &destination)?;
                }
                File::open(destination.parent().unwrap())?.sync_all()?;
                return Ok(State::Complete(receipt));
            }
            Ok(state)
        };
        let kind = |e: &anyhow::Error| e.downcast_ref::<std::io::Error>().map(|e| e.kind());
        let missing = Some(std::io::ErrorKind::NotFound);
        match inspect_at(&destination, false, permit) {
            Err(e)
                if kind(&e) == missing
                    || (mode != Inspection::Stat
                        && (kind(&e) == Some(std::io::ErrorKind::UnexpectedEof)
                            || e.is::<crate::content::codec::IntegrityError>()
                            || e.downcast_ref::<tonic::Status>()
                                .is_some_and(|s| s.code() == tonic::Code::DataLoss))) =>
            {
                // A replacement may have reached fsync while a damaged final file still exists.
                match inspect_at(&part, true, io(&disk, &check)?) {
                    Err(p) if kind(&p) == missing && kind(&e) == missing => Ok(State::Missing),
                    Err(p) if kind(&p) == missing => Err(e),
                    result => result,
                }
            }
            result => result,
        }
    })
    .await?
}

pub(super) async fn read(
    files: &Files,
    receipt: Receipt,
    offset: u64,
    length: u64,
    check: Check,
) -> Result<mpsc::Receiver<Result<Bytes>>> {
    receipt.validate()?;
    let destination = path(files, &receipt.header)?;
    let end = offset
        .checked_add(length)
        .context("fragment read range overflow")?;
    ensure!(
        end <= receipt.header.shard_bytes,
        "fragment read exceeds its range"
    );
    let lock = files.lock.clone();
    let root = files.disk.root.clone();
    let disk = files.disk.clone();
    let permit = checked(disk.io.clone().acquire_owned(), &check).await??;
    let (sender, receiver) = mpsc::channel(2);
    tokio::task::spawn_blocking(move || {
        let _lock = lock;
        let result = (|| -> Result<()> {
            check()?;
            check_directories(&root, &destination)?;
            let mut file = open(&destination, false)?;
            ensure!(
                inspect_file(&mut file)? == receipt,
                crate::content::codec::IntegrityError::Metadata
            );
            if offset == 0 && length == receipt.header.shard_bytes {
                file.seek(SeekFrom::Start(HEADER_SIZE as u64 + length))?;
                let mut indexed_root = [0; 32];
                file.read_exact(&mut indexed_root)?;
                ensure!(
                    indexed_root == receipt.root,
                    crate::content::codec::IntegrityError::Metadata
                );
            }
            drop(permit);
            if length == 0 {
                return Ok(());
            }
            let first = offset as usize / UNIT;
            let last = (end - 1) as usize / UNIT;
            let mut proof = ReadProof::default();
            for index in first..=last {
                let bytes = {
                    let _permit = io(&disk, &check)?;
                    #[cfg(test)]
                    super::server::tests::read_unit_fault(&destination, index)?;
                    unit(&mut file, &receipt, index, &mut proof)?
                };
                let begin = offset.saturating_sub(index as u64 * UNIT as u64) as usize;
                let finish = (end - index as u64 * UNIT as u64).min(bytes.len() as u64) as usize;
                wait(
                    sender.send(Ok(Bytes::from(bytes).slice(begin..finish))),
                    &check,
                )?
                .map_err(|_| anyhow::anyhow!("fragment reader was cancelled"))?;
            }
            Ok(())
        })();
        if let Err(error) = result {
            let _ = wait(sender.send(Err(error)), &check);
        }
    });
    Ok(receiver)
}

pub(super) async fn remove(files: &Files, receipt: Receipt, check: Check) -> Result<bool> {
    receipt.validate()?;
    erase(
        files,
        receipt.header.clone(),
        Some(receipt),
        Erase::Remove,
        check,
    )
    .await
}

pub(super) async fn retire(files: &Files, receipt: Receipt, check: Check) -> Result<bool> {
    receipt.validate()?;
    ensure!(
        files.backup || receipt.header.media == files.media.media_id,
        "retired fragment belongs to another disk"
    );
    erase(
        files,
        receipt.header.clone(),
        Some(receipt),
        Erase::Quarantine,
        check,
    )
    .await
}

pub(super) async fn discard(files: &Files, header: Header, check: Check) -> Result<bool> {
    header.validate()?;
    erase(files, header, None, Erase::Remove, check).await
}

fn damaged(error: &anyhow::Error) -> bool {
    error.is::<crate::content::codec::IntegrityError>()
        || error
            .downcast_ref::<std::io::Error>()
            .is_some_and(|e| e.kind() == std::io::ErrorKind::UnexpectedEof)
}

fn quarantine_damaged(
    disk: &Arc<Disk>,
    file: &mut File,
    path: &Path,
    expected: &Header,
    check: &Check,
) -> Result<()> {
    file.seek(SeekFrom::Start(0))?;
    let mut bytes = [0; HEADER_SIZE];
    match file.read_exact(&mut bytes) {
        Ok(()) => {
            if let Ok(header) = Header::decode(&bytes) {
                same_plan(expected, &header)?;
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => (),
        Err(error) => return Err(error.into()),
    }
    let root = disk.root.join("quarantine");
    let incident = root.join(uuid::Uuid::now_v7().simple().to_string());
    let saved = incident.join(path.file_name().context("missing fragment filename")?);
    let mut accounting = disk.reserve_space(&disk.root, 0, 0)?;
    accounting.observe(vec![
        path.to_owned(),
        saved.clone(),
        root.clone(),
        incident.clone(),
    ])?;
    check()?;
    directories(&disk.root, &incident)?;
    std::fs::create_dir(&incident)?;
    File::open(&root)?.sync_all()?;
    std::fs::rename(path, &saved)?;
    File::open(&incident)?.sync_all()?;
    File::open(path.parent().unwrap())?.sync_all()?;
    tracing::warn!(fragment=%expected.fragment, saved=%saved.display(), "quarantined damaged retired fragment");
    Ok(())
}

pub(super) async fn discard_partial_backup(
    files: &Files,
    header: Header,
    check: Check,
) -> Result<bool> {
    ensure!(
        files.backup && header.media != files.media.media_id,
        "expected a backup disk"
    );
    erase(files, header, None, Erase::PartialBackup, check).await
}

#[derive(PartialEq)]
enum Erase {
    Remove,
    Quarantine,
    PartialBackup,
}

async fn erase(
    files: &Files,
    header: Header,
    receipt: Option<Receipt>,
    mode: Erase,
    check: Check,
) -> Result<bool> {
    let destination = path(files, &header)?;
    let disk = files.disk.clone();
    let lock = files.lock.clone();
    let permit = checked(disk.io.clone().acquire_owned(), &check).await??;
    let mutation = files
        .mutations
        .clone()
        .try_read_owned()
        .context("storage is frozen for inventory")?;
    tokio::task::spawn_blocking(move || {
        let (_lock, _permit, _mutation_scope) = (lock, permit, mutation);
        let _mutation = exclusive(&disk, &header)?;
        check()?;
        check_directories(&disk.root, &destination)?;
        let mut removed = false;
        for (target, pending) in [
            (destination.clone(), false),
            (temporary(&destination), true),
        ] {
            let mut file = match open(&target, false) {
                Ok(file) => file,
                Err(error)
                    if error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
                {
                    continue;
                }
                Err(error) => return Err(error),
            };
            if mode == Erase::PartialBackup {
                ensure!(
                    pending && inspect_partial(&mut file, &header)? < header.file_bytes(),
                    "complete backup requires a verified replacement"
                );
            } else {
                match inspect_file(&mut file) {
                    Ok(actual) => {
                        same_plan(&header, &actual.header)?;
                        ensure!(
                            receipt.as_ref().is_none_or(|receipt| *receipt == actual),
                            "refusing to delete another fragment"
                        );
                    }
                    Err(error) => {
                        let mut planned = header.clone();
                        planned.digest = [0; 32];
                        if pending && damaged(&error) {
                            if let Err(partial) = inspect_partial(&mut file, &planned) {
                                if mode != Erase::Quarantine || partial.is::<std::io::Error>() {
                                    return Err(partial
                                        .context(crate::content::codec::IntegrityError::Metadata));
                                }
                                quarantine_damaged(&disk, &mut file, &target, &planned, &check)?;
                                removed = true;
                                continue;
                            }
                        } else if mode == Erase::Quarantine && damaged(&error) {
                            quarantine_damaged(&disk, &mut file, &target, &header, &check)?;
                            removed = true;
                            continue;
                        } else {
                            return Err(error);
                        }
                    }
                }
            }
            let mut accounting = disk.mutation()?;
            let mut released = local::allocated(&file.metadata()?);
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                if file.metadata()?.nlink() != 1 {
                    released = 0;
                }
            }
            check()?;
            std::fs::remove_file(&target)?;
            File::open(target.parent().unwrap())?.sync_all()?;
            drop(file);
            #[cfg(feature = "fault-injection")]
            crate::faults::blocking("storage-fragment-removed");
            if let Some(accounting) = &mut accounting {
                accounting.released(released);
            }
            removed = true;
        }
        Ok(removed)
    })
    .await?
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::{
        config::{Budget, Instance, RuntimeSettings},
        content::fragment::Area,
        model::storage_cluster::Layout,
    };
    use uuid::Uuid;

    pub(in crate::node::storage) async fn fixture(
        limit: &str,
    ) -> Result<(tempfile::TempDir, Instance, Budget, Files)> {
        let directory = tempfile::tempdir()?;
        let instance = Instance {
            data_path: directory.path().into(),
            data_limit: Some(limit.into()),
            min_free_space: "1B".into(),
            cpu_jobs: Some(1),
            ..Default::default()
        };
        let budget = Budget::for_runtime(&instance, &RuntimeSettings::default(), &[])?;
        let lock = Arc::new(crate::runtime::lock_directory(directory.path())?);
        let files = Files::open(&instance, &budget, lock).await?;
        files.disk.data.as_ref().unwrap().reconcile()?;
        Ok((directory, instance, budget, files))
    }

    pub(in crate::node::storage) fn header(files: &Files, bytes: u64) -> Header {
        Header {
            area: Area::Blocks,
            namespace: Uuid::now_v7(),
            payload: Uuid::now_v7(),
            fragment: Uuid::now_v7(),
            media: files.media.media_id,
            cluster: Uuid::now_v7(),
            group: Uuid::now_v7(),
            operation: Uuid::now_v7(),
            layout_revision: 1,
            revision: 1,
            generation: 0,
            takeover_epoch: 1,
            offset: 0,
            length: bytes,
            total: bytes,
            shard_bytes: bytes,
            sequence: 0,
            layout: Layout::default(),
            copy: 0,
            shard: 0,
            digest: [0; 32],
        }
    }

    pub(in crate::node::storage) fn input(bytes: Bytes, complete: bool) -> mpsc::Receiver<Input> {
        let (sender, receiver) = mpsc::channel(2);
        tokio::spawn(async move {
            for start in (0..bytes.len()).step_by(7777) {
                if sender
                    .send(Input::Data(
                        bytes.slice(start..(start + 7777).min(bytes.len())),
                    ))
                    .await
                    .is_err()
                {
                    return;
                }
            }
            if complete {
                let _ = sender.send(Input::Complete).await;
            }
        });
        receiver
    }

    pub(in crate::node::storage) fn allowed() -> Check {
        Arc::new(|| Ok(()))
    }

    async fn bytes(files: &Files, receipt: &Receipt, offset: u64, length: u64) -> Result<Vec<u8>> {
        let mut stream = read(files, receipt.clone(), offset, length, allowed()).await?;
        let mut output = Vec::new();
        while let Some(part) = stream.recv().await {
            output.extend_from_slice(&part?);
        }
        Ok(output)
    }

    #[tokio::test]
    async fn durable_ranges_resume_verified_bytes_and_the_short_final_unit() -> Result<()> {
        use crate::{model::storage_transfer::RESUME_UNIT, rpc::wire::StorageRangeRef};
        let (_directory, _, _, files) = fixture("24MiB").await?;
        let data = Bytes::from(
            (0..2 * RESUME_UNIT + 37)
                .map(|i| (i % 251) as u8)
                .collect::<Vec<_>>(),
        );
        let planned = header(&files, data.len() as u64);
        let prefix = data.slice(..RESUME_UNIT + 107);
        assert!(
            write(&files, planned.clone(), input(prefix, false), allowed())
                .await
                .is_err()
        );
        let offer = ranges(&files, planned.clone(), allowed()).await?;
        assert_eq!(offer.bytes, RESUME_UNIT as u64);
        let reference = |offset: usize, body: &[u8]| {
            Input::Reuse(StorageRangeRef {
                ticket: vec![],
                offset: offset as u64,
                length: body.len() as u32,
                digest: blake3::hash(body).as_bytes().to_vec(),
            })
        };
        let (tx, rx) = mpsc::channel(2);
        let producer = async {
            tx.send(reference(0, &data[..RESUME_UNIT]))
                .await
                .map_err(|_| anyhow::anyhow!("writer stopped"))?;
            for bytes in data[RESUME_UNIT..].chunks(UNIT) {
                tx.send(Input::Data(Bytes::copy_from_slice(bytes)))
                    .await
                    .map_err(|_| anyhow::anyhow!("writer stopped"))?;
            }
            tx.send(Input::Complete).await?;
            anyhow::Ok(())
        };
        let (receipt, ()) =
            tokio::try_join!(write(&files, planned.clone(), rx, allowed()), producer)?;
        assert_eq!(receipt.header.digest, *blake3::hash(&data).as_bytes());
        let offer = ranges(&files, planned.clone(), allowed()).await?;
        assert_eq!(offer.hashes.len(), 3);
        assert_eq!(offer.bytes, data.len() as u64);
        let (tx, rx) = mpsc::channel(4);
        for (i, part) in data.chunks(RESUME_UNIT).enumerate() {
            tx.send(reference(i * RESUME_UNIT, part)).await?;
        }
        tx.send(Input::Complete).await?;
        assert_eq!(
            write(&files, planned.clone(), rx, allowed()).await?,
            receipt
        );
        let (tx, rx) = mpsc::channel(1);
        tx.send(reference(0, &vec![77; RESUME_UNIT])).await?;
        drop(tx);
        assert!(write(&files, planned, rx, allowed()).await.is_err());
        Ok(())
    }
    #[tokio::test]
    async fn interrupted_retries_preserve_a_complete_backup_part() -> Result<()> {
        let (_dir, _instance, _budget, mut files) = fixture("8MiB").await?;
        files.backup = true;
        let data = Bytes::from_static(b"retained backup");
        let mut h = header(&files, data.len() as u64);
        h.media = Uuid::now_v7();
        h.digest = *blake3::hash(&data).as_bytes();
        let receipt = write(&files, h.clone(), input(data.clone(), true), allowed()).await?;
        let final_path = path(&files, &h)?;
        let part = temporary(&final_path);
        std::fs::rename(&final_path, &part)?;
        let encoded = std::fs::read(&part)?;
        for damaged_final in [false, true] {
            if damaged_final {
                std::fs::write(&final_path, b"damaged")?;
            }
            assert!(
                write(&files, h.clone(), input(data.slice(..3), false), allowed())
                    .await
                    .is_err()
            );
            assert_eq!(std::fs::read(&part)?, encoded);
        }
        assert_eq!(
            write(&files, h, input(data, true), allowed()).await?,
            receipt
        );
        assert_eq!(std::fs::read(final_path)?, encoded);
        Ok(())
    }

    #[tokio::test]
    async fn a_healthy_retransmission_repairs_a_corrupt_sealed_part() -> Result<()> {
        let (_dir, _instance, _budget, mut files) = fixture("8MiB").await?;
        files.backup = true;
        let data = Bytes::from(vec![42; UNIT + 13]);
        let mut h = header(&files, data.len() as u64);
        h.media = Uuid::now_v7();
        h.digest = *blake3::hash(&data).as_bytes();
        let receipt = write(&files, h.clone(), input(data.clone(), true), allowed()).await?;
        let target = path(&files, &h)?;
        let part = temporary(&target);
        let encoded = std::fs::read(&target)?;
        std::fs::rename(&target, &part)?;
        for offset in [HEADER_SIZE + UNIT, HEADER_SIZE + data.len() + 32] {
            let mut corrupt = encoded.clone();
            corrupt[offset] ^= 1;
            std::fs::write(&part, &corrupt)?;
            assert_eq!(inspect_file(&mut File::open(&part)?)?, receipt);
            assert_eq!(
                write(&files, h.clone(), input(data.clone(), true), allowed()).await?,
                receipt
            );
            assert_eq!(std::fs::read(&target)?, encoded);
            std::fs::rename(&target, &part)?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn partial_cleanup_rechecks_the_file_under_the_write_lock() -> Result<()> {
        let (_dir, _instance, _budget, mut files) = fixture("8MiB").await?;
        files.backup = true;
        let data = Bytes::from_static(b"only remaining backup");
        let mut h = header(&files, data.len() as u64);
        h.media = Uuid::now_v7();
        h.digest = *blake3::hash(&data).as_bytes();
        let r = write(&files, h.clone(), input(data, true), allowed()).await?;
        let target = path(&files, &h)?;
        let part = temporary(&target);
        let encoded = std::fs::read(&target)?;
        std::fs::rename(&target, &part)?;
        assert!(
            discard_partial_backup(&files, h.clone(), allowed())
                .await
                .is_err()
        );
        assert_eq!(std::fs::read(&part)?, encoded);
        std::fs::rename(&part, &target)?;
        assert!(
            discard_partial_backup(&files, h.clone(), allowed())
                .await
                .is_err()
        );
        assert_eq!(
            inspect(&files, h.clone(), Inspection::Stat, None, allowed()).await?,
            State::Complete(r)
        );
        std::fs::rename(&target, &part)?;
        std::fs::write(&part, &encoded[..HEADER_SIZE])?;
        assert!(discard_partial_backup(&files, h, allowed()).await?);
        assert!(!part.exists());
        Ok(())
    }

    #[tokio::test]
    async fn retired_backups_quarantine_only_damaged_files() -> Result<()> {
        let (_d, _i, _b, mut files) = fixture("8MiB").await?;
        files.backup = true;
        let data = Bytes::from_static(b"retired backup");
        let mut h = header(&files, data.len() as u64);
        h.media = Uuid::now_v7();
        h.digest = *blake3::hash(&data).as_bytes();
        let r = write(&files, h.clone(), input(data.clone(), true), allowed()).await?;
        let target = path(&files, &h)?;
        let encoded = std::fs::read(&target)?;
        let mut other = h.clone();
        other.fragment = Uuid::now_v7();
        std::fs::write(&target, other.encode()?)?;
        assert!(retire(&files, r.clone(), allowed()).await.is_err());
        assert!(target.is_file());
        for bytes in [
            vec![0; HEADER_SIZE],
            encoded[..HEADER_SIZE + 1].to_vec(),
            Vec::new(),
        ] {
            std::fs::write(&target, &bytes)?;
            assert!(remove(&files, r.clone(), allowed()).await.is_err());
            assert_eq!(std::fs::read(&target)?, bytes);
            assert!(retire(&files, r.clone(), allowed()).await?);
            assert!(!retire(&files, r.clone(), allowed()).await?);
            let found = std::fs::read_dir(files.disk.root.join("quarantine"))?
                .collect::<std::io::Result<Vec<_>>>()?;
            assert!(found.iter().any(|entry| {
                std::fs::read(entry.path().join(target.file_name().unwrap()))
                    .is_ok_and(|saved| saved == bytes)
            }));
        }
        std::fs::write(&target, encoded)?;
        assert!(retire(&files, r, allowed()).await?);
        assert_eq!(
            std::fs::read_dir(files.disk.root.join("quarantine"))?.count(),
            3
        );
        Ok(())
    }

    #[tokio::test]
    async fn published_backup_rechecks_bytes_and_only_replaces_with_the_signed_content()
    -> Result<()> {
        let (_d, _i, _b, mut files) = fixture("8MiB").await?;
        files.backup = true;
        let bytes = Bytes::from(vec![41; UNIT + 17]);
        let mut h = header(&files, bytes.len() as u64);
        h.media = Uuid::now_v7();
        h.digest = *blake3::hash(&bytes).as_bytes();
        let r = write(&files, h.clone(), input(bytes.clone(), true), allowed()).await?;
        // Both grants can be issued in the same second on either side of a verification request.
        for action in [
            crate::model::storage_transfer::Action::Backup {
                header: r.header.clone(),
                verify_since: Some(1_000_001),
            },
            crate::model::storage_transfer::Action::BackupCheck {
                receipt: r.clone(),
                evidence: None,
                verify_since: Some(1_000_001),
            },
        ] {
            assert!(action.confirms_backup(&r, 1_000_001));
            assert!(!action.confirms_backup(&r, 1_000_002));
        }
        verify_fragment(&files, r.clone(), None, allowed()).await?;
        let path = path(&files, &h)?;
        let mut file = open(&path, true)?;
        file.seek(SeekFrom::Start(HEADER_SIZE as u64 + 5))?;
        file.write_all(b"x")?;
        file.sync_all()?;
        drop(file);
        assert!(
            verify_fragment(&files, r.clone(), None, allowed())
                .await
                .is_err()
        );
        let before = std::fs::read(&path)?;
        assert!(
            write(
                &files,
                h.clone(),
                input(bytes.slice(0..10), true),
                allowed()
            )
            .await
            .is_err()
        );
        assert_eq!(std::fs::read(&path)?, before);
        assert_eq!(write(&files, h, input(bytes, true), allowed()).await?, r);
        verify_fragment(&files, r, None, allowed()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn discarded_plans_remove_partial_and_unacknowledged_files() -> Result<()> {
        let (_directory, _instance, _budget, files) = fixture("8MiB").await?;
        let data = Bytes::from(vec![37; UNIT + 19]);
        let planned = header(&files, data.len() as u64);
        let destination = path(&files, &planned)?;
        assert!(
            write(
                &files,
                planned.clone(),
                input(data.slice(..UNIT), false),
                allowed()
            )
            .await
            .is_err()
        );
        assert!(temporary(&destination).exists());
        let denied: Check = Arc::new(|| anyhow::bail!("expired cleanup grant"));
        assert!(discard(&files, planned.clone(), denied).await.is_err());
        assert!(temporary(&destination).exists());
        let mut wrong = planned.clone();
        wrong.namespace = Uuid::now_v7();
        assert!(discard(&files, wrong, allowed()).await.is_err());
        assert!(discard(&files, planned.clone(), allowed()).await?);
        assert!(!temporary(&destination).exists());
        assert!(!discard(&files, planned.clone(), allowed()).await?);
        let receipt = write(
            &files,
            planned.clone(),
            input(data.clone(), true),
            allowed(),
        )
        .await?;
        assert!(discard(&files, planned.clone(), allowed()).await?);
        assert!(!destination.exists());
        write(&files, planned.clone(), input(data, true), allowed()).await?;
        std::fs::rename(&destination, temporary(&destination))?;
        assert!(remove(&files, receipt, allowed()).await?);
        assert!(!temporary(&destination).exists());
        Ok(())
    }

    #[tokio::test]
    async fn fragments_resume_retry_and_validate_only_requested_ranges() -> Result<()> {
        let (directory, instance, budget, files) = fixture("8MiB").await?;
        let data = Bytes::from(
            (0..UNIT * 3 + 17)
                .map(|i| (i % 251) as u8)
                .collect::<Vec<_>>(),
        );
        let planned = header(&files, data.len() as u64);
        let destination = path(&files, &planned)?;
        assert!(
            write(
                &files,
                planned.clone(),
                input(data.slice(..UNIT), false),
                allowed()
            )
            .await
            .is_err()
        );
        assert!(temporary(&destination).exists());
        assert_eq!(
            inspect(&files, planned.clone(), Inspection::Stat, None, allowed()).await?,
            State::Pending {
                bytes: HEADER_SIZE as u64 + UNIT as u64,
                complete: None
            }
        );
        let receipt = write(
            &files,
            planned.clone(),
            input(data.clone(), true),
            allowed(),
        )
        .await?;
        assert!(!temporary(&destination).exists());
        assert_eq!(
            inspect(&files, planned.clone(), Inspection::Stat, None, allowed()).await?,
            State::Complete(receipt.clone())
        );
        assert_eq!(
            bytes(&files, &receipt, UNIT as u64 - 3, 19).await?,
            data[UNIT - 3..UNIT + 16]
        );
        assert_eq!(bytes(&files, &receipt, 0, data.len() as u64).await?, data);
        let modified = destination.metadata()?.modified()?;
        let grant = Uuid::now_v7();
        let signed = crate::model::storage_transfer::SignedReceipt::seal(
            grant,
            receipt.clone(),
            crate::model::storage_cluster::Accounting {
                boot: Uuid::now_v7(),
                revision: 1,
            },
            "storage-secret",
        )?;
        signed.verify(grant, "storage-secret")?;
        assert!(signed.verify(grant, "another-storage-secret").is_err());
        assert!(signed.verify(Uuid::now_v7(), "storage-secret").is_err());
        let mut wrong = signed.clone();
        wrong.accounting.revision += 1;
        assert!(wrong.verify(grant, "storage-secret").is_err());
        assert_eq!(
            write(
                &files,
                planned.clone(),
                input(data.clone(), true),
                allowed()
            )
            .await?,
            receipt
        );
        assert_eq!(destination.metadata()?.modified()?, modified);
        assert!(
            write(
                &files,
                planned.clone(),
                input(Bytes::from(vec![2; data.len()]), true),
                allowed()
            )
            .await
            .is_err()
        );
        let used = files.disk.data.as_ref().unwrap().snapshot().1;
        assert_eq!(files.disk.data.as_ref().unwrap().snapshot().2, 0);
        drop(files);
        let lock = Arc::new(crate::runtime::lock_directory(directory.path())?);
        let files = Files::open(&instance, &budget, lock).await?;
        assert_eq!(bytes(&files, &receipt, 0, data.len() as u64).await?, data);
        files.disk.data.as_ref().unwrap().reconcile()?;
        std::fs::rename(&destination, temporary(&destination))?;
        File::open(destination.parent().unwrap())?.sync_all()?;
        assert_eq!(
            inspect(&files, planned.clone(), Inspection::Stat, None, allowed()).await?,
            State::Pending {
                bytes: receipt.header.file_bytes(),
                complete: Some(receipt.clone())
            }
        );
        assert_eq!(
            write(&files, planned, input(data.clone(), true), allowed()).await?,
            receipt
        );
        let mut file = open(&destination, true)?;
        file.seek(SeekFrom::Start(HEADER_SIZE as u64 + UNIT as u64 * 3))?;
        file.write_all(&[255])?;
        file.sync_all()?;
        assert_eq!(bytes(&files, &receipt, 0, 1).await?, data[..1]);
        assert!(bytes(&files, &receipt, UNIT as u64 * 3, 1).await.is_err());
        file.seek(SeekFrom::Start(HEADER_SIZE as u64 + UNIT as u64 * 3))?;
        file.write_all(&data[UNIT * 3..UNIT * 3 + 1])?;
        file.sync_all()?;
        drop(file);
        let mut wrong = receipt.clone();
        wrong.root[0] ^= 1;
        wrong.commitment = fragment::commitment(&wrong.header, &wrong.root)?;
        assert!(remove(&files, wrong, allowed()).await.is_err());
        assert!(remove(&files, receipt.clone(), allowed()).await?);
        assert!(!remove(&files, receipt, allowed()).await?);
        assert!(files.disk.data.as_ref().unwrap().snapshot().1 < used);
        Ok(())
    }

    #[tokio::test]
    async fn admission_empty_files_and_cancelled_writers_release_resources() -> Result<()> {
        let (_directory, _instance, _budget, files) = fixture("128KiB").await?;
        let too_large = header(&files, 128 * 1024);
        assert!(
            write(
                &files,
                too_large.clone(),
                input(Bytes::from(vec![1; 128 * 1024]), true),
                allowed()
            )
            .await
            .is_err()
        );
        assert!(!path(&files, &too_large)?.exists());
        assert_eq!(files.disk.data.as_ref().unwrap().snapshot().2, 0);
        let planned = header(&files, 0);
        let receipt = write(&files, planned, input(Bytes::new(), true), allowed()).await?;
        assert_eq!(receipt.header.file_bytes(), 432);
        assert!(bytes(&files, &receipt, 0, 0).await?.is_empty());
        assert!(
            read(&files, receipt.clone(), 0, 1, allowed())
                .await
                .is_err()
        );
        remove(&files, receipt, allowed()).await?;
        let planned = header(&files, 32 * 1024);
        let destination = path(&files, &planned)?;
        let (sender, receiver) = mpsc::channel(2);
        let files = Arc::new(files);
        let writer_files = files.clone();
        let available = files.disk.io.available_permits();
        let writer =
            tokio::spawn(async move { write(&writer_files, planned, receiver, allowed()).await });
        sender.send(Input::Data(Bytes::from(vec![3; 1024]))).await?;
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while std::fs::metadata(temporary(&destination))
                .map_or(true, |m| m.len() < (HEADER_SIZE + 1024) as u64)
                || files.disk.io.available_permits() != available
            {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        writer.abort();
        drop(sender);
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while files.disk.io.available_permits() != available
                || files.disk.data.as_ref().unwrap().snapshot().2 != 0
            {
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
        })
        .await?;
        assert!(files.disk.pending.lock().unwrap().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn network_backpressure_does_not_hold_disk_capacity() -> Result<()> {
        let (_directory, _, _, files) = fixture("8MiB").await?;
        let files = Arc::new(files);
        let data = Bytes::from(vec![7; UNIT * 8]);
        let planned = header(&files, data.len() as u64);
        let receipt = write(
            &files,
            planned.clone(),
            input(data.clone(), true),
            allowed(),
        )
        .await?;
        let mut stalled = read(&files, receipt.clone(), 0, data.len() as u64, allowed()).await?;
        assert!(stalled.recv().await.unwrap().is_ok());
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while stalled.len() != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            inspect(&files, planned.clone(), Inspection::Stat, None, allowed()),
        )
        .await;
        drop(stalled);
        assert_eq!(result??, State::Complete(receipt.clone()));

        let upload = header(&files, 4 * UNIT as u64);
        let destination = path(&files, &upload)?;
        let (sender, receiver) = mpsc::channel(2);
        let writer_files = files.clone();
        let writer =
            tokio::spawn(async move { write(&writer_files, upload, receiver, allowed()).await });
        sender.send(Input::Data(Bytes::from(vec![2; UNIT]))).await?;
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while std::fs::metadata(temporary(&destination))
                .map_or(true, |m| m.len() < (HEADER_SIZE + UNIT) as u64)
            {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            inspect(&files, planned, Inspection::Stat, None, allowed()),
        )
        .await;
        drop(sender);
        assert!(writer.await?.is_err());
        assert_eq!(result??, State::Complete(receipt));
        Ok(())
    }

    #[tokio::test]
    async fn expired_backpressure_releases_the_actual_file_work() -> Result<()> {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let (_directory, _, _, files) = fixture("8MiB").await?;
        let files = Arc::new(files);
        let data = Bytes::from(vec![7; UNIT * 8]);
        let receipt = write(
            &files,
            header(&files, data.len() as u64),
            input(data.clone(), true),
            allowed(),
        )
        .await?;
        let active = Arc::new(AtomicBool::new(true));
        let running = active.clone();
        let checks = Arc::new(AtomicUsize::new(0));
        let observed = checks.clone();
        let check: Check = Arc::new(move || {
            ensure!(
                running.load(Ordering::Acquire),
                "expired test authorization"
            );
            observed.fetch_add(1, Ordering::Release);
            Ok(())
        });
        let stalled = read(&files, receipt, 0, data.len() as u64, check.clone()).await?;
        // Expire after the third send has checked its authorization against a full queue.
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while stalled.len() != 2 || checks.load(Ordering::Acquire) < 11 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        active.store(false, Ordering::Release);
        let stopped = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while Arc::strong_count(&check) != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        drop(stalled);
        stopped?;

        checks.store(0, Ordering::Release);
        active.store(true, Ordering::Release);
        let planned = header(&files, UNIT as u64);
        let destination = temporary(&path(&files, &planned)?);
        let (sender, receiver) = mpsc::channel(2);
        let writing = files.clone();
        let mut writer =
            tokio::spawn(async move { write(&writing, planned, receiver, check).await });
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while !destination.exists() || checks.load(Ordering::Acquire) < 5 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        active.store(false, Ordering::Release);
        let stopped = tokio::time::timeout(std::time::Duration::from_secs(2), &mut writer).await;
        drop(sender);
        assert!(stopped??.is_err());
        assert!(files.disk.pending.lock().unwrap().is_empty());
        assert_eq!(files.disk.data.as_ref().unwrap().snapshot().2, 0);
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn expired_io_wait_does_not_hold_request_capacity() -> Result<()> {
        use std::sync::atomic::{AtomicBool, Ordering};
        let (_directory, _, _, files) = fixture("8MiB").await?;
        let files = Arc::new(files);
        let receipt = write(
            &files,
            header(&files, 3),
            input(Bytes::from_static(b"abc"), true),
            allowed(),
        )
        .await?;
        let gate = files.disk.io.clone();
        let quota = gate.available_permits() as u32;
        let held = gate.clone().acquire_many_owned(quota).await?;
        let active = Arc::new(AtomicBool::new(true));
        let checked = Arc::new(AtomicBool::new(false));
        let current = active.clone();
        let observed = checked.clone();
        let check: Check = Arc::new(move || {
            observed.store(true, Ordering::Release);
            ensure!(
                current.load(Ordering::Acquire),
                "expired test authorization"
            );
            Ok(())
        });
        let reader = files.clone();
        let mut waiting = tokio::spawn(async move { read(&reader, receipt, 0, 3, check).await });
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while !checked.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        active.store(false, Ordering::Release);
        let stopped = tokio::time::timeout(std::time::Duration::from_secs(2), &mut waiting).await;
        assert_eq!(gate.available_permits(), 0);
        drop(held);
        assert!(stopped??.is_err());
        assert_eq!(gate.available_permits(), quota as usize);
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn fragment_directories_cannot_redirect_io_outside_media() -> Result<()> {
        let (directory, _, _, files) = fixture("8MiB").await?;
        let outside = tempfile::tempdir()?;
        std::os::unix::fs::symlink(outside.path(), directory.path().join("blocks"))?;
        let planned = header(&files, 3);
        assert!(
            write(
                &files,
                planned.clone(),
                input(Bytes::from_static(b"abc"), true),
                allowed()
            )
            .await
            .is_err()
        );
        assert!(
            inspect(&files, planned, Inspection::Stat, None, allowed())
                .await
                .is_err()
        );
        assert_eq!(std::fs::read_dir(outside.path())?.count(), 0);
        Ok(())
    }
}
