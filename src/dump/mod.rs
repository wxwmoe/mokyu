mod body;
mod chunk_cache;
mod export;
mod multipart;
mod native;
mod origin;
mod output;
mod progress;
mod resume;
mod selection;
mod sources;
mod verify;

use self::origin::{Backend, Location, setting};
use crate::storage::journal::{catalog::Catalog, local::Local, source::Cut};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
};
use uuid::Uuid;

#[derive(clap::Args)]
#[command(
    after_help = "Examples:\n  mokyu dump ls mokyu://media/photos/\n  mokyu dump mokyu://media/photos/ s3://backup/mokyu/ --preview\n\nSet MOKYU_DUMP_SOURCE and MOKYU_DUMP_DEPLOYMENT_KEY (or its _FILE variant) to build the catalog. MOKYU_DUMP_DB defaults to ./metadata.db."
)]
pub(crate) struct Args {
    /// Show ten sample mappings and the full totals. May appear before or after the paths.
    #[arg(long)]
    preview: bool,
    /// ls [mokyu://BUCKET/PREFIX/] or mokyu://BUCKET/KEY TARGET.
    #[arg(value_name="OPERAND",num_args=0..=2)]
    operands: Vec<String>,
}

#[derive(Deserialize, Serialize, PartialEq, Debug)]
struct Identity {
    location: Location,
    deployment: Uuid,
    storage: Uuid,
    journal: Uuid,
    cut: Cut,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native: Option<native::Fixed>,
}

fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

fn existing(path: &Path) -> Result<Option<(Connection, Identity)>> {
    match fs::symlink_metadata(path) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Ok(m) => ensure!(
            m.file_type().is_file(),
            "MOKYU_DUMP_DB must name a regular file"
        ),
        Err(e) => return Err(e.into()),
    }
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    db.execute_batch("PRAGMA trusted_schema=OFF; PRAGMA query_only=ON;")?;
    let version: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    let app: i64 = db.query_row("PRAGMA application_id", [], |r| r.get(0))?;
    ensure!(
        version == 1 && app == 1296778320,
        "unrecognized MOKYU_DUMP_DB"
    );
    let check: String = db.query_row("PRAGMA quick_check(1)", [], |r| r.get(0))?;
    ensure!(check == "ok", "damaged MOKYU_DUMP_DB");
    let bytes: Vec<u8> = db.query_row("SELECT value FROM identity", [], |r| r.get(0))?;
    let origin: Identity =
        serde_json::from_slice(&bytes).context("invalid dump catalog identity")?;
    if let Some(uri) = setting("MOKYU_DUMP_SOURCE")? {
        if let Some(fixed) = &origin.native {
            if Location::normalize(&uri)? != origin.location.uri || Path::new(&uri).is_file() {
                fixed.check(&sources::Sources::read(Path::new(&uri))?)?;
            }
        } else {
            ensure!(
                Location::normalize(&uri)? == origin.location.uri,
                "MOKYU_DUMP_SOURCE differs from the catalog; select a new MOKYU_DUMP_DB"
            );
        }
    }
    for (name, expected) in [
        ("MOKYU_DUMP_SOURCE_ENDPOINT", &origin.location.endpoint),
        ("MOKYU_DUMP_SOURCE_REGION", &origin.location.region),
    ] {
        if expected.is_some()
            && let Some(value) = setting(name)?
        {
            ensure!(
                Some(&value) == expected.as_ref(),
                "{name} differs from the catalog"
            );
        }
    }
    Ok(Some((db, origin)))
}

async fn database(path: &Path) -> Result<(Connection, Identity)> {
    if let Some(ready) = existing(path)? {
        return Ok(ready);
    }
    let uri = setting("MOKYU_DUMP_SOURCE")?
        .context("set MOKYU_DUMP_SOURCE to build the missing metadata catalog")?;
    let budget = crate::config::bytes(
        &setting("MOKYU_DUMP_MEMORY_LIMIT")?.unwrap_or_else(|| "256MiB".into()),
    )
    .context("invalid MOKYU_DUMP_MEMORY_LIMIT")?;
    ensure!(
        budget >= 64 * 1024 * 1024,
        "MOKYU_DUMP_MEMORY_LIMIT must allow at least 64MiB for journal replay"
    );
    eprintln!("Building metadata catalog from the published journal...");
    let dir = parent(path)
        .canonicalize()
        .context("missing MOKYU_DUMP_DB parent directory")?;
    let manifest = !uri.starts_with("s3://") && Path::new(&uri).is_file();
    if manifest {
        native::guard(&sources::Sources::read(Path::new(&uri))?, &dir)?;
    } else if !uri.starts_with("s3://") {
        ensure!(
            !dir.starts_with(fs::canonicalize(&uri)?),
            "MOKYU_DUMP_DB must be outside the read-only source"
        );
    }
    let staging = path.with_added_extension("scan");
    let scan_lock = manifest.then(|| native::lock_scan(&staging)).transpose()?;
    let file = tempfile::Builder::new()
        .prefix(".mokyu-catalog-")
        .tempfile_in(&dir)?;
    let mut catalog = Catalog::new(Connection::open(file.path())?);
    catalog.db.execute_batch("PRAGMA trusted_schema=OFF; PRAGMA synchronous=FULL; PRAGMA temp_store=FILE; PRAGMA cache_size=-2048; PRAGMA temp.cache_size=-2048; BEGIN IMMEDIATE;")?;
    catalog.db.execute_batch(Catalog::SCHEMA)?;
    let (backend, cut, native) = if manifest {
        native::build(&uri, &staging, &dir, &mut catalog).await?
    } else {
        let backend = Backend::open(&uri, None).await?;
        if let Some(root) = &backend.source.connection.path {
            ensure!(
                !dir.starts_with(fs::canonicalize(root)?),
                "MOKYU_DUMP_DB must be outside the read-only source"
            );
        }
        let local = Local::new(&backend.source.connection)?;
        let _guard = match &local {
            Some(l) => Some(l.lock(false).await?),
            None => None,
        };
        backend.verify().await?;
        let cut = backend
            .source
            .walk(&*backend.store, None, None, local.as_ref(), &mut catalog)
            .await?;
        backend.verify().await?;
        (backend, cut, None)
    };
    ensure!(
        cut.point.sequence != 0 || cut.checkpoint.is_some(),
        "metadata journal has no published recovery point"
    );
    let identity = Identity {
        location: backend.location,
        deployment: backend.deployment,
        storage: backend.source.connection.id,
        journal: backend.source.journal.journal_id,
        cut,
        native,
    };
    catalog.db.execute(
        "INSERT INTO identity VALUES(?)",
        [serde_json::to_vec(&identity)?],
    )?;
    catalog.db.execute_batch("COMMIT")?;
    catalog.db.close().map_err(|(_, e)| e)?;
    file.as_file().sync_all()?;
    match file.persist_noclobber(path) {
        Ok(_) => fs::File::open(&dir)?.sync_all()?,
        Err(e) if e.error.kind() == ErrorKind::AlreadyExists => (),
        Err(e) => return Err(e.error.into()),
    }
    let (db, actual) = existing(path)?.context("published metadata catalog disappeared")?;
    ensure!(
        actual.location == identity.location
            && actual.deployment == identity.deployment
            && actual.storage == identity.storage
            && actual.journal == identity.journal
            && actual.native == identity.native,
        "concurrent catalog build used a different source"
    );
    if let Some(_lock) = scan_lock {
        if let Err(e) = fs::remove_file(&staging) {
            eprintln!("Could not remove completed scan {}: {e}", staging.display());
        }
    }
    eprintln!(
        "Metadata catalog ready at sequence {}",
        actual.cut.point.sequence
    );
    Ok((db, actual))
}

pub(crate) async fn run(args: Args) -> Result<()> {
    use selection::{Selection, Target};
    if args.operands.is_empty() && !args.preview {
        println!(
            "Usage: mokyu dump ls [mokyu://BUCKET/PREFIX/]\n       mokyu dump [--preview] mokyu://BUCKET/KEY TARGET"
        );
        return Ok(());
    }
    let (logical, dest) = match args.operands.as_slice() {
        [ls] if ls == "ls" && !args.preview => (None, None),
        [ls, uri] if ls == "ls" && !args.preview => (Some(uri), None),
        [uri, target] if uri.starts_with("mokyu://") => (Some(uri), Some(target)),
        _ => anyhow::bail!(
            "expected ls [mokyu://BUCKET/PREFIX/] or [--preview] mokyu://BUCKET/KEY TARGET"
        ),
    };
    let path = PathBuf::from(setting("MOKYU_DUMP_DB")?.unwrap_or_else(|| "./metadata.db".into()));
    let (db, identity) = database(&path).await?;
    let Some(uri) = logical else {
        let mut stmt = db.prepare("SELECT name FROM buckets ORDER BY name")?;
        for name in stmt.query_map([], |r| r.get::<_, String>(0))? {
            println!("{}", name?);
        }
        return Ok(());
    };
    let selection = Selection::parse(&db, uri)?;
    let Some(dest) = dest else {
        return selection.list(&db, std::io::stdout().lock());
    };
    let target = Target::parse(dest, &selection)?;
    if args.preview {
        return selection::preview(&db, &identity, &path, &selection, &target);
    }
    drop(db);
    export::run(&path, &identity, selection, target).await
}
