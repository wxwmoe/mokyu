use super::{Identity, origin::physical};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use std::{
    io::Write,
    path::{Component, Path, PathBuf},
};
use uuid::Uuid;

pub(super) struct Selection {
    pub bucket: Uuid,
    pub generation: i64,
    pub name: String,
    pub prefix: String,
    pub recursive: bool,
}
pub(super) enum Target {
    Local(PathBuf),
    S3 { bucket: String, key: String },
}
pub(super) struct Item {
    pub key: String,
    pub size: i64,
    pub seq: i64,
}
const QUERY: &str = "SELECT key,size,seq FROM objects WHERE bucket=?1 AND generation=?2 AND key>=coalesce(?6,?3) AND (?4 IS NULL OR key<?4) AND (?5 OR key=?3) AND (?6 IS NULL OR key>?6) ORDER BY key LIMIT ?7";
const PAGE_SIZE: i64 = 128;

impl Selection {
    pub fn parse(db: &Connection, uri: &str) -> Result<Self> {
        let value = uri
            .strip_prefix("mokyu://")
            .context("source must be a mokyu:// URI")?;
        let (name, prefix) = value.split_once('/').unwrap_or((value, ""));
        ensure!(
            s3s::path::check_bucket_name(name) && prefix.len() <= 1024 && !prefix.contains('\0'),
            "invalid logical source"
        );
        let (bucket, generation) = db
            .query_row(
                "SELECT id,generation FROM buckets WHERE name=? AND visible=1",
                [name],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
            .with_context(|| format!("bucket {name} has no recovery point"))?;
        Ok(Self {
            bucket,
            generation,
            name: name.into(),
            prefix: prefix.into(),
            recursive: prefix.is_empty() || prefix.ends_with('/'),
        })
    }
    pub fn page(&self, db: &Connection, after: Option<&str>, limit: i64) -> Result<Vec<Item>> {
        let upper = self.prefix.strip_suffix('/').map(|p| format!("{p}0"));
        let mut stmt = db.prepare_cached(QUERY)?;
        Ok(stmt
            .query_map(
                params![
                    self.bucket,
                    self.generation,
                    self.prefix,
                    upper,
                    self.recursive,
                    after,
                    limit
                ],
                |r| {
                    Ok(Item {
                        key: r.get(0)?,
                        size: r.get(1)?,
                        seq: r.get(2)?,
                    })
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?)
    }
    pub fn visit(
        &self,
        db: &Connection,
        mut handle: impl FnMut(Item) -> Result<()>,
    ) -> Result<(u64, u64)> {
        let mut after = None;
        let mut n = 0u64;
        let mut bytes = 0u64;
        loop {
            let page = self.page(db, after.as_deref(), PAGE_SIZE)?;
            let Some(last) = page.last() else { break };
            after = Some(last.key.clone());
            for item in page {
                bytes = bytes
                    .checked_add(u64::try_from(item.size)?)
                    .context("logical byte count overflow")?;
                n += 1;
                handle(item)?;
            }
        }
        ensure!(
            self.recursive || n == 1,
            "object mokyu://{}/{} was not found",
            self.name,
            self.prefix
        );
        Ok((n, bytes))
    }
    pub fn list(&self, db: &Connection, mut out: impl Write) -> Result<()> {
        if !self.recursive {
            self.visit(db, |item| {
                writeln!(out, "{}\t{} B", item.key.escape_debug(), item.size)?;
                Ok(())
            })?;
            return Ok(());
        }
        let mut stmt = db.prepare(
            "SELECT key,size FROM objects WHERE bucket=?1 AND generation=?2 AND key>=?3 ORDER BY key",
        )?;
        let mut lower = self.prefix.clone();
        let mut previous = String::new();
        let mut children = 0;
        loop {
            let mut rows = stmt.query(params![self.bucket, self.generation, lower])?;
            loop {
                let Some(row) = rows.next()? else {
                    return Ok(());
                };
                let key = row.get_ref(0)?.as_str()?;
                let Some(relative) = key.strip_prefix(&self.prefix) else {
                    return Ok(());
                };
                if let Some(i) = relative.find('/') {
                    let dir = &relative[..=i];
                    if previous == dir {
                        children += 1;
                        // Keep scanning small sibling directories without restarting the query.
                        if children < PAGE_SIZE {
                            continue;
                        }
                        // In binary key order, replacing the final '/' with '0' skips its subtree.
                        lower.truncate(self.prefix.len());
                        lower.push_str(&relative[..i]);
                        lower.push('0');
                        break;
                    }
                    writeln!(out, "{}", dir.escape_debug())?;
                    previous.clear();
                    previous.push_str(dir);
                    children = 1;
                } else {
                    let size = u64::try_from(row.get::<_, i64>(1)?)?;
                    writeln!(out, "{}\t{} B", relative.escape_debug(), size)?;
                }
            }
        }
    }
    pub fn check_collision(&self, db: &Connection, key: &str, checked: &mut String) -> Result<()> {
        if !self.recursive {
            return Ok(());
        }
        let relative = key
            .strip_prefix(&self.prefix)
            .context("invalid selection")?;
        let Some(last) = relative.rfind('/') else {
            return Ok(());
        };
        let directory = &relative[..=last];
        if !checked.starts_with(directory) {
            let mut stmt = db.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM objects WHERE bucket=? AND generation=? AND key=?)",
            )?;
            for (i, _) in directory.match_indices('/') {
                if checked.starts_with(&directory[..=i]) {
                    continue;
                }
                let parent = &key[..self.prefix.len() + i];
                ensure!(
                    !stmt.query_row(params![self.bucket, self.generation, parent], |r| r
                        .get::<_, bool>(0))?,
                    "local file and directory collide at {parent}"
                );
            }
            checked.clear();
            checked.push_str(directory);
        }
        Ok(())
    }
}

pub(super) fn absolute(path: &Path) -> Result<PathBuf> {
    let mut result = PathBuf::new();
    for c in std::path::absolute(path)?.components() {
        match c {
            Component::ParentDir => {
                ensure!(result.pop(), "path escapes its root");
            }
            Component::CurDir => (),
            _ => result.push(c.as_os_str()),
        }
    }
    Ok(result)
}
impl Target {
    pub fn parse(value: &str, selection: &Selection) -> Result<Self> {
        if value.starts_with("s3://") {
            let (bucket, key) = physical(value)?;
            ensure!(
                !key.contains('\0') && key.len() <= 1024,
                "invalid S3 target key"
            );
            if !selection.recursive {
                ensure!(
                    !key.is_empty() && !key.ends_with('/'),
                    "provide an exact S3 target key"
                );
            }
            Ok(Self::S3 {
                bucket: bucket.into(),
                key: key.into(),
            })
        } else {
            ensure!(
                !value.is_empty() && !value.contains("://"),
                "target must be a local path or s3:// URI"
            );
            Ok(Self::Local(value.into()))
        }
    }
    pub fn mapped(&self, selection: &Selection, key: &str) -> Result<String> {
        let relative = if selection.recursive {
            key.strip_prefix(&selection.prefix)
                .context("invalid source prefix")?
        } else {
            ""
        };
        match self {
            Self::Local(root) => {
                let mut path = root.clone();
                if selection.recursive {
                    for part in relative.split('/') {
                        ensure!(
                            !part.is_empty()
                                && part != "."
                                && part != ".."
                                && !part.contains(['\\', '\0'])
                                && Path::new(part).components().count() == 1,
                            "object {key:?} cannot be represented by a local file"
                        );
                        path.push(part);
                    }
                }
                Ok(path.to_str().context("target path must be UTF-8")?.into())
            }
            Self::S3 {
                bucket,
                key: prefix,
            } => {
                let path = if !selection.recursive {
                    prefix.clone()
                } else if prefix.is_empty() {
                    relative.into()
                } else {
                    format!("{}/{relative}", prefix.trim_end_matches('/'))
                };
                ensure!(
                    !path.is_empty() && path.len() <= 1024,
                    "invalid mapped S3 target key"
                );
                Ok(format!("s3://{bucket}/{path}"))
            }
        }
    }
    pub fn protect_local(&self, mapped: &str, source: &Identity, db_path: &Path) -> Result<()> {
        if matches!(self, Self::Local(_)) {
            let path = absolute(Path::new(mapped))?;
            if source.location.endpoint.is_none() {
                ensure!(
                    !path.starts_with(&source.location.uri),
                    "target overlaps the read-only source"
                );
            }
            if let Some(token) = path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|s| s.strip_prefix(".mokyu-dump-"))
                .and_then(|s| s.strip_suffix(".part"))
            {
                ensure!(
                    token.len() != 32 || Uuid::parse_str(token).is_err(),
                    "target uses a reserved dump temporary filename"
                );
            }
            let db = absolute(db_path)?;
            for suffix in [
                "",
                "-wal",
                "-shm",
                "-journal",
                ".scan",
                ".scan-wal",
                ".scan-shm",
                ".scan-journal",
            ] {
                let mut reserved = db.as_os_str().to_owned();
                reserved.push(suffix);
                ensure!(
                    !path.starts_with(Path::new(&reserved)),
                    "target overlaps MOKYU_DUMP_DB"
                );
            }
        }
        Ok(())
    }
}
pub(super) fn preview(
    db: &Connection,
    identity: &Identity,
    db_path: &Path,
    sel: &Selection,
    target: &Target,
) -> Result<()> {
    let mut sample = Vec::new();
    let mut checked = String::new();
    let (count, bytes) = sel.visit(db, |item| {
        let out = target.mapped(sel, &item.key)?;
        if matches!(target, Target::Local(_)) {
            sel.check_collision(db, &item.key, &mut checked)?;
            target.protect_local(&out, identity, db_path)?;
        }
        if sample.len() < 10 {
            sample.push(format!(
                "mokyu://{}/{} -> {}  {} B",
                sel.name,
                item.key.escape_debug(),
                out.escape_debug(),
                item.size
            ));
        }
        Ok(())
    })?;
    for line in sample {
        println!("{line}");
    }
    println!("{count} objects, {bytes} B total");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_directories_preserve_collision_checks() -> Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch(crate::storage::journal::catalog::Catalog::SCHEMA)?;
        let bucket = Uuid::new_v4();
        db.execute("INSERT INTO buckets VALUES(?,1,'media',3,0,1)", [bucket])?;
        db.execute(
            "INSERT INTO objects VALUES(?,1,'photos/ab',1,0,NULL)",
            [bucket],
        )?;
        let selection = Selection::parse(&db, "mokyu://media/photos/")?;
        let mut checked = String::new();
        for key in [
            "photos/a/sub/1",
            "photos/a/sub/2",
            "photos/a/other/3",
            "photos/ab-1",
        ] {
            selection.check_collision(&db, key, &mut checked)?;
        }
        assert!(
            selection
                .check_collision(&db, "photos/ab/file", &mut checked)
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn list_distinguishes_exact_keys_from_prefixes() -> Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch(crate::storage::journal::catalog::Catalog::SCHEMA)?;
        let bucket = Uuid::new_v4();
        db.execute("INSERT INTO buckets VALUES(?,1,'media',3,0,1)", [bucket])?;
        for (seq, key) in (1_i64..).zip([
            "photos/a",
            "photos/sub/b",
            "photos/sub/c",
            "photos/sub0",
            "photos/\u{732b}/a",
            "photos/\u{732b}/b",
            "photos/\u{732b}0",
            "photos0",
        ]) {
            db.execute(
                "INSERT INTO objects VALUES(?,1,?,?,4,NULL)",
                params![bucket, key, seq],
            )?;
        }
        for n in 0..PAGE_SIZE + 2 {
            db.execute(
                "INSERT INTO objects VALUES(?,1,?,?,4,NULL)",
                params![bucket, format!("photos/sub/child-{n}"), n + 10],
            )?;
        }
        for (uri, expected) in [
            ("mokyu://media/photos/sub/b", "photos/sub/b\t4 B\n"),
            (
                "mokyu://media/photos/",
                "a\t4 B\nsub/\nsub0\t4 B\n\u{732b}/\n\u{732b}0\t4 B\n",
            ),
            ("mokyu://media/", "photos/\nphotos0\t4 B\n"),
            ("mokyu://media/empty/", ""),
        ] {
            let mut output = Vec::new();
            Selection::parse(&db, uri)?.list(&db, &mut output)?;
            assert_eq!(output, expected.as_bytes());
        }
        Ok(())
    }
}
