use super::queries::{
    RAW_RANGE_COLUMNS,
    storage_cluster::Tx,
    transfer::{Db, WIDE_INTEGER},
};
use crate::model::{Error, Id, raw::RawRange};
use anyhow::{Context, Result, ensure};
use sqlx::QueryBuilder;
use uuid::Uuid;

#[derive(sqlx::FromRow)]
struct Window {
    source_at: i64,
    source_length: i64,
    start_at: i64,
}

impl Window {
    fn intersect(
        &self,
        position: i64,
        size: i64,
        cursor: i64,
        at: i64,
        length: i64,
        within: i64,
    ) -> Result<(i64, i64)> {
        let source_end = self
            .source_at
            .checked_add(self.source_length)
            .context("source offset overflow")?;
        ensure!(
            self.source_at >= 0
                && source_end <= size
                && self.source_length > 0
                && self.start_at >= 0,
            Error::SourceUnavailable
        );
        let skip = (position - self.source_at).max(0);
        let first = at.max(
            self.start_at
                .checked_add(skip)
                .context("transfer offset overflow")?,
        );
        let last = at
            .checked_add(length)
            .context("transfer offset overflow")?
            .min(
                self.start_at
                    .checked_add(self.source_length)
                    .context("transfer offset overflow")?,
            );
        ensure!(
            last > first && self.source_at.checked_add(first - self.start_at) == Some(cursor),
            Error::SourceUnavailable
        );
        Ok((
            last - first,
            within
                .checked_add(first - at)
                .context("transfer offset overflow")?,
        ))
    }
}

#[derive(sqlx::FromRow)]
struct ChunkPiece {
    #[sqlx(flatten)]
    window: Window,
    offset_bytes: i64,
    length: i32,
    chunk_id: Id,
    source_offset: i32,
}

#[derive(sqlx::FromRow)]
struct RawPiece {
    #[sqlx(flatten)]
    window: Window,
    #[sqlx(flatten)]
    range: RawRange,
}

fn page(
    task: Uuid,
    source: Id,
    raw: bool,
    target_raw: bool,
    position: i64,
    size: i64,
) -> QueryBuilder<Db> {
    let (source_table, source_id) = if raw {
        ("raw_ranges", "source_id")
    } else {
        ("extents", "chunk_id")
    };
    let target_table = if target_raw { "raw_ranges" } else { "extents" };
    let mut q = QueryBuilder::new(
        "WITH source_page AS (SELECT e.offset_bytes AS source_at,CAST(e.length AS ",
    );
    q.push(WIDE_INTEGER)
        .push(") AS source_length,CAST(e.source_offset AS ")
        .push(WIDE_INTEGER)
        .push(") AS source_offset,e.")
        .push(source_id)
        .push(" AS piece FROM ")
        .push(source_table)
        .push(" e WHERE e.stream_id=")
        .push_bind(source)
        .push(" AND e.offset_bytes>=COALESCE((SELECT MAX(p.offset_bytes) FROM ")
        .push(source_table)
        .push(" p WHERE p.stream_id=")
        .push_bind(source)
        .push(" AND p.offset_bytes<=")
        .push_bind(position)
        .push("),")
        .push_bind(position)
        .push(") AND e.offset_bytes<")
        .push_bind(size);
    if !raw {
        q.push(" AND e.chunk_id IS NOT NULL AND e.fragment_id IS NULL");
    }
    q.push(" ORDER BY e.offset_bytes LIMIT 128), ");
    if raw {
        q.push("pieces AS (SELECT s.*,u.candidate AS unit,s.source_offset AS start_at FROM source_page s JOIN transfer_sources u ON u.task_id=")
            .push_bind(task).push(" AND u.source_type='raw' AND u.source_id=s.piece");
    } else {
        q.push("pieces AS (SELECT s.*,u.candidate AS unit,m.decoded_offset+s.source_offset AS start_at FROM source_page s JOIN transfer_members m ON m.source_chunk=s.piece AND m.task_id=")
            .push_bind(task).push(" JOIN transfer_sources u ON u.id=m.unit_id");
    }
    q.push(" WHERE u.state='ready' AND u.candidate IS NOT NULL), windows_ AS (SELECT p.*,start_at + CASE WHEN source_at<")
        .push_bind(position).push(" THEN ").push_bind(position).push("-source_at ELSE 0 END AS lo,start_at+source_length AS hi FROM pieces p) SELECT w.source_at,w.source_length,w.start_at,");
    q.push(if target_raw { RAW_RANGE_COLUMNS } else { "e.offset_bytes,e.length,e.chunk_id,e.source_offset" })
        .push(" FROM windows_ w JOIN ").push(target_table).push(" e ON e.stream_id=w.unit AND e.offset_bytes>=COALESCE((SELECT MAX(z.offset_bytes) FROM ")
        .push(target_table).push(" z WHERE z.stream_id=w.unit AND z.offset_bytes<=w.lo),w.lo) AND e.offset_bytes<w.hi AND e.offset_bytes+e.length>w.lo");
    // Bound each input window before the outer sort, including raw input spanning many small extents.
    q.push(" AND e.offset_bytes<=COALESCE((SELECT z.offset_bytes FROM ").push(target_table)
        .push(" z WHERE z.stream_id=w.unit AND z.offset_bytes>w.lo AND z.offset_bytes<w.hi ORDER BY z.offset_bytes LIMIT 1 OFFSET 127),w.hi)");
    if target_raw {
        q.push(" JOIN raw_sources r ON r.id=e.source_id");
    } else {
        q.push(" WHERE e.chunk_id IS NOT NULL AND e.fragment_id IS NULL");
    }
    q.push(" ORDER BY w.source_at,e.offset_bytes LIMIT 128");
    q
}

pub(super) async fn chunks(
    db: &mut Tx<'_>,
    task: Uuid,
    source: Id,
    raw: bool,
    position: i64,
    size: i64,
) -> Result<(i64, Vec<(i64, i32, Id, i32)>)> {
    let mut query = page(task, source, raw, false, position, size);
    let mut end = position;
    let mut output = Vec::new();
    for row in query
        .build_query_as::<ChunkPiece>()
        .fetch_all(&mut **db)
        .await?
    {
        let (length, within) = row.window.intersect(
            position,
            size,
            end,
            row.offset_bytes,
            i64::from(row.length),
            i64::from(row.source_offset),
        )?;
        output.push((end, length.try_into()?, row.chunk_id, within.try_into()?));
        end += length;
    }
    ensure!(end > position && end <= size, Error::SourceUnavailable);
    Ok((end, output))
}

pub(super) async fn raw(
    db: &mut Tx<'_>,
    task: Uuid,
    source: Id,
    raw: bool,
    position: i64,
    size: i64,
    storage: Uuid,
) -> Result<(i64, Vec<(i64, i64, Id, i64)>)> {
    let mut query = page(task, source, raw, true, position, size);
    let mut end = position;
    let mut output = Vec::new();
    for row in query
        .build_query_as::<RawPiece>()
        .fetch_all(&mut **db)
        .await?
    {
        let r = row.range;
        r.validate()?;
        ensure!(r.source.home_storage() == storage, Error::SourceUnavailable);
        let (length, within) = row.window.intersect(
            position,
            size,
            end,
            r.offset_bytes,
            r.length,
            r.source_offset,
        )?;
        output.push((end, length, r.source.id, within));
        end += length;
    }
    ensure!(end > position && end <= size, Error::SourceUnavailable);
    Ok((end, output))
}
