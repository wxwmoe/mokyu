use super::queries::{
    storage_cluster::Tx,
    transfer::{self as q, Db},
};
use crate::{
    content::{codec::Chunk, pack::Pack},
    model::{Error, Id, transfer::Input},
};
use anyhow::{Result, ensure};
use sqlx::{QueryBuilder, types::Json};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

fn ids(query: &mut QueryBuilder<Db>, values: impl IntoIterator<Item = Id>) {
    query.push("(");
    let mut list = query.separated(",");
    for id in values {
        list.push_bind(id);
    }
    list.push_unseparated(")");
}

#[derive(sqlx::FromRow)]
struct Unit {
    id: Id,
    source_id: Id,
    source_type: String,
    state: String,
    unfrozen: bool,
}

async fn units(
    db: &mut Tx<'_>,
    task: Uuid,
    keys: &BTreeMap<(&str, Id), Vec<Id>>,
) -> Result<Vec<Unit>> {
    let mut query = QueryBuilder::<Db>::new(
        "SELECT u.id,u.source_id,u.source_type,u.state,u.input IS NULL AS unfrozen FROM transfer_sources u WHERE u.task_id=",
    );
    query
        .push_bind(task)
        .push(" AND (u.source_type,u.source_id) IN (");
    for (index, &(kind, source)) in keys.keys().enumerate() {
        if index > 0 {
            query.push(",");
        }
        query
            .push("(")
            .push_bind(kind)
            .push(",")
            .push_bind(source)
            .push(")");
    }
    query.push(") AND NOT EXISTS (SELECT 1 FROM transfer_sources n WHERE n.task_id=u.task_id AND n.source_type=u.source_type AND n.source_id=u.source_id AND n.batch_no>u.batch_no)");
    let rows = query.build_query_as().fetch_all(&mut **db).await?;
    ensure!(rows.len() == keys.len(), Error::SourceUnavailable);
    Ok(rows)
}

pub(super) async fn capture(
    db: &mut Tx<'_>,
    task: Uuid,
    storage: Uuid,
    chunks: &[(Id, Option<Id>)],
) -> Result<()> {
    if chunks.is_empty() {
        return Ok(());
    }
    let mut remaining: BTreeMap<_, _> = chunks.iter().copied().collect();
    let mut seen =
        QueryBuilder::<Db>::new("SELECT source_chunk FROM transfer_members WHERE task_id=");
    seen.push_bind(task).push(" AND source_chunk IN ");
    ids(&mut seen, remaining.keys().copied());
    for id in seen.build_query_scalar::<Id>().fetch_all(&mut **db).await? {
        remaining.remove(&id);
    }
    if remaining.is_empty() {
        return Ok(());
    }
    let mut groups = BTreeMap::<_, Vec<Id>>::new();
    for (chunk, pack) in remaining {
        groups
            .entry(pack.map_or(("chunk", chunk), |id| ("pack", id)))
            .or_default()
            .push(chunk);
    }
    let mut selected = units(db, task, &groups).await?;
    let sealed: Vec<_> = selected
        .iter()
        .filter(|u| u.state == "ready" && u.source_type == "pack")
        .map(|u| u.id)
        .collect();
    if !sealed.is_empty() {
        let mut next = QueryBuilder::<Db>::new(
            "INSERT INTO transfer_sources(task_id,source_type,source_id,batch_no) SELECT task_id,source_type,source_id,batch_no+1 FROM transfer_sources WHERE state='ready' AND source_type='pack' AND id IN ",
        );
        ids(&mut next, sealed.iter().copied());
        ensure!(
            next.build().execute(&mut **db).await?.rows_affected() == sealed.len() as u64,
            Error::OperationAborted
        );
        selected = units(db, task, &groups).await?;
    }
    let mut standalone = BTreeSet::new();
    let mut packs = BTreeSet::new();
    let mut members = BTreeMap::new();
    for u in &selected {
        ensure!(u.state == "selected", Error::OperationAborted);
        if u.unfrozen {
            if u.source_type == "pack" {
                packs.insert(u.source_id);
            } else {
                standalone.insert(u.source_id);
            }
        }
        for &id in &groups[&(u.source_type.as_str(), u.source_id)] {
            members.insert(id, u.id);
        }
    }
    let mut inputs = BTreeMap::new();
    if !standalone.is_empty() {
        let mut query = q::chunk_inputs();
        ids(&mut query, standalone);
        query.push(q::CHUNK_LOCK);
        for chunk in query.build_query_as::<Chunk>().fetch_all(&mut **db).await? {
            inputs.insert(("chunk", chunk.id), Input::Chunk { chunk });
        }
    }
    if !packs.is_empty() {
        let mut query = q::pack_inputs();
        ids(&mut query, packs);
        query.push(q::PACK_LOCK);
        for pack in query.build_query_as::<Pack>().fetch_all(&mut **db).await? {
            inputs.insert(
                ("pack", pack.id),
                Input::Pack {
                    pack,
                    members: Vec::new(),
                },
            );
        }
    }
    let mut frozen = Vec::new();
    for u in selected.iter().filter(|u| u.unfrozen) {
        let input = inputs
            .remove(&(u.source_type.as_str(), u.source_id))
            .ok_or(Error::SourceUnavailable)?;
        ensure!(input.home_storage()? == storage, Error::SourceUnavailable);
        frozen.push((u.id, input));
    }
    freeze(db, &frozen).await?;

    let mut insert = QueryBuilder::<Db>::new(
        "INSERT INTO transfer_members(unit_id,task_id,source_chunk,source_offset,length) SELECT u.id,u.task_id,c.id,COALESCE(m.offset_bytes,0),c.raw_size FROM chunks c JOIN transfer_sources u ON u.id=CASE c.id",
    );
    for (&chunk, &unit) in &members {
        insert
            .push(" WHEN ")
            .push_bind(chunk)
            .push(" THEN ")
            .push_bind(unit);
    }
    insert.push(" ELSE c.id END LEFT JOIN pack_members m ON m.pack_id=u.source_pack AND m.chunk_id=c.id WHERE u.task_id=").push_bind(task)
        .push(" AND u.state='selected' AND c.state='ready' AND (u.source_pack IS NULL OR (c.pack_id=u.source_pack AND m.chunk_id IS NOT NULL)) AND c.id IN ");
    ids(&mut insert, members.keys().copied());
    ensure!(
        insert.build().execute(&mut **db).await?.rows_affected() == members.len() as u64,
        Error::OperationAborted
    );
    Ok(())
}

pub(super) fn unused(task: Uuid, units: &[(&str, Id)]) -> Option<QueryBuilder<Db>> {
    let mut count = 0;
    let mut query = QueryBuilder::<Db>::new("DELETE FROM transfer_sources WHERE task_id=");
    query
        .push_bind(task)
        .push(" AND batch_no=0 AND (source_type,source_id) IN (");
    for &(kind, id) in units {
        if kind == "raw" {
            continue;
        }
        if count > 0 {
            query.push(",");
        }
        query
            .push("(")
            .push_bind(kind.to_owned())
            .push(",")
            .push_bind(id)
            .push(")");
        count += 1;
    }
    if count == 0 {
        return None;
    }
    query.push(") AND input IS NULL AND NOT EXISTS (SELECT 1 FROM transfer_members m WHERE m.unit_id=transfer_sources.id)");
    Some(query)
}

async fn freeze(db: &mut Tx<'_>, frozen: &[(Id, Input)]) -> Result<()> {
    if frozen.is_empty() {
        return Ok(());
    }
    let mut update = QueryBuilder::<Db>::new("UPDATE transfer_sources SET input=CASE id");
    for (id, input) in frozen {
        update
            .push(" WHEN ")
            .push_bind(*id)
            .push(" THEN ")
            .push_bind(Json(input.clone()));
    }
    update.push(" ELSE input END");
    for (column, kind) in [
        ("source_encoding", "chunk"),
        ("source_pack", "pack"),
        ("source_raw", "raw"),
    ] {
        let locations: Vec<_> = frozen
            .iter()
            .filter_map(|(unit, input)| match input {
                Input::Chunk { chunk } if kind == "chunk" => Some((*unit, chunk.encoding_id)),
                Input::Pack { pack, .. } if kind == "pack" => Some((*unit, pack.id)),
                Input::Raw { source } if kind == "raw" => Some((*unit, source.id)),
                _ => None,
            })
            .collect();
        if !locations.is_empty() {
            update.push(",").push(column).push("=CASE id");
            for (id, location) in locations {
                update
                    .push(" WHEN ")
                    .push_bind(id)
                    .push(" THEN ")
                    .push_bind(location);
            }
            update.push(" ELSE ").push(column).push(" END");
        }
    }
    update.push(" WHERE state='selected' AND input IS NULL AND id IN ");
    ids(&mut update, frozen.iter().map(|(id, _)| *id));
    ensure!(
        update.build().execute(&mut **db).await?.rows_affected() == frozen.len() as u64,
        Error::OperationAborted
    );
    Ok(())
}

async fn discard_raw_batch(
    db: &mut Tx<'_>,
    unit: &q::Unit,
    batch: &crate::model::transfer::Prepared,
) -> Result<()> {
    let candidate = unit.candidate.ok_or(Error::OperationAborted)?;
    ensure!(
        unit.state == "copying" && unit.written_bytes == i64::try_from(batch.start)?,
        Error::OperationAborted
    );
    // Preparation appends the draft extents. Only the prefix before written_bytes is committed.
    let mut tail = QueryBuilder::<Db>::new("DELETE FROM extents WHERE stream_id=");
    tail.push_bind(candidate)
        .push(" AND offset_bytes>=")
        .push_bind(unit.written_bytes);
    ensure!(
        tail.build().execute(&mut **db).await?.rows_affected() == batch.targets.len() as u64,
        Error::OperationAborted
    );
    q::release_prepared_chunks(candidate)
        .execute(&mut **db)
        .await?;
    let mut clear = QueryBuilder::<Db>::new("UPDATE transfer_sources SET output=NULL WHERE id=");
    clear.push_bind(unit.id);
    ensure!(
        clear.build().execute(&mut **db).await?.rows_affected() == 1,
        Error::OperationAborted
    );
    Ok(())
}

pub(super) async fn prepare_batch(
    db: &mut Tx<'_>,
    task: Uuid,
    unit: &mut q::Unit,
    limit: u64,
) -> Result<()> {
    if let Some(Json(crate::model::transfer::Output::Chunks(output))) = &unit.output
        && matches!(&unit.input, Some(Json(Input::Raw { .. })))
        && output
            .end
            .checked_sub(output.start)
            .ok_or(Error::OperationAborted)?
            > limit
    {
        discard_raw_batch(db, unit, output).await?;
        unit.output = None;
        return Ok(());
    }
    let Some(Json(Input::Pack { pack, members })) = unit.input.as_ref() else {
        return Ok(());
    };
    let mut members = if unit.state == "selected" && members.is_empty() {
        q::members(unit.id, pack.id)
            .fetch_all(&mut **db)
            .await?
            .into_iter()
            .map(|row| {
                let (id, mut entry) = row.entry()?;
                pack.resolve_entry(&mut entry)?;
                Ok(crate::model::transfer::Member::from((id, entry)))
            })
            .collect::<Result<Vec<_>>>()?
    } else {
        // A previously prepared task may still own a whole pack's unwritten destinations.
        if !matches!(unit.state.as_str(), "copying" | "selected")
            || members.iter().map(|m| u64::from(m.size)).sum::<u64>() <= limit
        {
            return Ok(());
        }
        ensure!(
            unit.written_bytes == 0 && unit.scanned_bytes == 0 && unit.upload_id.is_none(),
            Error::OperationAborted
        );
        members.clone()
    };
    let pack = pack.clone();
    if unit.candidate.is_some() || unit.state == "copying" {
        if let Some(candidate) = unit.candidate {
            super::queries::replication::abandon(candidate)
                .execute(&mut **db)
                .await?;
        }
        let mut reset = QueryBuilder::<Db>::new(
            "UPDATE transfer_sources SET candidate=NULL,output=NULL,state='selected' WHERE written_bytes=0 AND id=",
        );
        reset.push_bind(unit.id);
        ensure!(
            reset.build().execute(&mut **db).await?.rows_affected() == 1,
            Error::OperationAborted
        );
        unit.candidate = None;
        unit.output = None;
        unit.state = "selected".into();
    }
    split_pack(db, task, unit.id, &pack, &mut members, limit).await?;
    let input = Input::Pack { pack, members };
    input.validate()?;
    q::freeze_member_offsets(unit.id).execute(&mut **db).await?;
    q::input(unit.id, &input).execute(&mut **db).await?;
    unit.input = Some(Json(input));
    Ok(())
}

async fn split_pack(
    db: &mut Tx<'_>,
    task: Uuid,
    unit: Id,
    pack: &Pack,
    members: &mut Vec<crate::model::transfer::Member>,
    limit: u64,
) -> Result<()> {
    if members.iter().map(|m| u64::from(m.size)).sum::<u64>() <= limit {
        return Ok(());
    }
    Input::Pack {
        pack: pack.clone(),
        members: members.clone(),
    }
    .validate()?;
    let mut next =
        QueryBuilder::<Db>::new("SELECT MAX(batch_no) FROM transfer_sources WHERE task_id=");
    next.push_bind(task)
        .push(" AND source_type='pack' AND source_id=")
        .push_bind(pack.id);
    let mut batch = next
        .build_query_scalar::<i64>()
        .fetch_one(&mut **db)
        .await?;
    let mut bytes = 0;
    let mut starts = vec![0];
    for (index, member) in members.iter().enumerate() {
        if bytes + u64::from(member.size) > limit {
            starts.push(index);
            bytes = 0;
        }
        bytes += u64::from(member.size);
    }
    starts.push(members.len());
    for group in starts.windows(2).skip(1) {
        batch = batch.checked_add(1).ok_or(Error::OperationAborted)?;
        let range = &members[group[0]..group[1]];
        let input = Input::Pack {
            pack: pack.clone(),
            members: range.to_vec(),
        };
        let mut insert = QueryBuilder::<Db>::new(
            "INSERT INTO transfer_sources(task_id,source_type,source_id,batch_no,generation,snapshot,source_pack,input) SELECT task_id,source_type,source_id,",
        );
        insert
            .push_bind(batch)
            .push(",generation,snapshot,source_pack,")
            .push_bind(Json(input))
            .push(" FROM transfer_sources WHERE id=")
            .push_bind(unit)
            .push(" AND state='selected'");
        ensure!(
            insert.build().execute(&mut **db).await?.rows_affected() == 1,
            Error::OperationAborted
        );
        let mut find = QueryBuilder::<Db>::new("SELECT id FROM transfer_sources WHERE task_id=");
        find.push_bind(task)
            .push(" AND source_type='pack' AND source_id=")
            .push_bind(pack.id)
            .push(" AND batch_no=")
            .push_bind(batch);
        let id = find.build_query_scalar::<Id>().fetch_one(&mut **db).await?;
        for part in range.chunks(512) {
            let mut assign = QueryBuilder::<Db>::new("UPDATE transfer_members SET unit_id=");
            assign
                .push_bind(id)
                .push(" WHERE unit_id=")
                .push_bind(unit)
                .push(" AND source_chunk IN ");
            ids(&mut assign, part.iter().map(|member| member.id));
            ensure!(
                assign.build().execute(&mut **db).await?.rows_affected() == part.len() as u64,
                Error::SourceUnavailable
            );
        }
        q::freeze_member_offsets(id).execute(&mut **db).await?;
    }
    members.truncate(starts[1]);
    Ok(())
}

pub(super) async fn raw(
    db: &mut Tx<'_>,
    requested: &[Id],
    protect: bool,
    capture: Option<(Uuid, Uuid)>,
) -> Result<()> {
    use super::queries::replication as r;
    use crate::model::raw::RawSource;
    if requested.is_empty() {
        return Ok(());
    }
    let distinct: BTreeSet<_> = requested.iter().copied().collect();
    let mut read = r::raw_inputs();
    ids(&mut read, distinct.iter().copied());
    read.push(" ORDER BY r.id").push(r::RAW_LOCK);
    let rows = read
        .build_query_as::<RawSource>()
        .fetch_all(&mut **db)
        .await?;
    ensure!(rows.len() == distinct.len(), Error::SourceUnavailable);
    let mut sources = BTreeMap::new();
    for mut source in rows {
        source.validate()?;
        if protect {
            source.revision = source
                .revision
                .checked_add(1)
                .ok_or(Error::OperationAborted)?;
        }
        sources.insert(source.id, source);
    }
    if protect {
        let mut update = QueryBuilder::<Db>::new(
            "UPDATE raw_sources SET revision=revision+1 WHERE state='ready' AND id IN ",
        );
        ids(&mut update, distinct.iter().copied());
        ensure!(
            update.build().execute(&mut **db).await?.rows_affected() == distinct.len() as u64,
            Error::SourceUnavailable
        );
    }
    if let Some((task, storage)) = capture {
        let mut find =
            QueryBuilder::<Db>::new("SELECT id,source_id FROM transfer_sources WHERE task_id=");
        find.push_bind(task).push(" AND source_type='raw' AND batch_no=0 AND state='selected' AND input IS NULL AND source_id IN ");
        ids(&mut find, distinct);
        let mut frozen = Vec::new();
        for (unit, id) in find
            .build_query_as::<(Id, Id)>()
            .fetch_all(&mut **db)
            .await?
        {
            let source = sources.remove(&id).ok_or(Error::SourceUnavailable)?;
            ensure!(source.home_storage() == storage, Error::SourceUnavailable);
            frozen.push((unit, Input::Raw { source }));
        }
        freeze(db, &frozen).await?;
    }
    Ok(())
}
