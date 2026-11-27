use super::super::{
    Backend, queries, queries::replication as q, queries::replication_changes as c, transactions,
    transactions::replication_changes as changes,
};
use crate::{
    authorization::{Permit, Principal},
    model::{
        Error, Id, StreamCreate,
        object::StorageMigration,
        raw::RawSource,
        replication::{
            self as model, Command, Conflict, Item, Operation, Options, Permissions, Replication,
            ReplicationStore, Scope, Step,
        },
        task::Execution,
    },
};
use anyhow::{Result, ensure};
use serde_json::json;
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

type Tx<'a> = Transaction<'a, Postgres>;

fn detail(run: &q::Run) -> serde_json::Value {
    json!({"operation":"replication","phase":run.phase_label(),"storage_id":run.storage_id,
        "execution_mode":run.mode,"progress":run.progress.counts,
        "external":run.options.0.external(),"redundancy":run.redundancy_id.is_some(),"source_bucket":run.options.0.source_bucket,"target_bucket":run.options.0.target_bucket})
}

pub(in super::super) async fn save(db: &mut Tx<'_>, run: &q::Run) -> Result<()> {
    q::save(
        run.task_id,
        &run.phase,
        run.cursor_key.as_deref(),
        &run.progress.0,
        run.scanned,
        run.sealed,
        run.scan_end.as_deref(),
    )
    .execute(&mut **db)
    .await?;
    q::task_progress(run.task_id, detail(run), run.progress.counts.completed)
        .execute(&mut **db)
        .await?;
    Ok(())
}

async fn load(db: &mut Tx<'_>, id: Uuid) -> Result<q::Run> {
    q::run(id)
        .fetch_optional(&mut **db)
        .await?
        .ok_or_else(|| s3s::s3_error!(NoSuchKey).into())
}

async fn authorize(
    db: &mut Tx<'_>,
    run: &q::Run,
    principal: &Principal,
    write: bool,
) -> Result<()> {
    let options = &run.options.0;
    let authority = if write && (run.redundancy_id.is_some() || run.replica_link.is_some()) {
        super::super::transactions::redundancy::authority(options, principal.clone())
    } else if write {
        options.authority(principal.clone())
    } else {
        options.visible(principal.clone(), false)
    };
    if write {
        transactions::lock_media_scope(db, &authority).await?;
    } else {
        transactions::lock_permit(db, &authority).await?;
    }
    if options.external() {
        let authority = if write {
            options.external_authority(principal.clone())
        } else {
            options.visible(principal.clone(), true)
        };
        let records =
            super::super::transactions::external::authorized(&mut **db, &authority).await?;
        if write {
            let connections = q::connections(run.task_id).fetch_all(&mut **db).await?;
            ensure!(connections.len() == records.len(), Error::OperationAborted);
            for record in records {
                ensure!(
                    connections
                        .iter()
                        .any(|connection| connection.external_id == record.bucket.id
                            && connection.revision == record.bucket.revision),
                    Error::OperationAborted
                );
            }
        }
    }
    Ok(())
}

pub(in super::super) async fn owned(db: &mut Tx<'_>, task: Execution) -> Result<q::Run> {
    ensure!(
        q::owned(task).fetch_optional(&mut **db).await?.is_some(),
        Error::OperationAborted
    );
    let run = load(db, task.id).await?;
    if run.phase != "cancel" {
        ensure!(
            run.mode == q::mode().fetch_one(&mut **db).await?,
            Error::OperationAborted
        );
        authorize(db, &run, &run.authority.0, true).await?;
    }
    Ok(run)
}

pub(in super::super) async fn create_in(
    db: &mut Tx<'_>,
    principal: &Principal,
    options: &Options,
    connections: &[model::external::Connection],
    redundancy: bool,
) -> Result<Uuid> {
    options.validate()?;
    ensure!(
        !options.external() || options.operation == Operation::Copy,
        s3s::s3_error!(NotImplemented, "external transfer route is unavailable")
    );
    transactions::lock_media_scope(db, &options.authority(principal.clone())).await?;
    if options.external() {
        let records = super::super::transactions::external::authorized(
            db,
            &options.external_authority(principal.clone()),
        )
        .await?;
        ensure!(
            connections.len() == records.len()
                && records.iter().all(|record| connections
                    .iter()
                    .any(|connection| connection.external_id == record.bucket.id
                        && connection.revision == record.bucket.revision)),
            Error::OperationAborted
        );
        if options.source_external && options.target_external {
            let source = records
                .iter()
                .find(|record| record.bucket.id == options.source_bucket)
                .ok_or(Error::OperationAborted)?;
            let target = records
                .iter()
                .find(|record| record.bucket.id == options.target_bucket)
                .ok_or(Error::OperationAborted)?;
            options.external_scopes(&source.bucket.connection, &target.bucket.connection)?;
        }
    } else {
        ensure!(connections.is_empty(), s3s::s3_error!(InvalidArgument));
    }
    let source = if options.source_external {
        None
    } else {
        Some(
            q::profile(options.source_bucket)
                .fetch_one(&mut **db)
                .await?,
        )
    };
    let target = if options.target_external {
        None
    } else {
        Some(
            q::profile(options.target_bucket)
                .fetch_one(&mut **db)
                .await?,
        )
    };
    if let Ok(id) = crate::model::REQUEST_ID.try_with(|id| *id) {
        if let Some(previous) = q::run(id).fetch_optional(&mut **db).await? {
            ensure!(
                previous.redundancy_id.is_some() == redundancy
                    && previous.created_by == principal.user_id()
                    && serde_json::to_value(&previous.options.0)? == serde_json::to_value(options)?,
                Error::OperationAborted
            );
            return Ok(id);
        }
    }
    let mode = q::mode().fetch_one(&mut **db).await?;
    let id = transactions::enqueue_task(db, "storage_migration", (!options.target_external).then_some(options.target_bucket),
        json!({"operation":"replication","phase":"scan","external":options.external() && !redundancy,"redundancy":redundancy,"storage_id":target.map(|value| value.0),"execution_mode":mode}), false).await?;
    q::create(
        id,
        principal,
        options,
        target.map(|value| value.0),
        target.map(|value| value.1),
        source.map(|value| value.0),
    )
    .execute(&mut **db)
    .await?;
    if redundancy {
        super::super::queries::redundancy::mark(id)
            .execute(&mut **db)
            .await?;
    } else {
        changes::activate(db, id, options).await?;
    }
    for connection in connections {
        connection.validate(id)?;
        q::connection(id, connection).execute(&mut **db).await?;
    }
    Ok(id)
}

#[async_trait::async_trait]
impl ReplicationStore for Backend {
    async fn create(
        &self,
        principal: &Principal,
        options: &Options,
        connections: &[model::external::Connection],
    ) -> Result<Uuid> {
        let mut db = self.pool.begin().await?;
        let id = create_in(&mut db, principal, options, connections, false).await?;
        db.commit().await?;
        Ok(id)
    }

    async fn view(&self, principal: &Principal, id: Uuid) -> Result<Replication> {
        let mut db = self.pool.begin().await?;
        let run = load(&mut db, id).await?;
        authorize(&mut db, &run, principal, false).await?;
        db.commit().await?;
        Ok(run.view())
    }

    async fn list(
        &self,
        principal: &Principal,
        after: Option<Uuid>,
        limit: i64,
    ) -> Result<(Vec<Replication>, Option<Uuid>)> {
        let mut db = self.pool.begin().await?;
        let limit = limit.clamp(1, 100);
        let rows = q::list(principal.user_id(), after, limit + 1)
            .fetch_all(&mut *db)
            .await?;
        let next = (rows.len() > limit as usize).then(|| rows[limit as usize - 1].task_id);
        let mut visible = Vec::new();
        for row in rows.into_iter().take(limit as usize) {
            match authorize(&mut db, &row, principal, false).await {
                Ok(()) => visible.push(row.view()),
                Err(error)
                    if error
                        .downcast_ref::<s3s::S3Error>()
                        .is_some_and(|error| error.code() == &s3s::S3ErrorCode::AccessDenied) => {}
                Err(error) => return Err(error),
            }
        }
        db.commit().await?;
        Ok((visible, next))
    }

    async fn items(
        &self,
        principal: &Principal,
        id: Uuid,
        after: Option<Id>,
        limit: i64,
    ) -> Result<Vec<Item>> {
        let mut db = self.pool.begin().await?;
        let run = load(&mut db, id).await?;
        authorize(&mut db, &run, principal, false).await?;
        let result = q::items(id, after, limit.clamp(1, 101))
            .fetch_all(&mut *db)
            .await?;
        db.commit().await?;
        Ok(result.into_iter().map(q::Entry::view).collect())
    }

    async fn command(&self, principal: &Principal, id: Uuid, command: Command) -> Result<()> {
        let mut db = self.pool.begin().await?;
        q::task_lock(id).fetch_one(&mut *db).await?;
        let mut run = load(&mut db, id).await?;
        ensure!(
            run.redundancy_id.is_none() && run.replica_link.is_none(),
            s3s::s3_error!(
                InvalidRequest,
                "use the redundancy link to control this task"
            )
        );
        // Cancelling an owned task must still be possible after its bucket grant is revoked.
        if matches!(command, Command::Cancel) && run.created_by == principal.user_id() {
            transactions::lock_permit(
                &mut db,
                &Permit {
                    time_step: None,
                    principal: principal.clone(),
                    resources: Default::default(),
                },
            )
            .await?;
        } else {
            authorize(&mut db, &run, principal, true).await?;
        }
        ensure!(
            !matches!(run.phase.as_str(), "complete" | "cancelled"),
            Error::OperationAborted
        );
        if run.error.as_deref() == Some("replica_pending") {
            ensure!(matches!(command, Command::Cancel), Error::OperationAborted);
            super::super::replica_transactions::failed(&mut db, id, "operation_aborted").await?;
        }
        match command {
            Command::Pause => {
                q::task_state(id, "paused", None).execute(&mut *db).await?;
            }
            Command::Resume => {
                ensure!(
                    matches!(run.state.as_str(), "paused" | "failed"),
                    Error::OperationAborted
                );
                ensure!(
                    run.mode == q::mode().fetch_one(&mut *db).await?,
                    Error::OperationAborted
                );
                if !run.options.0.target_external {
                    let target = q::profile(run.options.0.target_bucket)
                        .fetch_one(&mut *db)
                        .await?;
                    ensure!(
                        target == (run.storage()?, run.profile_revision()?),
                        s3s::s3_error!(OperationAborted, "storage profile changed")
                    );
                }
                q::actor(id, principal).execute(&mut *db).await?;
                q::resume(id).execute(&mut *db).await?;
                run = load(&mut db, id).await?;
                run.progress.counts.verified = 0;
                q::task_state(id, "queued", None).execute(&mut *db).await?;
            }
            Command::Cancel => {
                run.phase = "cancel".into();
                q::task_state(id, "queued", None).execute(&mut *db).await?;
            }
        }
        save(&mut db, &run).await?;
        db.commit().await?;
        Ok(())
    }

    async fn step(
        &self,
        task: Execution,
        limit: crate::model::transfer::BatchLimit,
    ) -> Result<Step> {
        let mut db = self.pool.begin().await?;
        let mut run = owned(&mut db, task).await?;
        #[cfg(feature = "fault-injection")]
        let boundary = run.boundary();
        if run.redundancy_id.is_some() {
            match super::super::transactions::redundancy::prepare(&mut db, &mut run).await {
                Ok(true) => {
                    save(&mut db, &run).await?;
                    db.commit().await?;
                    return Ok(Step::Continue);
                }
                Ok(false) => {}
                Err(error) if crate::model::error(&error) == Some(Error::RedundancyBacklog) => {
                    // A publisher used the remaining space while this scan page was being read.
                    db.rollback().await?;
                    return Ok(Step::Continue);
                }
                Err(error) => return Err(error),
            }
        }
        if run.options.0.external() {
            if let Some(step) =
                super::super::transactions::replication_remote::preflight(&mut db, &run).await?
            {
                save(&mut db, &run).await?;
                db.commit().await?;
                return Ok(step);
            }
            let plan =
                super::super::transactions::replication_remote::prepare(&mut db, task, &mut run)
                    .await?;
            let connections = q::connections(task.id).fetch_all(&mut *db).await?;
            save(&mut db, &run).await?;
            db.commit().await?;
            #[cfg(feature = "fault-injection")]
            if let Some(boundary) = boundary {
                crate::faults::point(boundary).await;
            }
            return Ok(match plan {
                Some(plan) => Step::External {
                    plan: Box::new(plan),
                    connections,
                },
                None => Step::Continue,
            });
        }
        #[cfg(feature = "fault-injection")]
        let completed = run.progress.counts.completed;
        let result = match run.phase.as_str() {
            "scan" => {
                scan(&mut db, &mut run).await?;
                Step::Continue
            }
            "plan" => {
                plan(&mut db, &mut run).await?;
                Step::Continue
            }
            "verify" => verification(&mut db, task, &mut run, limit).await?,
            "publish" => {
                publish(&mut db, task, &mut run).await?;
                Step::Continue
            }
            "cancel" => {
                cancel(&mut db, &mut run).await?;
                Step::Continue
            }
            _ => return Err(Error::OperationAborted.into()),
        };
        save(&mut db, &run).await?;
        db.commit().await?;
        #[cfg(feature = "fault-injection")]
        if let Some(boundary) = boundary {
            crate::faults::point(boundary).await;
        }
        #[cfg(feature = "fault-injection")]
        if run.progress.counts.completed > completed {
            crate::faults::point("replication-published").await;
        }
        Ok(result)
    }

    async fn native_source(
        &self,
        task: Execution,
        plan: &model::external::Plan,
        offset: u64,
        length: u32,
    ) -> Result<(crate::app::StoredStream, Option<model::external::RawRead>)> {
        let mut db = self.pool.begin().await?;
        let run = owned(&mut db, task).await?;
        plan.validate()?;
        ensure!(
            run.phase == "verify"
                && run.task_id == plan.task
                && run.generation == plan.generation
                && run.options.0.source_external != run.options.0.target_external,
            Error::OperationAborted
        );
        let native = super::super::transactions::replication_remote::native(
            &mut db,
            &run,
            plan.item.ok_or(Error::OperationAborted)?,
        )
        .await?;
        ensure!(
            native.is_some() && native == plan.native,
            s3s::s3_error!(PreconditionFailed)
        );
        let stream = super::super::queries::replication_remote::stream(native.unwrap().stream)
            .fetch_one(&mut *db)
            .await?;
        let raw = super::super::transactions::replication_remote::raw_read(
            &mut db, &run, &stream, offset, length,
        )
        .await?;
        db.commit().await?;
        Ok((stream, raw))
    }

    async fn external_complete(
        &self,
        task: Execution,
        plan: &model::external::Plan,
        outcome: &model::external::Outcome,
    ) -> Result<()> {
        let mut db = self.pool.begin().await?;
        let mut run = owned(&mut db, task).await?;
        super::super::transactions::replication_remote::complete(
            &mut db, task, &mut run, plan, outcome,
        )
        .await?;
        save(&mut db, &run).await?;
        db.commit().await?;
        Ok(())
    }

    async fn scanned(
        &self,
        task: Execution,
        value: &crate::model::transfer::Scanned,
    ) -> Result<()> {
        let mut db = self.pool.begin().await?;
        let run = owned(&mut db, task).await?;
        super::super::transactions::transfer::scanned(&mut db, &run, value).await?;
        db.commit().await?;
        Ok(())
    }

    async fn raw_progress(
        &self,
        task: Execution,
        plan: &crate::model::transfer::RawCopy,
        progress: &crate::model::transfer::RawProgress,
    ) -> Result<()> {
        let mut db = self.pool.begin().await?;
        let run = owned(&mut db, task).await?;
        super::super::transactions::transfer::raw_progress(&mut db, task, &run, plan, progress)
            .await?;
        db.commit().await?;
        Ok(())
    }

    async fn copied(
        &self,
        task: Execution,
        plan: &crate::model::transfer::Copy,
        outputs: &[crate::model::packing::PackOutput],
    ) -> Result<()> {
        let mut db = self.pool.begin().await?;
        let run = owned(&mut db, task).await?;
        super::super::transactions::transfer::copied(&mut db, task, &run, plan, outputs).await?;
        db.commit().await?;
        Ok(())
    }

    async fn verified(&self, task: Execution, sources: &[RawSource]) -> Result<()> {
        let mut db = self.pool.begin().await?;
        verified(&mut db, task, sources).await?;
        db.commit().await?;
        Ok(())
    }
}

pub(in super::super) async fn source_page(
    db: &mut Tx<'_>,
    run: &mut q::Run,
) -> Result<Vec<(String, Option<q::Source>)>> {
    let options = run.options.0.clone();
    let rows: Vec<(String, Option<q::Source>)> = match &options.scope {
        Scope::Objects { keys } => {
            let mut keys = keys.clone();
            keys.sort();
            let selected: Vec<_> = keys
                .into_iter()
                .filter(|key| run.cursor_key.as_ref().is_none_or(|last| key > last))
                .take(64)
                .collect();
            if selected.is_empty() {
                Vec::new()
            } else {
                let mut found: std::collections::BTreeMap<_, _> =
                    q::selected(options.source_bucket, &selected)
                        .build_query_as::<q::Source>()
                        .fetch_all(&mut **db)
                        .await?
                        .into_iter()
                        .map(|row| (row.object_key.clone(), row))
                        .collect();
                selected
                    .into_iter()
                    .map(|key| {
                        let row = found.remove(&key);
                        (key, row)
                    })
                    .collect()
            }
        }
        scope => {
            let prefix = match scope {
                Scope::Prefix { prefix } => prefix.as_str(),
                _ => "",
            };
            if run.scan_end.is_none() {
                let limit = model::changes::prefix_limit(prefix);
                run.scan_end = Some(
                    c::upper(options.source_bucket, prefix, limit.as_deref())
                        .fetch_optional(&mut **db)
                        .await?
                        .unwrap_or_default(),
                );
            }
            q::scan(
                options.source_bucket,
                run.cursor_key.as_deref(),
                prefix,
                run.scan_end.as_deref().unwrap(),
            )
            .fetch_all(&mut **db)
            .await?
            .into_iter()
            .map(|source| (source.object_key.clone(), Some(source)))
            .collect()
        }
    };
    Ok(rows)
}

async fn scan(db: &mut Tx<'_>, run: &mut q::Run) -> Result<()> {
    if run.scanned {
        return changes::replay(db, run).await;
    }
    let options = run.options.0.clone();
    let rows = source_page(db, run).await?;
    if rows.is_empty() {
        run.scanned = true;
        return Ok(());
    }
    let target_keys: Vec<_> = rows
        .iter()
        .filter_map(|(key, source)| source.as_ref().and_then(|_| options.target(key).ok()))
        .collect();
    let targets: std::collections::BTreeMap<_, _> = if target_keys.is_empty() {
        Default::default()
    } else {
        q::selected(options.target_bucket, &target_keys)
            .build_query_as::<q::Source>()
            .fetch_all(&mut **db)
            .await?
            .into_iter()
            .map(|row| (row.object_key, row.id))
            .collect()
    };
    for (key, source) in rows {
        let target = options.target(&key);
        let error = if target.is_err() {
            Some("invalid_target_key")
        } else if source.is_none() {
            Some("source_missing")
        } else {
            None
        };
        let target = target.unwrap_or_default();
        let expected = targets.get(&target).copied();
        let snapshot = source.as_ref().map(q::Source::snapshot).unwrap_or_default();
        q::insert_item(
            run.task_id,
            &key,
            &target,
            source.map(|s| s.id),
            expected,
            &snapshot,
            if error.is_some() {
                "conflict"
            } else {
                "planning"
            },
            error,
        )
        .execute(&mut **db)
        .await?;
        run.progress.counts.discovered += 1;
        run.progress.counts.conflicts += i64::from(error.is_some());
        run.cursor_key = Some(key);
    }
    run.phase = "plan".into();
    Ok(())
}

async fn finish_item(
    db: &mut Tx<'_>,
    run: &mut q::Run,
    item: &q::Entry,
    state: &str,
    output: Option<Id>,
    error: Option<&str>,
) -> Result<()> {
    if run.replica_link.is_some() && run.phase != "cancel" && state != "completed" {
        return Err(Error::OperationAborted.into());
    }
    if let Some(id) = item.candidate {
        if output != Some(id) {
            q::abandon(id).execute(&mut **db).await?;
        }
    }
    if state == "completed" {
        if let Some(output) = output {
            changes::confirm(db, item, run.options.0.target_bucket, output).await?;
        }
    }
    q::finish_item(item.id, state, output, error)
        .execute(&mut **db)
        .await?;
    match state {
        "completed" => run.progress.counts.completed += 1,
        "skipped" => run.progress.counts.skipped += 1,
        "conflict" => run.progress.counts.conflicts += 1,
        _ => {}
    }
    Ok(())
}

async fn current(db: &mut Tx<'_>, run: &q::Run, item: &q::Entry) -> Result<bool> {
    if run.replica_link.is_some() {
        let Some(version) = item.source_pin else {
            return Ok(false);
        };
        return Ok(
            super::super::queries::replica::staged_source(run.task_id, version)
                .fetch_optional(&mut **db)
                .await?
                .is_some_and(|source| source.snapshot() == item.snapshot.0),
        );
    }
    if run.frozen() {
        let Some(version) = item.source_pin else {
            return Ok(false);
        };
        return Ok(c::frozen(version)
            .fetch_optional(&mut **db)
            .await?
            .is_some_and(|source| {
                source.size == item.snapshot.0.size
                    && source.etag == item.snapshot.0.etag
                    && source.payload_type == item.snapshot.0.payload
            }));
    }
    let source = q::source(run.options.0.source_bucket, &item.source_key)
        .fetch_optional(&mut **db)
        .await?;
    Ok(source.is_some_and(|source| {
        let mut snapshot = source.snapshot();
        if run.options.0.permissions != Permissions::Inherit {
            snapshot.public = item.snapshot.0.public;
        }
        Some(source.id) == item.source_version && snapshot == item.snapshot.0
    }))
}

async fn equivalent(db: &mut Tx<'_>, item: &q::Entry, target: &q::Source) -> Result<bool> {
    Ok(target.size == item.snapshot.0.size
        && (target.size == 0
            || q::same_data(
                item.source_pin.ok_or(Error::SourceUnavailable)?,
                target.id,
                &item.snapshot.0.payload,
            )
            .fetch_one(&mut **db)
            .await?))
}

async fn reusable(db: &mut Tx<'_>, item: &q::Entry, target: &q::Source) -> Result<bool> {
    use futures_util::TryStreamExt;
    let mut sources = [
        (
            item.source_pin.ok_or(Error::SourceUnavailable)?,
            item.snapshot.0.payload.as_str(),
        ),
        (target.id, target.payload_type.as_str()),
    ];
    sources.sort_by_key(|(id, _)| *id);
    for (id, payload) in sources {
        if !q::ready(id, payload).fetch_one(&mut **db).await? {
            return Ok(false);
        }
        if payload == "raw" {
            let mut rows = q::lock_raw(id).fetch(&mut **db);
            while let Some(ready) = rows.try_next().await? {
                if !ready {
                    return Ok(false);
                }
            }
        } else {
            transactions::require_sources(&mut **db, Some(id), &[]).await?;
            if !q::ready(id, payload).fetch_one(&mut **db).await? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

async fn plan(db: &mut Tx<'_>, run: &mut q::Run) -> Result<()> {
    let Some(item) = q::pending(run.task_id, "planning")
        .fetch_optional(&mut **db)
        .await?
    else {
        run.phase = "verify".into();
        return Ok(());
    };
    if let Some(link) = run.replica_link {
        super::super::replica_transactions::manager(
            db,
            run.options.0.target_bucket,
            &item.target_key,
            link,
        )
        .await?;
    } else {
        super::super::transactions::redundancy::writable(
            db,
            run.options.0.target_bucket,
            &item.target_key,
            run.redundancy_id,
        )
        .await?;
    }
    if run.options.0.operation == Operation::Move {
        super::super::transactions::redundancy::writable(
            db,
            run.options.0.source_bucket,
            &item.source_key,
            None,
        )
        .await?;
    }
    if !current(db, run, &item).await? {
        return finish_item(db, run, &item, "conflict", None, Some("source_changed")).await;
    }
    if item.position_bytes == 0 {
        let target = q::source(run.options.0.target_bucket, &item.target_key)
            .fetch_optional(&mut **db)
            .await?;
        if target.as_ref().map(|source| source.id) != item.target_version {
            return finish_item(db, run, &item, "conflict", None, Some("target_changed")).await;
        }
        if let Some(target) = target {
            let equal = equivalent(db, &item, &target).await?;
            if equal && reusable(db, &item, &target).await? {
                let mut expected = item.snapshot.0.clone();
                expected.public = run
                    .options
                    .0
                    .permissions
                    .public(expected.public, Some(target.public_read));
                expected.payload = target.payload_type.clone();
                if run.replica_link.is_none()
                    && run.options.0.operation == Operation::Copy
                    && target.snapshot() == expected
                {
                    return finish_item(db, run, &item, "skipped", Some(target.id), None).await;
                }
                let raw_allowed = target.payload_type != "raw"
                    || super::super::queries::transfer::policy(
                        run.storage()?,
                        run.profile_revision()?,
                    )
                    .fetch_one(&mut **db)
                    .await?
                    .0;
                if raw_allowed {
                    q::reuse_target(item.id).execute(&mut **db).await?;
                    return Ok(());
                }
            }
            if !equal
                && !changes::owned(&item, &target)
                && run.options.0.conflict != Conflict::Overwrite
            {
                return finish_item(
                    db,
                    run,
                    &item,
                    if run.options.0.conflict == Conflict::Skip {
                        "skipped"
                    } else {
                        "conflict"
                    },
                    None,
                    Some("target_exists"),
                )
                .await;
            }
        }
    }
    let source = item.source_pin.ok_or(Error::SourceUnavailable)?;
    let mut end = item.position_bytes;
    let mut units = std::collections::BTreeSet::new();
    let mut chunks = Vec::new();
    let mut raw = Vec::new();
    if item.snapshot.0.size > 0 {
        if item.snapshot.0.payload == "raw" {
            let rows = q::ranges(source, end).fetch_all(&mut **db).await?;
            ensure!(!rows.is_empty(), Error::SourceUnavailable);
            for row in rows {
                ensure!(
                    row.offset_bytes == end && row.length > 0,
                    Error::SourceUnavailable
                );
                end = end
                    .checked_add(row.length)
                    .ok_or(Error::SourceUnavailable)?;
                units.insert(("raw", row.source.id));
                raw.push(row.source.id);
            }
        } else {
            let rows = q::extents(source, end).fetch_all(&mut **db).await?;
            ensure!(!rows.is_empty(), Error::SourceUnavailable);
            for (offset, length, chunk, fragment, pack) in rows {
                ensure!(
                    offset == end && length > 0 && fragment.is_none(),
                    Error::SourceUnavailable
                );
                end = end
                    .checked_add(i64::from(length))
                    .ok_or(Error::SourceUnavailable)?;
                chunks.push((chunk.ok_or(Error::SourceUnavailable)?, pack));
                units.insert(if let Some(pack) = pack {
                    ("pack", pack)
                } else {
                    ("chunk", chunk.ok_or(Error::SourceUnavailable)?)
                });
            }
        }
    }
    ensure!(end <= item.snapshot.0.size, Error::SourceUnavailable);
    if run.source_storage()? != run.storage()? && !chunks.is_empty() {
        let ids: Vec<_> = chunks
            .iter()
            .map(|(id, _)| *id)
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let layouts: Vec<(Id, Option<Id>, bool, bool)> =
            super::super::queries::transfer::layouts(&ids)
                .build_query_as()
                .fetch_all(&mut **db)
                .await?;
        ensure!(layouts.len() == ids.len(), Error::SourceUnavailable);
        if layouts
            .iter()
            .any(|(_, _, ready, pending)| !ready && *pending)
        {
            return Ok(());
        }
        ensure!(
            layouts.iter().all(|(_, _, ready, _)| *ready),
            Error::SourceUnavailable
        );
        chunks = layouts
            .into_iter()
            .map(|(id, pack, _, _)| (id, pack))
            .collect();
        units.retain(|(source_type, _)| *source_type == "raw");
        for (id, pack) in &chunks {
            units.insert(pack.map_or(("chunk", *id), |id| ("pack", id)));
        }
    }
    if !units.is_empty() {
        let units = units.into_iter().collect::<Vec<_>>();
        let added = q::units(run.task_id, &units)
            .build()
            .execute(&mut **db)
            .await?
            .rows_affected() as i64;
        let cross = run.source_storage()? != run.storage()?;
        super::super::transfer_capture::raw(
            db,
            &raw,
            added > 0,
            if cross {
                Some((run.task_id, run.read_storage()?))
            } else {
                None
            },
        )
        .await?;
        run.progress.counts.sources += added;
        if cross {
            super::super::transfer_capture::capture(db, run.task_id, run.read_storage()?, &chunks)
                .await?;
            if added > 0
                && let Some(mut cleanup) =
                    super::super::transfer_capture::unused(run.task_id, &units)
            {
                run.progress.counts.sources -=
                    cleanup.build().execute(&mut **db).await?.rows_affected() as i64;
            }
        }
    }
    q::advance(
        item.id,
        if end == item.snapshot.0.size {
            "planned"
        } else {
            "planning"
        },
        if end == item.snapshot.0.size { 0 } else { end },
    )
    .execute(&mut **db)
    .await?;
    Ok(())
}

pub(in super::super) async fn verification(
    db: &mut Tx<'_>,
    task: Execution,
    run: &mut q::Run,
    limit: crate::model::transfer::BatchLimit,
) -> Result<Step> {
    ensure!(run.phase == "verify", Error::OperationAborted);
    if run.options.0.external() {
        return Ok(
            super::super::transactions::replication_remote::preflight(db, run)
                .await?
                .unwrap_or(Step::Continue),
        );
    }
    if run.source_storage()? != run.storage()? {
        if let Some(mut unit) = super::super::queries::transfer::pending(run.task_id)
            .fetch_optional(&mut **db)
            .await?
        {
            if let Some(scan) =
                super::super::transactions::transfer::scan(db, run, &mut unit).await?
            {
                return Ok(Step::Scan(scan));
            }
            if unit.state == "copying" || (unit.state == "selected" && unit.source_type != "raw") {
                return Ok(super::super::transactions::transfer::prepare(
                    db, task, run, &mut unit, limit,
                )
                .await?
                .unwrap_or(Step::Continue));
            }
            return Ok(Step::Continue);
        }
        run.phase = "publish".into();
        save(db, run).await?;
        return Ok(Step::Continue);
    }
    let Some(id) = q::unverified(run.task_id, run.generation)
        .fetch_optional(&mut **db)
        .await?
    else {
        run.phase = "publish".into();
        save(db, run).await?;
        return Ok(Step::Continue);
    };
    let source = q::raw(id).fetch_one(&mut **db).await?;
    source.validate()?;
    if source.pending_upload {
        return Ok(Step::Continue);
    }
    ensure!(
        source.home_storage() == run.storage()?
            && matches!(source.medium.as_str(), "local" | "shared"),
        Error::SourceUnavailable
    );
    Ok(Step::Verify {
        storage: source.storage_id,
        sources: vec![source],
    })
}

pub(in super::super) async fn verified(
    db: &mut Tx<'_>,
    task: Execution,
    sources: &[RawSource],
) -> Result<()> {
    let mut run = owned(db, task).await?;
    ensure!(
        run.phase == "verify" && sources.len() == 1,
        Error::OperationAborted
    );
    for source in sources {
        let current = q::raw(source.id).fetch_one(&mut **db).await?;
        current.validate()?;
        ensure!(
            !current.pending_upload && model::same_source(source, &current),
            Error::SourceUnavailable
        );
        run.progress.counts.verified += q::verified(task.id, &current, run.generation)
            .execute(&mut **db)
            .await?
            .rows_affected() as i64;
    }
    save(db, &run).await
}

async fn publish(db: &mut Tx<'_>, task: Execution, run: &mut q::Run) -> Result<()> {
    let item = q::pending(task.id, "copying")
        .fetch_optional(&mut **db)
        .await?;
    let item = if item.is_some() {
        item
    } else {
        q::pending(task.id, "planned")
            .fetch_optional(&mut **db)
            .await?
    };
    let Some(item) = item else {
        if changes::advance(db, run).await? {
            return Ok(());
        }
        if !super::super::transactions::transfer::cleanup(db, run.task_id).await? {
            return Ok(());
        }
        if run.redundancy_id.is_some() {
            return super::super::transactions::redundancy::finish(db, run).await;
        }
        run.phase = "complete".into();
        q::task_state(
            task.id,
            if run.progress.counts.conflicts == 0 {
                "completed"
            } else {
                "failed"
            },
            if run.progress.counts.conflicts == 0 {
                None
            } else {
                Some("replication_conflicts")
            },
        )
        .execute(&mut **db)
        .await?;
        return Ok(());
    };
    if !current(db, run, &item).await? {
        return finish_item(db, run, &item, "conflict", None, Some("source_changed")).await;
    }
    let options = &run.options.0;
    let target = q::source(options.target_bucket, &item.target_key)
        .fetch_optional(&mut **db)
        .await?;
    if target.as_ref().map(|s| s.id) != item.target_version {
        return finish_item(db, run, &item, "conflict", None, Some("target_changed")).await;
    }
    if item.candidate.is_none() {
        if let Some(target) = &target {
            let equal = equivalent(db, &item, target).await?;
            let mut expected = item.snapshot.0.clone();
            expected.public = options
                .permissions
                .public(expected.public, Some(target.public_read));
            expected.payload = target.payload_type.clone();
            if run.replica_link.is_none()
                && equal
                && reusable(db, &item, target).await?
                && options.operation == Operation::Copy
                && target.snapshot() == expected
            {
                return finish_item(db, run, &item, "skipped", Some(target.id), None).await;
            }
            if !equal && !changes::owned(&item, target) && options.conflict != Conflict::Overwrite {
                return finish_item(
                    db,
                    run,
                    &item,
                    if options.conflict == Conflict::Skip {
                        "skipped"
                    } else {
                        "conflict"
                    },
                    None,
                    Some("target_exists"),
                )
                .await;
            }
        }
    }
    let profile = q::profile(options.target_bucket)
        .fetch_one(&mut **db)
        .await?;
    ensure!(
        profile == (run.storage()?, run.profile_revision()?),
        s3s::s3_error!(OperationAborted, "storage profile changed")
    );
    let candidate = if let Some(id) = item.candidate {
        if q::adopt(id, task).execute(&mut **db).await?.rows_affected() != 1 {
            q::replan(item.id).execute(&mut **db).await?;
            run.phase = "plan".into();
            return Ok(());
        }
        if run.mode != "single" {
            q::renew(id).execute(&mut **db).await?;
            transactions::create_write_lease(db, id, 120).await?;
        }
        id
    } else {
        let input = StreamCreate {
            authority: Permit::system(),
            bucket: options.target_bucket,
            key: item.target_key.clone(),
            purpose: crate::model::StreamPurpose::Copy,
            metadata: item.snapshot.0.metadata.clone(),
            public: false,
            completion: None,
            owner: Some((task.id, task.token)),
        };
        let id = transactions::create_stream_in(db, input, (run.mode != "single").then_some(120))
            .await?;
        q::candidate(item.id, id).execute(&mut **db).await?;
        id
    };
    let source = item.source_pin.ok_or(Error::SourceUnavailable)?;
    let projection_source = if item.reuse_target {
        target.as_ref().ok_or(Error::OperationAborted)?.id
    } else {
        source
    };
    let raw = if item.reuse_target {
        target
            .as_ref()
            .is_some_and(|target| target.payload_type == "raw")
    } else {
        item.snapshot.0.payload == "raw"
    };
    let mut end = item.position_bytes;
    if end < item.snapshot.0.size {
        if run.source_storage()? != run.storage()? && !item.reuse_target {
            end = super::super::transactions::transfer::project(
                db,
                run,
                candidate,
                source,
                item.snapshot.0.payload == "raw",
                end,
                item.snapshot.0.size,
            )
            .await?;
        } else if raw {
            let rows = q::ranges(projection_source, end)
                .fetch_all(&mut **db)
                .await?;
            let (start, next, ids) = crate::model::raw::copy_window(run.storage()?, &rows)?;
            ensure!(
                start == end && next <= item.snapshot.0.size && next > end,
                Error::SourceUnavailable
            );
            for id in ids {
                if item.reuse_target {
                    continue;
                }
                let proof = q::proof(task.id, id, run.generation)
                    .fetch_optional(&mut **db)
                    .await?
                    .flatten();
                let current = q::raw(id).fetch_one(&mut **db).await?;
                if proof
                    .as_ref()
                    .is_none_or(|proof| !model::same_source(&proof.0, &current))
                {
                    q::invalidate(task.id, id).execute(&mut **db).await?;
                    q::abandon(candidate).execute(&mut **db).await?;
                    q::replan(item.id).execute(&mut **db).await?;
                    run.phase = "plan".into();
                    return Ok(());
                }
            }
            transactions::copy_raw_references_in(
                db,
                candidate,
                projection_source,
                run.storage()?,
                run.profile_revision()?,
                &rows,
            )
            .await?;
            end = next;
        } else {
            let rows = q::extents(projection_source, end)
                .fetch_all(&mut **db)
                .await?;
            ensure!(!rows.is_empty(), Error::SourceUnavailable);
            let mut chunks = std::collections::BTreeSet::new();
            for (offset, length, chunk, fragment, _) in rows {
                ensure!(
                    offset == end && length > 0 && fragment.is_none(),
                    Error::SourceUnavailable
                );
                end += i64::from(length);
                chunks.insert(chunk.ok_or(Error::SourceUnavailable)?);
            }
            ensure!(end <= item.snapshot.0.size, Error::SourceUnavailable);
            transactions::copy_chunk_references_in(
                db,
                candidate,
                projection_source,
                item.position_bytes,
                end,
                &chunks.into_iter().collect::<Vec<_>>(),
            )
            .await?;
        }
    }
    if end < item.snapshot.0.size {
        q::advance(item.id, "copying", end)
            .execute(&mut **db)
            .await?;
        return Ok(());
    }
    if item.reuse_target {
        ensure!(
            reusable(db, &item, target.as_ref().ok_or(Error::OperationAborted)?).await?,
            Error::SourceUnavailable
        );
    }
    let public = options.permissions.public(
        item.snapshot.0.public,
        target.as_ref().map(|s| s.public_read),
    );
    queries::set_stream_public(candidate, public)
        .execute(&mut **db)
        .await?;
    q::finish_stream(
        candidate,
        item.snapshot.0.size,
        &item.snapshot.0.etag,
        item.snapshot.0.checksums.clone(),
    )
    .execute(&mut **db)
    .await?;
    if run.replica_link.is_some() {
        super::super::replica_transactions::prepared(
            db,
            run.task_id,
            candidate,
            if raw { "raw" } else { "chunks" },
        )
        .await?;
        q::finish_item(item.id, "completed", Some(candidate), None)
            .execute(&mut **db)
            .await?;
        run.progress.counts.completed += 1;
        return Ok(());
    }
    let job = StorageMigration {
        source_bucket: options.source_bucket,
        source_key: item.source_key.clone(),
        source_version: source,
        target_bucket: options.target_bucket,
        target_key: item.target_key.clone(),
        target_version: item.target_version,
        action: if options.operation == Operation::Move {
            "move"
        } else {
            "copy"
        }
        .into(),
        public_read: public,
    };
    let result = if run.frozen() {
        transactions::publish_import_in(
            db,
            task,
            candidate,
            options.target_bucket,
            &item.target_key,
            item.target_version,
            public,
        )
        .await
    } else {
        let expected_public =
            (options.permissions == Permissions::Inherit).then_some(item.snapshot.0.public);
        transactions::publish_migration_in(
            db,
            task.id,
            task.token,
            candidate,
            &job,
            expected_public,
        )
        .await
    };
    if let Err(error) = result {
        if error.is::<crate::model::ReplicaPending>() {
            q::advance(item.id, "copying", end)
                .execute(&mut **db)
                .await?;
            super::super::replica_transactions::park(db, task).await?;
            return Ok(());
        }
        return Err(error);
    }
    finish_item(db, run, &item, "completed", Some(candidate), None).await
}

async fn cancel(db: &mut Tx<'_>, run: &mut q::Run) -> Result<()> {
    if !changes::cancel(db, run).await? {
        return Ok(());
    }
    let rows = q::live(run.task_id).fetch_all(&mut **db).await?;
    if rows.is_empty() {
        if !super::super::transactions::transfer::cleanup(db, run.task_id).await? {
            return Ok(());
        }
        if run.redundancy_id.is_some() {
            return super::super::transactions::redundancy::finish(db, run).await;
        }
        run.phase = "cancelled".into();
        q::task_state(run.task_id, "completed", None)
            .execute(&mut **db)
            .await?;
    } else {
        for item in rows {
            finish_item(db, run, &item, "cancelled", None, None).await?;
        }
    }
    Ok(())
}

pub(in super::super) async fn complete_verification(
    db: &mut Tx<'_>,
    task: Execution,
    items: &[crate::model::node_work::RawHash],
    outcomes: &[crate::model::node_work::Outcome],
) -> Result<(i64, bool, Option<&'static str>)> {
    ensure!(
        items.len() == 1 && outcomes.len() == 1,
        Error::NodeOperationConflict
    );
    match &outcomes[0] {
        crate::model::node_work::Outcome::Hashed { hash } => {
            ensure!(
                hash.len() == 32 && items[0].hash.is_none(),
                Error::NodeOperationConflict
            );
            verified(db, task, &[items[0].source.clone()]).await?;
            Ok((0, false, None))
        }
        crate::model::node_work::Outcome::Retry => Ok((0, false, Some("backend_io_failed"))),
        _ => Err(Error::NodeOperationConflict.into()),
    }
}
