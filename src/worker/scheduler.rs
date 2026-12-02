use crate::app::App;
use crate::config;
use crate::model::task::Execution;
use anyhow::{Context, Result};
use futures_util::StreamExt;
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

pub(crate) async fn flush(app: Arc<App>) -> Result<()> {
    anyhow::ensure!(
        app.draining.load(std::sync::atomic::Ordering::Acquire),
        "flush worker requires shutdown"
    );
    // A paused CDC conversion must not occupy the last shutdown flush worker.
    worker(app, 2).await
}

pub async fn run(app: Arc<App>) -> Result<()> {
    if app.role == "single" {
        return run_single(app).await;
    }
    anyhow::ensure!(
        app.role == "control",
        "local cluster workers require control"
    );
    worker(app, 0).await
}

async fn run_single(app: Arc<App>) -> Result<()> {
    let limits = [
        app.budget
            .cpu_jobs
            .min(app.budget.read_concurrency)
            .clamp(1, 4),
        app.budget.cpu_jobs.clamp(1, 4),
        app.budget
            .cpu_jobs
            .min(app.budget.upload_concurrency)
            .clamp(1, 4),
    ];
    let (completed, receiver) = tokio::sync::mpsc::channel(limits.iter().sum());
    let mut queues = Vec::new();
    let mut workers = futures_util::stream::FuturesUnordered::new();
    for (class, limit) in limits.into_iter().enumerate() {
        let (sender, receiver) = tokio::sync::mpsc::channel(limit);
        queues.push(sender);
        let receiver = Arc::new(tokio::sync::Mutex::new(receiver));
        for _ in 0..limit {
            workers.push(single_worker(
                app.clone(),
                class,
                receiver.clone(),
                completed.clone(),
            ));
        }
    }
    tokio::select! {
        result = dispatch_single(app, limits, queues, receiver) => result,
        result = workers.next() => result.context("single workers stopped")?,
    }
}

async fn single_worker(
    app: Arc<App>,
    class: usize,
    receiver: Arc<tokio::sync::Mutex<tokio::sync::mpsc::Receiver<Execution>>>,
    completed: tokio::sync::mpsc::Sender<(Uuid, usize)>,
) -> Result<()> {
    loop {
        let task = receiver
            .lock()
            .await
            .recv()
            .await
            .context("single dispatcher stopped")?;
        execute(app.clone(), task.id, task.token).await?;
        completed.send((task.id, class)).await?;
    }
}

async fn dispatch_single(
    app: Arc<App>,
    limits: [usize; 3],
    queues: Vec<tokio::sync::mpsc::Sender<Execution>>,
    mut completed: tokio::sync::mpsc::Receiver<(Uuid, usize)>,
) -> Result<()> {
    let mut occupied = [0usize; 3];
    let mut active = std::collections::HashSet::new();
    loop {
        // Register before querying so a committed enqueue cannot race the wait.
        let notified = app.wake_tasks.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        for class in 0..limits.len() {
            let mut upload_enqueued = false;
            while occupied[class] < limits[class] {
                let ids: Vec<Uuid> = active.iter().copied().collect();
                let (_, task) = claim(&app, class as i32, &ids, None).await?;
                let Some(task) = task else {
                    if class == 2 && !upload_enqueued {
                        upload_enqueued = true;
                        match app.enqueue_upload().await {
                            Ok(true) => continue,
                            Ok(false) => {}
                            Err(error) => {
                                tracing::warn!(%error, "pending upload scheduling failed")
                            }
                        }
                    }
                    break;
                };
                upload_enqueued = false;
                active.insert(task.id);
                occupied[class] += 1;
                queues[class].send(task).await?;
            }
        }
        let mut delay = Duration::from_secs(30);
        if occupied[2] < limits[2]
            && !app.maintenance.load(std::sync::atomic::Ordering::Acquire)
            && app.ensure_mode().is_ok()
            && let Some(next) =
                retry_schedule(async || app.upload_cache.next_attempt().await).await?
        {
            delay = (next - chrono::Utc::now())
                .to_std()
                .unwrap_or(Duration::from_secs(1))
                .min(delay);
        }
        #[cfg(feature = "fault-injection")]
        crate::faults::point("scheduler-before-wait").await;
        tokio::select! {
            _ = &mut notified => {},
            result = completed.recv() => {
                let (id, class) = result.context("single workers stopped")?;
                active.remove(&id);
                occupied[class] -= 1;
            },
            _ = tokio::time::sleep(delay) => {},
        }
    }
}

async fn renew_lease(app: Arc<App>, id: Uuid, token: Uuid) -> Result<bool> {
    loop {
        tokio::time::sleep(Duration::from_secs(30)).await;
        let result = async { app.cluster()?.renew_task(id, token).await }.await;
        match result {
            Ok(true) => {}
            Ok(_) => {
                tracing::warn!(task_id=%id, "task lease was lost; result will be discarded");
                return Ok(false);
            }
            Err(error) => {
                tracing::warn!(task_id=%id, %error, "task lease renewal failed");
            }
        }
    }
}

async fn retry_schedule<T>(mut query: impl AsyncFnMut() -> Result<T>) -> Result<T> {
    let mut delay = Duration::from_millis(250);
    loop {
        let error = match query().await {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        let transient = match error.downcast_ref::<sqlx::Error>() {
            Some(sqlx::Error::PoolTimedOut | sqlx::Error::Io(_)) => true,
            Some(sqlx::Error::Database(db)) => {
                matches!(db.code().as_deref(), Some("40001" | "40P01" | "55P03"))
                    || db
                        .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                        .is_some_and(|e| matches!(e.number(), 1020 | 1205 | 1213))
                    || db
                        .try_downcast_ref::<sqlx::sqlite::SqliteError>()
                        .and_then(|e| sqlx::error::DatabaseError::code(e)?.parse::<i32>().ok())
                        .is_some_and(|code| matches!(code & 255, 5 | 6))
            }
            _ => false,
        };
        if !transient && !error.is::<crate::model::task::UnconfirmedClaim>() {
            return Err(error);
        }
        tracing::warn!(%error, ?delay, "task scheduler will retry");
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(10));
    }
}

async fn claim(
    app: &App,
    class: i32,
    active: &[Uuid],
    admission: Option<&Arc<crate::cluster::handoff::Admission>>,
) -> Result<(Option<crate::cluster::handoff::Permit>, Option<Execution>)> {
    let token = Uuid::new_v4();
    let mut unconfirmed = None;
    retry_schedule(async || {
        let permit = if let Some(admission) = admission {
            loop {
                if let Some(permit) = admission.enter() {
                    break Some(permit);
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        } else {
            None
        };
        let id = if let Some(id) = unconfirmed {
            // Lock the original task before dispatching a claim whose commit reply was lost.
            app.task_execution
                .resolve_claim(id, token)
                .await?
                .then_some(id)
        } else {
            #[cfg(feature = "fault-injection")]
            if crate::faults::requested("task-claim-pool-timeout") {
                return Err(sqlx::Error::PoolTimedOut.into());
            }
            let input = crate::model::TaskClaim {
                draining: app.draining.load(std::sync::atomic::Ordering::Acquire),
                class,
                active,
                token,
            };
            let result = if app.role == "single" {
                app.task_execution.claim(input).await
            } else {
                app.cluster()?
                    .claim_task(
                        input,
                        app.node
                            .get()
                            .context("cluster task claim requires a registered node")?,
                        &app.role,
                        &app.secrets.credential_key,
                    )
                    .await
            };
            if let Err(error) = &result
                && let Some(claim) = error.downcast_ref::<crate::model::task::UnconfirmedClaim>()
            {
                unconfirmed = Some(claim.0);
            }
            result?
        };
        Ok((permit, id.map(|id| Execution { id, token })))
    })
    .await
}

async fn worker(app: Arc<App>, class: i32) -> Result<()> {
    loop {
        let (_control, task) = claim(&app, class, &[], Some(&app.control_admission)).await?;
        let Some(Execution { id, token }) = task else {
            if class == 2 {
                match app.enqueue_upload().await {
                    Ok(true) => continue,
                    Ok(false) => {}
                    Err(e) => tracing::warn!(error=%e,"pending upload scheduling failed"),
                }
            }
            tokio::select! {_=app.wake_tasks.notified()=>{},_=tokio::time::sleep(Duration::from_secs(1))=>{}}
            continue;
        };
        #[cfg(feature = "fault-injection")]
        if app.role == "control" {
            crate::faults::point("control-task-claimed").await;
        }
        let ready = execute(app.clone(), id, token).await?;
        if ready {
            tokio::task::yield_now().await;
        } else {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

async fn execute(app: Arc<App>, id: Uuid, token: Uuid) -> Result<bool> {
    let crate::model::TaskRecord {
        task_type,
        state,
        bucket_id: bucket,
        cursor,
        detail,
        execution_token: task_token,
    } = app.task_execution.load(id).await?;
    let owned = app.task_execution.confirm(id, token).await?
        && state == "running"
        && task_token == Some(token);
    if !owned {
        return Ok(false);
    }
    if !crate::worker::task::fence(&app, id, token).await? {
        return Ok(false);
    }
    // Upload paths already wait when a source or another owner is not ready.
    let upload =
        matches!(task_type.as_str(), "upload" | "cache_flush") && detail["operation"] != "cdc";
    let notify_worker = app.deployment_mode() == "single_control"
        && task_type == "storage_migration"
        && detail["operation"] == "replication";
    let execution = Execution { id, token };
    let work = async {
        if matches!(task_type.as_str(), "gc" | "cleanup") {
            app.lifecycle_batch(execution, &task_type, &detail).await
        } else if task_type == "usage" {
            app.usage_batch(execution, detail.clone()).await
        } else if task_type == "purge" {
            app.purge_batch(
                execution,
                bucket.context("purge bucket disappeared")?,
                cursor.as_deref(),
            )
            .await
            .map(|_| false)
        } else if task_type == "sweep" {
            app.sweep_batch(execution, cursor.as_deref(), detail)
                .await
                .map(|_| false)
        } else if task_type == "integrity" && detail["operation"] == "external_test" {
            anyhow::ensure!(
                app.role == "single",
                "external tests require an execution node"
            );
            let assignment = app.external_buckets.prepare_test(execution).await?;
            let snapshot = crate::model::external::Snapshot::open_test(
                assignment.external_id,
                assignment.revision,
                &assignment.connection_encrypted,
                &app.secrets.credential_key,
            )?;
            let report =
                crate::storage::external_test::execute(assignment.plan.clone(), &snapshot).await?;
            app.external_buckets
                .finish_test(execution, &assignment.plan, &report)
                .await?;
            anyhow::ensure!(
                report.blocked.is_none(),
                "external connection test needs reconciliation"
            );
            Ok(false)
        } else if task_type == "integrity" {
            let timeout = if let Some(storage_id) = detail["storage_id"]
                .as_str()
                .and_then(|value| value.parse::<Uuid>().ok())
            {
                app.storage_profiles
                    .load(storage_id)
                    .await
                    .map(|profile| config::seconds(&profile.integrity_batch_timeout))??
            } else {
                config::seconds(&app.config.maintenance.max_duration)?
            };
            match tokio::time::timeout(
                Duration::from_secs(timeout),
                crate::storage::resource_gate::PRIORITY.scope(
                    crate::storage::resource_gate::MAINTENANCE,
                    async {
                        if detail.get("source_operation").is_some() {
                            app.source_batch(execution, detail).await
                        } else {
                            app.integrity_batch(execution, cursor.as_deref(), detail)
                                .await
                        }
                    },
                ),
            )
            .await
            {
                Ok(result) => result,
                Err(_) => Err(anyhow::anyhow!(
                    "integrity batch timed out waiting for database, resources or backend; resume to retry"
                )),
            }
        } else if task_type == "pack" || task_type == "unpack" {
            crate::storage::resource_gate::PRIORITY
                .scope(
                    crate::storage::resource_gate::MAINTENANCE,
                    app.pack_batch(execution, cursor.as_deref(), detail, task_type == "unpack"),
                )
                .await
        } else if detail["operation"] == "cdc" {
            crate::storage::resource_gate::PRIORITY
                .scope(
                    crate::storage::resource_gate::MAINTENANCE,
                    app.convert_raw(execution, detail),
                )
                .await
        } else if task_type == "upload" || task_type == "cache_flush" {
            crate::storage::resource_gate::PRIORITY
                .scope(
                    crate::storage::resource_gate::UPLOAD,
                    crate::upload::cache::FLUSH.scope(
                        task_type == "cache_flush",
                        app.upload_batch(execution, detail, task_type == "cache_flush"),
                    ),
                )
                .await
        } else if task_type == "storage_migration" && detail["operation"] == "native" {
            crate::storage::resource_gate::PRIORITY
                .scope(
                    crate::storage::resource_gate::MAINTENANCE,
                    app.native_replication_batch(execution, &detail),
                )
                .await
        } else if task_type == "storage_migration" && detail["operation"] == "mirroring" {
            app.mirror_batch(
                execution,
                bucket.context("mirroring bucket disappeared")?,
                detail,
            )
            .await
        } else if task_type == "storage_migration" && detail["operation"] == "tiering" {
            app.tier_batch(execution).await
        } else if task_type == "storage_migration" && detail["operation"] == "replication" {
            app.replication_batch(execution).await
        } else if task_type == "storage_migration" {
            crate::storage::resource_gate::PRIORITY
                .scope(
                    crate::storage::resource_gate::UPLOAD,
                    app.storage_migration_batch(id, token, detail),
                )
                .await
        } else if task_type == "rewrite" {
            let result = crate::storage::resource_gate::PRIORITY
                .scope(
                    crate::storage::resource_gate::MAINTENANCE,
                    app.rewrite_batch(id, token, cursor.as_deref(), detail),
                )
                .await;
            result
        } else {
            Err(anyhow::anyhow!("unknown maintenance task type"))
        }
    };
    let result = if app.role == "single" {
        work.await
    } else {
        tokio::select! {
            result = work => result,
            result = renew_lease(app.clone(), id, token) => result,
        }
    };
    app.task_execution
        .finish(crate::model::TaskFinish {
            execution,
            error: result.as_ref().err().map(|error| {
                if task_type == "storage_migration"
                    && let Some(code) = crate::model::replica_rejection(error)
                {
                    return code.to_owned();
                }
                error.to_string()
            }),
        })
        .await?;
    #[cfg(feature = "fault-injection")]
    crate::faults::point(&format!("task-finished-{token}")).await;
    if task_type == "gc" && result.is_err() {
        app.statistics
            .gc_failures
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    if notify_worker
        && result.is_ok()
        && !app.maintenance.load(std::sync::atomic::Ordering::Acquire)
        && !app.draining.load(std::sync::atomic::Ordering::Acquire)
    {
        app.notifications
            .hint(&crate::model::notification::Signal::Work(None));
        app.notifications.committed();
    }
    let ready = upload && result.is_ok();
    if let Err(e) = result {
        tracing::error!(task_id=%id,error=%e,"maintenance task stopped");
    }
    Ok(ready)
}

pub(crate) async fn prune_write_receipts(app: &App) -> Result<()> {
    const BATCH: i64 = 256;
    loop {
        let Some(_control) = app.control_admission.enter() else {
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        };
        match app.node_writes.prune_write_receipts(BATCH).await {
            Ok(count) if count == BATCH as u64 => {
                tokio::task::yield_now().await;
                continue;
            }
            Ok(_) => {}
            Err(error) => tracing::warn!(%error, "write receipt cleanup will retry"),
        }
        tokio::time::sleep(Duration::from_secs(10)).await;
    }
}

pub(crate) async fn recover_remote(app: Arc<App>) -> Result<()> {
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        match app.node_work.recover_work().await {
            Ok(targets) => {
                for target in targets {
                    app.notifications
                        .hint(&crate::model::notification::Signal::Work(target));
                }
            }
            Err(error) => tracing::warn!(%error,"remote work recovery will retry"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn scheduler_retries_pool_timeouts_and_propagates_lost_ownership() -> Result<()> {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_millis(200))
            .connect("sqlite::memory:")
            .await?;
        let mut held = Some(pool.acquire().await?);
        let mut attempts = 0;
        let started = tokio::time::Instant::now();
        let value = retry_schedule(async || {
            attempts += 1;
            if attempts == 3 {
                drop(held.take());
            }
            Ok(sqlx::query_scalar::<_, i64>("SELECT 1")
                .fetch_one(&pool)
                .await?)
        })
        .await?;
        assert_eq!((value, attempts), (1, 3));
        assert!(started.elapsed() >= Duration::from_millis(750));

        let error = retry_schedule(async || {
            attempts += 1;
            Err::<(), _>(crate::model::Error::NodeConflict.into())
        })
        .await
        .unwrap_err();
        assert_eq!(attempts, 4);
        assert_eq!(
            crate::model::error(&error),
            Some(crate::model::Error::NodeConflict)
        );
        Ok(())
    }
}
