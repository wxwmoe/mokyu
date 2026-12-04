use super::refresh_parent_progress;
use anyhow::Result;
use sqlx::PgPool;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn simultaneous_children_complete_parent() -> Result<()> {
    assert_eq!(
        std::env::var("MOKYU_TEST_ALLOW_STATE_CHANGES")?,
        "isolated-only"
    );
    let url = std::fs::read_to_string(std::env::var("MOKYU_TEST_DATABASE_URL_FILE")?)?;
    let pool = PgPool::connect(url.trim()).await?;
    crate::model::backend::postgres::migration::run(&mut *pool.acquire().await?).await?;
    let parent: Uuid = sqlx::query_scalar("INSERT INTO tasks(task_type,state,batch_total) VALUES('integrity','running',2) RETURNING id")
        .fetch_one(&pool).await?;
    let children: Vec<Uuid> = sqlx::query_scalar("INSERT INTO tasks(task_type,state,parent_task_id) SELECT 'integrity','running',$1 FROM generate_series(1,2) RETURNING id")
        .bind(parent).fetch_all(&pool).await?;
    let mut gate = pool.begin().await?;
    sqlx::query("SELECT id FROM tasks WHERE id=$1 FOR NO KEY UPDATE")
        .bind(parent)
        .execute(&mut *gate)
        .await?;
    let mut pids = Vec::<i32>::new();
    let mut finishes = Vec::new();
    for child in children {
        let mut tx = pool.begin().await?;
        pids.push(
            sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *tx)
                .await?,
        );
        sqlx::query("UPDATE tasks SET state='completed' WHERE id=$1")
            .bind(child)
            .execute(&mut *tx)
            .await?;
        finishes.push(tokio::spawn(async move {
            refresh_parent_progress(&mut tx, parent).await?;
            tx.commit().await?;
            Ok::<_, anyhow::Error>(())
        }));
    }
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let waiting: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE pid=ANY($1) AND wait_event_type='Lock'")
                .bind(&pids).fetch_one(&pool).await?;
            if waiting == 2 {
                return Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await??;
    gate.commit().await?;
    for finish in finishes {
        finish.await??;
    }
    let progress: (String, i64, i64) =
        sqlx::query_as("SELECT state,batch_completed,processed FROM tasks WHERE id=$1")
            .bind(parent)
            .fetch_one(&pool)
            .await?;
    sqlx::query("DELETE FROM tasks WHERE parent_task_id=$1 OR id=$1")
        .bind(parent)
        .execute(&pool)
        .await?;
    assert_eq!(progress, ("completed".into(), 2, 2));
    Ok(())
}
