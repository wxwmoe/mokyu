use super::{collect, queries};
use anyhow::Result;
use sqlx::PgPool;
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn postgres_node_gc_byte_budget() -> Result<()> {
    assert_eq!(
        std::env::var("MOKYU_TEST_ALLOW_STATE_CHANGES")?,
        "isolated-only"
    );
    let url = std::fs::read_to_string(std::env::var("MOKYU_TEST_DATABASE_URL_FILE")?)?;
    let pool = PgPool::connect(url.trim()).await?;
    crate::model::backend::postgres::migration::run(&mut *pool.acquire().await?).await?;
    for (budget, expected) in [
        (Some("4KiB"), 1i64),
        (Some("1KiB"), 1),
        (Some("6KiB"), 2),
        (None, 3),
    ] {
        let mut tx = pool.begin().await?;
        let storage = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO storages(id,name,type,path) VALUES($1,'budget','local','/data/budget')",
        )
        .bind(storage)
        .execute(&mut *tx)
        .await?;
        sqlx::query("INSERT INTO storage_profiles(storage_id) VALUES($1)")
            .bind(storage)
            .execute(&mut *tx)
            .await?;
        let mut profile = queries::storage_profile(storage)
            .fetch_one(&mut *tx)
            .await?;
        profile.maintenance_byte_budget = budget.map(str::to_owned);
        profile.unreferenced_grace = "1s".into();
        for byte in 1..=3u8 {
            sqlx::query("INSERT INTO chunks(id,hash,raw_size,state,encryption_algorithm,storage_id,unreferenced_at) VALUES($1,$2,3072,'ready','none',$3,now()-interval '1 day')")
                .bind(Uuid::now_v7()).bind(vec![byte; 32]).bind(storage).execute(&mut *tx).await?;
        }
        collect(&mut tx, storage, 4, &profile, true).await?;
        let retired: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM chunks WHERE storage_id=$1 AND state='deleted'",
        )
        .bind(storage)
        .fetch_one(&mut *tx)
        .await?;
        assert_eq!(retired, expected, "budget {budget:?}");
        tx.rollback().await?;
    }
    Ok(())
}
