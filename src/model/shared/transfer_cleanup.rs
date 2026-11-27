use super::{Error, Result, Tx, ensure, q, r};
use sqlx::QueryBuilder;
use uuid::Uuid;

pub(crate) async fn cleanup(db: &mut Tx<'_>, task: Uuid) -> Result<bool> {
    let units = q::cleanup(task).fetch_all(&mut **db).await?;
    if units.is_empty() {
        return Ok(true);
    }
    for (sql, order) in [q::CLEANUP_SPANS, q::CLEANUP_PARTS, q::CLEANUP_MEMBERS] {
        let mut query = QueryBuilder::<q::Db>::new(sql);
        let mut ids = query.separated(",");
        for &(id, _) in &units {
            ids.push_bind(id);
        }
        ids.push_unseparated(order);
        if query.build().execute(&mut **db).await?.rows_affected() > 0 {
            return Ok(false);
        }
    }
    for (id, candidate) in units {
        if let Some(candidate) = candidate {
            r::abandon(candidate).execute(&mut **db).await?;
        }
        ensure!(
            q::release(id).execute(&mut **db).await?.rows_affected() == 1,
            Error::OperationAborted
        );
    }
    Ok(false)
}
