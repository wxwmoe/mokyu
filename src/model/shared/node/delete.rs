use super::{history, queries, queries::history as q, transactions};
use crate::{
    authorization::{Action, Permit, Principal},
    model::node_object::DeleteItem,
};
use anyhow::{Result, ensure};
use sqlx::Acquire;
use uuid::Uuid;

pub(super) async fn apply(
    tx: &mut q::Tx<'_>,
    principal: &Principal,
    bucket: Uuid,
    keys: &[String],
    versions: &[String],
) -> Result<Vec<DeleteItem>> {
    let permit = Permit::for_action(principal.clone(), bucket, Action::Delete);
    transactions::lock_permit(tx, &permit).await?;
    let (state, _) = queries::lock_bucket_uploads(bucket)
        .fetch_one(&mut **tx)
        .await?;
    ensure!(state == "active", s3s::s3_error!(OperationAborted));
    let versioned = q::mode(bucket, false).fetch_one(&mut **tx).await? != 0;
    let mut allow_versions = true;
    if versions.iter().any(|id| !id.is_empty()) {
        let permit = Permit::for_action(principal.clone(), bucket, Action::DeleteVersion);
        match transactions::lock_permit(tx, &permit).await {
            Ok(()) => {}
            Err(e)
                if e.downcast_ref::<s3s::S3Error>()
                    .is_some_and(|e| e.code() == &s3s::S3ErrorCode::AccessDenied) =>
            {
                allow_versions = false
            }
            Err(e) => return Err(e),
        }
    }
    // Lock distinct keys consistently, keeping repeated operations on each key in request order.
    let mut order: Vec<_> = (0..keys.len()).collect();
    order.sort_by_key(|&i| &keys[i]);
    let mut results = vec![DeleteItem::default(); keys.len()];
    if !allow_versions {
        order.retain(|&i| {
            if versions[i].is_empty() {
                return true;
            }
            results[i].error = Some("AccessDenied".into());
            false
        });
    }
    // A successful group needs one savepoint. Isolate an item only when a mutation fails.
    for group in order.chunks(64) {
        let mut pending = vec![group];
        while let Some(group) = pending.pop() {
            let mut scope = tx.begin().await?;
            let mut failure = None;
            for &i in group {
                match delete(&mut scope, bucket, versioned, &keys[i], &versions[i]).await {
                    Ok(marker) => results[i].marker = marker,
                    Err(e) => {
                        failure = Some(e);
                        break;
                    }
                }
            }
            if let Some(e) = failure {
                scope.rollback().await?;
                if !e.is::<s3s::S3Error>() && !e.is::<crate::model::Error>() {
                    return Err(e);
                }
                if let [i] = *group {
                    results[i] = DeleteItem {
                        marker: None,
                        error: Some(crate::app::internal(e).code().as_str().into()),
                    };
                } else {
                    let (first, second) = group.split_at(group.len() / 2);
                    pending.extend([second, first]);
                }
            } else {
                scope.commit().await?;
            }
        }
    }
    Ok(results)
}

async fn delete(
    tx: &mut q::Tx<'_>,
    bucket: Uuid,
    versioned: bool,
    key: &str,
    version: &str,
) -> Result<Option<String>> {
    let row = if version.is_empty() {
        transactions::change_locked(tx, bucket, key, None, None, None).await?;
        if !versioned {
            return Ok(None);
        }
        q::one(tx, bucket, key, None).await?
    } else {
        history::delete(tx, bucket, key, version).await?
    };
    Ok(row.filter(|v| v.stream.is_none()).map(|v| v.version_id))
}
