use crate::model::journal::snapshots::Member;
use anyhow::Result;
use sqlx::{QueryBuilder, Sqlite, SqliteConnection, types::Json};
use uuid::Uuid;

pub(in super::super) async fn save(
    db: &mut SqliteConnection,
    owner: Uuid,
    family: i64,
    bucket: Uuid,
    members: &[Member],
) -> Result<()> {
    for batch in members.chunks(256) {
        let mut query = QueryBuilder::<Sqlite>::new(
            "INSERT INTO journal_snapshot_members(owner,family,bucket_id,generation,seq,object_key,deleted,encoded_bytes) ",
        );
        query.push_values(batch, |mut row, member| {
            let item = &member.item;
            row.push_bind(owner)
                .push_bind(family)
                .push_bind(bucket)
                .push_bind(item.generation)
                .push_bind(item.seq)
                .push_bind(item.object_key.as_bytes().to_vec())
                .push_bind(item.deleted)
                .push_bind(member.bytes);
        });
        query.build().execute(&mut *db).await?;
        let live: Vec<_> = batch
            .iter()
            .filter(|m| !m.item.deleted)
            .map(|m| m.item.seq)
            .collect();
        if live.is_empty() {
            continue;
        }
        sqlx::query(
            "INSERT INTO journal_snapshot_inputs(bucket_id,seq,page,encrypted)
             SELECT bucket_id,seq,page,encrypted FROM journal_drafts
             WHERE bucket_id=? AND seq IN (SELECT value FROM json_each(?)) ON CONFLICT DO NOTHING",
        )
        .bind(bucket)
        .bind(Json(&live))
        .execute(&mut *db)
        .await?;
        sqlx::query(
            "INSERT INTO journal_snapshot_holds(bucket_id,seq,storage_id,unit,address,block_key)
             SELECT bucket_id,seq,storage_id,unit,address,block_key FROM journal_holds
             WHERE bucket_id=? AND seq IN (SELECT value FROM json_each(?)) ON CONFLICT DO NOTHING",
        )
        .bind(bucket)
        .bind(Json(&live))
        .execute(&mut *db)
        .await?;
    }
    Ok(())
}
