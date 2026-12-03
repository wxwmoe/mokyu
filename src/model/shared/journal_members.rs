use super::{journal_snapshots as q, storage_payload::Tx};
use crate::model::journal::snapshots::Member;
use anyhow::Result;
use uuid::Uuid;

pub(in super::super) async fn save(
    tx: &mut Tx<'_>,
    owner: Uuid,
    family: i64,
    bucket: Uuid,
    members: &[Member],
) -> Result<()> {
    for batch in members.chunks(256) {
        let mut insert = q::members();
        insert.push_values(batch, |mut row, member| {
            let item = &member.item;
            row.push_bind(owner)
                .push_bind(family)
                .push_bind(bucket)
                .push_bind(item.generation)
                .push_bind(item.seq)
                .push_bind(q::member_key(&item.object_key))
                .push_bind(item.deleted)
                .push_bind(member.bytes);
        });
        insert.build().execute(&mut **tx).await?;
        let live: Vec<_> = batch
            .iter()
            .filter(|m| !m.item.deleted)
            .map(|m| m.item.seq)
            .collect();
        if !live.is_empty() {
            q::archive(bucket, &live).execute(&mut **tx).await?;
            q::hold(bucket, &live).execute(&mut **tx).await?;
        }
    }
    Ok(())
}
