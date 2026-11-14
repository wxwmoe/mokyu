use crate::{
    model::storage_transfer::GRANT_LIMIT,
    rpc::{
        transport::{
            channel::{self, Receiver},
            noise::Lane,
            peers::Contacts,
        },
        wire,
    },
};
use futures_util::{Stream, stream};
use prost::Message;
use std::{sync::Arc, time::Duration};
use tonic::Status;
use uuid::Uuid;
use wire::NodeMethod::*;

pub(super) struct Client {
    pub contacts: Arc<Contacts>,
    pub node: Uuid,
    pub url: String,
    pub timeout: Duration,
}
pub(crate) fn lane(method: wire::NodeMethod) -> Lane {
    match method {
        StorageNodeRead | StorageNodeWrite | StorageNodeForward | StorageNodeInventory
        | StorageNodeLayouts => Lane::Data,
        _ => Lane::Control,
    }
}
impl Client {
    pub(super) async fn responses<
        I: Message + Send + 'static,
        O: Message + Default + Send + 'static,
    >(
        &self,
        method: wire::NodeMethod,
        input: impl Stream<Item = I> + Send + 'static,
    ) -> Result<Receiver<O>, Status> {
        let conn = self
            .contacts
            .connection(self.node, &self.url, lane(method))
            .await
            .map_err(|e| {
                tracing::debug!(error=%e,"storage connection unavailable");
                Status::unavailable("storage connection unavailable")
            })?;
        channel::exchange(&conn, method, input, 1024 * 1024, GRANT_LIMIT, self.timeout).await
    }
    pub(super) async fn result<I: Message + Send + 'static>(
        &self,
        method: wire::NodeMethod,
        input: impl Stream<Item = I> + Send + 'static,
    ) -> Result<wire::StorageResult, Status> {
        let mut responses = self.responses(method, input).await?;
        let result = responses
            .message()
            .await?
            .ok_or_else(|| Status::data_loss("missing storage receipt"))?;
        if responses.message().await?.is_some() {
            return Err(Status::data_loss("duplicate storage receipt"));
        }
        Ok(result)
    }
    pub(super) async fn command(
        &self,
        method: wire::NodeMethod,
        input: wire::StorageRequest,
    ) -> Result<wire::StorageResult, Status> {
        tokio::time::timeout(
            self.timeout,
            self.result(method, stream::once(async move { input })),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("storage request timed out"))?
    }
}
