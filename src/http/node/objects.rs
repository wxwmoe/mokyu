use super::*;

pub(super) fn prepared() -> Result<crate::node::request::Request> {
    let value = CURRENT
        .try_with(|value| value.borrow_mut().take())?
        .context("object request missing")?;
    let PreparedRequest::Control(value) = value else {
        anyhow::bail!(s3s::s3_error!(InvalidRequest));
    };
    Ok(value)
}

impl Gateway {
    pub(super) async fn delete(
        &self,
        request: S3Request<DeleteObjectInput>,
    ) -> Result<S3Response<DeleteObjectOutput>> {
        let i = request.input;
        let access = request
            .credentials
            .as_ref()
            .ok_or_else(|| s3s::s3_error!(AccessDenied))?;
        let rows = prepared()?
            .change(
                &self.reads,
                &access.access_key,
                &i.bucket,
                vec![i.key],
                None,
                i.if_match,
                i.version_id.clone().into_iter().collect(),
                None,
                false,
            )
            .await?
            .versions;
        Ok(S3Response::new(DeleteObjectOutput {
            version_id: rows.first().map(|r| r.version_id.clone()).or(i.version_id),
            delete_marker: rows.first().and_then(|r| r.marker.then_some(true)),
            ..Default::default()
        }))
    }

    pub(super) async fn delete_batch(
        &self,
        request: S3Request<DeleteObjectsInput>,
    ) -> Result<S3Response<DeleteObjectsOutput>> {
        let i = request.input;
        ensure!(
            i.delete.objects.len() <= 1000,
            s3s::s3_error!(InvalidArgument)
        );
        let access = request
            .credentials
            .as_ref()
            .ok_or_else(|| s3s::s3_error!(AccessDenied))?;
        let objects = i.delete.objects;
        let (keys, versions): (Vec<_>, Vec<_>) = objects
            .iter()
            .filter(|o| gateway::delete_item_error(o).is_none())
            .map(|o| (o.key.clone(), o.version_id.clone().unwrap_or_default()))
            .unzip();
        let count = keys.len();
        let reply = prepared()?
            .change(
                &self.reads,
                &access.access_key,
                &i.bucket,
                keys,
                None,
                None,
                versions,
                None,
                true,
            )
            .await?;
        ensure!(
            reply.items.len() == count,
            "incomplete batch delete receipt"
        );
        gateway::batch_delete_reply(
            objects,
            i.delete.quiet == Some(true),
            reply
                .items
                .into_iter()
                .map(|item| crate::model::node_object::DeleteItem {
                    marker: item.marker,
                    error: item.error,
                }),
        )
    }

    pub(super) async fn set_acl(
        &self,
        request: S3Request<PutObjectAclInput>,
    ) -> Result<S3Response<PutObjectAclOutput>> {
        gateway::reject_features(&request.headers)?;
        let i = request.input;
        ensure!(
            i.access_control_policy.is_none(),
            s3s::s3_error!(NotImplemented, "use private or public-read canned ACL")
        );
        let access = request
            .credentials
            .as_ref()
            .ok_or_else(|| s3s::s3_error!(AccessDenied))?;
        let public = gateway::canned(i.acl.as_ref())?;
        prepared()?
            .change(
                &self.reads,
                &access.access_key,
                &i.bucket,
                vec![i.key],
                Some(public),
                None,
                Vec::new(),
                None,
                false,
            )
            .await?;
        Ok(S3Response::new(PutObjectAclOutput::default()))
    }
}
