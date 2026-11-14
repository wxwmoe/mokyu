use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::json;

#[derive(Debug)]
pub(crate) struct HttpError(pub(crate) anyhow::Error);
#[derive(Clone)]
pub(crate) struct ErrorCode(pub String);
impl<E: Into<anyhow::Error>> From<E> for HttpError {
    fn from(e: E) -> Self {
        Self(e.into())
    }
}
impl IntoResponse for HttpError {
    fn into_response(self) -> Response {
        let Self(error) = self;
        let error = crate::app::quota::database_error(&error)
            .map(anyhow::Error::from)
            .unwrap_or(error);
        let this = Self(error);
        this.response()
    }
}
impl HttpError {
    fn s3_error(&self) -> Option<&s3s::S3Error> {
        self.0.downcast_ref().or_else(|| {
            let object_store::Error::Generic {
                store: "Mokyu",
                source,
            } = self.0.downcast_ref::<object_store::Error>()?
            else {
                return None;
            };
            let mut current: &(dyn std::error::Error + 'static) = source.as_ref();
            loop {
                if let Some(error) = current.downcast_ref() {
                    return Some(error);
                }
                current = current.source()?;
            }
        })
    }

    fn response(self) -> Response {
        if let Some(pending) = self.0.downcast_ref::<crate::model::node::NodeDrain>() {
            let mut response = StatusCode::CONFLICT.into_response();
            response
                .extensions_mut()
                .insert(ErrorCode("NodeNotDrained".into()));
            response.extensions_mut().insert(*pending);
            return response;
        }
        if let Some(conflict) = self.0.downcast_ref::<crate::model::runtime::ModeConflict>() {
            let mut response = (
                StatusCode::CONFLICT,
                Json(json!({"error":"Conflict","detail":conflict.0})),
            )
                .into_response();
            response
                .extensions_mut()
                .insert(ErrorCode("DeploymentModeConflict".to_owned()));
            response.extensions_mut().insert(*conflict);
            return response;
        }
        let status = if let Some(e) = self.s3_error() {
            e.status_code().unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
        } else {
            StatusCode::INTERNAL_SERVER_ERROR
        };
        if status.is_server_error() {
            tracing::error!(error=%self.0,"HTTP request failed");
        }
        if status == StatusCode::NOT_MODIFIED {
            return status.into_response();
        }
        let mut message = json!({"error":status.canonical_reason().unwrap_or("request failed")});
        if let Some(detail) = self.0.downcast_ref::<crate::model::InputDetail>() {
            message["detail"] = json!(detail.0);
        }
        let mut response = (status, Json(message)).into_response();
        response.extensions_mut().insert(ErrorCode(
            self.s3_error()
                .map(|error| error.code().as_str().to_owned())
                .unwrap_or_else(|| "InternalError".into()),
        ));
        if let Some(headers) = self.s3_error().and_then(|e| e.headers()) {
            response.headers_mut().extend(headers.clone());
        }
        if let Some(detail) = self.0.downcast_ref::<crate::model::InputDetail>() {
            response.extensions_mut().insert(detail.clone());
        }
        response
    }
}
pub(crate) fn unauthorized() -> HttpError {
    s3s::s3_error!(AccessDenied).into()
}
pub(crate) fn problem(status: StatusCode, code: &'static str) -> HttpError {
    let mut error = s3s::S3Error::new(s3s::S3ErrorCode::Custom(code.into()));
    error.set_status_code(status);
    error.into()
}
impl HttpError {
    pub(super) fn has_code(&self, code: s3s::S3ErrorCode) -> bool {
        self.s3_error().is_some_and(|e| e.code() == &code)
    }
}
