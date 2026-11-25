use crate::app::App;
use axum::{Json, Router};
use serde::Serialize;
use std::sync::Arc;
use utoipa::ToSchema;
use utoipa_axum::{router::OpenApiRouter, routes};
use uuid::Uuid;

#[derive(Serialize, ToSchema)]
pub(super) struct ApiInfo {
    product: &'static str,
    version: &'static str,
    contract: &'static str,
}

#[derive(Serialize, ToSchema)]
pub(super) struct LoginReply {
    pub csrf_token: String,
    pub refresh_token: String,
}

#[derive(Serialize, ToSchema)]
pub(super) struct SessionView {
    #[serde(flatten)]
    pub account: super::account::Profile,
    pub csrf_token: String,
    pub session_id: Uuid,
    pub refresh_after: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,
}

pub(crate) use crate::model::bucket::BucketView;

#[derive(Serialize, ToSchema)]
pub(crate) struct ErrorBody {
    pub error: String,
    pub code: String,
    pub request_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[utoipa::path(get, path = "/api/v1/info", responses((status = 200, body = ApiInfo)))]
async fn info() -> Json<ApiInfo> {
    Json(ApiInfo {
        product: "Mokyu",
        version: env!("CARGO_PKG_VERSION"),
        contract: "mokyu-control-v1",
    })
}

pub(super) fn routes() -> (Router<Arc<App>>, utoipa::openapi::OpenApi) {
    let (router, mut api) = OpenApiRouter::new()
        .routes(routes!(info))
        .routes(routes!(super::system::openapi))
        .merge(OpenApiRouter::new().routes(routes!(super::cli::cli)).layer(
            axum::extract::DefaultBodyLimit::max(crate::cli::CLI_BODY_LIMIT),
        ))
        .routes(routes!(super::objects::cors, super::objects::save_cors))
        .routes(routes!(super::tasks::packs))
        .routes(routes!(super::tasks::pack_detail))
        .routes(routes!(super::tasks::cache_flush))
        .routes(routes!(super::tasks::integrity_report))
        .routes(routes!(super::auth::login))
        .routes(routes!(super::auth::refresh))
        .routes(routes!(super::auth::logout))
        .routes(routes!(super::auth::session))
        .routes(routes!(super::maintenance::status))
        .routes(routes!(super::maintenance::policy))
        .routes(routes!(super::maintenance::mode))
        .routes(routes!(super::maintenance::creation))
        .routes(routes!(super::maintenance::flush))
        .routes(routes!(super::maintenance::unpack_preview))
        .routes(routes!(super::maintenance::quarantines))
        .routes(routes!(super::maintenance::quarantine_preview))
        .routes(routes!(super::maintenance::recheck_preview))
        .routes(routes!(super::maintenance::sweep))
        .routes(routes!(super::maintenance::sweep_preview))
        .routes(routes!(super::maintenance::execute))
        .routes(routes!(super::maintenance::jobs))
        .routes(routes!(super::maintenance::task))
        .routes(routes!(super::maintenance::task_action))
        .routes(routes!(super::service::status))
        .routes(routes!(super::service::config))
        .routes(routes!(super::settings::list))
        .routes(routes!(super::settings::get_section))
        .routes(routes!(super::settings::save_section))
        .routes(routes!(super::settings::reset_section))
        .routes(routes!(super::storage::list, super::storage::create))
        .routes(routes!(
            super::storage_clusters::list,
            super::storage_clusters::create
        ))
        .routes(routes!(super::storage_clusters::update))
        .routes(routes!(super::storage_clusters::takeover))
        .routes(routes!(super::storage_clusters::sources))
        .routes(routes!(super::storage_clusters::repair))
        .routes(routes!(super::storage_clusters::space))
        .routes(routes!(super::storage_clusters::health))
        .routes(routes!(super::storage_clusters::start_run))
        .routes(routes!(super::storage_clusters::cancel_run))
        .routes(routes!(super::storage_clusters::start_move))
        .routes(routes!(super::storage_clusters::move_state))
        .routes(routes!(super::storage_clusters::verify_backups))
        .routes(routes!(super::storage_clusters::backup_points))
        .routes(routes!(super::storage_clusters::members))
        .routes(routes!(super::storage_clusters::groups))
        .routes(routes!(super::storage_clusters::preview_groups))
        .routes(routes!(super::storage_clusters::state))
        .routes(routes!(super::external::list, super::external::create))
        .routes(routes!(super::replication::list))
        .merge(
            OpenApiRouter::new()
                .routes(routes!(super::replication::create))
                .layer(axum::extract::DefaultBodyLimit::max(8 * 1024 * 1024)),
        )
        .routes(routes!(super::replication::get))
        .routes(routes!(super::replication::items))
        .routes(routes!(super::replication::command))
        .routes(routes!(super::redundancy::list, super::redundancy::create))
        .routes(routes!(super::redundancy::preview))
        .routes(routes!(super::redundancy::get))
        .routes(routes!(super::redundancy::command))
        .routes(routes!(super::tiering::get, super::tiering::save))
        .routes(routes!(super::image_styles::page))
        .routes(routes!(super::image_styles::save))
        .routes(routes!(super::image_styles::import))
        .routes(routes!(super::image_styles::download))
        .routes(routes!(super::image_styles::stream))
        .routes(routes!(super::image_styles::preview))
        .routes(routes!(super::tiering::preview))
        .routes(routes!(super::tiering::transition))
        .routes(routes!(super::tiering::units))
        .routes(routes!(super::tiering::usage))
        .routes(routes!(
            super::external::start_test,
            super::external::latest_test
        ))
        .routes(routes!(
            super::external::stop_test,
            super::external::get_test
        ))
        .routes(routes!(
            super::external::get,
            super::external::update,
            super::external::delete
        ))
        .routes(routes!(super::storage::check, super::storage::update))
        .routes(routes!(super::journal::get, super::journal::set))
        .routes(routes!(super::journal::flush))
        .routes(routes!(
            super::journal::snapshot_get,
            super::journal::snapshot_post
        ))
        .routes(routes!(super::recovery::probe_route))
        .routes(routes!(super::recovery::list_route))
        .routes(routes!(super::recovery::status_route))
        .routes(routes!(super::recovery::start_route))
        .routes(routes!(super::recovery::control_route))
        .routes(routes!(super::storage::profile))
        .routes(routes!(super::storage::update_profile_route))
        .routes(routes!(super::storage_policy::templates_route))
        .routes(routes!(super::storage_policy::named_route))
        .routes(routes!(super::storage_policy::preview_route))
        .routes(routes!(super::storage::key))
        .routes(routes!(super::storage::unpack))
        .routes(routes!(super::storage::rewrite))
        .routes(routes!(
            super::managed_keys::list,
            super::managed_keys::create
        ))
        .routes(routes!(super::managed_keys::revoke))
        .routes(routes!(super::managed_keys::replacement_preview))
        .routes(routes!(
            super::managed_keys::replacement_get,
            super::managed_keys::replacement_apply
        ))
        .routes(routes!(super::cluster::status, super::cluster::mode))
        .routes(routes!(super::cluster::nodes, super::cluster::create_node))
        .routes(routes!(super::cluster::rotate_node))
        .routes(routes!(super::cluster::rekey_node))
        .routes(routes!(super::cluster::settings))
        .routes(routes!(super::cluster::node_status))
        .routes(routes!(super::cluster::node_handoff))
        .routes(routes!(super::cluster::node_config))
        .routes(routes!(super::cluster::node_runtime))
        .routes(routes!(super::cluster::release))
        .routes(routes!(super::cluster::recover))
        .routes(routes!(super::tasks::start_integrity))
        .routes(routes!(super::tasks::integrity_issues))
        .routes(routes!(super::tasks::integrity_objects))
        .routes(routes!(super::insights::get))
        .routes(routes!(super::insights::runtime))
        .routes(routes!(super::storage_catalog::packs))
        .routes(routes!(super::storage_catalog::detail))
        .routes(routes!(super::storage_catalog::objects))
        .routes(routes!(super::objects::object_chunks))
        .routes(routes!(super::objects::buckets))
        .routes(routes!(super::buckets::create))
        .routes(routes!(super::buckets::options))
        .merge(
            OpenApiRouter::new()
                .routes(routes!(super::buckets::get, super::buckets::save))
                .routes(routes!(super::mirroring::get, super::mirroring::save))
                .routes(routes!(super::mirroring::preview))
                .routes(routes!(super::mirroring::test))
                .routes(routes!(
                    super::mirroring::tasks,
                    super::mirroring::task_action
                ))
                .routes(routes!(super::mirroring::blocks))
                .routes(routes!(super::mirroring::unblock))
                .layer(axum::extract::DefaultBodyLimit::max(128 * 1024)),
        )
        .routes(routes!(super::buckets::delete))
        .routes(routes!(super::buckets::purge_preview))
        .routes(routes!(super::buckets::purge))
        .routes(routes!(super::buckets::transfer_preview))
        .routes(routes!(super::buckets::transfer))
        .routes(routes!(
            super::objects::website,
            super::objects::save_website
        ))
        .routes(routes!(super::account::me, super::account::save))
        .routes(routes!(super::account::password))
        .routes(routes!(super::account::reauthenticate))
        .routes(routes!(
            super::account::sessions,
            super::account::revoke_others
        ))
        .routes(routes!(super::account::revoke_session))
        .routes(routes!(super::account::bootstrap))
        .routes(routes!(super::account::setup))
        .routes(routes!(super::projects::list, super::projects::create))
        .routes(routes!(super::projects::update, super::projects::delete))
        .routes(routes!(
            super::buckets::domains,
            super::buckets::add_domain,
            super::buckets::remove_domain
        ))
        .routes(routes!(super::users::list, super::users::create))
        .routes(routes!(
            super::users::get,
            super::users::update,
            super::users::delete
        ))
        .routes(routes!(super::users::reset))
        .routes(routes!(super::users::members))
        .routes(routes!(super::audit::list))
        .routes(routes!(super::audit::export))
        .routes(routes!(super::audit::get))
        .routes(routes!(super::quotas::get, super::quotas::put))
        .routes(routes!(super::uploads::create))
        .routes(routes!(super::uploads::list))
        .routes(routes!(super::catalog::list))
        .routes(routes!(super::history::get, super::history::set))
        .routes(routes!(super::history::list, super::history::remove))
        .routes(routes!(super::history::retention_preview))
        .routes(routes!(super::history::content))
        .routes(routes!(super::history::restore))
        .routes(routes!(
            super::time_recovery::window,
            super::time_recovery::set
        ))
        .routes(routes!(super::time_recovery::preview))
        .routes(routes!(
            super::time_recovery::status,
            super::time_recovery::run
        ))
        .routes(routes!(super::media::detail))
        .routes(routes!(super::media::content))
        .routes(routes!(super::media::thumbnail))
        .routes(routes!(super::media::text))
        .merge(
            OpenApiRouter::new()
                .routes(routes!(super::actions::batch))
                .layer(axum::extract::DefaultBodyLimit::max(2 * 1024 * 1024))
                .layer(axum::middleware::from_fn(
                    super::system::limit_object_actions,
                )),
        )
        .routes(routes!(super::uploads::get, super::uploads::abort))
        .routes(routes!(super::uploads::parts))
        .merge(
            OpenApiRouter::new()
                .routes(routes!(super::uploads::complete))
                .layer(axum::extract::DefaultBodyLimit::max(2 * 1024 * 1024)),
        )
        .merge(
            OpenApiRouter::new()
                .routes(routes!(super::keys::list, super::keys::create))
                .routes(routes!(super::keys::update, super::keys::revoke))
                .routes(routes!(super::keys::grants))
                .routes(routes!(super::keys::rotate))
                .routes(routes!(super::tokens::list, super::tokens::create))
                .routes(routes!(super::tokens::update, super::tokens::revoke))
                .layer(axum::extract::DefaultBodyLimit::max(512 * 1024)),
        )
        .merge(
            OpenApiRouter::new()
                .routes(routes!(
                    super::users::put_member,
                    super::users::remove_member
                ))
                .layer(axum::extract::DefaultBodyLimit::max(512 * 1024)),
        )
        .routes(routes!(
            super::projects::get_mode,
            super::projects::set_mode
        ))
        .layer(axum::middleware::from_fn(super::system::limit_body_time))
        .merge(
            OpenApiRouter::new()
                .routes(routes!(super::uploads::put_part))
                .layer(axum::extract::DefaultBodyLimit::disable()),
        )
        .split_for_parts();
    api.info.title = "Mokyu management API".into();
    api.info.description = Some("Control endpoints accept a session cookie or a scoped Bearer token. Cookie mutations require the configured Origin and X-CSRF-Token. Account and token management require a session. S3 and public reads use separate listeners.".into());
    (router, api)
}

pub(crate) async fn errors(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let request_id = request
        .extensions()
        .get::<crate::status::stats::RequestContext>()
        .map(|c| c.id.clone());
    let response = next.run(request).await;
    let status = response.status();
    if !status.is_client_error() && !status.is_server_error() {
        return response;
    }
    let code = response
        .extensions()
        .get::<crate::http::ErrorCode>()
        .map(|c| c.0.clone())
        .unwrap_or_else(|| {
            match status.as_u16() {
                400 | 422 => "InvalidArgument",
                401 => "Unauthorized",
                403 => "AccessDenied",
                404 => "NotFound",
                405 => "MethodNotAllowed",
                408 => "RequestTimeout",
                413 => "RequestTooLarge",
                429 | 503 => "SlowDown",
                _ => "RequestFailed",
            }
            .into()
        });
    let headers = response.headers().clone();
    let mut result = (
        status,
        Json(ErrorBody {
            error: status.canonical_reason().unwrap_or("Request failed").into(),
            code,
            request_id,
            detail: response
                .extensions()
                .get::<crate::model::InputDetail>()
                .map(|e| e.0.clone())
                .or_else(|| {
                    response
                        .extensions()
                        .get::<crate::model::runtime::ModeConflict>()
                        .map(|e| e.0.to_owned())
                })
                .or_else(|| {
                    response
                        .extensions()
                        .get::<crate::model::node::NodeDrain>()
                        .map(ToString::to_string)
                }),
        }),
    )
        .into_response();
    for (name, value) in &headers {
        if !matches!(
            name.as_str(),
            "content-length" | "content-type" | "content-encoding"
        ) {
            result.headers_mut().insert(name.clone(), value.clone());
        }
    }
    result
}

#[cfg(test)]
mod tests {
    #[test]
    fn registered_routes_and_schema_share_the_contract() {
        let schema = serde_json::to_value(super::routes().1).unwrap();
        for (path, method) in [
            ("/api/v1/info", "get"),
            ("/api/v1/openapi.json", "get"),
            ("/api/v1/auth/login", "post"),
            ("/api/v1/auth/refresh", "post"),
            ("/api/v1/auth/logout", "post"),
            ("/api/v1/auth/session", "get"),
            ("/api/v1/buckets", "get"),
            ("/api/v1/buckets/{bucket}/website", "put"),
            ("/api/v1/buckets/{bucket}/cors", "get"),
            ("/api/v1/buckets/{bucket}/cors", "put"),
            ("/api/v1/buckets/{bucket}/mirroring", "get"),
            ("/api/v1/buckets/{bucket}/mirroring", "put"),
            ("/api/v1/buckets/{bucket}/mirroring/preview", "post"),
            ("/api/v1/buckets/{bucket}/mirroring/test", "post"),
            ("/api/v1/buckets/{bucket}/mirroring/tasks", "get"),
            ("/api/v1/buckets/{bucket}/mirroring/tasks", "post"),
            ("/api/v1/buckets/{bucket}/mirroring/blocks", "get"),
            ("/api/v1/buckets/{bucket}/mirroring/unblock", "post"),
            ("/api/v1/packs", "get"),
            ("/api/v1/packs/{id}", "get"),
            ("/api/v1/cache/flush", "post"),
            ("/api/v1/tasks/{id}/report", "get"),
            ("/api/v1/cli", "post"),
            ("/api/v1/storages/{name}/profile", "get"),
            ("/api/v1/storages/{name}/key", "put"),
            ("/api/v1/storages/{name}/unpack", "post"),
            ("/api/v1/domains", "get"),
            ("/api/v1/domains", "post"),
            ("/api/v1/domains/{host}", "delete"),
            ("/api/v1/cluster/recover", "post"),
            ("/api/v1/storage-clusters/{id}/backups", "get"),
            ("/api/v1/storage-clusters/{id}/verify-backups", "post"),
            (
                "/api/v1/storage-clusters/{id}/fragments/{fragment}/repair",
                "post",
            ),
        ] {
            assert!(schema["paths"][path][method].is_object(), "{method} {path}");
        }
        let schemas = &schema["components"]["schemas"];
        assert_eq!(schemas["Profile"]["properties"]["id"]["format"], "uuid");
        assert_eq!(schemas["Id"]["type"], "string");
        assert!(schemas["Id"].get("format").is_none());
        assert!(
            schemas["BucketView"]["properties"]
                .get("secret_key")
                .is_none()
        );
        assert_eq!(schemas["Login"]["additionalProperties"], false);
        let mut ids = std::collections::HashSet::new();
        for path in schema["paths"].as_object().unwrap().values() {
            for operation in path.as_object().unwrap().values() {
                if let Some(id) = operation["operationId"].as_str() {
                    assert!(ids.insert(id), "duplicate operation ID: {id}");
                }
            }
        }
    }
}
