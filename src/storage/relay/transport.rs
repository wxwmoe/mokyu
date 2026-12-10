use super::sender::{Passage, Route, payload, tls_error};
use anyhow::Result;
use object_store::client::{HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService};
use reqwest::{Method, StatusCode, Url, header::HeaderMap};
use std::{sync::Arc, time::Duration};

impl Route {
    pub fn eligible(method: &Method, url: &Url) -> bool {
        *method == Method::PUT
            || url
                .query_pairs()
                .any(|(key, _)| matches!(key.as_ref(), "uploadId" | "uploads"))
            || (*method == Method::GET && url.path().ends_with("/mokyu.json"))
            || (matches!(*method, Method::GET | Method::HEAD)
                && super::VERIFY.try_with(|_| ()).is_ok())
    }

    fn response(&self, passage: Option<&Passage>, status: StatusCode, headers: &HeaderMap) {
        let relay = headers.get("x-mokyu-relay").and_then(|h| h.to_str().ok());
        if let Some(p) = passage {
            if relay != Some("s3") && relay != Some("certificate") {
                self.peer_failed(p.peer);
            }
        }
        if passage.is_none() || relay == Some("s3") {
            if status == StatusCode::TOO_MANY_REQUESTS || status == StatusCode::SERVICE_UNAVAILABLE
            {
                self.throttle(headers);
            }
        }
    }

    fn network_error(&self, passage: Option<&Passage>, method: &Method, length: u64) {
        if let Some(p) = passage {
            self.peer_failed(p.peer)
        } else {
            self.direct_failed(payload(method.as_str(), length))
        }
    }

    pub async fn sdk(
        self: &Arc<Self>,
        client: &reqwest::Client,
        req: HttpRequest,
        limit: Duration,
    ) -> Result<HttpResponse, HttpError> {
        let method = req.method().clone();
        let url = Url::parse(&req.uri().to_string())
            .map_err(|e| HttpError::new(HttpErrorKind::Unknown, e))?;
        if !Self::eligible(&method, &url) {
            return HttpService::call(client, req).await;
        }
        let length = req.body().content_length() as u64;
        let Some(op) = self.operation(&method, &url, req.headers(), length) else {
            return HttpService::call(client, req).await;
        };
        let attempt = op.attempt;
        let pass = self
            .next(op, limit)
            .await
            .map_err(|e| HttpError::new_boxed(HttpErrorKind::Unknown, e.into_boxed_dyn_error()))?;
        let started = tokio::time::Instant::now();
        let reply = if let Some(p) = &pass {
            use http_body_util::BodyExt;
            super::native::transfer(
                &self.contacts,
                p,
                axum::body::Body::new(req.into_body()),
                length,
            )
            .await
            .map(|res| {
                res.map(|b| {
                    object_store::client::HttpResponseBody::new(
                        b.map_err(|e| HttpError::new(HttpErrorKind::Interrupted, e)),
                    )
                })
            })
            .map_err(|e| HttpError::new_boxed(HttpErrorKind::Connect, e.into_boxed_dyn_error()))
        } else {
            HttpService::call(client, req).await
        };
        let leg = if pass.is_some() { "relay" } else { "direct" };
        tracing::debug!(target:"mokyu::s3::upload",route=leg,transport="sdk",%method,storage=%self.storage_id(),planned_bytes=length,elapsed_ms=started.elapsed().as_millis() as u64,status=reply.as_ref().ok().map(|r|r.status().as_u16()),"S3 upload attempt");
        match reply {
            Ok(mut response) => {
                if pass.is_none() && response.status().is_success() {
                    self.direct_ok(attempt, &method, length, started.elapsed());
                }
                self.response(pass.as_ref(), response.status(), response.headers());
                if pass.is_some() {
                    if response
                        .headers()
                        .get("x-mokyu-relay")
                        .is_some_and(|v| v == "certificate")
                    {
                        return Err(HttpError::new(
                            HttpErrorKind::Unknown,
                            std::io::Error::other("S3 certificate rejected"),
                        ));
                    }
                    if response
                        .headers()
                        .get("x-mokyu-relay")
                        .is_none_or(|v| v != "s3")
                    {
                        return Err(HttpError::new(
                            HttpErrorKind::Connect,
                            std::io::Error::other("S3 relay unavailable"),
                        ));
                    }
                    if let Some(length) = response.headers_mut().remove("x-mokyu-s3-length") {
                        response
                            .headers_mut()
                            .insert(reqwest::header::CONTENT_LENGTH, length);
                    }
                    response.headers_mut().remove("x-mokyu-relay");
                }
                Ok(response)
            }
            Err(error) => {
                if !tls_error(&error)
                    && matches!(
                        error.kind(),
                        HttpErrorKind::Connect
                            | HttpErrorKind::Request
                            | HttpErrorKind::Timeout
                            | HttpErrorKind::Interrupted
                    )
                {
                    self.network_error(pass.as_ref(), &method, length);
                }
                Err(error)
            }
        }
    }

    pub(crate) async fn http(
        self: &Arc<Self>,
        client: &reqwest::Client,
        mut request: reqwest::Request,
        length: u64,
        limit: Duration,
        watch: Option<&Attempt>,
    ) -> Result<reqwest::Response> {
        if *request.method() != Method::HEAD && !Self::eligible(request.method(), request.url()) {
            return Ok(client
                .execute(request)
                .await
                .map_err(reqwest::Error::without_url)?);
        }
        let method = request.method().clone();
        let (pass, attempt) =
            match self.operation(&method, request.url(), request.headers(), length) {
                Some(op) => {
                    let attempt = op.attempt;
                    (self.next(op, limit).await?, Some(attempt))
                }
                None => (None, None),
            };
        if let Some(watch) = watch {
            *watch.0.lock().unwrap() = Some(pass.as_ref().map(|p| p.peer));
            watch.1.store(
                pass.as_ref().is_some_and(|p| p.cached),
                std::sync::atomic::Ordering::Release,
            );
        }
        let started = tokio::time::Instant::now();
        let reply = if let Some(p) = &pass {
            let body = request
                .body_mut()
                .take()
                .map(axum::body::Body::new)
                .unwrap_or_else(axum::body::Body::empty);
            match super::native::transfer(&self.contacts, p, body, length).await {
                Ok(reply) => Ok(reqwest::Response::from(reply)),
                Err(error) => {
                    self.peer_failed(p.peer);
                    return Err(
                        std::io::Error::new(std::io::ErrorKind::ConnectionReset, error).into(),
                    );
                }
            }
        } else {
            client.execute(request).await
        };
        tracing::debug!(target:"mokyu::s3::upload",route=if pass.is_some(){"relay"}else{"direct"},transport="stream",storage=%self.storage_id(),planned_bytes=length,elapsed_ms=started.elapsed().as_millis() as u64,status=reply.as_ref().ok().map(|r|r.status().as_u16()),"S3 physical attempt");
        match reply {
            Ok(mut response) => {
                if pass.is_none()
                    && response.status().is_success()
                    && let Some(attempt) = attempt
                {
                    self.direct_ok(attempt, &method, length, started.elapsed());
                }
                self.response(pass.as_ref(), response.status(), response.headers());
                if pass.is_some() {
                    if response
                        .headers()
                        .get("x-mokyu-relay")
                        .is_some_and(|v| v == "certificate")
                    {
                        anyhow::bail!("S3 certificate rejected");
                    }
                    if response
                        .headers()
                        .get("x-mokyu-relay")
                        .is_none_or(|v| v != "s3")
                    {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::ConnectionReset,
                            "S3 relay unavailable",
                        )
                        .into());
                    }
                    if let Some(length) = response.headers_mut().remove("x-mokyu-s3-length") {
                        response
                            .headers_mut()
                            .insert(reqwest::header::CONTENT_LENGTH, length);
                    }
                }
                Ok(response)
            }
            Err(error) => {
                if !tls_error(&error)
                    && (error.is_timeout()
                        || error.is_connect()
                        || error.is_request()
                        || error.is_body())
                {
                    self.network_error(pass.as_ref(), &method, length);
                }
                Err(error.without_url().into())
            }
        }
    }
}

pub(crate) fn send<'a>(
    client: &'a reqwest::Client,
    route: Option<&'a Arc<Route>>,
    request: reqwest::Request,
    length: u64,
    limit: Duration,
    watch: Option<&'a Attempt>,
) -> futures_util::future::BoxFuture<'a, Result<reqwest::Response>> {
    Box::pin(async move {
        match route {
            Some(r) => r.http(client, request, length, limit, watch).await,
            None => Ok(client
                .execute(request)
                .await
                .map_err(reqwest::Error::without_url)?),
        }
    })
}

#[derive(Default)]
pub(crate) struct Attempt(
    std::sync::Mutex<Option<Option<uuid::Uuid>>>,
    std::sync::atomic::AtomicBool,
);

impl Attempt {
    pub(crate) fn cached(&self) -> bool {
        self.1.load(std::sync::atomic::Ordering::Acquire)
    }
    pub(crate) fn stalled(&self, route: Option<&Arc<Route>>, length: u64) {
        if let Some(route) = route
            && let Some(peer) = *self.0.lock().unwrap()
        {
            if let Some(peer) = peer {
                route.peer_failed(peer);
            } else {
                route.direct_failed(payload("PUT", length));
            }
        }
    }
}
