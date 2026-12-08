use super::{
    Ticket,
    admission::{Admission, Transfer},
};
use crate::node::NodeContext;
use axum::{
    body::Body,
    http::{Method, StatusCode},
    response::Response,
};
use futures_util::StreamExt;
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use uuid::Uuid;

struct Reservation {
    until: i64,
    permit: Option<Transfer>,
    file: Option<crate::storage::raw::RawFile>,
}

pub(crate) struct Receiver {
    node: Arc<NodeContext>,
    http: reqwest::Client,
    admission: Arc<Admission>,
    reservations: Mutex<HashMap<Uuid, Reservation>>,
}

impl Receiver {
    pub(crate) fn new(node: Arc<NodeContext>) -> anyhow::Result<Arc<Self>> {
        let slots = node
            .budget
            .get()
            .map_or(2, |b| b.storage_upload_slots)
            .clamp(1, 32);
        let receiver = Arc::new(Self {
            node,
            http: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(5))
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .build()?,
            admission: Admission::new(slots),
            reservations: Default::default(),
        });
        let weak = Arc::downgrade(&receiver);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(super::VALID_SECONDS as u64)).await;
                let Some(receiver) = weak.upgrade() else {
                    break;
                };
                receiver
                    .reservations
                    .lock()
                    .unwrap()
                    .retain(|_, r| r.until > chrono::Utc::now().timestamp());
            }
        });
        Ok(receiver)
    }
}

fn result(status: StatusCode, kind: &'static str) -> Response {
    Response::builder()
        .status(status)
        .header("x-mokyu-relay", kind)
        .body(Body::empty())
        .unwrap()
}

impl Receiver {
    fn ticket(&self, sender: Uuid, token: &str) -> Result<Ticket, Response> {
        let snapshot = self
            .node
            .snapshot()
            .map_err(|_| result(StatusCode::SERVICE_UNAVAILABLE, "unavailable"))?;
        let state = self.node.subscribe();
        let state = state.borrow();
        let ticket = Ticket::open(
            token,
            &self.node.client.identity,
            &snapshot.lease.run,
            state.epoch,
        )
        .map_err(|_| result(StatusCode::FORBIDDEN, "denied"))?;
        if ticket.sender != sender {
            return Err(result(StatusCode::FORBIDDEN, "denied"));
        }
        Ok(ticket)
    }

    pub(super) async fn reserve(&self, sender: Uuid, token: &str) -> Response {
        let ticket = match self.ticket(sender, token) {
            Ok(t) => t,
            Err(response) => return response,
        };
        let file = match &ticket.cache {
            Some(source) => {
                self.node
                    .cached_upload(source, ticket.operation.bytes)
                    .await
            }
            None => None,
        };
        let cached = file.is_some();
        if !cached && ticket.operation.cache.as_ref().is_some_and(|c| c.only) {
            return result(StatusCode::NOT_FOUND, "cache_miss");
        }
        let mut held = self.reservations.lock().unwrap();
        let now = chrono::Utc::now().timestamp();
        held.retain(|_, r| r.until > now);
        if held.len() >= 4096 || held.contains_key(&ticket.operation.attempt) {
            return result(StatusCode::TOO_MANY_REQUESTS, "busy");
        }
        let op = &ticket.operation;
        let bytes = op
            .verification
            .filter(|_| op.method == "GET")
            .map_or(op.bytes, |v| v.bytes);
        let Some(permit) = self.admission.reserve(bytes) else {
            tracing::debug!(target: "mokyu::s3::upload", storage=%op.storage, attempt=%op.attempt, planned_bytes=bytes,
                outstanding_bytes=self.admission.outstanding(), "S3 relay admission busy");
            return result(StatusCode::TOO_MANY_REQUESTS, "busy");
        };
        held.insert(
            ticket.operation.attempt,
            Reservation {
                until: ticket.expires,
                permit: Some(permit),
                file,
            },
        );
        result(
            StatusCode::NO_CONTENT,
            if cached { "cached" } else { "reserved" },
        )
    }

    pub(super) async fn forward(
        &self,
        sender: Uuid,
        token: &str,
        length: u64,
        body: Body,
    ) -> Response {
        let ticket = match self.ticket(sender, token) {
            Ok(t) => t,
            Err(response) => return response,
        };
        let op = ticket.operation;
        let Some((permit, file)) = self
            .reservations
            .lock()
            .unwrap()
            .get_mut(&op.attempt)
            .and_then(|r| Some((r.permit.take()?, r.file.take())))
        else {
            return result(StatusCode::CONFLICT, "unreserved");
        };
        let expected = op.bytes;
        if length != expected {
            return result(StatusCode::BAD_REQUEST, "length");
        }
        let cached = file.is_some();
        let (body, mut capture) = match (file, ticket.cache) {
            (Some(file), Some(source)) => match source.body(file, expected).await {
                Ok(body) => (body, None),
                Err(_) => {
                    self.node.reject_cached_upload(source.raw.location_id).await;
                    return result(StatusCode::CONFLICT, "cache_changed");
                }
            },
            (None, Some(source)) => (body, self.node.capture_upload(source, expected)),
            _ => (body, None),
        };
        let Ok(method) = Method::from_bytes(op.method.as_bytes()) else {
            return result(StatusCode::BAD_REQUEST, "method");
        };
        let mut upstream = self.http.request(method.clone(), &op.url);
        for (key, value) in &op.headers {
            if key != "content-length" {
                upstream = upstream.header(key, value);
            }
        }
        if op.headers.contains_key("content-length") || expected > 0 {
            upstream = upstream.header("content-length", expected);
        }
        let count = Arc::new(AtomicU64::new(0));
        let (progress, mut activity) = tokio::sync::watch::channel(tokio::time::Instant::now());
        if expected > 0 {
            let measured = count.clone();
            let body = body.into_data_stream().map(move |next| {
                let chunk = next.map_err(std::io::Error::other)?;
                if let Some(sender) = &capture
                    && sender.try_send(chunk.clone()).is_err()
                {
                    capture = None;
                }
                let size = chunk.len() as u64;
                if measured
                    .fetch_add(size, Ordering::Relaxed)
                    .saturating_add(size)
                    > expected
                {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "relay length exceeded",
                    ));
                }
                progress.send_replace(tokio::time::Instant::now());
                Ok(chunk)
            });
            upstream = upstream.body(reqwest::Body::wrap_stream(body));
        }
        let start = tokio::time::Instant::now();
        let send = upstream.send();
        tokio::pin!(send);
        let mut closed = false;
        let reply = loop {
            let deadline = *activity.borrow() + Duration::from_secs(60);
            tokio::select! {
                reply=&mut send=>break reply,
                changed=activity.changed(),if !closed=>{closed=changed.is_err();},
                _=tokio::time::sleep_until(deadline)=>return result(StatusCode::GATEWAY_TIMEOUT,"egress"),
            }
        };
        let reply = match reply {
            Ok(reply) => reply,
            Err(err) if super::sender::tls_error(&err) => {
                return result(StatusCode::BAD_GATEWAY, "certificate");
            }
            Err(_) => return result(StatusCode::BAD_GATEWAY, "egress"),
        };
        let status = reply.status();
        let sent = count.load(Ordering::Relaxed);
        tracing::debug!(target:"mokyu::s3::upload",route="relay_egress",storage=%op.storage,attempt=%op.attempt,planned_bytes=expected,sent_bytes=sent,peer_body_bytes=if cached {0} else {sent},cached,elapsed_ms=start.elapsed().as_millis() as u64,status=status.as_u16(),s3_request_id=reply.headers().get("x-amz-request-id").and_then(|s|s.to_str().ok()),"S3 relay attempt");
        if status.is_success() && sent != expected {
            return result(StatusCode::BAD_GATEWAY, "incomplete");
        }
        if status.is_success() {
            self.admission.observe(sent, start.elapsed());
        }
        let mut response = Response::builder()
            .status(status)
            .header("x-mokyu-relay", "s3");
        for (name, value) in reply.headers() {
            if matches!(
                name.as_str(),
                "etag"
                    | "last-modified"
                    | "retry-after"
                    | "content-type"
                    | "x-amz-request-id"
                    | "x-amz-id-2"
                    | "x-amz-version-id"
            ) || name.as_str().starts_with("x-amz-checksum-")
                || name.as_str().starts_with("x-amz-meta-")
            {
                response = response.header(name, value);
            }
            if method == Method::HEAD && name == "content-length" {
                response = response.header("x-mokyu-s3-length", value);
            }
        }
        if let Some(v) = op.verification
            && method == Method::GET
            && status.is_success()
        {
            if status != StatusCode::OK || reply.content_length() != Some(v.bytes) {
                return result(StatusCode::BAD_GATEWAY, "length");
            }
            let body = Body::from_stream(verification_stream(reply, v.bytes, permit));
            return response
                .header("content-length", v.bytes)
                .body(body)
                .unwrap_or_else(|_| result(StatusCode::BAD_GATEWAY, "egress"));
        }
        let mut bytes = Vec::new();
        let mut stream = reply.bytes_stream();
        let read = async {
            while let Some(next) = stream.next().await {
                let chunk = next.ok()?;
                if bytes.len().checked_add(chunk.len())? > 2 * 1024 * 1024 {
                    return None;
                }
                bytes.extend_from_slice(&chunk);
            }
            Some(())
        };
        if !matches!(
            tokio::time::timeout(Duration::from_secs(30), read).await,
            Ok(Some(()))
        ) {
            return result(StatusCode::BAD_GATEWAY, "egress");
        }
        if method == Method::GET && status == StatusCode::OK {
            // Native framing does not supply the Content-Length the S3 client uses for GET.
            response = response.header("content-length", bytes.len());
        }
        response
            .body(Body::from(bytes))
            .unwrap_or_else(|_| result(StatusCode::BAD_GATEWAY, "egress"))
    }
}

fn verification_stream(
    reply: reqwest::Response,
    length: u64,
    permit: Transfer,
) -> impl futures_util::Stream<Item = std::io::Result<bytes::Bytes>> {
    async_stream::try_stream! {
        let _permit = permit;
        let mut stream = reply.bytes_stream();
        let mut remaining = length;
        while let Some(next) = tokio::time::timeout(Duration::from_secs(60), stream.next()).await.map_err(std::io::Error::other)? {
            let bytes = next.map_err(std::io::Error::other)?;
            remaining = remaining.checked_sub(bytes.len() as u64).ok_or_else(|| std::io::Error::other("relay verification length exceeded"))?;
            yield bytes;
        }
        if remaining != 0 { Err(std::io::Error::other("incomplete relay verification"))?; }
    }
}
