//! The Calls API (REST, v1): active calls, hangup, media fork listing and stop.
//!
//! Serves on `CALLS_API_BIND` (default `127.0.0.1:9080`) with `Authorization: Bearer
//! <CALLS_API_TOKEN>` (constant-time compare); off when `CALLS_API_TOKEN` is unset or empty. The
//! token is checked before any route or lookup: a missing or wrong token gives 401 everywhere.
//!
//! | Route | Responses |
//! |---|---|
//! | `GET /v1/calls[?anchorId=]` | 200 `[Call]` (the filter keeps anchored calls with that anchor id) |
//! | `GET /v1/calls/{callId}` | 200 `Call`, 404 |
//! | `DELETE /v1/calls/{callId}` | 204 (BYE on every leg, forks closed), 404 |
//! | `GET /v1/calls/{callId}/forks` | 200 `[Fork]`, 404 |
//! | `POST /v1/calls/{callId}/forks` | 201 `Fork` (WebSocket push fork, see [`crate::ws_fork`]), 400, 403, 404, 409, 429 |
//! | `DELETE /v1/calls/{callId}/forks/{forkId}` | 204 (BYE to the SIP fork target, close 1000 to a WebSocket one), 404 |
//!
//! `Call` is `{callId, kind: "hosted"|"anchored", anchorId?, since, legs: [{leg, role, state}],
//! forks: [Fork]}`; `Fork` is `{forkId, kind: "sip"|"websocket", state, since, target?}`.
//! Errors are `{"error": "<code>", "detail": "<text>"}`, also for unknown paths (404
//! `not_found`), wrong methods (405 `method_not_allowed`) and undecodable path segments (400
//! `invalid_request`), always after the token check. Times are RFC 3339 UTC.

use crate::directory::{CallDirectory, CallInfo, CallKind};
use crate::forks::{ForkKind, ForkState, ForkTable};
use crate::ws_fork::{self, UrlAllowlist, WsForkRequest};
use axum::body::Bytes;
use axum::extract::rejection::{BytesRejection, PathRejection};
use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use engine_common::health::Metrics;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use subtle::ConstantTimeEq;

/// Default bind address.
pub const DEFAULT_BIND: &str = "127.0.0.1:9080";

// ---------------------------------------------------------------- OpenAPI

/// A call (documentation schema of the JSON the API returns).
#[derive(utoipa::ToSchema)]
#[schema(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct Call {
    /// The call's SIP Call-ID. For hosted calls, the `call_id` the call app receives in
    /// `session:new`. Percent-encode it when used in a path.
    call_id: String,
    kind: CallKindDoc,
    /// Anchored calls only.
    #[schema(required = false)]
    anchor_id: Option<String>,
    /// RFC 3339, UTC.
    since: String,
    /// A hosted call has leg `A` (caller); an anchored call has `B` (caller) and `C` (handler).
    legs: Vec<Leg>,
    forks: Vec<Fork>,
}

/// `streams` of a WebSocket fork.
#[derive(utoipa::ToSchema)]
#[schema(rename_all = "lowercase")]
#[allow(dead_code)]
pub enum StreamsDoc {
    Dual,
    Mono,
}

/// `sampleRate` of a WebSocket fork, in Hz: the integer 8000 or 16000.
pub fn sample_rate_schema() -> utoipa::openapi::Schema {
    use utoipa::openapi::schema::{KnownFormat, ObjectBuilder, SchemaFormat, Type};
    ObjectBuilder::new()
        .schema_type(Type::Integer)
        .format(Some(SchemaFormat::KnownFormat(KnownFormat::Int32)))
        .enum_values(Some([8000, 16000]))
        .default(Some(serde_json::json!(8000)))
        .description(Some("8000 (default) or 16000."))
        .build()
        .into()
}

#[derive(utoipa::ToSchema)]
#[schema(rename_all = "lowercase")]
#[allow(dead_code)]
pub enum CallKindDoc {
    Hosted,
    Anchored,
}

/// One leg of a call.
#[derive(utoipa::ToSchema)]
#[allow(dead_code)]
pub struct Leg {
    #[schema(example = "A")]
    leg: String,
    #[schema(example = "caller")]
    role: String,
    #[schema(example = "up")]
    state: String,
}

/// A media fork.
#[derive(utoipa::ToSchema)]
#[schema(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct Fork {
    fork_id: String,
    kind: ForkKindDoc,
    state: ForkStateDoc,
    /// RFC 3339, UTC.
    since: String,
    /// WebSocket forks only: `scheme://host[:port]/path` (no query string or userinfo).
    #[schema(required = false, example = "wss://recorder.example.com/audio")]
    target: Option<String>,
}

#[derive(utoipa::ToSchema)]
#[schema(rename_all = "lowercase")]
#[allow(dead_code)]
pub enum ForkKindDoc {
    Sip,
    Websocket,
}

#[derive(utoipa::ToSchema)]
#[schema(rename_all = "lowercase")]
#[allow(dead_code)]
pub enum ForkStateDoc {
    Connecting,
    Active,
    Closed,
    Failed,
}

/// The error body of every non-2xx response.
#[derive(utoipa::ToSchema)]
#[allow(dead_code)]
pub struct Error {
    /// `unauthorized`, `not_found`, `method_not_allowed`, `invalid_request`, `url_not_allowed`,
    /// `fork_unsupported` or `too_many_forks`.
    error: String,
    detail: String,
}

/// Liveness of the process.
#[utoipa::path(
    get,
    path = "/healthz",
    tag = "health",
    responses((status = 200, description = "Plain text `ok`.", body = String, content_type = "text/plain"))
)]
#[allow(dead_code)]
fn healthz_doc() {}

/// Prometheus text metrics.
#[utoipa::path(
    get,
    path = "/metrics",
    tag = "health",
    responses((status = 200, description = "Prometheus text exposition.", body = String, content_type = "text/plain"))
)]
#[allow(dead_code)]
fn metrics_doc() {}

struct Bearer;

impl utoipa::Modify for Bearer {
    fn modify(&self, api: &mut utoipa::openapi::OpenApi) {
        use utoipa::openapi::security::{Http, HttpAuthScheme, SecurityScheme};
        let c = api.components.get_or_insert_with(Default::default);
        c.add_security_scheme(
            "bearer",
            SecurityScheme::Http(Http::new(HttpAuthScheme::Bearer)),
        );
        // Each path is served by a different listener: the Calls API and the health server.
        for (path, item) in api.paths.paths.iter_mut() {
            let port = if path.starts_with("/v1/") {
                "9080"
            } else {
                "9001"
            };
            item.servers = Some(vec![
                utoipa::openapi::ServerBuilder::new()
                    .url(format!("http://{{host}}:{port}"))
                    .parameter(
                        "host",
                        utoipa::openapi::ServerVariableBuilder::new().default_value("127.0.0.1"),
                    )
                    .build(),
            ]);
        }
    }
}

#[derive(utoipa::OpenApi)]
#[openapi(
    info(
        title = "Calls API",
        version = "1",
        description = "Active calls, hangup and media forks. Every `/v1` route needs `Authorization: Bearer <CALLS_API_TOKEN>`; the API is on only when `CALLS_API_TOKEN` is set (default bind 127.0.0.1:9080). `/healthz` and `/metrics` are on the health port (default 9001); this document and its UI are served there too, unauthenticated. Any route answers 405 `method_not_allowed` for a method it does not support, and 404 `not_found` for an unknown path, after the token check."
    ),
    paths(list_calls, get_call, delete_call, list_forks, start_fork, delete_fork, healthz_doc, metrics_doc),
    components(schemas(Call, Leg, Fork, Error, WsForkRequest)),
    modifiers(&Bearer)
)]
struct ApiDoc;

/// The OpenAPI 3.1 document of the Calls API (and the health routes).
pub fn openapi() -> utoipa::openapi::OpenApi {
    <ApiDoc as utoipa::OpenApi>::openapi()
}

/// `GET /openapi.json` and the Swagger UI at `/docs`, to merge into the health server (they stay
/// reachable when the Calls API is off).
pub fn docs_router() -> Router {
    utoipa_swagger_ui::SwaggerUi::new("/docs")
        .url("/openapi.json", openapi())
        .into()
}

#[derive(Clone)]
pub struct CallsApi {
    directory: Arc<dyn CallDirectory>,
    forks: ForkTable,
    token: Arc<Vec<u8>>,
    /// WebSocket fork targets allowed (`FORK_URL_ALLOWLIST`); empty refuses every one.
    fork_urls: Arc<UrlAllowlist>,
    metrics: Arc<Metrics>,
}

/// Recommended minimum length of `CALLS_API_TOKEN` in bytes; shorter tokens get a start-up warning.
pub const MIN_TOKEN_LEN: usize = 16;

/// True for a non-empty token shorter than [`MIN_TOKEN_LEN`] bytes.
pub fn token_is_short(token: &str) -> bool {
    !token.is_empty() && token.len() < MIN_TOKEN_LEN
}

impl std::fmt::Debug for CallsApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallsApi")
            .field("token", &"<redacted>")
            .finish()
    }
}

impl CallsApi {
    /// `None` when `token` is empty (the API stays off). A token shorter than
    /// [`MIN_TOKEN_LEN`] bytes is accepted, with a warning at start-up.
    pub fn new(
        directory: Arc<dyn CallDirectory>,
        forks: ForkTable,
        token: &str,
    ) -> Option<CallsApi> {
        if token_is_short(token) {
            tracing::warn!(
                min_bytes = MIN_TOKEN_LEN,
                "CALLS_API_TOKEN is shorter than the recommended minimum: use a long random token"
            );
        }
        (!token.is_empty()).then(|| CallsApi {
            directory,
            forks,
            token: Arc::new(token.as_bytes().to_vec()),
            fork_urls: Arc::new(UrlAllowlist::default()),
            metrics: Arc::new(Metrics::default()),
        })
    }

    /// WebSocket push forks: where they may connect, and the metrics they count in. Without
    /// this every `POST …/forks` is refused 403 (empty allowlist).
    pub fn with_ws_forks(mut self, allow: UrlAllowlist, metrics: Arc<Metrics>) -> CallsApi {
        ws_fork::register_metrics(&metrics);
        self.fork_urls = Arc::new(allow);
        self.metrics = metrics;
        self
    }

    pub fn router(self) -> Router {
        Router::new()
            .route("/v1/calls", get(list_calls))
            .route("/v1/calls/{call_id}", get(get_call).delete(delete_call))
            .route(
                "/v1/calls/{call_id}/forks",
                get(list_forks).merge(post(start_fork).layer(DefaultBodyLimit::max(MAX_BODY))),
            )
            .route(
                "/v1/calls/{call_id}/forks/{fork_id}",
                axum::routing::delete(delete_fork),
            )
            .fallback(unknown_path)
            .method_not_allowed_fallback(wrong_method)
            // `layer` (not `route_layer`), added last: the token is checked before routing, so
            // unknown paths and methods are refused 401 too.
            .layer(middleware::from_fn_with_state(self.clone(), require_token))
            .with_state(self)
    }

    fn authorized(&self, headers: &HeaderMap) -> bool {
        let Some(v) = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
        else {
            return false;
        };
        // RFC 7235: the auth scheme is case-insensitive.
        let Some((scheme, t)) = v.split_once(' ') else {
            return false;
        };
        if !scheme.eq_ignore_ascii_case("bearer") {
            return false;
        }
        bool::from(
            t.trim_start_matches(' ')
                .as_bytes()
                .ct_eq(self.token.as_slice()),
        )
    }

    /// A call as JSON, with its forks.
    fn call_json(&self, c: &CallInfo) -> Value {
        let mut v = json!({
            "callId": c.call_id,
            "kind": c.kind.as_str(),
            "since": rfc3339(c.since),
            "legs": c.legs.iter().map(|l| json!({
                "leg": l.leg,
                "role": l.role,
                "state": l.state,
            })).collect::<Vec<_>>(),
            "forks": self.forks_json(c),
        });
        if let Some(a) = &c.anchor_id {
            v["anchorId"] = json!(a);
        }
        v
    }

    /// The call's forks (hosted calls have none in this release).
    fn forks_json(&self, c: &CallInfo) -> Vec<Value> {
        match (c.kind, &c.anchor_id) {
            (CallKind::Anchored, Some(a)) => self.forks.get(a).iter().map(fork_json).collect(),
            _ => vec![],
        }
    }
}

/// Serve the API on `addr` in a background task. A bind failure is logged (the engine keeps
/// running: the API is optional).
pub fn serve(addr: SocketAddr, api: CallsApi) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        match tokio::net::TcpListener::bind(addr).await {
            Ok(l) => {
                tracing::info!(%addr, "Calls API listening");
                if let Err(e) = axum::serve(l, api.router()).await {
                    tracing::error!(%addr, error = %e, "Calls API stopped");
                }
            }
            Err(e) => tracing::error!(%addr, error = %e, "Calls API bind failed"),
        }
    })
}

fn error(status: StatusCode, code: &str, detail: &str) -> Response {
    (status, Json(json!({"error": code, "detail": detail}))).into_response()
}

fn not_found(detail: &str) -> Response {
    error(StatusCode::NOT_FOUND, "not_found", detail)
}

/// Largest `POST …/forks` body (the metadata is at most 4 KiB of it).
const MAX_BODY: usize = 16 * 1024;

async fn unknown_path() -> Response {
    not_found("no such route")
}

async fn wrong_method() -> Response {
    error(
        StatusCode::METHOD_NOT_ALLOWED,
        "method_not_allowed",
        "method not allowed on this route",
    )
}

/// Path segments that do not decode (e.g. invalid UTF-8).
fn bad_path(_: PathRejection) -> Response {
    error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "path segment could not be decoded",
    )
}

/// Every request: the bearer token first, before any routing or lookup.
async fn require_token(State(api): State<CallsApi>, req: Request, next: Next) -> Response {
    if !api.authorized(req.headers()) {
        let mut r = error(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "a valid bearer token is required",
        );
        r.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            header::HeaderValue::from_static("Bearer"),
        );
        return r;
    }
    next.run(req).await
}

/// Active calls, hosted and anchored.
#[utoipa::path(
    get,
    path = "/v1/calls",
    tag = "calls",
    params(("anchorId" = Option<String>, Query, description = "Keep only anchored calls with this anchor id.")),
    responses(
        (status = 200, description = "The active calls.", body = Vec<Call>),
        (status = 401, description = "Missing or wrong bearer token.", body = Error),
    ),
    security(("bearer" = []))
)]
async fn list_calls(
    State(api): State<CallsApi>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let filter = q.get("anchorId");
    let calls: Vec<Value> = api
        .directory
        .list()
        .iter()
        .filter(|c| filter.is_none_or(|f| c.anchor_id.as_ref() == Some(f)))
        .map(|c| api.call_json(c))
        .collect();
    Json(Value::Array(calls)).into_response()
}

/// One call.
#[utoipa::path(
    get,
    path = "/v1/calls/{callId}",
    tag = "calls",
    params(("callId" = String, Path, description = "The call's SIP Call-ID (for hosted calls, the `call_id` the call app receives in `session:new`). Percent-encode it in the path: Call-IDs may contain `@` and `/`.")),
    responses(
        (status = 200, description = "The call.", body = Call),
        (status = 400, description = "The path segment could not be decoded (`invalid_request`).", body = Error),
        (status = 401, description = "Missing or wrong bearer token.", body = Error),
        (status = 404, description = "No such call (`not_found`).", body = Error),
    ),
    security(("bearer" = []))
)]
async fn get_call(
    State(api): State<CallsApi>,
    call_id: Result<Path<String>, PathRejection>,
) -> Response {
    let Path(call_id) = match call_id {
        Ok(p) => p,
        Err(e) => return bad_path(e),
    };
    match api.directory.get(&call_id) {
        Some(c) => Json(api.call_json(&c)).into_response(),
        None => not_found("no such call"),
    }
}

/// Hang up: BYE on every leg, forks closed.
#[utoipa::path(
    delete,
    path = "/v1/calls/{callId}",
    tag = "calls",
    params(("callId" = String, Path, description = "The call's SIP Call-ID (for hosted calls, the `call_id` the call app receives in `session:new`). Percent-encode it in the path: Call-IDs may contain `@` and `/`.")),
    responses(
        (status = 204, description = "BYE sent on every leg; the call's forks are closed."),
        (status = 400, description = "The path segment could not be decoded (`invalid_request`).", body = Error),
        (status = 401, description = "Missing or wrong bearer token.", body = Error),
        (status = 404, description = "No such call, or it is already ending (`not_found`).", body = Error),
    ),
    security(("bearer" = []))
)]
async fn delete_call(
    State(api): State<CallsApi>,
    call_id: Result<Path<String>, PathRejection>,
) -> Response {
    let Path(call_id) = match call_id {
        Ok(p) => p,
        Err(e) => return bad_path(e),
    };
    if api.directory.hang_up(&call_id).await {
        StatusCode::NO_CONTENT.into_response()
    } else {
        not_found("no such call")
    }
}

/// The call's media forks, SIP dial-in and WebSocket.
#[utoipa::path(
    get,
    path = "/v1/calls/{callId}/forks",
    tag = "forks",
    params(("callId" = String, Path, description = "The call's SIP Call-ID (for hosted calls, the `call_id` the call app receives in `session:new`). Percent-encode it in the path: Call-IDs may contain `@` and `/`.")),
    responses(
        (status = 200, description = "The call's forks (a hosted call has none).", body = Vec<Fork>),
        (status = 400, description = "The path segment could not be decoded (`invalid_request`).", body = Error),
        (status = 401, description = "Missing or wrong bearer token.", body = Error),
        (status = 404, description = "No such call (`not_found`).", body = Error),
    ),
    security(("bearer" = []))
)]
async fn list_forks(
    State(api): State<CallsApi>,
    call_id: Result<Path<String>, PathRejection>,
) -> Response {
    let Path(call_id) = match call_id {
        Ok(p) => p,
        Err(e) => return bad_path(e),
    };
    match api.directory.get(&call_id) {
        Some(c) => Json(api.forks_json(&c)).into_response(),
        None => not_found("no such call"),
    }
}

/// Stop a fork: close the WebSocket, or send BYE to the SIP fork target.
#[utoipa::path(
    delete,
    path = "/v1/calls/{callId}/forks/{forkId}",
    tag = "forks",
    params(
        ("callId" = String, Path, description = "The call's SIP Call-ID (for hosted calls, the `call_id` the call app receives in `session:new`). Percent-encode it in the path: Call-IDs may contain `@` and `/`."),
        ("forkId" = String, Path, description = "The fork's id, as returned when it was listed or started."),
    ),
    responses(
        (status = 204, description = "The fork is being stopped."),
        (status = 400, description = "A path segment could not be decoded (`invalid_request`).", body = Error),
        (status = 401, description = "Missing or wrong bearer token.", body = Error),
        (status = 404, description = "No such call, or no such active fork (`not_found`).", body = Error),
    ),
    security(("bearer" = []))
)]
async fn delete_fork(
    State(api): State<CallsApi>,
    ids: Result<Path<(String, String)>, PathRejection>,
) -> Response {
    let Path((call_id, fork_id)) = match ids {
        Ok(p) => p,
        Err(e) => return bad_path(e),
    };
    let Some(c) = api.directory.get(&call_id) else {
        return not_found("no such call");
    };
    let stopped = match (c.kind, &c.anchor_id) {
        (CallKind::Anchored, Some(a)) => api.forks.detach(a, &fork_id),
        // Hosted calls have no forks in this release.
        _ => false,
    };
    if stopped {
        tracing::info!(call_id = %call_id, fork_id = %fork_id, "fork stop requested through the Calls API");
        StatusCode::NO_CONTENT.into_response()
    } else {
        not_found("no such active fork")
    }
}

/// Start a WebSocket push media fork of an anchored call.
#[utoipa::path(
    post,
    path = "/v1/calls/{callId}/forks",
    tag = "forks",
    params(("callId" = String, Path, description = "The call's SIP Call-ID (for hosted calls, the `call_id` the call app receives in `session:new`). Percent-encode it in the path: Call-IDs may contain `@` and `/`.")),
    request_body(content = WsForkRequest, description = "The fork target. Unknown fields are refused. The body is at most 16 KiB."),
    description = "The engine connects to `url` and pushes the call's audio one way: first a text frame of JSON metadata `{callId, forkId, anchorId, streams, sampleRate, encoding: \"L16\", channels, metadata}`, then binary frames of L16 little-endian PCM, 20 ms each. `mono` mixes caller and handler; `dual` interleaves two channels (channel 0 the caller side, channel 1 the handler side). Frames sent by the target are ignored. The connect has a 5 s timeout and there is no reconnect. The fork is closed with code 1000 when the call ends or on DELETE; a remote close marks it `closed`, an error `failed`.\n\nSSRF guard (`FORK_URL_ALLOWLIST`, comma-separated hostnames, IPs or CIDRs): a hostname in the URL must be listed, and every address it resolves to must be allowlisted too (an IP/CIDR entry); an IP-literal host must match a listed IP or CIDR. Ports are not restricted. An empty list refuses every fork with 403. The URL's query string and userinfo are never echoed or logged: `target` is `scheme://host[:port]/path`.",
    responses(
        (status = 201, description = "The fork, in state `connecting`.", body = Fork),
        (status = 400, description = "Bad body or URL (`invalid_request`).", body = Error),
        (status = 401, description = "Missing or wrong bearer token.", body = Error),
        (status = 403, description = "The URL is not allowed by `FORK_URL_ALLOWLIST` (`url_not_allowed`).", body = Error),
        (status = 404, description = "No such call (`not_found`).", body = Error),
        (status = 409, description = "A hosted call, or the call is not up (`fork_unsupported`).", body = Error),
        (status = 429, description = "The call already has 4 live forks of any kind, SIP or WebSocket (`too_many_forks`). SIP dial-in forks are not capped.", body = Error),
    ),
    security(("bearer" = []))
)]
async fn start_fork(
    State(api): State<CallsApi>,
    call_id: Result<Path<String>, PathRejection>,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let Path(call_id) = match call_id {
        Ok(p) => p,
        Err(e) => return bad_path(e),
    };
    let Some(c) = api.directory.get(&call_id) else {
        return not_found("no such call");
    };
    if c.kind != CallKind::Anchored {
        return error(
            StatusCode::CONFLICT,
            "fork_unsupported",
            "media forks attach to anchored calls only",
        );
    }
    let Ok(body) = body else {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "the body could not be read (at most 16 KiB)",
        );
    };
    let req = match serde_json::from_slice::<Value>(&body)
        .map_err(|_| ws_fork::ForkError::InvalidRequest("body is not valid JSON".into()))
        .and_then(|v| WsForkRequest::from_json(&v))
    {
        Ok(r) => r,
        Err(e) => return fork_error(&e),
    };
    let Some(call) = api.directory.anchored(&call_id) else {
        return error(
            StatusCode::CONFLICT,
            "fork_unsupported",
            "the call is not up",
        );
    };
    match ws_fork::start(
        req,
        call,
        api.forks.clone(),
        &api.fork_urls,
        api.metrics.clone(),
    )
    .await
    {
        Ok(f) => (StatusCode::CREATED, Json(fork_json(&f))).into_response(),
        Err(e) => fork_error(&e),
    }
}

fn fork_error(e: &ws_fork::ForkError) -> Response {
    let status = StatusCode::from_u16(e.status()).unwrap_or(StatusCode::BAD_REQUEST);
    error(status, e.code(), &e.detail())
}

/// A fork as JSON. The table's `attached`/`detached` read `active`/`closed`.
fn fork_json(f: &ForkState) -> Value {
    let state = match f.state {
        "attached" => "active",
        "detached" => "closed",
        s => s,
    };
    let mut v = json!({
        "forkId": f.id,
        "kind": match f.kind {
            ForkKind::Sip => "sip",
            ForkKind::WebSocket => "websocket",
        },
        "state": state,
        "since": rfc3339(f.since),
    });
    if let Some(t) = &f.target {
        v["target"] = json!(t);
    }
    v
}

/// `YYYY-MM-DDTHH:MM:SSZ` (UTC).
pub fn rfc3339(t: SystemTime) -> String {
    let secs = t
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let (days, rem) = (secs / 86_400, secs % 86_400);
    // Howard Hinnant's civil_from_days.
    let z = days as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60
    )
}
