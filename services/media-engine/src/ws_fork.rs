//! WebSocket push media forks (Calls API `POST /v1/calls/{callId}/forks`).
//!
//! The engine connects to a fork target URL and pushes an anchored call's audio one way:
//! - first a text frame of JSON metadata
//!   `{callId, forkId, anchorId, streams, sampleRate, encoding: "L16", channels, metadata}`;
//! - then binary frames of L16 LE, 20 ms each: `mono` mixes caller and handler (saturating sum),
//!   `dual` interleaves two channels, ch0 = the caller side (from B), ch1 = the handler side (to
//!   the caller, from C). A side with no frame is silence; 16000 Hz uses the engine's resampler.
//! - inbound frames from the target are ignored; a close from the target marks the fork `closed`,
//!   an error `failed`. The engine closes with 1000 when the call ends or on DELETE.
//!
//! **SSRF guard** ([`UrlAllowlist`], `FORK_URL_ALLOWLIST`): comma-separated hostnames, IPs or
//! CIDRs; empty refuses every fork (403). A URL whose host is a name must name a listed hostname
//! (exact, case-insensitive) **and** every address it resolves to must match a listed IP/CIDR; an
//! IP-literal host must match a listed IP/CIDR. The engine connects only to the addresses it
//! checked (its own TCP connect, then the WebSocket/TLS handshake over it with the URL's
//! Host/SNI), so DNS is never asked again between check and connect. Redirects are not followed.
//!
//! **Secrets in URLs.** The query string and userinfo can carry tokens. They are never returned or
//! logged ([`redact`]). The query is sent to the target (it is the target's own credential); the
//! userinfo is dropped before connecting and never sent (no `Authorization` header).
//!
//! **Never blocks the relay.** One task per fork reads the call's taps (bounded, drop-oldest
//! broadcast): while a slow target holds a send, the taps lag and the lost frames are counted in
//! `fork_ws_frames_dropped_total`. The socket's send buffer is kept small so a stalled target
//! shows up as drops within seconds, not minutes of buffered audio. The connect (TCP, TLS,
//! upgrade) has 5 s; there is no reconnect.
//!
//! wss uses rustls with the aws-lc-rs provider (set explicitly, never the process default) and
//! the webpki roots.

use crate::anchor::{AnchoredCallRef, Frame, Streams};
use crate::anchor_headers::source_matches;
use crate::bridge::BoxFuture;
use crate::directory::anchored_call_id;
use crate::forks::{ForkKind, ForkState, ForkTable};
use engine_common::health::Metrics;
use engine_media::resample::Resampler;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::{Bytes, Message};
use tokio_tungstenite::{Connector, MaybeTlsStream, WebSocketStream};
use tokio_util::sync::CancellationToken;
use url::{Host, Url};

/// Most forks (SIP and WebSocket together) on one call.
pub const MAX_FORKS: usize = 4;
/// Most bytes of the serialised `metadata`.
pub const MAX_METADATA: usize = 4096;
/// TCP + TLS + upgrade, and the DNS lookup.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// How long the close frame may take to go out before the socket is dropped.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);
/// Socket send buffer (the kernel doubles it): a stalled target backs up into tap drops fast.
const SEND_BUFFER: u32 = 32 * 1024;
/// Largest message accepted from the target (all ignored).
const MAX_INBOUND: usize = 64 * 1024;
/// Frames kept per side while waiting for the other side's frame.
const PAIR_BACKLOG: usize = 3;

const COUNTERS: [(&str, &str); 4] = [
    (
        "fork_ws_started_total",
        "WebSocket media forks started (Calls API)",
    ),
    (
        "fork_ws_failed_total",
        "WebSocket media forks that failed (connect, timeout, send error)",
    ),
    (
        "fork_ws_frames_out_total",
        "Binary audio frames sent to WebSocket fork targets",
    ),
    (
        "fork_ws_frames_dropped_total",
        "Audio frames dropped for WebSocket fork targets that fell behind",
    ),
];

/// Describe and register the WebSocket fork counters (so they read 0 before the first fork).
pub fn register_metrics(metrics: &Metrics) {
    for (n, h) in COUNTERS {
        metrics.describe(n, h);
        metrics.register_counter(n);
    }
}

// ---------------------------------------------------------------- errors

/// Why a fork was refused. The detail never contains the URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForkError {
    /// 400 `invalid_request`.
    InvalidRequest(String),
    /// 403 `url_not_allowed`.
    UrlNotAllowed(String),
    /// 409 `fork_unsupported`.
    Unsupported(String),
    /// 429 `too_many_forks`.
    TooMany,
}

impl ForkError {
    pub fn status(&self) -> u16 {
        match self {
            ForkError::InvalidRequest(_) => 400,
            ForkError::UrlNotAllowed(_) => 403,
            ForkError::Unsupported(_) => 409,
            ForkError::TooMany => 429,
        }
    }
    pub fn code(&self) -> &'static str {
        match self {
            ForkError::InvalidRequest(_) => "invalid_request",
            ForkError::UrlNotAllowed(_) => "url_not_allowed",
            ForkError::Unsupported(_) => "fork_unsupported",
            ForkError::TooMany => "too_many_forks",
        }
    }
    pub fn detail(&self) -> String {
        match self {
            ForkError::InvalidRequest(d)
            | ForkError::UrlNotAllowed(d)
            | ForkError::Unsupported(d) => d.clone(),
            ForkError::TooMany => format!("at most {MAX_FORKS} forks per call"),
        }
    }
}

fn invalid(d: &str) -> ForkError {
    ForkError::InvalidRequest(d.to_string())
}

fn not_allowed(d: &str) -> ForkError {
    ForkError::UrlNotAllowed(d.to_string())
}

// ---------------------------------------------------------------- URL allowlist

/// Resolves a host name to socket addresses. [`SystemResolver`] uses the system resolver; tests
/// inject stubs ([`UrlAllowlist::with_resolver`]).
pub trait Resolve: Send + Sync {
    fn resolve(&self, host: &str, port: u16) -> BoxFuture<'_, std::io::Result<Vec<SocketAddr>>>;
}

/// `tokio::net::lookup_host`.
pub struct SystemResolver;

impl Resolve for SystemResolver {
    fn resolve(&self, host: &str, port: u16) -> BoxFuture<'_, std::io::Result<Vec<SocketAddr>>> {
        let host = host.to_string();
        Box::pin(async move {
            Ok(tokio::net::lookup_host((host.as_str(), port))
                .await?
                .collect())
        })
    }
}

/// `FORK_URL_ALLOWLIST`: where WebSocket forks may connect.
#[derive(Clone)]
pub struct UrlAllowlist {
    /// Trimmed, non-empty entries: hostnames (lowercase), IPs or CIDRs.
    entries: Vec<String>,
    resolver: Arc<dyn Resolve>,
}

impl std::fmt::Debug for UrlAllowlist {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UrlAllowlist")
            .field("entries", &self.entries)
            .finish()
    }
}

impl Default for UrlAllowlist {
    /// Empty: every fork is refused.
    fn default() -> Self {
        UrlAllowlist::new(Vec::new())
    }
}

/// An IP or CIDR entry (else a hostname).
fn is_ip_entry(e: &str) -> bool {
    let ip = e.split_once('/').map_or(e, |(n, _)| n);
    ip.parse::<IpAddr>().is_ok()
}

impl UrlAllowlist {
    pub fn new(entries: Vec<String>) -> UrlAllowlist {
        UrlAllowlist {
            entries: entries
                .into_iter()
                .map(|e| e.trim().trim_end_matches('.').to_ascii_lowercase())
                .filter(|e| !e.is_empty())
                .collect(),
            resolver: Arc::new(SystemResolver),
        }
    }

    /// From `FORK_URL_ALLOWLIST` (comma-separated); unset or empty refuses every fork.
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> UrlAllowlist {
        let raw = get("FORK_URL_ALLOWLIST").unwrap_or_default();
        UrlAllowlist::new(raw.split(',').map(str::to_string).collect())
    }

    /// Replace the resolver (tests).
    pub fn with_resolver(mut self, resolver: Arc<dyn Resolve>) -> UrlAllowlist {
        self.resolver = resolver;
        self
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    fn name_allowed(&self, name: &str) -> bool {
        let name = name.trim_end_matches('.');
        self.entries
            .iter()
            .any(|e| !is_ip_entry(e) && e.eq_ignore_ascii_case(name))
    }

    fn addr_allowed(&self, ip: IpAddr) -> bool {
        let ip = ip.to_canonical();
        let never = match ip {
            IpAddr::V4(a) => a.is_unspecified() || a.is_multicast() || a.is_broadcast(),
            IpAddr::V6(a) => a.is_unspecified() || a.is_multicast(),
        };
        !never
            && self
                .entries
                .iter()
                .any(|e| is_ip_entry(e) && source_matches(e, ip))
    }

    /// Check `url` (`ws`/`wss`) and return the addresses it may connect to: the IP literal, or
    /// every address the name resolved to, each one allowlisted. Refused with 403 otherwise.
    pub async fn check(&self, url: &Url) -> Result<Vec<SocketAddr>, ForkError> {
        if !matches!(url.scheme(), "ws" | "wss") {
            return Err(invalid("url must be ws:// or wss://"));
        }
        if self.entries.is_empty() {
            return Err(not_allowed(
                "FORK_URL_ALLOWLIST is empty: WebSocket forks are refused",
            ));
        }
        let port = url
            .port_or_known_default()
            .ok_or_else(|| invalid("url has no port"))?;
        let host = url.host().ok_or_else(|| invalid("url has no host"))?;
        let ips: Vec<IpAddr> = match host {
            Host::Ipv4(a) => vec![IpAddr::V4(a)],
            Host::Ipv6(a) => vec![IpAddr::V6(a)],
            Host::Domain(name) => {
                // The name first: an unlisted name is never looked up.
                if !self.name_allowed(name) {
                    return Err(not_allowed("the url's host is not allowlisted"));
                }
                let r =
                    tokio::time::timeout(CONNECT_TIMEOUT, self.resolver.resolve(name, port)).await;
                match r {
                    Ok(Ok(v)) if !v.is_empty() => v.into_iter().map(|a| a.ip()).collect(),
                    _ => return Err(not_allowed("the url's host did not resolve")),
                }
            }
        };
        if !ips.iter().all(|ip| self.addr_allowed(*ip)) {
            return Err(not_allowed(
                "the url's host resolves to an address that is not allowlisted",
            ));
        }
        let mut out: Vec<SocketAddr> = vec![];
        for ip in ips {
            let a = SocketAddr::new(ip.to_canonical(), port);
            if !out.contains(&a) {
                out.push(a);
            }
        }
        Ok(out)
    }
}

/// `scheme://host[:port]/path`: no userinfo, query or fragment (they can carry tokens). The
/// default port of the scheme is omitted.
pub fn redact(url: &Url) -> String {
    let host = match url.host() {
        Some(Host::Ipv6(a)) => format!("[{a}]"),
        Some(h) => h.to_string(),
        None => String::new(),
    };
    let port = url.port().map(|p| format!(":{p}")).unwrap_or_default();
    format!("{}://{host}{port}{}", url.scheme(), url.path())
}

// ---------------------------------------------------------------- the request

/// `POST /v1/calls/{callId}/forks` body.
#[derive(Debug, Clone, PartialEq, utoipa::ToSchema)]
#[schema(rename_all = "camelCase")]
pub struct WsForkRequest {
    /// The fork target: `ws://` or `wss://`. Must satisfy `FORK_URL_ALLOWLIST`.
    #[schema(example = "wss://recorder.example.com/audio")]
    pub url: String,
    /// `dual` (default) or `mono`.
    #[schema(value_type = Option<crate::calls_api::StreamsDoc>, required = false, default = "dual")]
    pub streams: Streams,
    /// 8000 (default) or 16000.
    #[schema(schema_with = crate::calls_api::sample_rate_schema, required = false)]
    pub sample_rate: u32,
    /// Echoed in the metadata frame; an object, at most 4 KiB serialised.
    #[schema(value_type = Option<Object>, required = false)]
    pub metadata: Option<Value>,
}

impl WsForkRequest {
    /// From the JSON body `{url, streams?, sampleRate?, metadata?}`; unknown fields are refused.
    pub fn from_json(v: &Value) -> Result<WsForkRequest, ForkError> {
        let o = v
            .as_object()
            .ok_or_else(|| invalid("body must be a JSON object"))?;
        if let Some(k) = o
            .keys()
            .find(|k| !matches!(k.as_str(), "url" | "streams" | "sampleRate" | "metadata"))
        {
            return Err(ForkError::InvalidRequest(format!("unknown field `{k}`")));
        }
        let url = o
            .get("url")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("`url` (string) is required"))?
            .to_string();
        let streams = match o.get("streams") {
            None | Some(Value::Null) => Streams::Dual,
            Some(Value::String(s)) if s == "dual" => Streams::Dual,
            Some(Value::String(s)) if s == "mono" => Streams::Mono,
            Some(_) => return Err(invalid("`streams` must be \"dual\" or \"mono\"")),
        };
        let sample_rate = match o.get("sampleRate") {
            None | Some(Value::Null) => 8000,
            Some(v) => v
                .as_u64()
                .and_then(|r| u32::try_from(r).ok())
                .ok_or_else(|| invalid("`sampleRate` must be 8000 or 16000"))?,
        };
        let metadata = match o.get("metadata") {
            None | Some(Value::Null) => None,
            Some(m) => Some(m.clone()),
        };
        let r = WsForkRequest {
            url,
            streams,
            sample_rate,
            metadata,
        };
        r.validate()?;
        Ok(r)
    }

    /// The values (400), and the parsed `ws`/`wss` URL.
    fn validate(&self) -> Result<Url, ForkError> {
        if !matches!(self.sample_rate, 8000 | 16000) {
            return Err(invalid("`sampleRate` must be 8000 or 16000"));
        }
        if let Some(m) = &self.metadata {
            if !m.is_object() {
                return Err(invalid("`metadata` must be an object"));
            }
            if m.to_string().len() > MAX_METADATA {
                return Err(ForkError::InvalidRequest(format!(
                    "`metadata` is over {MAX_METADATA} bytes serialised"
                )));
            }
        }
        let url = Url::parse(&self.url).map_err(|_| invalid("`url` is not a valid URL"))?;
        if !matches!(url.scheme(), "ws" | "wss") {
            return Err(invalid("`url` must be ws:// or wss://"));
        }
        if url.host().is_none() {
            return Err(invalid("`url` has no host"));
        }
        Ok(url)
    }
}

// ---------------------------------------------------------------- start

/// Start a WebSocket fork of the anchored `call`: validate (400), check the URL (403), take a
/// place on the call (429), then connect and stream on a task of its own. Returns the fork as
/// registered (`connecting`).
pub async fn start(
    req: WsForkRequest,
    call: AnchoredCallRef,
    table: ForkTable,
    allow: &UrlAllowlist,
    metrics: Arc<Metrics>,
) -> Result<ForkState, ForkError> {
    let url = req.validate()?;
    if !call.is_live() {
        return Err(ForkError::Unsupported("the call is not up".into()));
    }
    let target = redact(&url);
    let addrs = match allow.check(&url).await {
        Ok(a) => a,
        Err(e) => {
            tracing::warn!(
                event = "voice.fork.denied",
                kind = "websocket",
                anchor_id = %call.anchor_id,
                reason = e.code(),
                target = %target,
                "WebSocket fork refused"
            );
            return Err(e);
        }
    };
    let fork_id = format!("ws-{}", uuid::Uuid::new_v4());
    let detach = CancellationToken::new();
    let Some(leg) = table.add_ws(
        &call.anchor_id,
        &fork_id,
        &target,
        detach.clone(),
        MAX_FORKS,
    ) else {
        tracing::warn!(
            event = "voice.fork.denied",
            kind = "websocket",
            anchor_id = %call.anchor_id,
            reason = "too_many_forks",
            "WebSocket fork refused"
        );
        return Err(ForkError::TooMany);
    };
    metrics.inc("fork_ws_started_total");
    tracing::info!(
        event = "voice.fork.attached",
        kind = "websocket",
        anchor_id = %call.anchor_id,
        fork_id = %fork_id,
        target = %target,
        streams = streams_str(req.streams),
        sample_rate = req.sample_rate,
        "WebSocket fork starting"
    );
    let state = table
        .get(&call.anchor_id)
        .into_iter()
        .find(|f| f.id == fork_id)
        .unwrap_or(ForkState {
            id: fork_id.clone(),
            kind: ForkKind::WebSocket,
            state: "connecting",
            since: std::time::SystemTime::now(),
            target: Some(target.clone()),
        });
    let job = Job {
        url,
        addrs,
        target,
        fork_id,
        leg,
        req,
        call,
        table,
        metrics,
        detach,
    };
    let jobs = job.table.clone();
    jobs.spawn_job(job.run());
    Ok(state)
}

fn streams_str(s: Streams) -> &'static str {
    match s {
        Streams::Dual => "dual",
        Streams::Mono => "mono",
    }
}

/// How a fork ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    /// DELETE (close 1000 sent).
    Api,
    /// The call ended (close 1000 sent).
    Call,
    /// The target closed.
    Remote,
    /// Connect, send or receive failed.
    Failed(&'static str),
}

struct Job {
    url: Url,
    addrs: Vec<SocketAddr>,
    target: String,
    fork_id: String,
    leg: u64,
    req: WsForkRequest,
    call: AnchoredCallRef,
    table: ForkTable,
    metrics: Arc<Metrics>,
    detach: CancellationToken,
}

type Ws = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

impl Job {
    async fn run(self) {
        let anchor_id = self.call.anchor_id.clone();
        let call_over = self.call.ending();
        tokio::pin!(call_over);
        let connected = tokio::select! {
            biased;
            _ = self.detach.cancelled() => Err(End::Api),
            _ = &mut call_over => Err(End::Call),
            r = tokio::time::timeout(CONNECT_TIMEOUT, connect(&self.url, &self.addrs)) => match r {
                Ok(Ok(ws)) => Ok(ws),
                Ok(Err(why)) => Err(End::Failed(why)),
                Err(_) => Err(End::Failed("connect timeout")),
            },
        };
        let end = match connected {
            Ok(ws) => {
                self.table.set_ws_state(&anchor_id, self.leg, "active");
                tracing::info!(
                    event = "voice.fork.connected",
                    kind = "websocket",
                    anchor_id = %anchor_id,
                    fork_id = %self.fork_id,
                    target = %self.target,
                    "WebSocket fork connected"
                );
                self.stream(ws, &mut call_over).await
            }
            Err(e) => e,
        };
        let (state, reason) = match end {
            End::Api => ("closed", "api"),
            End::Call => ("closed", "call"),
            End::Remote => ("closed", "remote"),
            End::Failed(why) => ("failed", why),
        };
        if state == "failed" {
            self.metrics.inc("fork_ws_failed_total");
        }
        self.table.set_ws_state(&anchor_id, self.leg, state);
        tracing::info!(
            event = if state == "failed" { "voice.fork.failed" } else { "voice.fork.detached" },
            kind = "websocket",
            anchor_id = %anchor_id,
            fork_id = %self.fork_id,
            target = %self.target,
            reason,
            "WebSocket fork ended"
        );
        // The ended fork stays listed while its call lasts; once the call is over (now or
        // later) its entry goes, so a REST-only deployment never accumulates them.
        self.call.ending().await;
        self.table.forget_leg(&anchor_id, self.leg);
    }

    /// Metadata, then audio until DELETE, the call's end, or the target goes away.
    async fn stream(
        &self,
        ws: Ws,
        call_over: &mut std::pin::Pin<&mut tokio_util::sync::WaitForCancellationFutureOwned>,
    ) -> End {
        let (mut sink, mut inbound) = ws.split();
        // Subscribed before the metadata goes out: no frame after it is missed.
        let (mut from_caller, mut to_caller) = self.call.taps.subscribe();
        let channels = match self.req.streams {
            Streams::Dual => 2,
            Streams::Mono => 1,
        };
        let meta = json!({
            "callId": anchored_call_id(&self.call),
            "forkId": self.fork_id,
            "anchorId": self.call.anchor_id,
            "streams": streams_str(self.req.streams),
            "sampleRate": self.req.sample_rate,
            "encoding": "L16",
            "channels": channels,
            "metadata": self.req.metadata.clone().unwrap_or(Value::Null),
        });
        let mut mixer = Mixer::new(self.req.streams, self.req.sample_rate);
        let mut pairer = Pairer::default();
        let mut open = [true, true];
        let mut pending = Some(Message::Text(meta.to_string().into()));
        let end = loop {
            // Send what is ready; DELETE and the call's end still interrupt a blocked send.
            while let Some(msg) = pending.take().or_else(|| {
                pairer.pop(open).map(|(a, b)| {
                    Message::Binary(mixer.frame(
                        a.as_deref().map(Vec::as_slice),
                        b.as_deref().map(Vec::as_slice),
                    ))
                })
            }) {
                let binary = matches!(msg, Message::Binary(_));
                let r = tokio::select! {
                    biased;
                    _ = self.detach.cancelled() => Err(End::Api),
                    _ = &mut *call_over => Err(End::Call),
                    r = sink.send(msg) => r.map_err(|_| End::Failed("send failed")),
                };
                match r {
                    Ok(()) if binary => self.metrics.inc("fork_ws_frames_out_total"),
                    Ok(()) => {}
                    Err(e) => return self.close(sink, e).await,
                }
            }
            tokio::select! {
                biased;
                _ = self.detach.cancelled() => break End::Api,
                _ = &mut *call_over => break End::Call,
                m = inbound.next() => match m {
                    Some(Ok(Message::Close(_))) | None => break End::Remote,
                    Some(Err(_)) => break End::Failed("receive failed"),
                    Some(Ok(_)) => {} // inbound frames are ignored
                },
                r = from_caller.recv(), if open[0] => self.tap(0, r, &mut pairer, &mut open),
                r = to_caller.recv(), if open[1] => self.tap(1, r, &mut pairer, &mut open),
            }
        };
        self.close(sink, end).await
    }

    fn tap(
        &self,
        side: usize,
        r: Result<Frame, broadcast::error::RecvError>,
        pairer: &mut Pairer,
        open: &mut [bool; 2],
    ) {
        match r {
            Ok(f) => {
                if pairer.push(side, f) {
                    self.metrics.inc("fork_ws_frames_dropped_total");
                }
            }
            Err(broadcast::error::RecvError::Lagged(n)) => {
                self.metrics.add("fork_ws_frames_dropped_total", n)
            }
            Err(broadcast::error::RecvError::Closed) => open[side] = false,
        }
    }

    /// Close with 1000 when we end the fork (DELETE, call end); the socket is dropped after.
    async fn close(&self, mut sink: futures_util::stream::SplitSink<Ws, Message>, end: End) -> End {
        if matches!(end, End::Api | End::Call) {
            let frame = CloseFrame {
                code: CloseCode::Normal,
                reason: "".into(),
            };
            let _ =
                tokio::time::timeout(CLOSE_TIMEOUT, sink.send(Message::Close(Some(frame)))).await;
        }
        end
    }
}

/// TCP to the first checked address that answers, then TLS (wss) and the upgrade with the URL's
/// own Host/SNI. The userinfo is never sent; the query is (the target's own credential).
async fn connect(url: &Url, addrs: &[SocketAddr]) -> Result<Ws, &'static str> {
    let mut u = url.clone();
    let _ = u.set_username("");
    let _ = u.set_password(None);
    u.set_fragment(None);
    let request = u
        .as_str()
        .into_client_request()
        .map_err(|_| "bad request url")?;
    let mut tcp = None;
    for a in addrs {
        let sock = match a {
            SocketAddr::V4(_) => tokio::net::TcpSocket::new_v4(),
            SocketAddr::V6(_) => tokio::net::TcpSocket::new_v6(),
        };
        let Ok(sock) = sock else { continue };
        let _ = sock.set_send_buffer_size(SEND_BUFFER);
        if let Ok(s) = sock.connect(*a).await {
            tcp = Some(s);
            break;
        }
    }
    let tcp = tcp.ok_or("tcp connect failed")?;
    let _ = tcp.set_nodelay(true);
    let connector = if url.scheme() == "wss" {
        Connector::Rustls(tls_config().ok_or("tls setup failed")?)
    } else {
        Connector::Plain
    };
    let cfg = WebSocketConfig::default()
        // Write each frame straight to the socket: a stalled target holds one frame, not a
        // buffer of them.
        .write_buffer_size(0)
        .max_message_size(Some(MAX_INBOUND))
        .max_frame_size(Some(MAX_INBOUND));
    let (ws, _) =
        tokio_tungstenite::client_async_tls_with_config(request, tcp, Some(cfg), Some(connector))
            .await
            .map_err(|_| "websocket handshake failed")?;
    Ok(ws)
}

/// rustls client config: aws-lc-rs provider, webpki roots. Built once.
fn tls_config() -> Option<Arc<rustls::ClientConfig>> {
    static CFG: std::sync::OnceLock<Option<Arc<rustls::ClientConfig>>> = std::sync::OnceLock::new();
    CFG.get_or_init(|| {
        let roots = rustls::RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        };
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .ok()
            .map(|b| Arc::new(b.with_root_certificates(roots).with_no_client_auth()))
    })
    .clone()
}

// ---------------------------------------------------------------- frames

/// Pairs caller and handler frames as they arrive: a pair as soon as both sides have one; a side
/// that is a frame ahead (or whose other side closed) goes out alone, with silence for the other.
#[derive(Default)]
struct Pairer {
    q: [VecDeque<Frame>; 2],
}

impl Pairer {
    /// Queue a frame; true when the side's backlog was full and its oldest frame was dropped.
    fn push(&mut self, side: usize, f: Frame) -> bool {
        let q = &mut self.q[side];
        let dropped = q.len() >= PAIR_BACKLOG && q.pop_front().is_some();
        q.push_back(f);
        dropped
    }

    fn pop(&mut self, open: [bool; 2]) -> Option<(Option<Frame>, Option<Frame>)> {
        let [a, b] = &mut self.q;
        match (a.is_empty(), b.is_empty()) {
            (false, false) => Some((a.pop_front(), b.pop_front())),
            (false, true) if a.len() >= 2 || !open[1] => Some((a.pop_front(), None)),
            (true, false) if b.len() >= 2 || !open[0] => Some((None, b.pop_front())),
            _ => None,
        }
    }
}

/// Builds the L16 LE binary frames at the stream rate.
struct Mixer {
    streams: Streams,
    /// Samples per side per 20 ms frame at the stream rate.
    n: usize,
    /// 8 kHz -> stream rate, per side (`None` at 8 kHz).
    up: Option<[Resampler; 2]>,
    side: [Vec<i16>; 2],
    silence: Vec<i16>,
}

impl Mixer {
    fn new(streams: Streams, rate: u32) -> Mixer {
        let n = rate as usize / 50;
        Mixer {
            streams,
            n,
            up: (rate != 8000).then(|| {
                [
                    Resampler::new(8000, rate, 20),
                    Resampler::new(8000, rate, 20),
                ]
            }),
            side: [Vec::with_capacity(n * 2), Vec::with_capacity(n * 2)],
            silence: vec![0; 160],
        }
    }

    /// One 20 ms frame from the caller frame `a` and the handler frame `b` (missing = silence).
    /// The engine's legs carry 20 ms packets (160 samples at 8 kHz); a frame of another length
    /// is truncated or zero-padded to exactly 20 ms per side, so every output frame is 20 ms.
    fn frame(&mut self, a: Option<&[i16]>, b: Option<&[i16]>) -> Bytes {
        for (i, f) in [a, b].into_iter().enumerate() {
            let f = f.unwrap_or(&self.silence);
            self.side[i].clear();
            match &mut self.up {
                // Silence goes through the resampler too: its state stays continuous.
                Some(up) => up[i].process(f, &mut self.side[i]),
                None => self.side[i].extend_from_slice(f),
            }
            // Exactly `n` samples per side (160-sample input gives exactly `n`).
            self.side[i].resize(self.n, 0);
        }
        let [a, b] = &self.side;
        let mut out = Vec::with_capacity(self.n * 4);
        match self.streams {
            Streams::Mono => {
                for (x, y) in a.iter().zip(b) {
                    out.extend_from_slice(&x.saturating_add(*y).to_le_bytes());
                }
            }
            Streams::Dual => {
                for (x, y) in a.iter().zip(b) {
                    out.extend_from_slice(&x.to_le_bytes());
                    out.extend_from_slice(&y.to_le_bytes());
                }
            }
        }
        Bytes::from(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(v: i16) -> Frame {
        Arc::new(vec![v; 160])
    }

    #[test]
    fn pairer_pairs_and_flushes_a_side_that_runs_ahead() {
        let mut p = Pairer::default();
        assert!(!p.push(0, f(1)));
        assert_eq!(
            p.pop([true, true]),
            None,
            "waits one frame for the other side"
        );
        p.push(1, f(2));
        let (a, b) = p.pop([true, true]).unwrap();
        assert_eq!((a.unwrap()[0], b.unwrap()[0]), (1, 2));
        p.push(0, f(3));
        p.push(0, f(4));
        let (a, b) = p.pop([true, true]).unwrap();
        assert_eq!((a.unwrap()[0], b), (3, None));
        // the other side closed: no waiting
        let (a, b) = p.pop([true, false]).unwrap();
        assert_eq!((a.unwrap()[0], b), (4, None));
        // a full backlog drops the oldest
        for v in 0..PAIR_BACKLOG as i16 {
            assert!(!p.push(1, f(v)));
        }
        assert!(p.push(1, f(9)));
    }

    #[test]
    fn mixer_mono_saturates_and_dual_interleaves() {
        let mut m = Mixer::new(Streams::Mono, 8000);
        let out = m.frame(Some(&[30000; 160]), Some(&[10000; 160]));
        assert_eq!(out.len(), 320);
        assert_eq!(i16::from_le_bytes([out[0], out[1]]), i16::MAX);
        let out = m.frame(Some(&[5; 160]), None);
        assert_eq!(i16::from_le_bytes([out[0], out[1]]), 5);
        let mut m = Mixer::new(Streams::Dual, 8000);
        let out = m.frame(Some(&[1; 160]), Some(&[2; 160]));
        assert_eq!(out.len(), 640);
        assert_eq!(&out[..4], &[1, 0, 2, 0]);
        let mut m = Mixer::new(Streams::Dual, 16000);
        assert_eq!(m.frame(Some(&[1; 160]), None).len(), 1280);
    }

    #[test]
    fn errors_map_to_status_and_code() {
        assert_eq!(
            (invalid("x").status(), invalid("x").code()),
            (400, "invalid_request")
        );
        assert_eq!(not_allowed("x").status(), 403);
        assert_eq!(ForkError::Unsupported("x".into()).status(), 409);
        assert_eq!(
            (ForkError::TooMany.status(), ForkError::TooMany.code()),
            (429, "too_many_forks")
        );
    }

    #[test]
    fn tls_config_uses_aws_lc_rs() {
        let c = tls_config().expect("tls config");
        assert!(!c.crypto_provider().cipher_suites.is_empty());
    }
}
