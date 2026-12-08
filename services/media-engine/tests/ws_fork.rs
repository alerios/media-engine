//! REST WebSocket push media forks (`POST /v1/calls/{callId}/forks`): URL allowlist (SSRF guard),
//! request validation, the wire format, lifecycle (DELETE, call end, slow and silent targets)
//! and redaction of query strings and userinfo.
//! Own test binary: it installs a global log subscriber (captured, checked for secrets).

#[path = "support/hosted.rs"]
mod hosted;
mod support;

use media_engine::anchor_headers::TrustedSources;
use media_engine::bridge::BoxFuture;
use media_engine::calls_api::CallsApi;
use media_engine::directory::{AnchoredDirectory, CallDirectory};
use media_engine::forks::ForkTable;
use media_engine::ws_fork::{self, Resolve, UrlAllowlist};
use engine_common::health::Metrics;
use futures_util::StreamExt;
use hosted::Hosted;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use support::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use url::Url;

const API_TOKEN: &str = "calls-api-test-token";

// ---------------------------------------------------------------- log capture

#[derive(Clone, Default)]
struct Buf(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for Buf {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Every test logs (at trace) into one buffer.
fn logs() -> Buf {
    static LOG: OnceLock<Buf> = OnceLock::new();
    LOG.get_or_init(|| {
        let buf = Buf::default();
        let w = buf.clone();
        let _ = tracing_subscriber::fmt()
            .with_env_filter(engine_common::telemetry::filter_from(Some("trace")))
            .with_writer(move || w.clone())
            .with_ansi(false)
            .try_init();
        buf
    })
    .clone()
}

fn log_text() -> String {
    String::from_utf8_lossy(&logs().0.lock().unwrap()).to_string()
}

// ---------------------------------------------------------------- HTTP helpers

fn allow(list: &str) -> UrlAllowlist {
    let list = list.to_string();
    UrlAllowlist::from_lookup(move |k| (k == "FORK_URL_ALLOWLIST").then(|| list.clone()))
}

async fn serve(
    dir: Arc<dyn CallDirectory>,
    forks: ForkTable,
    allow: UrlAllowlist,
    metrics: Arc<Metrics>,
) -> SocketAddr {
    logs();
    let api = CallsApi::new(dir, forks, API_TOKEN)
        .expect("token set")
        .with_ws_forks(allow, metrics);
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, api.router()).await.unwrap() });
    addr
}

/// The API over the rig's anchored call.
async fn start(rig: &Rig, list: &str) -> SocketAddr {
    serve(
        Arc::new(AnchoredDirectory::new(rig.anchor.registry().clone())),
        rig.door.table(),
        allow(list),
        rig.metrics.clone(),
    )
    .await
}

async fn req(addr: SocketAddr, method: &str, path: &str, body: Option<&str>) -> (u16, String) {
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let body_part = body
        .map(|b| {
            format!(
                "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{b}",
                b.len()
            )
        })
        .unwrap_or_else(|| "\r\n".into());
    s.write_all(
        format!(
            "{method} {path} HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer {API_TOKEN}\r\nConnection: close\r\n{body_part}"
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    let mut buf = String::new();
    within(s.read_to_string(&mut buf)).await.unwrap();
    let status = buf
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let body = buf.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
    (status, body)
}

async fn post_fork(addr: SocketAddr, body: Value) -> (u16, String) {
    req(
        addr,
        "POST",
        "/v1/calls/b-call-id-1/forks",
        Some(&body.to_string()),
    )
    .await
}

fn json_of(body: &str) -> Value {
    serde_json::from_str(body).unwrap_or_else(|_| panic!("json: {body}"))
}

fn error_code(body: &str) -> String {
    let v = json_of(body);
    assert!(v["detail"].is_string(), "detail: {body}");
    v["error"].as_str().unwrap_or_default().to_string()
}

async fn forks(addr: SocketAddr) -> Value {
    let (st, body) = req(addr, "GET", "/v1/calls/b-call-id-1/forks", None).await;
    assert_eq!(st, 200, "{body}");
    json_of(&body)
}

/// Wait until the fork `id` reaches `state` (GET …/forks).
async fn wait_state(addr: SocketAddr, id: &str, state: &str, max: Duration) {
    let t0 = Instant::now();
    loop {
        let f = forks(addr).await;
        if f.as_array()
            .unwrap()
            .iter()
            .any(|f| f["forkId"] == id && f["state"] == state)
        {
            return;
        }
        assert!(t0.elapsed() < max, "fork {id} never {state}: {f}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

// ---------------------------------------------------------------- fork targets

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    /// Complete the upgrade and read every message.
    Read,
    /// Complete the upgrade, then never read.
    NeverRead,
    /// Accept TCP, never answer the upgrade.
    NoUpgrade,
}

/// What one connection to a target saw.
struct Conn {
    /// Request target (path and query) of the upgrade.
    uri: String,
    headers: Vec<(String, String)>,
    msgs: mpsc::UnboundedReceiver<Message>,
}

/// A local fork target; every accepted connection is reported on `conns`.
struct Target {
    addr: SocketAddr,
    conns: mpsc::UnboundedReceiver<Conn>,
    tcp_accepts: Arc<std::sync::atomic::AtomicUsize>,
}

impl Target {
    // The handshake callback's error type is tungstenite's (large) HTTP response.
    #[allow(clippy::result_large_err)]
    async fn start(mode: Mode) -> Target {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let (tx, conns) = mpsc::unbounded_channel();
        let tcp_accepts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let acc = tcp_accepts.clone();
        tokio::spawn(async move {
            let mut held = vec![];
            while let Ok((s, _)) = l.accept().await {
                acc.fetch_add(1, Ordering::SeqCst);
                if mode == Mode::NoUpgrade {
                    held.push(s);
                    continue;
                }
                let tx = tx.clone();
                tokio::spawn(async move {
                    let seen = Arc::new(Mutex::new((String::new(), vec![])));
                    let seen2 = seen.clone();
                    let cb =
                        move |r: &tokio_tungstenite::tungstenite::handshake::server::Request,
                              resp| {
                            let mut g = seen2.lock().unwrap();
                            g.0 = r.uri().to_string();
                            g.1 = r
                                .headers()
                                .iter()
                                .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_string()))
                                .collect();
                            Ok(resp)
                        };
                    let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(s, cb).await else {
                        return;
                    };
                    let (mtx, msgs) = mpsc::unbounded_channel();
                    let (uri, headers) = seen.lock().unwrap().clone();
                    let _ = tx.send(Conn { uri, headers, msgs });
                    if mode == Mode::NeverRead {
                        std::future::pending::<()>().await;
                    }
                    while let Some(Ok(m)) = ws.next().await {
                        if mtx.send(m).is_err() {
                            break;
                        }
                    }
                });
            }
        });
        Target {
            addr,
            conns,
            tcp_accepts,
        }
    }

    fn url(&self) -> String {
        format!("ws://{}/x", self.addr)
    }

    async fn conn(&mut self) -> Conn {
        within(self.conns.recv()).await.expect("a connection")
    }
}

impl Conn {
    async fn next(&mut self) -> Message {
        within(self.msgs.recv()).await.expect("a message")
    }
    /// The next Close frame's code (skipping audio).
    async fn close_code(&mut self) -> CloseCode {
        loop {
            match self.next().await {
                Message::Close(Some(f)) => return f.code,
                Message::Close(None) => panic!("close without a code"),
                _ => {}
            }
        }
    }
}

fn samples(b: &[u8]) -> Vec<i16> {
    b.as_chunks::<2>()
        .0
        .iter()
        .map(|c| i16::from_le_bytes(*c))
        .collect()
}

/// Feed B and C together, paced 20 ms, in the background.
fn talk(rig: &Rig, b: i16, c: i16, n: usize) {
    let (bl, cl) = (rig.b.clone(), rig.c.clone());
    tokio::spawn(async move { feed(&bl, b, n, Duration::from_millis(20)).await });
    tokio::spawn(async move { feed(&cl, c, n, Duration::from_millis(20)).await });
}

// ---------------------------------------------------------------- resolver stub

struct StubDns(HashMap<String, Vec<std::net::IpAddr>>);
impl Resolve for StubDns {
    fn resolve(&self, host: &str, port: u16) -> BoxFuture<'_, std::io::Result<Vec<SocketAddr>>> {
        let r = self
            .0
            .get(host)
            .map(|v| v.iter().map(|ip| SocketAddr::new(*ip, port)).collect())
            .ok_or_else(|| std::io::Error::other("no such host"));
        Box::pin(async move { r })
    }
}

fn stub(host: &str, ips: &[&str]) -> Arc<StubDns> {
    Arc::new(StubDns(HashMap::from([(
        host.to_string(),
        ips.iter().map(|i| i.parse().unwrap()).collect(),
    )])))
}

// ---------------------------------------------------------------- tests

#[tokio::test]
async fn empty_allowlist_refuses_403() {
    let rig = Rig::new().await;
    let mut t = Target::start(Mode::Read).await;
    let addr = start(&rig, "").await;
    let (st, body) = post_fork(addr, json!({"url": t.url()})).await;
    assert_eq!(st, 403, "{body}");
    assert_eq!(error_code(&body), "url_not_allowed");
    assert_eq!(forks(addr).await, json!([]));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(t.tcp_accepts.load(Ordering::SeqCst), 0, "never connected");
    assert!(t.conns.try_recv().is_err());
    // unset is empty too
    assert!(UrlAllowlist::from_lookup(|_| None).is_empty());
}

#[tokio::test]
async fn fork_url_allowlist_checks_resolved_addresses() {
    logs();
    let u = |s: &str| Url::parse(s).unwrap();
    // the name is allowlisted, the address it resolves to is not
    let a =
        allow("localhost-alias.test").with_resolver(stub("localhost-alias.test", &["10.0.0.9"]));
    let e = a
        .check(&u("ws://localhost-alias.test:9/x"))
        .await
        .unwrap_err();
    assert_eq!((e.status(), e.code()), (403, "url_not_allowed"));
    // name and address both allowlisted (case-insensitive name): the checked address comes back
    let a = allow("LOCALHOST-alias.test, 10.0.0.0/8")
        .with_resolver(stub("localhost-alias.test", &["10.0.0.9"]));
    assert_eq!(
        a.check(&u("ws://localhost-alias.test:9/x")).await.unwrap(),
        vec!["10.0.0.9:9".parse::<SocketAddr>().unwrap()]
    );
    // every resolved address must match
    let a = allow("localhost-alias.test,10.0.0.0/8")
        .with_resolver(stub("localhost-alias.test", &["10.0.0.9", "192.168.1.1"]));
    assert_eq!(
        a.check(&u("ws://localhost-alias.test:9/x"))
            .await
            .unwrap_err()
            .code(),
        "url_not_allowed"
    );
    // an allowlisted address under a name that is not listed
    let a = allow("10.0.0.0/8").with_resolver(stub("other.test", &["10.0.0.9"]));
    assert_eq!(
        a.check(&u("ws://other.test:9/x")).await.unwrap_err().code(),
        "url_not_allowed"
    );
    // IP literals: [::1] is not 127.0.0.1
    let a = allow("127.0.0.1");
    assert_eq!(
        a.check(&u("ws://[::1]:9/x")).await.unwrap_err().code(),
        "url_not_allowed"
    );
    // a decimal IPv4 literal is still 127.0.0.1 (WHATWG host parsing)
    assert_eq!(
        a.check(&u("ws://2130706433:9/x")).await.unwrap(),
        vec!["127.0.0.1:9".parse::<SocketAddr>().unwrap()]
    );
    let a = allow("127.0.0.1/32");
    assert_eq!(
        a.check(&u("ws://127.0.0.1:4567/x")).await.unwrap(),
        vec!["127.0.0.1:4567".parse::<SocketAddr>().unwrap()]
    );
    // the default port of the scheme
    assert_eq!(
        a.check(&u("wss://127.0.0.1/x")).await.unwrap(),
        vec!["127.0.0.1:443".parse::<SocketAddr>().unwrap()]
    );
    // an IPv4-mapped IPv6 literal is checked as the IPv4 address
    assert!(
        allow("10.0.0.0/8")
            .check(&u("ws://[::ffff:127.0.0.1]:9/x"))
            .await
            .is_err()
    );
    // unspecified never, even if listed
    assert!(
        allow("0.0.0.0/0")
            .check(&u("ws://0.0.0.0:9/x"))
            .await
            .is_err()
    );

    // through the API: 403, nothing connected
    let rig = Rig::new().await;
    let addr = serve(
        Arc::new(AnchoredDirectory::new(rig.anchor.registry().clone())),
        rig.door.table(),
        allow("localhost-alias.test").with_resolver(stub("localhost-alias.test", &["10.0.0.9"])),
        rig.metrics.clone(),
    )
    .await;
    let (st, body) = post_fork(addr, json!({"url": "ws://localhost-alias.test:9/x"})).await;
    assert_eq!(st, 403, "{body}");
    assert_eq!(error_code(&body), "url_not_allowed");
}

#[tokio::test]
async fn non_ws_scheme_is_400() {
    let rig = Rig::new().await;
    let addr = start(&rig, "127.0.0.1/32").await;
    for url in [
        "http://127.0.0.1:9/x",
        "https://127.0.0.1:9/x",
        "file:///etc/passwd",
        "not a url",
        "",
    ] {
        let (st, body) = post_fork(addr, json!({"url": url})).await;
        assert_eq!(st, 400, "{url}: {body}");
        assert_eq!(error_code(&body), "invalid_request", "{url}");
    }
    // not JSON, no url, unknown field, wrong types
    for body in [
        "nope".to_string(),
        json!({}).to_string(),
        json!({"url": "ws://127.0.0.1:9/x", "sample_rate": 8000}).to_string(),
        json!({"url": 5}).to_string(),
        json!({"url": "ws://127.0.0.1:9/x", "streams": "stereo"}).to_string(),
    ] {
        let (st, resp) = req(addr, "POST", "/v1/calls/b-call-id-1/forks", Some(&body)).await;
        assert_eq!(st, 400, "{body}: {resp}");
        assert_eq!(error_code(&resp), "invalid_request", "{body}");
    }
    assert_eq!(forks(addr).await, json!([]));
}

#[tokio::test]
async fn sample_rate_44100_is_400() {
    let rig = Rig::new().await;
    let t = Target::start(Mode::Read).await;
    let addr = start(&rig, "127.0.0.1/32").await;
    for rate in [json!(44100), json!(0), json!("8000"), json!(-8000)] {
        let (st, body) = post_fork(addr, json!({"url": t.url(), "sampleRate": rate})).await;
        assert_eq!(st, 400, "{rate}: {body}");
        assert_eq!(error_code(&body), "invalid_request");
    }
}

#[tokio::test]
async fn metadata_over_4k_is_400() {
    let rig = Rig::new().await;
    let mut t = Target::start(Mode::Read).await;
    let addr = start(&rig, "127.0.0.1/32").await;
    let big = json!({"pad": "x".repeat(4100)});
    let (st, body) = post_fork(addr, json!({"url": t.url(), "metadata": big})).await;
    assert_eq!(st, 400, "{body}");
    assert_eq!(error_code(&body), "invalid_request");
    // not an object
    let (st, _) = post_fork(addr, json!({"url": t.url(), "metadata": "text"})).await;
    assert_eq!(st, 400);
    // exactly at the limit is fine: {"pad":"…"} = 4096 bytes
    let ok = json!({"pad": "x".repeat(4096 - 10)});
    assert_eq!(ok.to_string().len(), 4096);
    let (st, body) = post_fork(addr, json!({"url": t.url(), "metadata": ok})).await;
    assert_eq!(st, 201, "{body}");
    let mut c = t.conn().await;
    let Message::Text(first) = c.next().await else {
        panic!("text first")
    };
    assert_eq!(json_of(&first)["metadata"], ok);
}

#[tokio::test]
async fn hosted_call_is_409_fork_unsupported() {
    let rig = Rig::new().await;
    let anchor = rig.anchor.clone();
    let h = Hosted::build(move |e| e.with_anchor(anchor, TrustedSources(vec![]))).await;
    let t = Target::start(Mode::Read).await;
    let addr = serve(
        h.engine.directory(),
        rig.door.table(),
        allow("127.0.0.1/32"),
        rig.metrics.clone(),
    )
    .await;
    let probe = h.invite("hosted-1", None);
    wait_until("accepted", || probe.accepted()).await;
    for _ in 0..250 {
        if req(addr, "GET", "/v1/calls/hosted-1", None).await.0 == 200 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let body = json!({"url": t.url()}).to_string();
    let (st, resp) = req(addr, "POST", "/v1/calls/hosted-1/forks", Some(&body)).await;
    assert_eq!(st, 409, "{resp}");
    assert_eq!(error_code(&resp), "fork_unsupported");
    let (st, resp) = req(addr, "POST", "/v1/calls/nope/forks", Some(&body)).await;
    assert_eq!(st, 404, "{resp}");
    assert_eq!(error_code(&resp), "not_found");
    // the anchored call next to it takes the fork
    let (st, resp) = req(addr, "POST", "/v1/calls/b-call-id-1/forks", Some(&body)).await;
    assert_eq!(st, 201, "{resp}");
}

#[tokio::test]
async fn fifth_fork_is_429() {
    let rig = Rig::new().await;
    // one SIP fork ...
    rig.door
        .handle_dialin(Box::new(Invite::good()))
        .await
        .expect("fork attached");
    let mut t = Target::start(Mode::Read).await;
    let addr = start(&rig, "127.0.0.1/32").await;
    // ... and three WebSocket forks make four
    let mut ids = vec![];
    // the targets keep their connections open
    let mut conns = vec![];
    for _ in 0..3 {
        let (st, body) = post_fork(addr, json!({"url": t.url()})).await;
        assert_eq!(st, 201, "{body}");
        ids.push(json_of(&body)["forkId"].as_str().unwrap().to_string());
        conns.push(t.conn().await);
    }
    let (st, body) = post_fork(addr, json!({"url": t.url()})).await;
    assert_eq!(st, 429, "{body}");
    assert_eq!(error_code(&body), "too_many_forks");
    assert_eq!(forks(addr).await.as_array().unwrap().len(), 4);
    // a stopped fork frees its place
    let (st, _) = req(
        addr,
        "DELETE",
        &format!("/v1/calls/b-call-id-1/forks/{}", ids[0]),
        None,
    )
    .await;
    assert_eq!(st, 204);
    wait_state(addr, &ids[0], "closed", Duration::from_secs(5)).await;
    let (st, body) = post_fork(addr, json!({"url": t.url()})).await;
    assert_eq!(st, 201, "{body}");
}

#[tokio::test]
async fn mono_fork_streams_metadata_then_320_byte_frames() {
    let rig = Rig::new().await;
    let mut t = Target::start(Mode::Read).await;
    let addr = start(&rig, "127.0.0.1/32").await;
    let (st, body) = post_fork(
        addr,
        json!({"url": t.url(), "streams": "mono", "metadata": {"k": "v"}}),
    )
    .await;
    assert_eq!(st, 201, "{body}");
    let f = json_of(&body);
    let id = f["forkId"].as_str().unwrap().to_string();
    assert_eq!(f["kind"], "websocket");
    assert!(f["state"] == "connecting" || f["state"] == "active", "{f}");
    assert_eq!(f["target"], t.url());
    assert!(f["since"].as_str().unwrap().ends_with('Z'));

    let mut c = t.conn().await;
    let Message::Text(first) = c.next().await else {
        panic!("text first")
    };
    let m = json_of(&first);
    assert_eq!(m["callId"], "b-call-id-1");
    assert_eq!(m["forkId"], id.as_str());
    assert_eq!(m["anchorId"], ANCHOR_ID);
    assert_eq!(m["streams"], "mono");
    assert_eq!(m["sampleRate"], 8000);
    assert_eq!(m["encoding"], "L16");
    assert_eq!(m["channels"], 1);
    assert_eq!(m["metadata"], json!({"k": "v"}));
    wait_state(addr, &id, "active", Duration::from_secs(5)).await;

    talk(&rig, 100, 200, 30);
    let mut mixed = 0;
    for _ in 0..20 {
        match c.next().await {
            Message::Binary(b) => {
                assert_eq!(b.len(), 320);
                let s = samples(&b);
                assert!(
                    s.iter()
                        .all(|&x| x == 100 || x == 200 || x == 300 || x == 0),
                    "{s:?}"
                );
                if s.iter().all(|&x| x == 300) {
                    mixed += 1;
                }
            }
            other => panic!("binary expected: {other:?}"),
        }
    }
    assert!(mixed > 5, "caller and handler mixed: {mixed}");
    assert!(rig.counter("fork_ws_frames_out_total") >= 20);
    assert_eq!(rig.counter("fork_ws_started_total"), 1);
}

#[tokio::test]
async fn dual_16k_frames_are_1280_bytes() {
    let rig = Rig::new().await;
    let mut t = Target::start(Mode::Read).await;
    let addr = start(&rig, "127.0.0.1/32").await;
    let (st, body) = post_fork(addr, json!({"url": t.url(), "sampleRate": 16000})).await;
    assert_eq!(st, 201, "{body}");
    let mut c = t.conn().await;
    let Message::Text(first) = c.next().await else {
        panic!("text first")
    };
    let m = json_of(&first);
    assert_eq!(m["streams"], "dual", "dual is the default");
    assert_eq!(m["sampleRate"], 16000);
    assert_eq!(m["channels"], 2);
    assert_eq!(m["metadata"], Value::Null);

    talk(&rig, 1000, 2000, 40);
    let mut last = vec![];
    for _ in 0..30 {
        match c.next().await {
            Message::Binary(b) => {
                assert_eq!(b.len(), 1280);
                last = samples(&b);
            }
            other => panic!("binary expected: {other:?}"),
        }
    }
    // interleaved: ch0 = caller (B), ch1 = handler (from C); DC through the resampler
    let ch0: Vec<i16> = last.iter().step_by(2).copied().collect();
    let ch1: Vec<i16> = last.iter().skip(1).step_by(2).copied().collect();
    let avg = |v: &[i16]| v.iter().map(|&x| i64::from(x)).sum::<i64>() / v.len() as i64;
    assert!((avg(&ch0) - 1000).abs() < 100, "ch0 {}", avg(&ch0));
    assert!((avg(&ch1) - 2000).abs() < 200, "ch1 {}", avg(&ch1));
}

#[tokio::test]
async fn ws_fork_target_hides_query_and_userinfo() {
    let rig = Rig::new().await;
    let mut t = Target::start(Mode::Read).await;
    let addr = start(&rig, "127.0.0.1/32").await;
    let port = t.addr.port();
    let clean = format!("ws://127.0.0.1:{port}/x");
    let url = format!("ws://u:p@127.0.0.1:{port}/x?token=SECRET#frag");
    let (st, body) = post_fork(addr, json!({"url": url})).await;
    assert_eq!(st, 201, "{body}");
    let f = json_of(&body);
    assert_eq!(f["target"], clean.as_str());
    let id = f["forkId"].as_str().unwrap().to_string();

    // the target gets the query (its own credential), never the userinfo
    let c = t.conn().await;
    assert_eq!(c.uri, "/x?token=SECRET");
    assert!(
        !c.headers
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case("authorization")),
        "{:?}",
        c.headers
    );
    wait_state(addr, &id, "active", Duration::from_secs(5)).await;

    // refused URLs are not echoed either
    let (st, body403) = post_fork(addr, json!({"url": "ws://u:p@10.9.9.9/x?token=SECRET"})).await;
    assert_eq!(st, 403);
    let (st, body400) =
        post_fork(addr, json!({"url": "http://u:p@127.0.0.1/x?token=SECRET"})).await;
    assert_eq!(st, 400);

    let (_, list) = req(addr, "GET", "/v1/calls/b-call-id-1/forks", None).await;
    let (_, call) = req(addr, "GET", "/v1/calls/b-call-id-1", None).await;
    let (_, all) = req(addr, "GET", "/v1/calls", None).await;
    assert!(list.contains(&clean), "{list}");
    assert!(call.contains(&clean), "{call}");
    let (st, _) = req(
        addr,
        "DELETE",
        &format!("/v1/calls/b-call-id-1/forks/{id}"),
        None,
    )
    .await;
    assert_eq!(st, 204);
    wait_state(addr, &id, "closed", Duration::from_secs(5)).await;
    let log = log_text();
    assert!(log.contains(&clean), "the log names the target");
    for text in [&body, &body403, &body400, &list, &call, &all, &log] {
        for secret in ["SECRET", "u:p", "token=", "frag"] {
            assert!(!text.contains(secret), "{secret} leaked: {text}");
        }
    }
}

#[tokio::test]
async fn delete_closes_with_1000() {
    let rig = Rig::new().await;
    let mut t = Target::start(Mode::Read).await;
    let addr = start(&rig, "127.0.0.1/32").await;
    let (st, body) = post_fork(addr, json!({"url": t.url()})).await;
    assert_eq!(st, 201, "{body}");
    let id = json_of(&body)["forkId"].as_str().unwrap().to_string();
    let mut c = t.conn().await;
    wait_state(addr, &id, "active", Duration::from_secs(5)).await;
    talk(&rig, 1, 2, 10);
    let (st, body) = req(
        addr,
        "DELETE",
        &format!("/v1/calls/b-call-id-1/forks/{id}"),
        None,
    )
    .await;
    assert_eq!((st, body.as_str()), (204, ""));
    assert_eq!(c.close_code().await, CloseCode::Normal);
    wait_state(addr, &id, "closed", Duration::from_secs(5)).await;
    let (st, _) = req(
        addr,
        "DELETE",
        &format!("/v1/calls/b-call-id-1/forks/{id}"),
        None,
    )
    .await;
    assert_eq!(st, 404, "a closed fork cannot be stopped again");
    // the call goes on
    assert!(rig.anchor.registry().get(ANCHOR_ID).unwrap().is_live());
    assert_eq!(rig.b.hangups.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn call_end_closes_with_1000() {
    let rig = Rig::new().await;
    let mut t = Target::start(Mode::Read).await;
    let addr = start(&rig, "127.0.0.1/32").await;
    let (st, body) = post_fork(addr, json!({"url": t.url(), "streams": "mono"})).await;
    assert_eq!(st, 201, "{body}");
    let id = json_of(&body)["forkId"].as_str().unwrap().to_string();
    let mut c = t.conn().await;
    wait_state(addr, &id, "active", Duration::from_secs(5)).await;
    talk(&rig, 1, 2, 5);
    rig.b.bye();
    assert_eq!(c.close_code().await, CloseCode::Normal);
    let table = rig.door.table();
    wait_until("closed or forgotten", || {
        table.get(ANCHOR_ID).iter().all(|f| f.state == "closed")
    })
    .await;
    assert_eq!(rig.counter("fork_ws_failed_total"), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_target_drops_oldest_never_blocks_relay() {
    let rig = Rig::new().await;
    let mut t = Target::start(Mode::NeverRead).await;
    let addr = start(&rig, "127.0.0.1/32").await;
    let (st, body) = post_fork(addr, json!({"url": t.url(), "sampleRate": 16000})).await;
    assert_eq!(st, 201, "{body}");
    let id = json_of(&body)["forkId"].as_str().unwrap().to_string();
    let _c = t.conn().await;
    wait_state(addr, &id, "active", Duration::from_secs(5)).await;
    let before = rig.counter("anchor_frames_b_to_c_total");
    let n = 8000;
    tokio::time::timeout(Duration::from_secs(30), feed(&rig.b, 7, n, Duration::ZERO))
        .await
        .expect("the relay never waits on the fork target");
    wait_until("relayed", || {
        rig.counter("anchor_frames_b_to_c_total") >= before + n as u64
    })
    .await;
    wait_until("dropped", || {
        rig.counter("fork_ws_frames_dropped_total") > 0
    })
    .await;
    // the fork is still there (slow is not failed), and stops on request
    wait_state(addr, &id, "active", Duration::from_secs(1)).await;
    let (st, _) = req(
        addr,
        "DELETE",
        &format!("/v1/calls/b-call-id-1/forks/{id}"),
        None,
    )
    .await;
    assert_eq!(st, 204);
    wait_state(addr, &id, "closed", Duration::from_secs(5)).await;
}

#[tokio::test]
async fn connect_timeout_marks_failed() {
    let rig = Rig::new().await;
    let t = Target::start(Mode::NoUpgrade).await;
    let addr = start(&rig, "127.0.0.1/32").await;
    let t0 = Instant::now();
    let (st, body) = post_fork(addr, json!({"url": t.url()})).await;
    assert_eq!(st, 201, "{body}");
    let f = json_of(&body);
    assert_eq!(f["state"], "connecting");
    let id = f["forkId"].as_str().unwrap().to_string();
    wait_state(addr, &id, "failed", Duration::from_secs(8)).await;
    let took = t0.elapsed();
    assert!(took >= Duration::from_millis(4900), "{took:?}");
    assert_eq!(
        t.tcp_accepts.load(Ordering::SeqCst),
        1,
        "one attempt, no reconnect"
    );
    assert_eq!(rig.counter("fork_ws_failed_total"), 1);
    assert_eq!(rig.counter("fork_ws_started_total"), 1);
    // a failed fork does not count against the cap and cannot be stopped
    let (st, _) = req(
        addr,
        "DELETE",
        &format!("/v1/calls/b-call-id-1/forks/{id}"),
        None,
    )
    .await;
    assert_eq!(st, 404);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(t.tcp_accepts.load(Ordering::SeqCst), 1, "no reconnect");
}

#[tokio::test]
async fn ws_fork_entry_removed_after_failed_fork_and_call_end() {
    let rig = Rig::new().await;
    // a port nobody listens on: the connect is refused at once
    let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = closed.local_addr().unwrap().port();
    drop(closed);
    let addr = start(&rig, "127.0.0.1/32").await;
    let (st, body) = post_fork(addr, json!({"url": format!("ws://127.0.0.1:{port}/x")})).await;
    assert_eq!(st, 201, "{body}");
    let id = json_of(&body)["forkId"].as_str().unwrap().to_string();
    wait_state(addr, &id, "failed", Duration::from_secs(5)).await;
    assert_eq!(rig.counter("fork_ws_failed_total"), 1);
    // still listed while the call lasts
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(rig.door.table().get(ANCHOR_ID).len(), 1);
    rig.b.bye();
    let table = rig.door.table();
    wait_until("entry forgotten", || table.get(ANCHOR_ID).is_empty()).await;
    // and shutdown's drain finds no job left
    within(rig.door.drain()).await;
}

#[test]
fn redact_keeps_scheme_host_port_path() {
    let r = |s: &str| ws_fork::redact(&Url::parse(s).unwrap());
    assert_eq!(r("ws://u:p@h.test:81/a/b?token=x#f"), "ws://h.test:81/a/b");
    assert_eq!(r("wss://h.test/a"), "wss://h.test/a");
    assert_eq!(r("wss://h.test:443/a"), "wss://h.test/a");
    assert_eq!(r("ws://[::1]:9/x?y"), "ws://[::1]:9/x");
    assert_eq!(r("ws://h.test"), "ws://h.test/");
}

/// Every key of `v` is a property of the schema `name`; every required property is present.
fn check_schema(name: &str, v: &Value) {
    let doc = serde_json::to_value(media_engine::calls_api::openapi()).unwrap();
    let schema = &doc["components"]["schemas"][name];
    let props = schema["properties"].as_object().expect("schema");
    let obj = v.as_object().expect("object");
    for k in obj.keys() {
        assert!(props.contains_key(k), "`{k}` is not in schema {name}");
    }
    for r in schema["required"].as_array().cloned().unwrap_or_default() {
        assert!(
            obj.contains_key(r.as_str().unwrap()),
            "required {r} missing: {v}"
        );
    }
}

#[tokio::test]
async fn websocket_fork_matches_schema() {
    let rig = Rig::new().await;
    let mut t = Target::start(Mode::Read).await;
    let addr = start(&rig, "127.0.0.1/32").await;
    let (st, body) = post_fork(addr, json!({"url": t.url(), "streams": "mono"})).await;
    assert_eq!(st, 201, "{body}");
    let created = json_of(&body);
    assert!(created.get("target").is_some(), "{created}");
    check_schema("Fork", &created);
    let _ = t.conn().await;
    let listed = forks(addr).await;
    let f = listed
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["kind"] == "websocket")
        .expect("ws fork");
    assert!(f.get("target").is_some(), "{f}");
    check_schema("Fork", f);
}
