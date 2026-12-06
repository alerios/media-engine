//! The call service against a scripted fake call app (jambonz-compatible) and a fake `CallControl`.

use engine_calls::actions::{Action, ListenAction, parse_actions};
use engine_calls::routes::Routes;
use engine_calls::service::{
    Answer, BoxFuture, CallControl, CallService, Config, Direction, EndReason, MediaEvent, NewCall,
    Reject,
};
use engine_common::health::Metrics;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

const T: Duration = Duration::from_secs(5);

async fn within<F: std::future::Future>(f: F) -> F::Output {
    tokio::time::timeout(T, f).await.expect("timed out")
}

async fn wait_until(what: &str, mut f: impl FnMut() -> bool) {
    for _ in 0..250 {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("condition not met: {what}");
}

fn counter(m: &Metrics, name: &'static str) -> u64 {
    m.counters
        .get(name)
        .map_or(0, |c| c.load(Ordering::Relaxed))
}

// ---------------------------------------------------------------- fake app

// ---------------------------------------------------------------- fake app

struct FakeApp {
    addr: std::net::SocketAddr,
    conns: mpsc::UnboundedReceiver<AppConn>,
}

struct AppConn {
    rx: mpsc::UnboundedReceiver<Value>,
    tx: mpsc::UnboundedSender<String>,
    protocol: Option<String>,
}

#[allow(clippy::result_large_err)]
impl FakeApp {
    async fn start(echo_protocol: bool) -> FakeApp {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let (ctx, conns) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                let Ok((s, _)) = l.accept().await else { return };
                let ctx = ctx.clone();
                tokio::spawn(async move {
                    let proto = Arc::new(Mutex::new(None));
                    let p2 = proto.clone();
                    let cb = move |req: &tokio_tungstenite::tungstenite::handshake::server::Request,
                                   mut resp: tokio_tungstenite::tungstenite::handshake::server::Response| {
                        if let Some(v) = req.headers().get("Sec-WebSocket-Protocol") {
                            *p2.lock().unwrap() = Some(v.to_str().unwrap().to_string());
                            if echo_protocol {
                                resp.headers_mut()
                                    .insert("Sec-WebSocket-Protocol", v.clone());
                            }
                        }
                        Ok(resp)
                    };
                    let Ok(ws) = tokio_tungstenite::accept_hdr_async(s, cb).await else {
                        return;
                    };
                    let (mut w, mut r) = ws.split();
                    let (in_tx, in_rx) = mpsc::unbounded_channel();
                    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();
                    let protocol = proto.lock().unwrap().clone();
                    let _ = ctx.send(AppConn {
                        rx: in_rx,
                        tx: out_tx,
                        protocol,
                    });
                    loop {
                        tokio::select! {
                            m = r.next() => match m {
                                Some(Ok(Message::Text(t))) => {
                                    let _ = in_tx.send(serde_json::from_str(t.as_str()).unwrap());
                                }
                                // dropping in_tx tells the test the socket is gone
                                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return,
                                _ => {}
                            },
                            o = out_rx.recv() => match o {
                                Some(t) if t == "<close>" => { let _ = w.close().await; return; }
                                Some(t) => { let _ = w.send(Message::text(t)).await; }
                                None => return,
                            }
                        }
                    }
                });
            }
        });
        FakeApp { addr, conns }
    }
    fn url(&self) -> String {
        format!("ws://{}/app?token=SECRET", self.addr)
    }
    async fn accept(&mut self) -> AppConn {
        within(self.conns.recv()).await.expect("no connection")
    }
}

impl AppConn {
    async fn recv(&mut self) -> Value {
        within(self.rx.recv()).await.expect("app socket closed")
    }
    /// The next message must have type `ty`.
    async fn expect(&mut self, ty: &str) -> Value {
        let m = self.recv().await;
        assert_eq!(m["type"], ty, "unexpected message {m}");
        m
    }
    fn ack(&self, msg: &Value, actions: Value) {
        self.send(json!({"type":"ack","msgid":msg["msgid"],"data":actions}));
    }
    fn send(&self, v: Value) {
        let _ = self.tx.send(v.to_string());
    }
    fn send_raw(&self, s: &str) {
        let _ = self.tx.send(s.to_string());
    }
    fn hang_up(&self) {
        let _ = self.tx.send("<close>".into());
    }
    /// Returns once call-api closed the socket (drains what is still queued).
    async fn wait_closed(&mut self) {
        self.drain().await;
    }
    /// Everything received until the socket closed.
    async fn drain(&mut self) -> Vec<Value> {
        within(async {
            let mut v = vec![];
            while let Some(m) = self.rx.recv().await {
                v.push(m);
            }
            v
        })
        .await
    }
}

// ---------------------------------------------------------------- fake control

#[derive(Default)]
struct Ctl {
    starts: Mutex<Vec<(String, ListenAction)>>,
    stops: Mutex<usize>,
    hangups: Mutex<Vec<String>>,
    start_delay: Mutex<Duration>,
    start_error: Mutex<Option<String>>,
}

impl CallControl for Ctl {
    fn start_stream<'a>(
        &'a self,
        call_id: &'a str,
        l: &'a ListenAction,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let d = *self.start_delay.lock().unwrap();
            tokio::time::sleep(d).await;
            if let Some(e) = self.start_error.lock().unwrap().clone() {
                return Err(e);
            }
            self.starts
                .lock()
                .unwrap()
                .push((call_id.to_string(), l.clone()));
            Ok(())
        })
    }
    fn stop_stream<'a>(&'a self, _: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move { *self.stops.lock().unwrap() += 1 })
    }
    fn hangup<'a>(&'a self, call_id: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move { self.hangups.lock().unwrap().push(call_id.to_string()) })
    }
}

// ---------------------------------------------------------------- harness

type Setup = Result<Answer, Reject>;

struct Harness {
    app: FakeApp,
    ctl: Arc<Ctl>,
    svc: CallService,
    metrics: Arc<Metrics>,
}

impl Harness {
    async fn new() -> Harness {
        Self::build(true, |_, _| {}).await
    }
    async fn with(tweak: impl FnOnce(&mut Config, &str)) -> Harness {
        Self::build(true, tweak).await
    }
    async fn build(echo: bool, tweak: impl FnOnce(&mut Config, &str)) -> Harness {
        let app = FakeApp::start(echo).await;
        let ctl = Arc::new(Ctl::default());
        let mut cfg = Config {
            routes: Routes::with_default(&app.url()),
            ..Config::default()
        };
        tweak(&mut cfg, &app.url());
        let metrics = Arc::new(Metrics::default());
        let svc = CallService::new(cfg, metrics.clone(), ctl.clone());
        Harness {
            app,
            ctl,
            svc,
            metrics,
        }
    }

    fn req(&self, call_id: &str) -> NewCall {
        NewCall {
            call_id: call_id.into(),
            from: "\"Alice\" <sip:alice@example.com>;tag=1".into(),
            to: "<sip:1234@example.com>".into(),
            request_uri: String::new(),
            headers: vec![("Call-ID".to_string(), call_id.to_string())],
            source: "192.0.2.10:5060".parse().unwrap(),
            direction: Direction::Inbound,
            route_key: None,
        }
    }

    fn new_call(&self, call_id: &str) -> tokio::task::JoinHandle<Setup> {
        let svc = self.svc.clone();
        let req = self.req(call_id);
        tokio::spawn(async move { svc.new_call(req).await })
    }

    fn ended(&self, call_id: &str, why: EndReason) {
        self.svc.call_ended(call_id, why);
    }

    fn closed(&self, call_id: &str, reason: &str, code: u16) {
        self.svc.media_event(
            call_id,
            MediaEvent::StreamClosed {
                code,
                reason: reason.into(),
            },
        );
    }

    fn hangups(&self) -> Vec<String> {
        self.ctl.hangups.lock().unwrap().clone()
    }
    fn starts(&self) -> Vec<ListenAction> {
        self.ctl
            .starts
            .lock()
            .unwrap()
            .iter()
            .map(|(_, l)| l.clone())
            .collect()
    }
    fn stops(&self) -> usize {
        *self.ctl.stops.lock().unwrap()
    }

    /// No call tracked, gauge back to 0, and the app socket closed by the service.
    async fn assert_clean(&self, conn: &mut AppConn) {
        conn.wait_closed().await;
        wait_until("call map empty", || self.svc.active_calls() == 0).await;
        assert_eq!(self.metrics.gauge_get("active_calls"), 0);
    }
}

fn listen_action() -> Value {
    json!({"verb":"listen","url":"ws://127.0.0.1:1/media/TOKEN","sampleRate":16000,
        "mixType":"mono","bidirectionalAudio":{"enabled":true,"streaming":true,"sampleRate":16000},
        "passDtmf":true,"actionHook":"voicejev","metadata":{"dialogue":"x"}})
}

fn uuid_like(s: &str) -> bool {
    s.len() == 36 && s.matches('-').count() == 4
}

fn code_of(r: Setup) -> u16 {
    r.expect_err("expected a reject").code
}

/// new_call -> ack with `actions` -> Answer. Returns the open connection.
async fn start_call(h: &mut Harness, call_id: &str, actions: Value) -> AppConn {
    let nc = h.new_call(call_id);
    let mut conn = h.app.accept().await;
    let m = conn.expect("session:new").await;
    conn.ack(&m, actions);
    assert!(within(nc).await.unwrap().is_ok());
    conn
}

async fn answered(h: &Harness, call_id: &str, conn: &mut AppConn) {
    assert!(h.svc.call_answered(call_id));
    let m = conn.expect("call:status").await;
    assert_eq!(m["data"]["call_status"], "in-progress");
}

// ---------------------------------------------------------------- tests

#[tokio::test]
async fn session_new_has_jambonz_fields() {
    let mut h = Harness::new().await;
    let nc = h.new_call("c1");
    let mut conn = h.app.accept().await;
    assert_eq!(
        conn.protocol.as_deref(),
        Some("ws.jambonz.org"),
        "offers the call-app subprotocol"
    );
    let m = conn.expect("session:new").await;
    assert!(m["msgid"].as_str().is_some_and(|s| !s.is_empty()));
    assert!(uuid_like(m["call_sid"].as_str().unwrap()));
    let d = &m["data"];
    assert_eq!(d["from"], "\"Alice\" <sip:alice@example.com>;tag=1");
    assert_eq!(d["to"], "<sip:1234@example.com>");
    assert_eq!(d["sip"]["headers"]["Call-ID"], "c1");
    assert_eq!(d["direction"], "inbound");
    assert_eq!(d["call_id"], "c1");
    assert_eq!(d["call_status"], "trying");
    assert_eq!(d["account_sid"], "media-engine-dev");
    assert_eq!(d["originating_sip_ip"], "192.0.2.10");
    assert_eq!(d["call_sid"], m["call_sid"]);
    assert!(d["application_sid"].is_string());
    // hangup first: rejected 480, the app is told the call completed, socket closed
    conn.ack(&m, json!([{"verb":"hangup"}]));
    let reply = within(nc).await.unwrap();
    assert_eq!(code_of(reply), 480);
    let st = conn.expect("call:status").await;
    assert_eq!(st["data"]["call_status"], "completed");
    h.assert_clean(&mut conn).await;
    assert_eq!(counter(&h.metrics, "callapi_rejects_total"), 1);
}

#[tokio::test]
async fn server_that_does_not_echo_subprotocol_is_accepted() {
    let mut h = Harness::build(false, |_, _| {}).await;
    // tungstenite refuses a handshake that does not echo the requested subprotocol, so call-api
    // retries without it: the first connection is dead, the second one carries the call.
    let nc = h.new_call("c1");
    let _dead = h.app.accept().await;
    let mut conn = h.app.accept().await;
    assert_eq!(conn.protocol, None);
    let m = conn.expect("session:new").await;
    conn.ack(&m, json!([listen_action()]));
    assert!(within(nc).await.unwrap().is_ok());
    h.ended("c1", EndReason::RemoteBye);
    let st = conn.expect("call:status").await;
    assert_eq!(st["data"]["call_status"], "completed");
    h.assert_clean(&mut conn).await;
}

#[tokio::test]
async fn listen_ack_starts_stream_after_answered() {
    let mut h = Harness::new().await;
    let mut conn = start_call(&mut h, "c1", json!([listen_action()])).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(h.starts().is_empty(), "no stream before ANSWERED");
    answered(&h, "c1", &mut conn).await;
    wait_until("start", || h.starts().len() == 1).await;
    let s = &h.starts()[0];
    assert_eq!(s.url, "ws://127.0.0.1:1/media/TOKEN");
    assert_eq!(s.sample_rate, 16000);
    assert!(s.bidirectional.enabled);
    assert!(s.pass_dtmf, "passDtmf true forwards DTMF");
    let meta = &s.metadata;
    assert_eq!(meta["dialogue"], "x");
    assert_eq!(meta["callId"], "c1");
    assert_eq!(meta["to"], "<sip:1234@example.com>");
    assert!(
        uuid_like(meta["callSid"].as_str().unwrap()),
        "callSid is the call-app call_sid, not the SIP call id"
    );
    wait_until("counter", || {
        counter(&h.metrics, "callapi_streams_started_total") == 1
    })
    .await;
    h.ended("c1", EndReason::RemoteBye);
    let st = conn.expect("call:status").await;
    assert_eq!(st["data"]["call_status"], "completed");
    h.assert_clean(&mut conn).await;
    assert!(h.hangups().is_empty(), "remote end needs no Hangup");
}

#[tokio::test]
async fn stream_closed_sends_verb_hook_and_runs_hangup() {
    let mut h = Harness::new().await;
    let mut conn = start_call(&mut h, "c1", json!([listen_action()])).await;
    answered(&h, "c1", &mut conn).await;
    wait_until("start", || h.starts().len() == 1).await;
    h.closed("c1", "closed by peer", 1000);
    let m = conn.expect("verb:hook").await;
    assert_eq!(m["hook"], "voicejev");
    conn.ack(&m, json!([{"verb":"hangup"}]));
    let st = conn.expect("call:status").await;
    assert_eq!(st["data"]["call_status"], "completed");
    h.assert_clean(&mut conn).await;
    assert_eq!(h.hangups(), ["c1"], "Hangup exactly once");
}

#[tokio::test]
async fn bye_during_ack_wait_starts_nothing() {
    let mut h = Harness::new().await;
    let nc = h.new_call("c1");
    let mut conn = h.app.accept().await;
    let m = conn.expect("session:new").await;
    // The caller goes away while the app is still thinking.
    h.ended("c1", EndReason::RemoteBye);
    let st = conn.expect("call:status").await;
    assert_eq!(st["data"]["call_status"], "completed");
    tokio::time::sleep(Duration::from_secs(1)).await;
    conn.ack(&m, json!([listen_action()])); // late ack, nobody listens
    let reply = within(nc).await.unwrap();
    assert_eq!(code_of(reply), 487);
    h.assert_clean(&mut conn).await;
    assert!(h.starts().is_empty());
    assert!(h.hangups().is_empty());
}

#[tokio::test]
async fn cancel_during_ack_wait_is_applied() {
    // CANCELLED sent while NewCall is still in flight (the sip-endpoint sends it from another task).
    let mut h = Harness::new().await;
    let nc = h.new_call("c1");
    let mut conn = h.app.accept().await;
    conn.expect("session:new").await;
    h.ended("c1", EndReason::Cancelled);
    let st = conn.expect("call:status").await;
    assert_eq!(st["data"]["call_status"], "completed");
    let reply = within(nc).await.unwrap();
    assert_eq!(code_of(reply), 487);
    h.assert_clean(&mut conn).await;
    assert!(h.starts().is_empty());
}

#[tokio::test]
async fn cancel_before_newcall_registered_is_applied_without_contacting_app() {
    let mut h = Harness::new().await;
    h.ended("c1", EndReason::Cancelled);
    assert_eq!(h.svc.early_len(), 1);
    let reply = within(h.new_call("c1")).await.unwrap();
    assert_eq!(code_of(reply), 487);
    assert_eq!(h.svc.early_len(), 0);
    assert!(
        tokio::time::timeout(Duration::from_millis(200), h.app.conns.recv())
            .await
            .is_err(),
        "app never contacted"
    );
    wait_until("map empty", || h.svc.active_calls() == 0).await;
}

#[tokio::test]
async fn unknown_call_events_are_bounded_and_expire() {
    let h = Harness::with(|c, _| {
        c.early_cap = 5;
        c.early_ttl = Duration::from_millis(100);
    })
    .await;
    for i in 0..20 {
        h.ended(&format!("x{i}"), EndReason::RemoteBye);
    }
    assert_eq!(h.svc.early_len(), 5);
    tokio::time::sleep(Duration::from_millis(150)).await;
    h.ended("y", EndReason::RemoteBye); // table full: expired entries are purged
    assert_eq!(h.svc.early_len(), 1);
    assert_eq!(h.svc.active_calls(), 0);
}

#[tokio::test]
async fn no_ack_in_5s_rejects_480() {
    // The ack wait is shortened (default 4 s, see the next test) so the NewCall reply fits
    // the sip-endpoint's 5 s rpc timeout; this test uses 300 ms to stay fast.
    let mut h = Harness::with(|c, _| c.app_ack_timeout = Duration::from_millis(300)).await;
    let nc = h.new_call("c1");
    let mut conn = h.app.accept().await;
    conn.expect("session:new").await;
    let reply = within(nc).await.unwrap();
    assert_eq!(code_of(reply), 480);
    assert_eq!(counter(&h.metrics, "callapi_app_ack_timeouts_total"), 1);
    let st = conn.expect("call:status").await;
    assert_eq!(st["data"]["call_status"], "completed");
    h.assert_clean(&mut conn).await;
}

#[tokio::test]
async fn redirect_command_replaces_actions() {
    let mut h = Harness::new().await;
    let mut conn = start_call(&mut h, "c1", json!([listen_action()])).await;
    answered(&h, "c1", &mut conn).await;
    wait_until("start", || h.starts().len() == 1).await;
    let second =
        json!({"verb":"listen","url":"ws://127.0.0.1:1/other","sampleRate":8000,"actionHook":"h2"});
    conn.send(json!({"type":"command","command":"redirect","queueCommand":false,"call_sid":"x","data":[second]}));
    wait_until("second start", || h.starts().len() == 2).await;
    assert_eq!(h.stops(), 1, "current stream stopped first");
    let s = &h.starts()[1];
    assert_eq!(
        (s.url.as_str(), s.sample_rate, s.bidirectional.enabled),
        ("ws://127.0.0.1:1/other", 8000, false)
    );
    // the new action's hook is used
    h.closed("c1", "x", 0);
    let m = conn.expect("verb:hook").await;
    assert_eq!(m["hook"], "h2");
    conn.ack(&m, json!([{"verb":"hangup"}]));
    conn.expect("call:status").await;
    h.assert_clean(&mut conn).await;
}

#[tokio::test]
async fn short_form_verbs_parse() {
    let a = parse_actions(&json!([{"say":{"text":"hi"}}, {"listen":{"url":"ws://h:1/x"}}]));
    assert_eq!(a[0], Action::Unsupported("say".into()));
    assert!(matches!(a[1], Action::Listen(_)));

    // End to end: short-form listen, then a hook answering with an unsupported verb.
    let mut h = Harness::new().await;
    let mut conn = start_call(
        &mut h,
        "c1",
        json!([{"listen":{"url":"ws://127.0.0.1:1/m","sampleRate":16000,"actionHook":"hk"}}]),
    )
    .await;
    answered(&h, "c1", &mut conn).await;
    wait_until("start", || h.starts().len() == 1).await;
    h.closed("c1", "x", 1000);
    let m = conn.expect("verb:hook").await;
    assert_eq!(m["hook"], "hk");
    conn.ack(&m, json!([{"say":{"text":"hi"}}, {"verb":"hangup"}]));
    let e = conn.expect("jambonz:error").await;
    assert!(e["data"]["message"].as_str().unwrap().contains("say"));
    conn.expect("call:status").await;
    h.assert_clean(&mut conn).await;
    assert_eq!(h.hangups(), ["c1"]);
}

#[tokio::test]
async fn hangup_action_calls_hangup_once() {
    let mut h = Harness::new().await;
    let mut conn = start_call(&mut h, "c1", json!([{"verb":"answer"}, {"verb":"hangup"}])).await;
    answered(&h, "c1", &mut conn).await;
    let st = conn.expect("call:status").await;
    assert_eq!(st["data"]["call_status"], "completed");
    h.assert_clean(&mut conn).await;
    assert_eq!(h.hangups(), ["c1"]);
    assert!(h.starts().is_empty());
}

#[tokio::test]
async fn wss_listen_sends_error_and_hangs_up() {
    let mut h = Harness::new().await;
    let mut conn = start_call(
        &mut h,
        "c1",
        json!([{"verb":"answer"}, {"verb":"listen","url":"wss://x:1/m","sampleRate":16000}]),
    )
    .await;
    answered(&h, "c1", &mut conn).await;
    let e = conn.expect("jambonz:error").await;
    assert!(e["data"]["message"].as_str().unwrap().contains("wss"));
    conn.expect("call:status").await;
    h.assert_clean(&mut conn).await;
    assert_eq!(h.hangups(), ["c1"]);
    assert!(h.starts().is_empty());
}

#[tokio::test]
async fn connect_failure_close_goes_through_the_hook() {
    let mut h = Harness::new().await;
    let mut conn = start_call(&mut h, "c1", json!([listen_action()])).await;
    answered(&h, "c1", &mut conn).await;
    wait_until("start", || h.starts().len() == 1).await;
    h.closed(
        "c1",
        "connection error: Connection refused (os error 111)",
        0,
    );
    let m = conn.expect("verb:hook").await;
    assert!(m["data"]["reason"].as_str().unwrap().contains("refused"));
    // the app answers with a new listen; the call continues
    conn.ack(
        &m,
        json!([{"verb":"listen","url":"ws://127.0.0.1:1/again","sampleRate":16000}]),
    );
    wait_until("restart", || h.starts().len() == 2).await;
    h.ended("c1", EndReason::RemoteBye);
    conn.expect("call:status").await;
    h.assert_clean(&mut conn).await;
}

#[tokio::test]
async fn app_closing_its_socket_ends_the_call_with_hangup() {
    let mut h = Harness::new().await;
    let mut conn = start_call(&mut h, "c1", json!([listen_action()])).await;
    answered(&h, "c1", &mut conn).await;
    conn.hang_up();
    h.assert_clean(&mut conn).await;
    assert_eq!(h.hangups(), ["c1"]);
}

#[tokio::test]
async fn malformed_app_messages_are_ignored() {
    let mut h = Harness::new().await;
    let mut conn = start_call(&mut h, "c1", json!([listen_action()])).await;
    for junk in [
        "not json",
        "[1,2]",
        "{\"type\":5}",
        "{}",
        "{\"type\":\"ack\"}",
        "{\"type\":\"command\",\"command\":\"redirect\",\"data\":7}",
    ] {
        conn.send_raw(junk);
    }
    // Only the invalid command earns a `jambonz:error` message; the call carries on.
    conn.expect("jambonz:error").await;
    answered(&h, "c1", &mut conn).await;
    wait_until("start", || h.starts().len() == 1).await;
    h.ended("c1", EndReason::RemoteBye);
    conn.expect("call:status").await;
    h.assert_clean(&mut conn).await;
}

#[tokio::test]
async fn dropping_newcall_during_ack_wait_still_completes_the_app_session() {
    let mut h = Harness::new().await;
    let nc = h.new_call("c1");
    let mut conn = h.app.accept().await;
    conn.expect("session:new").await;
    // The sip-endpoint cancels the RPC: the handler future is dropped mid-await.
    nc.abort();
    let st = conn.expect("call:status").await;
    assert_eq!(st["data"]["call_status"], "completed");
    h.assert_clean(&mut conn).await; // socket closed, map empty
    assert!(h.starts().is_empty());
}

#[tokio::test]
async fn unrouted_calls_are_rejected_404() {
    let h = Harness::with(|c, _| {
        c.routes = Routes::from_json(r#"{"9":"ws://127.0.0.1:1/a"}"#).unwrap()
    })
    .await;
    let r = within(h.new_call("c1")).await.unwrap();
    assert_eq!(code_of(r), 404);
    assert_eq!(h.svc.active_calls(), 0);
}

#[tokio::test]
async fn unreachable_app_is_rejected_503() {
    let h = Harness::with(|c, _| c.routes = Routes::with_default("ws://127.0.0.1:1/a")).await;
    let r = within(h.new_call("c1")).await.unwrap();
    assert_eq!(code_of(r), 503);
    assert_eq!(h.svc.active_calls(), 0);
}

#[tokio::test]
async fn shutdown_ends_all_calls_with_hangup_and_completed() {
    let mut h = Harness::new().await;
    let mut conn = start_call(&mut h, "c1", json!([listen_action()])).await;
    answered(&h, "c1", &mut conn).await;
    h.svc.shutdown(Duration::from_secs(5)).await;
    assert_eq!(h.svc.active_calls(), 0);
    assert_eq!(h.hangups(), ["c1"]);
    let st = conn.expect("call:status").await;
    assert_eq!(st["data"]["call_status"], "completed");
    conn.wait_closed().await;
}

#[tokio::test]
async fn pause_is_aborted_by_bye() {
    let mut h = Harness::new().await;
    let mut conn = start_call(
        &mut h,
        "c1",
        json!([{"verb":"pause","length":30}, listen_action()]),
    )
    .await;
    answered(&h, "c1", &mut conn).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    h.ended("c1", EndReason::RemoteBye);
    conn.expect("call:status").await;
    h.assert_clean(&mut conn).await;
    assert!(h.starts().is_empty());
}

#[tokio::test]
async fn call_stuck_in_answering_is_ended_by_the_timeout() {
    let mut h = Harness::with(|c, _| c.answering_timeout = Duration::from_millis(300)).await;
    let mut conn = start_call(&mut h, "c1", json!([listen_action()])).await;
    // ANSWERED never arrives (lost CallEvent or sip-endpoint restart).
    let msgs = conn.drain().await;
    let completed = msgs
        .iter()
        .filter(|m| m["type"] == "call:status" && m["data"]["call_status"] == "completed")
        .count();
    assert_eq!(
        (msgs.len(), completed),
        (1, 1),
        "exactly one completed: {msgs:?}"
    );
    wait_until("map empty", || h.svc.active_calls() == 0).await;
    assert_eq!(h.hangups(), ["c1"], "exactly one Hangup");
    assert!(h.starts().is_empty());
}

#[tokio::test]
async fn bye_while_answering_cleans_up() {
    let mut h = Harness::new().await;
    let mut conn = start_call(&mut h, "c1", json!([listen_action()])).await;
    h.ended("c1", EndReason::RemoteBye);
    let msgs = conn.drain().await;
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0]["data"]["call_status"], "completed");
    wait_until("map empty", || h.svc.active_calls() == 0).await;
    assert!(h.hangups().is_empty());
    assert!(h.starts().is_empty());
}

#[tokio::test]
async fn duplicate_call_id_is_rejected_486() {
    let mut h = Harness::new().await;
    let mut conn = start_call(&mut h, "c1", json!([listen_action()])).await;
    let r = within(h.new_call("c1")).await.unwrap();
    assert_eq!(code_of(r), 486);
    assert_eq!(h.svc.active_calls(), 1, "the original call is untouched");
    h.ended("c1", EndReason::RemoteBye);
    conn.expect("call:status").await;
    h.assert_clean(&mut conn).await;
}

#[tokio::test]
async fn call_ending_while_start_stream_is_in_flight_stops_the_stream() {
    let mut h = Harness::new().await;
    *h.ctl.start_delay.lock().unwrap() = Duration::from_millis(400);
    let mut conn = start_call(&mut h, "c1", json!([listen_action()])).await;
    answered(&h, "c1", &mut conn).await;
    tokio::time::sleep(Duration::from_millis(100)).await; // StartStream is in flight
    assert!(h.starts().is_empty());
    h.ended("c1", EndReason::RemoteBye);
    let st = conn.expect("call:status").await;
    assert_eq!(st["data"]["call_status"], "completed");
    h.assert_clean(&mut conn).await;
    assert_eq!(h.stops(), 1, "StopStream sent for the attempted stream");
}

#[tokio::test]
async fn late_or_mismatched_ack_is_ignored() {
    let mut h = Harness::new().await;
    let nc = h.new_call("c1");
    let mut conn = h.app.accept().await;
    let m = conn.expect("session:new").await;
    // valid-looking but unknown msgid, a non-ack type with the right msgid, then the real ack
    conn.send(json!({"type":"ack","msgid":"6f0c2b9e-0000-4000-8000-000000000000","data":[{"verb":"hangup"}]}));
    conn.send(json!({"type":"verb:hook","msgid":m["msgid"],"data":[{"verb":"hangup"}]}));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!nc.is_finished(), "call still waiting for the real ack");
    conn.ack(&m, json!([listen_action()]));
    assert!(within(nc).await.unwrap().is_ok());
    // a duplicate ack afterwards changes nothing
    conn.ack(&m, json!([{"verb":"hangup"}]));
    answered(&h, "c1", &mut conn).await;
    wait_until("start", || h.starts().len() == 1).await;
    h.ended("c1", EndReason::RemoteBye);
    conn.expect("call:status").await;
    h.assert_clean(&mut conn).await;
    assert!(h.hangups().is_empty());
}

#[tokio::test]
async fn first_listen_that_fails_validation_is_rejected_480() {
    for bad in [
        json!({"verb":"listen","url":"wss://x:1/m","sampleRate":16000}),
        json!({"verb":"listen","sampleRate":16000}),
        json!({"verb":"listen","url":"ws://x:1/m","sampleRate":0}),
    ] {
        let mut h = Harness::new().await;
        let nc = h.new_call("c1");
        let mut conn = h.app.accept().await;
        let m = conn.expect("session:new").await;
        conn.ack(&m, json!([bad]));
        let r = within(nc).await.unwrap();
        assert_eq!(code_of(r), 480);
        conn.expect("jambonz:error").await;
        conn.expect("call:status").await;
        h.assert_clean(&mut conn).await;
        assert!(h.hangups().is_empty());
    }
}

#[tokio::test]
async fn early_events_expire_by_periodic_sweep() {
    let h = Harness::with(|c, _| {
        c.early_ttl = Duration::from_millis(100);
        c.early_sweep = Duration::from_millis(50);
    })
    .await;
    h.ended("x", EndReason::RemoteBye);
    assert_eq!(h.svc.early_len(), 1);
    wait_until("swept", || h.svc.early_len() == 0).await;
}

#[tokio::test]
async fn pass_dtmf_false_suppresses_dtmf_to_the_app() {
    let mut h = Harness::new().await;
    let mut a = listen_action();
    a["passDtmf"] = json!(false);
    let mut conn = start_call(&mut h, "c1", json!([a])).await;
    answered(&h, "c1", &mut conn).await;
    wait_until("start", || h.starts().len() == 1).await;
    assert!(!h.starts()[0].pass_dtmf);
}

#[test]
fn default_config_limits() {
    let c = Config::default();
    assert_eq!(c.app_ack_timeout, Duration::from_millis(4000));
    assert!(c.app_ack_timeout < Duration::from_secs(5));
    assert_eq!(c.hook_timeout, Duration::from_secs(5));
    assert_eq!(c.max_setups, 200);
}

#[tokio::test]
async fn timeout_end_stops_the_stream_and_hangs_up() {
    let mut h = Harness::new().await;
    let mut conn = start_call(&mut h, "c1", json!([listen_action()])).await;
    answered(&h, "c1", &mut conn).await;
    wait_until("start", || h.starts().len() == 1).await;
    h.ended("c1", EndReason::Timeout);
    let st = conn.expect("call:status").await;
    assert_eq!(st["data"]["call_status"], "completed");
    assert_eq!(h.hangups(), ["c1"]);
    assert_eq!(h.stops(), 1, "stream stopped as well");
    h.assert_clean(&mut conn).await;
}

#[tokio::test]
async fn failed_accept_completes_the_call_once() {
    let mut h = Harness::new().await;
    let mut conn = start_call(&mut h, "c1", json!([listen_action()])).await;
    h.ended("c1", EndReason::Failed);
    let msgs = conn.drain().await;
    assert_eq!(msgs.len(), 1, "{msgs:?}");
    assert_eq!(msgs[0]["data"]["call_status"], "completed");
    wait_until("map empty", || h.svc.active_calls() == 0).await;
    assert!(h.hangups().is_empty());
    assert!(!h.svc.call_answered("c1"), "ended calls are not answerable");
}

#[tokio::test]
async fn start_stream_error_sends_error_and_hangs_up() {
    let mut h = Harness::new().await;
    *h.ctl.start_error.lock().unwrap() = Some("bridge is closed".into());
    let mut conn = start_call(&mut h, "c1", json!([listen_action()])).await;
    answered(&h, "c1", &mut conn).await;
    let e = conn.expect("jambonz:error").await;
    assert!(
        e["data"]["message"]
            .as_str()
            .unwrap()
            .contains("bridge is closed")
    );
    conn.expect("call:status").await;
    h.assert_clean(&mut conn).await;
    assert_eq!(h.hangups(), ["c1"]);
}

#[tokio::test]
async fn too_many_concurrent_setups_are_rejected_503() {
    let mut h = Harness::with(|c, _| c.max_setups = 1).await;
    let first = h.new_call("c1");
    let mut conn = h.app.accept().await;
    let m = conn.expect("session:new").await;
    let second = within(h.new_call("c2")).await.unwrap();
    assert_eq!(code_of(second), 503);
    // the slot frees up once the first setup finished
    conn.ack(&m, json!([listen_action()]));
    assert!(within(first).await.unwrap().is_ok());
    let third = h.new_call("c3");
    let mut conn3 = h.app.accept().await;
    let m3 = conn3.expect("session:new").await;
    conn3.ack(&m3, json!([{"verb":"hangup"}]));
    assert_eq!(code_of(within(third).await.unwrap()), 480);
    h.ended("c1", EndReason::RemoteBye);
    conn.expect("call:status").await;
}

#[tokio::test]
async fn new_calls_are_rejected_503_after_shutdown() {
    let h = Harness::new().await;
    h.svc.shutdown(Duration::from_millis(100)).await;
    assert_eq!(code_of(within(h.new_call("c1")).await.unwrap()), 503);
}

#[tokio::test]
async fn dtmf_and_unknown_call_media_events_are_harmless() {
    let mut h = Harness::new().await;
    h.svc.media_event("nope", MediaEvent::Dtmf { digit: '1' });
    let mut conn = start_call(&mut h, "c1", json!([listen_action()])).await;
    answered(&h, "c1", &mut conn).await;
    h.svc.media_event("c1", MediaEvent::Dtmf { digit: '5' });
    h.ended("c1", EndReason::RemoteBye);
    conn.expect("call:status").await;
    h.assert_clean(&mut conn).await;
}

#[tokio::test]
async fn shutdown_during_ack_wait_rejects_503_not_487() {
    // 487 would stop the SBC/dispatcher from failing the call over to another engine.
    let mut h = Harness::new().await;
    let nc = h.new_call("c1");
    let mut conn = h.app.accept().await;
    conn.expect("session:new").await;
    h.svc.shutdown(Duration::from_secs(2)).await;
    assert_eq!(code_of(within(nc).await.unwrap()), 503);
    let st = conn.expect("call:status").await;
    assert_eq!(st["data"]["call_status"], "completed");
    h.assert_clean(&mut conn).await;
    assert!(h.hangups().is_empty(), "nothing was answered");
}

#[tokio::test]
async fn shutdown_during_app_connect_rejects_503() {
    // The app accepts TCP but never finishes the WebSocket handshake: shutdown hits the connect.
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/app", l.local_addr().unwrap());
    let _hold = tokio::spawn(async move {
        let mut socks = vec![];
        while let Ok((s, _)) = l.accept().await {
            socks.push(s);
        }
    });
    let h = Harness::with(|c, _| c.routes = Routes::with_default(&url)).await;
    let nc = h.new_call("c1");
    tokio::time::sleep(Duration::from_millis(200)).await;
    h.svc.shutdown(Duration::from_secs(2)).await;
    assert_eq!(code_of(within(nc).await.unwrap()), 503);
    wait_until("map empty", || h.svc.active_calls() == 0).await;
}

#[tokio::test]
async fn session_new_direction_outbound() {
    let mut h = Harness::new().await;
    let mut req = h.req("o1");
    req.direction = Direction::Outbound;
    let svc = h.svc.clone();
    let nc = tokio::spawn(async move { svc.new_call(req).await });
    let mut conn = h.app.accept().await;
    let m = conn.expect("session:new").await;
    assert_eq!(m["data"]["direction"], "outbound");
    conn.ack(&m, json!([{"verb":"hangup"}]));
    assert_eq!(code_of(within(nc).await.unwrap()), 480);
    assert_eq!(Direction::Outbound.as_str(), "outbound");
    assert_eq!(Direction::Inbound.as_str(), "inbound");
}

#[tokio::test]
async fn route_key_overrides_resolution() {
    // "*" points at a dead port: only the "outbound" key reaches the fake app.
    let mut h = Harness::build(true, |cfg, app_url| {
        let routes = json!({"*": "ws://127.0.0.1:1/other", "outbound": app_url});
        cfg.routes = Routes::from_json(&routes.to_string()).unwrap();
    })
    .await;
    let mut req = h.req("k1");
    req.route_key = Some("outbound".into());
    let svc = h.svc.clone();
    let nc = tokio::spawn(async move { svc.new_call(req).await });
    let mut conn = h.app.accept().await;
    let m = conn.expect("session:new").await;
    conn.ack(&m, json!([{"verb":"hangup"}]));
    assert_eq!(code_of(within(nc).await.unwrap()), 480);

    // an unknown key never falls back to "*" or the To user
    let mut req = h.req("k2");
    req.route_key = Some("missing".into());
    assert_eq!(code_of(h.svc.new_call(req).await), 404);
    assert!(
        tokio::time::timeout(Duration::from_millis(200), h.app.conns.recv())
            .await
            .is_err(),
        "no socket opened for an unknown route key"
    );
}
