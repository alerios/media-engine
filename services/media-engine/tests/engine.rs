//! The engine end to end with a fake SIP stack, a fake call app (jambonz-compatible; real local WebSocket server)
//! and a fake listen-stream server (real local WebSocket server).

use media_engine::bridge::{AudioIn, AudioOut, BoxFuture, CallMediaIo};
use media_engine::engine::{
    Accepted, Activity, CallSource, Engine, Hangup, Incoming, MediaProbe, MediaWatch, Served,
};
use engine_calls::routes::Routes;
use engine_calls::service::{Config, Direction, EndReason, NewCall};
use engine_common::health::Metrics;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;

const T: Duration = Duration::from_secs(5);

async fn within<F: std::future::Future>(f: F) -> F::Output {
    tokio::time::timeout(T, f).await.expect("timed out")
}

async fn wait_until(what: &str, mut f: impl FnMut() -> bool) {
    for _ in 0..300 {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("condition not met: {what}");
}

// ---------------------------------------------------------------- fake call app

struct FakeApp {
    addr: std::net::SocketAddr,
    conns: mpsc::UnboundedReceiver<AppConn>,
}

struct AppConn {
    rx: mpsc::UnboundedReceiver<Value>,
    tx: mpsc::UnboundedSender<String>,
}

#[allow(clippy::result_large_err)]
impl FakeApp {
    async fn start() -> FakeApp {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let (ctx, conns) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                let Ok((s, _)) = l.accept().await else { return };
                let ctx = ctx.clone();
                tokio::spawn(async move {
                    let cb = |req: &tokio_tungstenite::tungstenite::handshake::server::Request,
                              mut resp: tokio_tungstenite::tungstenite::handshake::server::Response| {
                        if let Some(v) = req.headers().get("Sec-WebSocket-Protocol") {
                            resp.headers_mut()
                                .insert("Sec-WebSocket-Protocol", v.clone());
                        }
                        Ok(resp)
                    };
                    let Ok(ws) = tokio_tungstenite::accept_hdr_async(s, cb).await else {
                        return;
                    };
                    let (mut w, mut r) = ws.split();
                    let (in_tx, in_rx) = mpsc::unbounded_channel();
                    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();
                    let _ = ctx.send(AppConn {
                        rx: in_rx,
                        tx: out_tx,
                    });
                    loop {
                        tokio::select! {
                            m = r.next() => match m {
                                Some(Ok(Message::Text(t))) => {
                                    let _ = in_tx.send(serde_json::from_str(t.as_str()).unwrap());
                                }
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
        format!("ws://{}/app", self.addr)
    }
    async fn accept(&mut self) -> AppConn {
        within(self.conns.recv()).await.expect("no connection")
    }
}

impl AppConn {
    async fn expect(&mut self, ty: &str) -> Value {
        let m = within(self.rx.recv()).await.expect("app socket closed");
        assert_eq!(m["type"], ty, "unexpected message {m}");
        m
    }
    fn ack(&self, msg: &Value, actions: Value) {
        let _ = self
            .tx
            .send(json!({"type":"ack","msgid":msg["msgid"],"data":actions}).to_string());
    }
    fn hang_up(&self) {
        let _ = self.tx.send("<close>".into());
    }
    /// Everything received until the service closed the socket.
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

// ---------------------------------------------------------------- fake listen server

struct MediaSrv {
    addr: std::net::SocketAddr,
    conns: mpsc::UnboundedReceiver<MediaConn>,
}

struct MediaConn {
    meta: Value,
    rx: mpsc::UnboundedReceiver<Vec<u8>>,
    tx: mpsc::UnboundedSender<Option<Vec<u8>>>,
}

impl MediaSrv {
    async fn start() -> MediaSrv {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let (ctx, conns) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                let Ok((s, _)) = l.accept().await else { return };
                let ctx = ctx.clone();
                tokio::spawn(async move {
                    let Ok(ws) = tokio_tungstenite::accept_async(s).await else {
                        return;
                    };
                    let (mut w, mut r) = ws.split();
                    let Some(Ok(Message::Text(t))) = r.next().await else {
                        return;
                    };
                    let meta: Value = serde_json::from_str(t.as_str()).unwrap();
                    let (in_tx, in_rx) = mpsc::unbounded_channel();
                    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Option<Vec<u8>>>();
                    let _ = ctx.send(MediaConn {
                        meta,
                        rx: in_rx,
                        tx: out_tx,
                    });
                    loop {
                        tokio::select! {
                            m = r.next() => match m {
                                Some(Ok(Message::Binary(b))) => { let _ = in_tx.send(b.to_vec()); }
                                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return,
                                _ => {}
                            },
                            o = out_rx.recv() => match o {
                                Some(Some(b)) => { let _ = w.send(Message::binary(b)).await; }
                                Some(None) => { let _ = w.close().await; return; }
                                None => return,
                            }
                        }
                    }
                });
            }
        });
        MediaSrv { addr, conns }
    }
    fn url(&self) -> String {
        format!("ws://{}/media", self.addr)
    }
    async fn accept(&mut self) -> MediaConn {
        within(self.conns.recv())
            .await
            .expect("no media connection")
    }
}

// ---------------------------------------------------------------- fake SIP stack

struct FakeIn(mpsc::Receiver<Vec<i16>>);
impl AudioIn for FakeIn {
    fn recv(&mut self) -> BoxFuture<'_, Option<Vec<i16>>> {
        Box::pin(self.0.recv())
    }
}

struct FakeOut(mpsc::UnboundedSender<Vec<i16>>);
impl AudioOut for FakeOut {
    fn try_send(&mut self, pcm: Vec<i16>) -> bool {
        self.0.send(pcm).is_ok()
    }
}

/// The test's view of one fake call.
struct Probe {
    accepted: AtomicBool,
    rejected: Mutex<Option<u16>>,
    hangups: AtomicUsize,
    hangup_delay_ms: AtomicUsize,
    /// What the media probe reports: inbound RTP packet count and hold state.
    rtp_in: AtomicU64,
    on_hold: AtomicBool,
    pcm_in: mpsc::Sender<Vec<i16>>,
    out: tokio::sync::Mutex<mpsc::UnboundedReceiver<Vec<i16>>>,
    end: Mutex<Option<oneshot::Sender<EndReason>>>,
    cancel: Mutex<Option<oneshot::Sender<()>>>,
}

impl Probe {
    fn hangups(&self) -> usize {
        self.hangups.load(Ordering::SeqCst)
    }
    fn rejected(&self) -> Option<u16> {
        *self.rejected.lock().unwrap()
    }
    fn accepted(&self) -> bool {
        self.accepted.load(Ordering::SeqCst)
    }
    /// The caller hangs up an answered call.
    fn remote_bye(&self) {
        self.sip_end(EndReason::RemoteBye);
    }
    /// rvoip's media watchdog released the call (it sent the BYE itself).
    fn rtp_timeout(&self) {
        self.sip_end(EndReason::Timeout);
    }
    fn sip_end(&self, why: EndReason) {
        if let Some(t) = self.end.lock().unwrap().take() {
            let _ = t.send(why);
        }
    }
    /// The caller cancels an unanswered call.
    fn remote_cancel(&self) {
        if let Some(t) = self.cancel.lock().unwrap().take() {
            let _ = t.send(());
        }
    }
}

struct FakeHangup(Arc<Probe>);
impl Hangup for FakeHangup {
    fn hangup(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let d = self.0.hangup_delay_ms.load(Ordering::SeqCst) as u64;
            tokio::time::sleep(Duration::from_millis(d)).await;
            self.0.hangups.fetch_add(1, Ordering::SeqCst);
            // rvoip reports the end of the call after our BYE as well.
            self.0.remote_bye();
        })
    }
}

struct FakeProbe(Arc<Probe>);
impl MediaProbe for FakeProbe {
    fn activity(&self) -> BoxFuture<'_, Option<Activity>> {
        Box::pin(async move {
            Some(Activity {
                packets_received: self.0.rtp_in.load(Ordering::SeqCst),
                on_hold: self.0.on_hold.load(Ordering::SeqCst),
            })
        })
    }
}

struct FakeIncoming {
    info: NewCall,
    probe: Arc<Probe>,
    cancel: Mutex<Option<oneshot::Receiver<()>>>,
    media: Mutex<Option<(CallMediaIo, oneshot::Receiver<EndReason>)>>,
    /// accept() waits for this when set.
    gate: Mutex<Option<oneshot::Receiver<()>>>,
}

impl Incoming for FakeIncoming {
    fn info(&self) -> NewCall {
        self.info.clone()
    }
    fn cancelled(&self) -> oneshot::Receiver<()> {
        self.cancel.lock().unwrap().take().unwrap()
    }
    fn accept(self: Box<Self>) -> BoxFuture<'static, anyhow::Result<Accepted>> {
        Box::pin(async move {
            let gate = self.gate.lock().unwrap().take();
            if let Some(g) = gate {
                let _ = g.await;
            }
            self.probe.accepted.store(true, Ordering::SeqCst);
            let (io, ended) = self.media.lock().unwrap().take().unwrap();
            Ok(Accepted {
                io,
                ended,
                hangup: Box::new(FakeHangup(self.probe.clone())),
                media: Box::new(FakeProbe(self.probe.clone())),
            })
        })
    }
    fn reject(self: Box<Self>, code: u16) {
        *self.probe.rejected.lock().unwrap() = Some(code);
    }
}

fn fake_call(
    call_id: &str,
    to: &str,
    gate: Option<oneshot::Receiver<()>>,
) -> (Box<dyn Incoming>, Arc<Probe>) {
    fake_call_with(call_id, to, gate, &[])
}

fn fake_call_with(
    call_id: &str,
    to: &str,
    gate: Option<oneshot::Receiver<()>>,
    extra_headers: &[(&str, &str)],
) -> (Box<dyn Incoming>, Arc<Probe>) {
    let (pcm_in, rx) = mpsc::channel(64);
    let (_dtmf_tx, dtmf) = mpsc::channel(8);
    let (out_tx, out) = mpsc::unbounded_channel();
    let (end_tx, end_rx) = oneshot::channel();
    let (cancel_tx, cancel_rx) = oneshot::channel();
    let probe = Arc::new(Probe {
        accepted: AtomicBool::new(false),
        rejected: Mutex::new(None),
        hangups: AtomicUsize::new(0),
        hangup_delay_ms: AtomicUsize::new(0),
        rtp_in: AtomicU64::new(0),
        on_hold: AtomicBool::new(false),
        pcm_in,
        out: tokio::sync::Mutex::new(out),
        end: Mutex::new(Some(end_tx)),
        cancel: Mutex::new(Some(cancel_tx)),
    });
    let inc = FakeIncoming {
        info: NewCall {
            call_id: call_id.into(),
            from: "\"Alice\" <sip:alice@example.com>".into(),
            to: to.into(),
            request_uri: String::new(),
            headers: std::iter::once(("Call-ID".to_string(), call_id.to_string()))
                .chain(
                    extra_headers
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.to_string())),
                )
                .collect(),
            source: "192.0.2.10:5060".parse().unwrap(),
            direction: Direction::Inbound,
            route_key: None,
        },
        probe: probe.clone(),
        gate: Mutex::new(gate),
        cancel: Mutex::new(Some(cancel_rx)),
        media: Mutex::new(Some((
            CallMediaIo {
                audio_in: Box::new(FakeIn(rx)),
                audio_out: Box::new(FakeOut(out_tx)),
                dtmf,
            },
            end_rx,
        ))),
    };
    (Box::new(inc), probe)
}

struct FakeVoip(tokio::sync::Mutex<mpsc::UnboundedReceiver<Box<dyn Incoming>>>);
impl CallSource for FakeVoip {
    fn next_call(&self) -> BoxFuture<'_, Option<Box<dyn Incoming>>> {
        Box::pin(async move { self.0.lock().await.recv().await })
    }
}

// ---------------------------------------------------------------- harness

struct Env {
    engine: Engine,
    metrics: Arc<Metrics>,
    app: FakeApp,
    media: MediaSrv,
    invites: Option<mpsc::UnboundedSender<Box<dyn Incoming>>>,
    stop: Mutex<Option<oneshot::Sender<()>>>,
    served: Option<tokio::task::JoinHandle<Served>>,
}

impl Env {
    async fn new() -> Env {
        Self::with(|_, _| {}).await
    }
    async fn with(tweak: impl FnOnce(&mut Config, &str)) -> Env {
        Self::build(tweak, false).await
    }
    /// Like `new`, with the engine's RTP watchdog at `timeout` (polling every 50 ms).
    async fn watching(timeout: Duration) -> Env {
        Self::build_with(
            |_, _| {},
            false,
            Some(MediaWatch {
                timeout,
                poll: Duration::from_millis(50),
            }),
        )
        .await
    }
    /// Like `new`, but driven by `Engine::serve` exactly as main does.
    async fn serving() -> Env {
        Self::build(|_, _| {}, true).await
    }
    async fn build(tweak: impl FnOnce(&mut Config, &str), serve: bool) -> Env {
        Self::build_with(tweak, serve, MediaWatch::from_secs(30)).await
    }
    async fn build_with(
        tweak: impl FnOnce(&mut Config, &str),
        serve: bool,
        watch: Option<MediaWatch>,
    ) -> Env {
        Self::build_full(tweak, serve, watch, &[]).await
    }
    /// Like `new`, believing anchor, fork and handover headers from `trust` (fake INVITEs come from 192.0.2.10).
    async fn trusting(trust: &[&str]) -> Env {
        Self::build_full(|_, _| {}, false, MediaWatch::from_secs(30), trust).await
    }
    async fn build_full(
        tweak: impl FnOnce(&mut Config, &str),
        serve: bool,
        watch: Option<MediaWatch>,
        trust: &[&str],
    ) -> Env {
        let app = FakeApp::start().await;
        let media = MediaSrv::start().await;
        let mut cfg = Config {
            routes: Routes::with_default(&app.url()),
            ..Config::default()
        };
        tweak(&mut cfg, &app.url());
        let metrics = Arc::new(Metrics::default());
        let engine = Engine::new(cfg, metrics.clone())
            .with_media_watch(watch)
            .with_trust(media_engine::anchor_headers::TrustedSources(
                trust.iter().map(|s| s.to_string()).collect(),
            ));
        let (invites, rx) = mpsc::unbounded_channel();
        let src = Arc::new(FakeVoip(tokio::sync::Mutex::new(rx)));
        let e2 = engine.clone();
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let served = if serve {
            Some(tokio::spawn(async move {
                e2.serve(
                    src,
                    async move {
                        let _ = stop_rx.await;
                    },
                    Duration::from_secs(5),
                )
                .await
            }))
        } else {
            tokio::spawn(async move { e2.run(src).await });
            None
        };
        let invites = Some(invites);
        Env {
            stop: Mutex::new(Some(stop_tx)),
            served,
            engine,
            metrics,
            app,
            media,
            invites,
        }
    }

    fn invite(&self, call_id: &str) -> Arc<Probe> {
        let (inc, probe) = fake_call(call_id, "<sip:1234@example.com>", None);
        self.invites.as_ref().unwrap().send(inc).ok().unwrap();
        probe
    }

    fn invite_gated(&self, call_id: &str) -> (Arc<Probe>, oneshot::Sender<()>) {
        let (gate_tx, gate_rx) = oneshot::channel();
        let (inc, probe) = fake_call(call_id, "<sip:1234@example.com>", Some(gate_rx));
        self.invites.as_ref().unwrap().send(inc).ok().unwrap();
        (probe, gate_tx)
    }

    fn listen(&self, hook: Option<&str>) -> Value {
        let mut l = json!({"verb":"listen","url":self.media.url(),"sampleRate":16000,
            "mixType":"mono","bidirectionalAudio":{"enabled":true,"streaming":true,"sampleRate":16000},
            "passDtmf":true,"metadata":{"dialogue":"x"}});
        if let Some(h) = hook {
            l["actionHook"] = json!(h);
        }
        l
    }

    fn active(&self) -> i64 {
        self.metrics.gauge_get("active_calls")
    }

    fn counter(&self, name: &'static str) -> u64 {
        self.metrics
            .counters
            .get(name)
            .map_or(0, |c| c.load(Ordering::Relaxed))
    }

    /// invite -> session:new -> ack(listen) -> accepted -> media stream connected.
    async fn established(
        &mut self,
        call_id: &str,
        hook: Option<&str>,
    ) -> (Arc<Probe>, AppConn, MediaConn) {
        let probe = self.invite(call_id);
        let mut app = self.app.accept().await;
        let m = app.expect("session:new").await;
        app.ack(&m, json!([self.listen(hook)]));
        let st = app.expect("call:status").await;
        assert_eq!(st["data"]["call_status"], "in-progress");
        let media = self.media.accept().await;
        assert!(probe.accepted());
        (probe, app, media)
    }
}

fn completed(msgs: &[Value]) -> usize {
    msgs.iter()
        .filter(|m| m["type"] == "call:status" && m["data"]["call_status"] == "completed")
        .count()
}

// ---------------------------------------------------------------- tests

#[tokio::test]
async fn invite_routes_to_app_and_streams_audio() {
    let mut env = Env::new().await;
    let probe = env.invite("c1");
    let mut app = env.app.accept().await;
    let m = app.expect("session:new").await;
    assert_eq!(m["data"]["call_id"], "c1");
    assert_eq!(m["data"]["to"], "<sip:1234@example.com>");
    assert_eq!(m["data"]["originating_sip_ip"], "192.0.2.10");
    assert!(!probe.accepted(), "not accepted before the app acked");
    app.ack(&m, json!([env.listen(Some("voicejev"))]));
    let st = app.expect("call:status").await;
    assert_eq!(st["data"]["call_status"], "in-progress");
    let mut media = env.media.accept().await;
    assert!(probe.accepted());
    assert_eq!(media.meta["callId"], "c1");
    assert_eq!(media.meta["dialogue"], "x");
    assert_eq!(media.meta["sampleRate"], 16000);
    assert_eq!(env.counter("sip_invites_total"), 1);
    assert_eq!(env.counter("sip_answered_total"), 1);
    assert_eq!(env.active(), 1);

    // caller -> app: 8 kHz frames arrive as L16 binary frames
    let tone: Vec<i16> = (0..160).map(|i| ((i % 40) as i16 - 20) * 400).collect();
    // app -> caller: 20 ms of 16 kHz audio (640 bytes), non-zero
    let down: Vec<u8> = (0..320).flat_map(|_| 3000i16.to_le_bytes()).collect();
    let (mut got_up, mut got_down) = (0, false);
    let deadline = Instant::now() + T;
    while (got_up < 5 || !got_down) && Instant::now() < deadline {
        let _ = probe.pcm_in.try_send(tone.clone());
        let _ = media.tx.send(Some(down.clone()));
        tokio::time::sleep(Duration::from_millis(20)).await;
        while let Ok(b) = media.rx.try_recv() {
            assert_eq!(b.len(), 640, "20 ms of L16 at 16 kHz");
            got_up += 1;
        }
        let mut out = probe.out.lock().await;
        while let Ok(f) = out.try_recv() {
            assert_eq!(f.len(), 160);
            got_down |= f.iter().any(|s| s.abs() > 1000);
        }
    }
    assert!(got_up >= 5, "audio flows caller -> app ({got_up})");
    assert!(got_down, "audio flows app -> caller");
    assert!(env.counter("rtp_packets_out_total") > 0);

    // the app's stream closes -> verb:hook -> hangup verb -> BYE
    let _ = media.tx.send(None);
    let h = loop {
        let m = app.expect_any().await;
        if m["type"] == "verb:hook" {
            break m;
        }
    };
    assert_eq!(h["hook"], "voicejev");
    app.ack(&h, json!([{"verb":"hangup"}]));
    let rest = app.drain().await;
    assert_eq!(completed(&rest), 1);
    wait_until("bye", || probe.hangups() == 1).await;
    wait_until("clean", || env.active() == 0).await;
}

impl AppConn {
    async fn expect_any(&mut self) -> Value {
        within(self.rx.recv()).await.expect("app socket closed")
    }
}

#[tokio::test]
async fn bye_before_ack_completes_once() {
    let mut env = Env::new().await;
    let probe = env.invite("c1");
    let mut app = env.app.accept().await;
    let m = app.expect("session:new").await;
    probe.remote_cancel();
    // a late ack changes nothing
    tokio::time::sleep(Duration::from_millis(200)).await;
    app.ack(&m, json!([env.listen(None)]));
    let msgs = app.drain().await;
    assert_eq!(completed(&msgs), 1, "{msgs:?}");
    wait_until("reject", || probe.rejected().is_some()).await;
    assert_eq!(probe.rejected(), Some(487));
    assert!(!probe.accepted());
    assert_eq!(probe.hangups(), 0);
    wait_until("clean", || env.active() == 0).await;
}

#[tokio::test]
async fn bye_after_accept_completes_once() {
    let mut env = Env::new().await;
    let (probe, mut app, _media) = env.established("c1", None).await;
    probe.remote_bye();
    let msgs = app.drain().await;
    assert_eq!(completed(&msgs), 1, "{msgs:?}");
    assert_eq!(probe.hangups(), 0, "the caller already hung up");
    wait_until("clean", || env.active() == 0).await;
}

#[tokio::test]
async fn app_socket_close_hangs_up_within_1s() {
    let mut env = Env::new().await;
    let (probe, app, _media) = env.established("c1", Some("h")).await;
    let t0 = Instant::now();
    app.hang_up();
    while probe.hangups() == 0 {
        assert!(t0.elapsed() < Duration::from_secs(1), "no BYE within 1 s");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    wait_until("clean", || env.active() == 0).await;
    assert_eq!(probe.hangups(), 1);
}

#[tokio::test]
async fn listen_close_hangs_up_within_1s() {
    let mut env = Env::new().await;
    // no actionHook: a closed stream ends the call
    let (probe, mut app, media) = env.established("c1", None).await;
    let t0 = Instant::now();
    let _ = media.tx.send(None);
    while probe.hangups() == 0 {
        assert!(t0.elapsed() < Duration::from_secs(1), "no BYE within 1 s");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let msgs = app.drain().await;
    assert_eq!(completed(&msgs), 1);
    wait_until("clean", || env.active() == 0).await;
}

#[tokio::test]
async fn no_route_404() {
    let env = Env::with(|c, _| {
        c.routes = Routes::from_json(r#"{"9":"ws://127.0.0.1:1/a"}"#).unwrap();
    })
    .await;
    let probe = env.invite("c1");
    wait_until("reject", || probe.rejected().is_some()).await;
    assert_eq!(probe.rejected(), Some(404));
    assert!(!probe.accepted());
    assert_eq!(env.counter("sip_rejects_total"), 1);
}

#[tokio::test]
async fn app_unreachable_rejects() {
    let env = Env::with(|c, _| c.routes = Routes::with_default("ws://127.0.0.1:1/a")).await;
    let probe = env.invite("c1");
    wait_until("reject", || probe.rejected().is_some()).await;
    assert_eq!(probe.rejected(), Some(503));
    wait_until("clean", || env.active() == 0).await;
}

#[tokio::test]
async fn no_ack_in_5s_rejects() {
    let mut env = Env::new().await;
    let t0 = Instant::now();
    let probe = env.invite("c1");
    let mut app = env.app.accept().await;
    app.expect("session:new").await;
    wait_until("reject", || probe.rejected().is_some()).await;
    assert_eq!(probe.rejected(), Some(480));
    assert!(t0.elapsed() < Duration::from_secs(5));
    let msgs = app.drain().await;
    assert_eq!(completed(&msgs), 1);
    wait_until("clean", || env.active() == 0).await;
}

#[tokio::test]
async fn shutdown_hangs_up_active_calls_and_rejects_new_ones() {
    let mut env = Env::new().await;
    let (probe, mut app, _media) = env.established("c1", Some("h")).await;
    env.engine.shutdown(Duration::from_secs(5)).await;
    assert_eq!(probe.hangups(), 1);
    assert_eq!(completed(&app.drain().await), 1);
    let late = env.invite("c2");
    wait_until("503", || late.rejected().is_some()).await;
    assert_eq!(late.rejected(), Some(503));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn burst_200_invites_app_down_no_leak() {
    let env = Env::with(|c, _| c.routes = Routes::with_default("ws://127.0.0.1:1/a")).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let baseline = tokio::runtime::Handle::current()
        .metrics()
        .num_alive_tasks();
    let t0 = Instant::now();
    let probes: Vec<_> = (0..200).map(|i| env.invite(&format!("b{i}"))).collect();
    loop {
        if probes.iter().all(|p| p.rejected().is_some()) {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(6),
            "not all rejected within 6 s"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(probes.iter().all(|p| !p.accepted()));
    assert!(probes.iter().all(|p| p.rejected() == Some(503)));
    assert_eq!(env.active(), 0);
    // background tasks (closing sockets) wind down: no task leak
    let mut alive = usize::MAX;
    for _ in 0..100 {
        alive = tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks();
        if alive <= baseline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(alive <= baseline, "tasks {alive} > baseline {baseline}");
    assert_eq!(env.counter("sip_invites_total"), 200);
    assert_eq!(env.counter("sip_rejects_total"), 200);
}

#[tokio::test]
async fn serve_keeps_answering_503_while_draining() {
    let mut env = Env::serving().await;
    let (probe, mut app, _media) = env.established("c1", Some("h")).await;
    probe.hangup_delay_ms.store(800, Ordering::SeqCst); // a slow BYE keeps the drain going
    let _ = env.stop.lock().unwrap().take().unwrap().send(());
    tokio::time::sleep(Duration::from_millis(200)).await;
    let t0 = Instant::now();
    let late = env.invite("c2");
    wait_until("503 during drain", || late.rejected().is_some()).await;
    assert_eq!(late.rejected(), Some(503));
    assert!(t0.elapsed() < Duration::from_millis(500));
    assert_eq!(probe.hangups(), 0, "drain still in progress");
    wait_until("drained", || probe.hangups() == 1).await;
    assert_eq!(completed(&app.drain().await), 1);
    assert_eq!(
        within(env.served.take().unwrap()).await.unwrap(),
        Served::Stopped
    );
}

#[tokio::test]
async fn rtp_timeout_ends_the_call_as_timeout() {
    let mut env = Env::new().await;
    let (probe, mut app, media) = env.established("c1", Some("h")).await;
    probe.rtp_timeout();
    let msgs = app.drain().await;
    assert_eq!(completed(&msgs), 1, "{msgs:?}");
    assert!(
        !msgs.iter().any(|m| m["type"] == "verb:hook"),
        "a timeout ends the call, it does not run the actionHook: {msgs:?}"
    );
    wait_until("clean", || env.active() == 0).await;
    assert_eq!(env.counter("rtp_timeouts_total"), 1);
    assert_eq!(probe.hangups(), 0, "rvoip already sent the BYE");
    // the listen stream is closed with the call
    let mut rx = media.rx;
    within(async { while rx.recv().await.is_some() {} }).await;
}

#[tokio::test]
async fn hanging_bye_does_not_keep_the_bridge_or_listen_stream_open() {
    let mut env = Env::new().await;
    let (probe, app, media) = env.established("c1", Some("h")).await;
    probe.hangup_delay_ms.store(10_000, Ordering::SeqCst); // rvoip hangup never returns in time
    let t0 = Instant::now();
    app.hang_up();
    let mut rx = media.rx;
    within(async { while rx.recv().await.is_some() {} }).await;
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "listen stream closed only after {:?}",
        t0.elapsed()
    );
    // The bridge itself (the call's audio pump) is gone too: its audio sender is dropped.
    let mut out = probe.out.lock().await;
    within(async { while out.recv().await.is_some() {} }).await;
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "bridge closed only after {:?}",
        t0.elapsed()
    );
    drop(out);
    wait_until("clean", || env.active() == 0).await;
}

#[tokio::test]
async fn sip_stack_stop_hangs_up_calls_and_reports_it() {
    let mut env = Env::serving().await;
    let (probe, mut app, _media) = env.established("c1", Some("h")).await;
    env.invites = None; // the SIP stack's INVITE source ends
    let served = within(env.served.take().unwrap()).await.unwrap();
    assert_eq!(served, Served::SipStopped);
    assert_eq!(probe.hangups(), 1, "active call hung up");
    assert_eq!(completed(&app.drain().await), 1);
    assert_eq!(env.active(), 0);
}

#[tokio::test]
async fn call_ended_while_accept_in_flight_is_hung_up_after_accept() {
    let mut env = Env::new().await;
    let (probe, gate) = env.invite_gated("c1");
    let mut app = env.app.accept().await;
    let m = app.expect("session:new").await;
    app.ack(&m, json!([env.listen(None)]));
    tokio::time::sleep(Duration::from_millis(200)).await; // accept() is now waiting on the gate
    assert!(!probe.accepted());
    app.hang_up(); // the actor ends the call while accept is in flight
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = gate.send(());
    wait_until("bye", || probe.hangups() == 1).await;
    assert!(probe.accepted());
    wait_until("clean", || env.active() == 0).await;
    assert_eq!(probe.hangups(), 1);
}

/// An app that accepts the WebSocket but never acks: every setup holds for the ack window.
async fn hung_app_env() -> Env {
    Env::with(|c, _| c.app_ack_timeout = Duration::from_millis(4500)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn burst_200_invites_app_hangs_no_leak() {
    let env = hung_app_env().await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let baseline = tokio::runtime::Handle::current()
        .metrics()
        .num_alive_tasks();
    let t0 = Instant::now();
    let probes: Vec<_> = (0..200).map(|i| env.invite(&format!("h{i}"))).collect();
    loop {
        if probes.iter().all(|p| p.rejected().is_some()) {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(6),
            "not all rejected within 6 s"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(t0.elapsed() >= Duration::from_secs(4), "setups were held");
    assert!(
        probes
            .iter()
            .all(|p| p.rejected() == Some(480) && !p.accepted())
    );
    wait_until("clean", || env.active() == 0).await;
    let mut alive = usize::MAX;
    for _ in 0..200 {
        alive = tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks();
        if alive <= baseline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(alive <= baseline, "tasks {alive} > baseline {baseline}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invite_201_hits_the_setup_cap_with_an_immediate_503() {
    let env = hung_app_env().await;
    let t0 = Instant::now();
    let probes: Vec<_> = (0..201).map(|i| env.invite(&format!("k{i}"))).collect();
    wait_until("one immediate 503", || {
        probes.iter().any(|p| p.rejected().is_some())
    })
    .await;
    assert!(t0.elapsed() < Duration::from_secs(1), "503 is immediate");
    let early: Vec<_> = probes.iter().filter_map(|p| p.rejected()).collect();
    assert_eq!(early, [503], "exactly the 201st is turned away at once");
    loop {
        if probes.iter().all(|p| p.rejected().is_some()) {
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(6));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let n503 = probes.iter().filter(|p| p.rejected() == Some(503)).count();
    assert_eq!(n503, 1);
    wait_until("clean", || env.active() == 0).await;
}

#[tokio::test]
async fn session_new_carries_anchor_headers() {
    let mut env = Env::trusting(&["192.0.2.0/24"]).await;
    let (inc, _probe) = fake_call_with(
        "c-anchor",
        "<sip:1234@example.com>",
        None,
        &[
            ("X-Anchor-Id", "aid-42"),
            ("X-Handover-Seq", "1"),
            ("Authorization", "Bearer secret"),
        ],
    );
    env.invites.as_ref().unwrap().send(inc).ok().unwrap();
    let mut app = env.app.accept().await;
    let m = app.expect("session:new").await;
    let h = &m["data"]["sip"]["headers"];
    assert_eq!(h["X-Anchor-Id"], "aid-42");
    assert_eq!(h["X-Handover-Seq"], "1");
    assert!(h.get("Authorization").is_none(), "{h}");
}

/// M5: a caller outside `ANCHOR_TRUSTED_SOURCES` cannot hand the hosted app anchor, fork and handover headers
/// (another call's anchor id would let the app hand over someone else's call).
#[tokio::test]
async fn session_new_drops_anchor_headers_from_untrusted_sources() {
    let mut env = Env::trusting(&["198.51.100.0/24"]).await;
    let (inc, _probe) = fake_call_with(
        "c-anchor-untrusted",
        "<sip:1234@example.com>",
        None,
        &[
            ("X-Anchor-Id", "someone-elses-aid"),
            ("x-handover-seq", "1"),
            ("X-Other", "kept"),
        ],
    );
    env.invites.as_ref().unwrap().send(inc).ok().unwrap();
    let mut app = env.app.accept().await;
    let m = app.expect("session:new").await;
    let h = &m["data"]["sip"]["headers"];
    assert!(h.get("X-Anchor-Id").is_none(), "{h}");
    assert!(h.get("x-handover-seq").is_none(), "{h}");
    assert_eq!(h["X-Other"], "kept");
}

/// Without a fork front door (no `ANCHOR_NEXT_HOP_URI`) a dial-in INVITE is refused 404: it must never
/// reach the hosted application (a recorder would silently record the bot).
#[tokio::test]
async fn fork_auth_without_fork_door_is_refused_404() {
    let mut env = Env::new().await;
    let (inc, probe) = fake_call_with(
        "c-dialin",
        "<sip:1234@example.com>",
        None,
        &[("X-Anchor-Id", "aid-42"), ("X-Fork-Auth", "secret-jwt")],
    );
    env.invites.as_ref().unwrap().send(inc).ok().unwrap();
    wait_until("reject", || probe.rejected().is_some()).await;
    assert_eq!(probe.rejected(), Some(404));
    assert!(!probe.accepted());
    assert_eq!(env.counter("sip_rejects_total"), 1);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        env.app.conns.try_recv().is_err(),
        "the hosted application never saw the dial-in"
    );
}

#[tokio::test]
async fn metrics_list_engine_counters_at_zero_before_any_call() {
    let metrics = Arc::new(Metrics::default());
    let _engine = Engine::new(Config::default(), metrics.clone());
    let text = metrics.render();
    for n in [
        "sip_invites_total",
        "sip_answered_total",
        "sip_rejects_total",
        "rtp_packets_in_total",
        "rtp_packets_out_total",
        "playout_dropped_frames_total",
        "stream_kill_audio_total",
    ] {
        assert!(
            text.lines().any(|l| l == format!("{n} 0")),
            "{n} missing in:\n{text}"
        );
    }
}

#[tokio::test]
async fn engine_watchdog_ends_a_call_whose_rtp_stops() {
    // rvoip's own watchdog is disarmed (e.g. by a session-refresh UPDATE): only ours remains.
    let mut env = Env::watching(Duration::from_millis(600)).await;
    let (probe, mut app, _media) = env.established("c1", Some("h")).await;
    // RTP flows for a while: no timeout
    for i in 1..=15u64 {
        probe.rtp_in.store(i * 10, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
    assert_eq!(env.active(), 1, "call with flowing RTP stays up");
    // RTP stops
    let t0 = Instant::now();
    wait_until("bye", || probe.hangups() == 1).await;
    let took = t0.elapsed();
    assert!(
        took >= Duration::from_millis(500) && took < Duration::from_millis(1500),
        "BYE after {took:?}"
    );
    let msgs = app.drain().await;
    assert_eq!(completed(&msgs), 1, "{msgs:?}");
    assert!(!msgs.iter().any(|m| m["type"] == "verb:hook"), "{msgs:?}");
    wait_until("clean", || env.active() == 0).await;
    assert_eq!(env.counter("rtp_timeouts_total"), 1);
    assert_eq!(env.counter("rtp_timeouts_engine_total"), 1);
    assert_eq!(probe.hangups(), 1, "exactly one BYE");
}

/// `on_hold` is what production derives from the peer-hold flag (rvoip RemoteCallOnHold /
/// RemoteCallResumed via the voip router) OR a local hold.
#[tokio::test]
async fn engine_watchdog_ignores_silence_on_hold() {
    let mut env = Env::watching(Duration::from_millis(400)).await;
    let (probe, mut app, _media) = env.established("c1", Some("h")).await;
    probe.on_hold.store(true, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(env.active(), 1, "held call is not timed out");
    assert_eq!(probe.hangups(), 0);
    // resumed but RTP never comes back: now it times out
    probe.on_hold.store(false, Ordering::SeqCst);
    wait_until("bye", || probe.hangups() == 1).await;
    assert_eq!(completed(&app.drain().await), 1);
    assert_eq!(env.counter("rtp_timeouts_total"), 1);
}

#[tokio::test]
async fn rvoip_timeout_and_engine_watchdog_end_the_call_once() {
    // Both watchdogs fire around the same time: one teardown, one completed, counted once.
    let mut env = Env::watching(Duration::from_millis(300)).await;
    let (probe, mut app, _media) = env.established("c1", Some("h")).await;
    tokio::time::sleep(Duration::from_millis(330)).await;
    probe.rtp_timeout();
    let msgs = app.drain().await;
    assert_eq!(completed(&msgs), 1, "{msgs:?}");
    wait_until("clean", || env.active() == 0).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(env.counter("rtp_timeouts_total"), 1);
    assert!(probe.hangups() <= 1);
}

#[test]
fn media_watch_from_rtp_timeout_secs() {
    assert!(MediaWatch::from_secs(0).is_none());
    let w = MediaWatch::from_secs(30).unwrap();
    assert_eq!(
        (w.timeout, w.poll),
        (Duration::from_secs(30), Duration::from_secs(2))
    );
    assert_eq!(
        MediaWatch::from_secs(3).unwrap().poll,
        Duration::from_secs(1)
    );
}
