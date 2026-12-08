//! A hosted-call harness for the Calls API tests: the real engine over a fake SIP stack and a
//! fake call app (a local WebSocket server) that answers every call with `answer` + a long
//! `pause`, so the call stays up until something ends it.
#![allow(dead_code)]

use engine_calls::routes::Routes;
use engine_calls::service::{Config, Direction, EndReason, NewCall};
use engine_common::health::Metrics;
use futures_util::{SinkExt, StreamExt};
use media_engine::bridge::{AudioIn, AudioOut, BoxFuture, CallMediaIo};
use media_engine::engine::{Accepted, Activity, CallSource, Engine, Hangup, Incoming, MediaProbe};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;

/// Every message the fake call app received, in order.
pub type AppLog = Arc<Mutex<Vec<Value>>>;

/// A call app that acks `session:new` with `[answer, pause 60]`.
#[allow(clippy::result_large_err)]
async fn start_app() -> (String, AppLog) {
    start_app_with(json!([{"verb":"answer"},{"verb":"pause","length":60}])).await
}

/// A call app that acks `session:new` with `verbs`.
#[allow(clippy::result_large_err)]
pub async fn start_app_with(verbs: Value) -> (String, AppLog) {
    start_app_slow(verbs, std::time::Duration::ZERO).await
}

/// Like `start_app_with`, acking `delay` after `session:new` arrived.
#[allow(clippy::result_large_err)]
pub async fn start_app_slow(verbs: Value, delay: std::time::Duration) -> (String, AppLog) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let log: AppLog = Arc::default();
    let log2 = log.clone();
    tokio::spawn(async move {
        loop {
            let Ok((s, _)) = l.accept().await else { return };
            let log = log2.clone();
            let verbs2 = verbs.clone();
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
                while let Some(Ok(m)) = r.next().await {
                    let Message::Text(t) = m else { continue };
                    let v: Value = serde_json::from_str(t.as_str()).unwrap();
                    if v["type"] == "session:new" {
                        tokio::time::sleep(delay).await;
                        let ack = json!({"type":"ack","msgid":v["msgid"],"data":verbs2});
                        let _ = w.send(Message::text(ack.to_string())).await;
                    }
                    log.lock().unwrap().push(v);
                }
            });
        }
    });
    (format!("ws://{addr}/app"), log)
}

struct FakeIn(mpsc::Receiver<Vec<i16>>);
impl AudioIn for FakeIn {
    fn recv(&mut self) -> BoxFuture<'_, Option<Vec<i16>>> {
        Box::pin(self.0.recv())
    }
}
struct FakeOut;
impl AudioOut for FakeOut {
    fn try_send(&mut self, _: Vec<i16>) -> bool {
        true
    }
}

/// The test's view of one fake hosted call.
pub struct Probe {
    pub accepted: AtomicBool,
    pub hangups: AtomicUsize,
    end: Mutex<Option<oneshot::Sender<EndReason>>>,
    _pcm: mpsc::Sender<Vec<i16>>,
}

impl Probe {
    pub fn hangups(&self) -> usize {
        self.hangups.load(Ordering::SeqCst)
    }
    pub fn accepted(&self) -> bool {
        self.accepted.load(Ordering::SeqCst)
    }
    fn remote_bye(&self) {
        if let Some(t) = self.end.lock().unwrap().take() {
            let _ = t.send(EndReason::RemoteBye);
        }
    }
}

struct FakeHangup(Arc<Probe>);
impl Hangup for FakeHangup {
    fn hangup(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.0.hangups.fetch_add(1, Ordering::SeqCst);
            // rvoip reports the end of the call after our BYE as well.
            self.0.remote_bye();
        })
    }
}

struct NoProbe;
impl MediaProbe for NoProbe {
    fn activity(&self) -> BoxFuture<'_, Option<Activity>> {
        Box::pin(async { None })
    }
}

struct FakeIncoming {
    info: NewCall,
    probe: Arc<Probe>,
    _cancel_tx: oneshot::Sender<()>,
    cancel: Mutex<Option<oneshot::Receiver<()>>>,
    media: Mutex<Option<(CallMediaIo, oneshot::Receiver<EndReason>)>>,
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
                media: Box::new(NoProbe),
            })
        })
    }
    fn reject(self: Box<Self>, _: u16) {}
}

struct FakeVoip(tokio::sync::Mutex<mpsc::UnboundedReceiver<Box<dyn Incoming>>>);
impl CallSource for FakeVoip {
    fn next_call(&self) -> BoxFuture<'_, Option<Box<dyn Incoming>>> {
        Box::pin(async move { self.0.lock().await.recv().await })
    }
}

/// A hosted-only engine (no anchoring) fed by fake INVITEs.
pub struct Hosted {
    pub metrics: Arc<Metrics>,
    pub engine: Engine,
    pub app: AppLog,
    invites: mpsc::UnboundedSender<Box<dyn Incoming>>,
}

impl Hosted {
    pub async fn new() -> Hosted {
        Self::build(|e| e).await
    }

    /// Like `new`, with `tweak` applied to the engine (e.g. `with_anchor`).
    pub async fn build(tweak: impl FnOnce(Engine) -> Engine) -> Hosted {
        let (url, app) = start_app().await;
        Self::build_on(url, app, tweak).await
    }

    /// Like `build`, over an already started app (see `start_app_with`).
    pub async fn build_on(
        url: String,
        app: AppLog,
        tweak: impl FnOnce(Engine) -> Engine,
    ) -> Hosted {
        let cfg = Config {
            routes: Routes::with_default(&url),
            ..Config::default()
        };
        let metrics = Arc::new(Metrics::default());
        let engine = tweak(Engine::new(cfg, metrics.clone()).with_media_watch(None));
        let (invites, rx) = mpsc::unbounded_channel();
        let e2 = engine.clone();
        let src = Arc::new(FakeVoip(tokio::sync::Mutex::new(rx)));
        tokio::spawn(async move { e2.run(src).await });
        Hosted {
            metrics,
            engine,
            app,
            invites,
        }
    }

    /// Send an INVITE; `gate` holds its `accept()` until fired.
    pub fn invite(&self, call_id: &str, gate: Option<oneshot::Receiver<()>>) -> Arc<Probe> {
        let (pcm, rx) = mpsc::channel(8);
        let (_dtmf_tx, dtmf) = mpsc::channel(8);
        let (end_tx, end_rx) = oneshot::channel();
        let (cancel_tx, cancel_rx) = oneshot::channel();
        let probe = Arc::new(Probe {
            accepted: AtomicBool::new(false),
            hangups: AtomicUsize::new(0),
            end: Mutex::new(Some(end_tx)),
            _pcm: pcm,
        });
        let inc = FakeIncoming {
            info: NewCall {
                call_id: call_id.into(),
                from: "<sip:alice@example.com>".into(),
                to: "<sip:1234@example.com>".into(),
                request_uri: String::new(),
                headers: vec![("Call-ID".into(), call_id.into())],
                source: "192.0.2.10:5060".parse().unwrap(),
                direction: Direction::Inbound,
                route_key: None,
            },
            probe: probe.clone(),
            _cancel_tx: cancel_tx,
            cancel: Mutex::new(Some(cancel_rx)),
            media: Mutex::new(Some((
                CallMediaIo {
                    audio_in: Box::new(FakeIn(rx)),
                    audio_out: Box::new(FakeOut),
                    dtmf,
                },
                end_rx,
            ))),
            gate: Mutex::new(gate),
        };
        self.invites.send(Box::new(inc)).ok().unwrap();
        probe
    }

    pub fn counter(&self, name: &str) -> u64 {
        self.metrics
            .counters
            .get(name)
            .map_or(0, |c| c.load(Ordering::Relaxed))
    }

    /// `call:status` messages with `call_status == status` the app received for `call_id`.
    pub fn statuses(&self, call_id: &str, status: &str) -> usize {
        self.app
            .lock()
            .unwrap()
            .iter()
            .filter(|m| {
                m["type"] == "call:status"
                    && m["data"]["call_id"] == call_id
                    && m["data"]["call_status"] == status
            })
            .count()
    }
}
