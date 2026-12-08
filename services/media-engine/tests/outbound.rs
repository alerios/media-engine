//! Outbound calling through the real engine: a fake originator (leg C style) and the fake call app.

#[path = "support/hosted.rs"]
mod hosted;

use media_engine::anchor::{COriginator, LegParts};
use media_engine::bridge::{AudioIn, AudioOut, BoxFuture, CallMediaIo};
use media_engine::directory::CallInfo;
use media_engine::engine::{Activity, Hangup, MediaProbe};
use media_engine::outbound::{
    AllowList, OutboundConfig, OutboundDialer, OutboundMode, OutboundRequest, PlaceError,
};
use engine_calls::service::EndReason;
use hosted::{Hosted, start_app_slow, start_app_with};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

struct In(mpsc::Receiver<Vec<i16>>);
impl AudioIn for In {
    fn recv(&mut self) -> BoxFuture<'_, Option<Vec<i16>>> {
        Box::pin(self.0.recv())
    }
}
struct Out;
impl AudioOut for Out {
    fn try_send(&mut self, _: Vec<i16>) -> bool {
        true
    }
}
struct Probe;
impl MediaProbe for Probe {
    fn activity(&self) -> BoxFuture<'_, Option<Activity>> {
        Box::pin(async { None })
    }
}

/// The callee leg: counts our BYEs, then reports the end like rvoip does.
struct Callee {
    hangups: AtomicUsize,
    end: Mutex<Option<oneshot::Sender<EndReason>>>,
    _pcm: mpsc::Sender<Vec<i16>>,
}
struct Hang(Arc<Callee>);
impl Hangup for Hang {
    fn hangup(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.0.hangups.fetch_add(1, Ordering::SeqCst);
            if let Some(t) = self.0.end.lock().unwrap().take() {
                let _ = t.send(EndReason::RemoteBye);
            }
        })
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Answer,
    Never,
}

/// A fake originator: answers at once, or never. Records targets, headers and abandoned attempts.
struct FakeDialer {
    mode: Mode,
    targets: Mutex<Vec<String>>,
    started: AtomicUsize,
    abandoned: Arc<AtomicUsize>,
    callees: Mutex<Vec<Arc<Callee>>>,
}

impl FakeDialer {
    fn new(mode: Mode) -> Arc<FakeDialer> {
        Arc::new(FakeDialer {
            mode,
            targets: Mutex::default(),
            started: AtomicUsize::new(0),
            abandoned: Arc::default(),
            callees: Mutex::default(),
        })
    }
    fn callee(&self) -> Arc<Callee> {
        self.callees.lock().unwrap()[0].clone()
    }
}

/// Counts a dropped (abandoned) originate future.
struct AbandonGuard(Arc<AtomicUsize>, bool);
impl AbandonGuard {
    fn disarm(&mut self) {
        self.1 = false;
    }
}
impl Drop for AbandonGuard {
    fn drop(&mut self) {
        if self.1 {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
}

impl COriginator for FakeDialer {
    fn originate(
        &self,
        target: &str,
        _headers: Vec<(String, String)>,
    ) -> BoxFuture<'_, anyhow::Result<LegParts>> {
        self.targets.lock().unwrap().push(target.to_string());
        self.started.fetch_add(1, Ordering::SeqCst);
        let abandoned = self.abandoned.clone();
        Box::pin(async move {
            let mut guard = AbandonGuard(abandoned, true);
            if self.mode == Mode::Never {
                std::future::pending::<()>().await;
            }
            guard.disarm();
            let (pcm, rx) = mpsc::channel(8);
            let (_dtmf_tx, dtmf) = mpsc::channel(8);
            let (end_tx, end_rx) = oneshot::channel();
            let (_rtx, rrx) = mpsc::channel(1);
            let callee = Arc::new(Callee {
                hangups: AtomicUsize::new(0),
                end: Mutex::new(Some(end_tx)),
                _pcm: pcm,
            });
            self.callees.lock().unwrap().push(callee.clone());
            Ok(LegParts {
                io: CallMediaIo {
                    audio_in: Box::new(In(rx)),
                    audio_out: Box::new(Out),
                    dtmf,
                },
                ended: end_rx,
                hangup: Box::new(Hang(callee)),
                media: Box::new(Probe),
                reinvites: rrx,
                dtmf_out: None,
            })
        })
    }
}

async fn within<F: std::future::Future>(f: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(5), f)
        .await
        .expect("timed out")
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

fn cfg(max: usize, cps: u32) -> OutboundConfig {
    OutboundConfig {
        mode: OutboundMode::Proxy("sip:10.0.0.5:5060".into()),
        allow: None,
        max_concurrent: max,
        cps,
    }
}

fn req(to: &str, timeout_ms: u64) -> OutboundRequest {
    OutboundRequest {
        to: to.into(),
        from: Some("+15550001".into()),
        app: "*".into(),
        timeout: Duration::from_millis(timeout_ms),
        headers: vec![("X-Test".into(), "1".into())],
    }
}

async fn rig(d: &Arc<FakeDialer>, c: OutboundConfig) -> Hosted {
    let d = d.clone();
    Hosted::build(move |e| {
        e.with_outbound(c, d)
            .with_outbound_retention(Duration::from_millis(300))
    })
    .await
}

fn view(h: &Hosted, id: &str) -> Option<CallInfo> {
    h.engine.directory().get(id)
}

const ANSWERED: &str = "outbound_calls_total{outcome=\"answered\"}";
const TIMEOUT: &str = "outbound_calls_total{outcome=\"timeout\"}";
const DECLINED: &str = "outbound_calls_total{outcome=\"app_declined\"}";
const CANCELLED: &str = "outbound_calls_total{outcome=\"cancelled\"}";

#[tokio::test]
async fn answered_call_reaches_app_as_outbound() {
    let d = FakeDialer::new(Mode::Answer);
    let h = rig(&d, cfg(10, 10)).await;
    let id = h
        .engine
        .place(req("sip:+1555@carrier.example", 5000))
        .unwrap();
    wait_until("answered", || {
        view(&h, &id).is_some_and(|i| i.state == "answered")
    })
    .await;
    let i = view(&h, &id).unwrap();
    assert_eq!(i.direction, "outbound");
    assert_eq!(i.legs[0].leg, "A");
    assert_eq!(i.legs[0].role, "callee");
    wait_until("session:new", || {
        h.app
            .lock()
            .unwrap()
            .iter()
            .any(|m| m["type"] == "session:new")
    })
    .await;
    let m: Value = h
        .app
        .lock()
        .unwrap()
        .iter()
        .find(|m| m["type"] == "session:new")
        .cloned()
        .unwrap();
    assert_eq!(m["data"]["direction"], json!("outbound"));
    assert_eq!(m["data"]["call_id"], json!(id));
    assert_eq!(h.counter(ANSWERED), 1);
    // Proxy mode: the proxy is the INVITE target, the callee's user is in the Request-URI user.
    assert_eq!(d.targets.lock().unwrap()[0], "sip:+1555@10.0.0.5:5060");
    // The callee hangs up: the call completes and stays readable.
    d.callee()
        .end
        .lock()
        .unwrap()
        .take()
        .unwrap()
        .send(EndReason::RemoteBye)
        .unwrap();
    wait_until("completed", || {
        view(&h, &id).is_some_and(|i| i.state == "completed")
    })
    .await;
}

#[tokio::test]
async fn timeout_cancels_and_never_reaches_app() {
    let d = FakeDialer::new(Mode::Never);
    let h = rig(&d, cfg(10, 10)).await;
    let id = h
        .engine
        .place(req("sip:+1555@carrier.example", 200))
        .unwrap();
    assert_eq!(view(&h, &id).unwrap().state, "dialing");
    wait_until("failed", || {
        view(&h, &id).is_some_and(|i| i.state == "failed")
    })
    .await;
    assert_eq!(h.counter(TIMEOUT), 1);
    assert_eq!(d.abandoned.load(Ordering::SeqCst), 1);
    assert!(
        h.app.lock().unwrap().is_empty(),
        "the app was never contacted"
    );
    assert_eq!(h.counter(ANSWERED), 0);
}

#[tokio::test]
async fn app_declines_hangs_up_callee() {
    let (url, app) = start_app_with(json!([{"verb":"hangup"}])).await;
    let d = FakeDialer::new(Mode::Answer);
    let d2 = d.clone();
    let h = Hosted::build_on(url, app, move |e| e.with_outbound(cfg(10, 10), d2)).await;
    let id = h
        .engine
        .place(req("sip:+1555@carrier.example", 5000))
        .unwrap();
    wait_until("declined", || h.counter(DECLINED) == 1).await;
    wait_until("failed", || {
        view(&h, &id).is_some_and(|i| i.state == "failed")
    })
    .await;
    assert_eq!(d.callee().hangups.load(Ordering::SeqCst), 1);
    assert_eq!(h.counter(ANSWERED), 0);
    // The service's guard reports the declined call to the app exactly once.
    wait_until("completed", || h.statuses(&id, "completed") >= 1).await;
    assert_eq!(h.statuses(&id, "completed"), 1);
}

#[tokio::test]
async fn limits() {
    let d = FakeDialer::new(Mode::Never);
    let h = rig(&d, cfg(1, 100)).await;
    h.engine.place(req("sip:1@h.example", 5000)).unwrap();
    assert_eq!(
        h.engine.place(req("sip:2@h.example", 5000)),
        Err(PlaceError::TooMany)
    );
    assert_eq!(h.counter("outbound_rejected_total{reason=\"too_many\"}"), 1);

    let h = rig(&FakeDialer::new(Mode::Never), cfg(10, 1)).await;
    h.engine.place(req("sip:1@h.example", 5000)).unwrap();
    assert_eq!(
        h.engine.place(req("sip:2@h.example", 5000)),
        Err(PlaceError::RateLimited)
    );
    assert_eq!(
        h.counter("outbound_rejected_total{reason=\"rate_limited\"}"),
        1
    );
}

#[tokio::test]
async fn not_allowed_disabled_invalid() {
    let c = OutboundConfig {
        mode: OutboundMode::Direct,
        allow: OutboundConfig::from_lookup(&|k| {
            (k == "OUTBOUND_TO_ALLOW").then(|| "10.0.0.0/8".to_string())
        })
        .unwrap()
        .unwrap()
        .allow,
        max_concurrent: 10,
        cps: 10,
    };
    assert!(matches!(c.allow, Some(AllowList { .. })));
    let d = FakeDialer::new(Mode::Never);
    let h = rig(&d, c).await;
    assert_eq!(
        h.engine.place(req("sip:+1@192.168.1.1", 5000)),
        Err(PlaceError::NotAllowed)
    );
    assert_eq!(
        h.engine.place(req("sip:+1@host.example", 5000)),
        Err(PlaceError::NotAllowed)
    );
    assert!(matches!(
        h.engine.place(req("tel:+1555", 5000)),
        Err(PlaceError::Invalid(_))
    ));
    assert!(matches!(
        h.engine.place(req("sip:+1@10.1.1.1", 121_000)),
        Err(PlaceError::Invalid(_))
    ));
    assert_eq!(
        h.counter("outbound_rejected_total{reason=\"not_allowed\"}"),
        2
    );
    // Direct mode: the INVITE goes to `to` itself.
    h.engine.place(req("sip:+1@10.1.1.1", 5000)).unwrap();
    wait_until("originated", || d.started.load(Ordering::SeqCst) == 1).await;
    assert_eq!(d.targets.lock().unwrap()[0], "sip:+1@10.1.1.1");

    let off = Hosted::new().await;
    assert_eq!(
        off.engine.place(req("sip:+1@10.1.1.1", 5000)),
        Err(PlaceError::Disabled)
    );
    assert!(h.engine.knows_app("*"));
    assert!(!h.engine.knows_app("nope"));
}

#[tokio::test]
async fn drain_cancels_dialing() {
    let d = FakeDialer::new(Mode::Never);
    let h = rig(&d, cfg(10, 10)).await;
    let id = h
        .engine
        .place(req("sip:+1555@carrier.example", 60_000))
        .unwrap();
    wait_until("originating", || d.started.load(Ordering::SeqCst) == 1).await;
    within(h.engine.shutdown(Duration::from_secs(2))).await;
    assert_eq!(h.counter(CANCELLED), 1);
    assert_eq!(d.abandoned.load(Ordering::SeqCst), 1);
    assert_eq!(view(&h, &id).unwrap().state, "failed");
    assert_eq!(
        h.engine.place(req("sip:+1@h.example", 5000)),
        Err(PlaceError::Draining)
    );
    assert_eq!(h.counter("outbound_rejected_total{reason=\"draining\"}"), 1);
}

#[tokio::test]
async fn finished_call_readable_for_retention() {
    let d = FakeDialer::new(Mode::Never);
    let h = rig(&d, cfg(10, 10)).await; // retention 300 ms
    let id = h
        .engine
        .place(req("sip:+1555@carrier.example", 100))
        .unwrap();
    wait_until("failed", || {
        view(&h, &id).is_some_and(|i| i.state == "failed")
    })
    .await;
    assert!(h.engine.directory().list().iter().any(|i| i.call_id == id));
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(view(&h, &id).is_none());
}

#[tokio::test]
async fn hang_up_cancels_a_dialing_call() {
    let d = FakeDialer::new(Mode::Never);
    let h = rig(&d, cfg(10, 10)).await;
    let id = h
        .engine
        .place(req("sip:+1555@carrier.example", 60_000))
        .unwrap();
    wait_until("originating", || d.started.load(Ordering::SeqCst) == 1).await;
    assert!(h.engine.directory().hang_up(&id).await);
    wait_until("cancelled", || h.counter(CANCELLED) == 1).await;
    assert_eq!(d.abandoned.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn hang_up_during_the_app_ack_window_ends_the_call() {
    let (url, app) = start_app_slow(
        json!([{"verb":"answer"},{"verb":"pause","length":60}]),
        Duration::from_millis(800),
    )
    .await;
    let d = FakeDialer::new(Mode::Answer);
    let d2 = d.clone();
    let h = Hosted::build_on(url, app, move |e| e.with_outbound(cfg(10, 10), d2)).await;
    let id = h
        .engine
        .place(req("sip:+1555@carrier.example", 5000))
        .unwrap();
    wait_until("callee answered", || !d.callees.lock().unwrap().is_empty()).await;
    assert_eq!(view(&h, &id).unwrap().state, "dialing");
    assert!(h.engine.directory().hang_up(&id).await);
    wait_until("failed", || {
        view(&h, &id).is_some_and(|i| i.state == "failed")
    })
    .await;
    assert_eq!(h.counter(CANCELLED), 1);
    assert_eq!(h.counter(ANSWERED), 0);
    assert_eq!(d.callee().hangups.load(Ordering::SeqCst), 1);
    assert!(
        h.engine
            .directory()
            .list()
            .iter()
            .all(|i| i.state != "answered")
    );
}

#[tokio::test]
async fn answer_concurrent_with_shutdown_does_not_outlive_the_drain() {
    let (url, app) = start_app_slow(
        json!([{"verb":"answer"},{"verb":"pause","length":60}]),
        Duration::from_millis(500),
    )
    .await;
    let d = FakeDialer::new(Mode::Answer);
    let d2 = d.clone();
    let h = Hosted::build_on(url, app, move |e| e.with_outbound(cfg(10, 10), d2)).await;
    let id = h
        .engine
        .place(req("sip:+1555@carrier.example", 5000))
        .unwrap();
    wait_until("callee answered", || !d.callees.lock().unwrap().is_empty()).await;
    within(h.engine.shutdown(Duration::from_secs(3))).await;
    assert_eq!(d.callee().hangups.load(Ordering::SeqCst), 1);
    assert_eq!(h.counter(ANSWERED), 0);
    assert!(
        view(&h, &id).is_none_or(|i| i.state == "failed" || i.state == "completed"),
        "not live after the drain"
    );
    assert!(
        h.engine
            .directory()
            .list()
            .iter()
            .all(|i| i.state != "answered")
    );
}
