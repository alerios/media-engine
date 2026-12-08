//! The B/C anchor with fake legs: B (inbound) and C (outbound) are in-memory, the relay, taps,
//! re-INVITE seam and teardown are the real code.

use media_engine::anchor::{
    Anchor, AnchorConfig, AnchorEvent, BLeg, COriginator, DtmfSink, ForkEntry, LegParts,
    ReinviteSignal, Streams,
};
use media_engine::anchor_headers::{self as ah, HeaderNames};
use media_engine::bridge::{AudioIn, AudioOut, BoxFuture, CallMediaIo};
use media_engine::engine::{Activity, Hangup, MediaProbe};
use engine_calls::service::EndReason;
use engine_common::health::Metrics;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, oneshot};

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

struct In(mpsc::Receiver<Vec<i16>>);
impl AudioIn for In {
    fn recv(&mut self) -> BoxFuture<'_, Option<Vec<i16>>> {
        Box::pin(self.0.recv())
    }
}
struct Out(mpsc::UnboundedSender<Vec<i16>>);
impl AudioOut for Out {
    fn try_send(&mut self, pcm: Vec<i16>) -> bool {
        self.0.send(pcm).is_ok()
    }
}

/// The test's handle on one fake leg.
struct Leg {
    /// Audio the far peer sends to the engine.
    send: mpsc::Sender<Vec<i16>>,
    /// Audio the engine sent to the far peer.
    got: tokio::sync::Mutex<mpsc::UnboundedReceiver<Vec<i16>>>,
    hangups: AtomicUsize,
    /// Our BYE takes this long to complete (a peer that answers slowly or has vanished).
    hang_delay_ms: std::sync::atomic::AtomicU64,
    end: Mutex<Option<oneshot::Sender<EndReason>>>,
    reinvite: mpsc::Sender<ReinviteSignal>,
    dtmf_out: Mutex<Vec<char>>,
    dtmf_tx: mpsc::Sender<(char, u32)>,
}

impl Leg {
    fn new() -> (Arc<Leg>, LegParts) {
        let (send, rx) = mpsc::channel(512);
        let (out_tx, got) = mpsc::unbounded_channel();
        let (dtmf_tx, dtmf) = mpsc::channel(8);
        let (end_tx, end_rx) = oneshot::channel();
        let (rtx, rrx) = mpsc::channel(8);
        let leg = Arc::new(Leg {
            send,
            got: tokio::sync::Mutex::new(got),
            hangups: AtomicUsize::new(0),
            hang_delay_ms: std::sync::atomic::AtomicU64::new(0),
            end: Mutex::new(Some(end_tx)),
            reinvite: rtx,
            dtmf_out: Mutex::new(vec![]),
            dtmf_tx,
        });
        let parts = LegParts {
            io: CallMediaIo {
                audio_in: Box::new(In(rx)),
                audio_out: Box::new(Out(out_tx)),
                dtmf,
            },
            ended: end_rx,
            hangup: Box::new(Hang(leg.clone())),
            media: Box::new(Probe),
            reinvites: rrx,
            dtmf_out: Some(Box::new(Dtmf(leg.clone()))),
        };
        (leg, parts)
    }
    fn bye(&self) {
        if let Some(t) = self.end.lock().unwrap().take() {
            let _ = t.send(EndReason::RemoteBye);
        }
    }
    async fn next(&self) -> Vec<i16> {
        within(async {
            self.got
                .lock()
                .await
                .recv()
                .await
                .expect("leg audio closed")
        })
        .await
    }
}

struct Hang(Arc<Leg>);
impl Hangup for Hang {
    fn hangup(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.0.hangups.fetch_add(1, Ordering::SeqCst);
            let d = self.0.hang_delay_ms.load(Ordering::SeqCst);
            if d > 0 {
                tokio::time::sleep(Duration::from_millis(d)).await;
            }
            self.0.bye();
        })
    }
}
struct Dtmf(Arc<Leg>);
impl DtmfSink for Dtmf {
    fn send(&self, digit: char) -> BoxFuture<'_, ()> {
        Box::pin(async move { self.0.dtmf_out.lock().unwrap().push(digit) })
    }
}
struct Probe;
impl MediaProbe for Probe {
    fn activity(&self) -> BoxFuture<'_, Option<Activity>> {
        Box::pin(async { None })
    }
}

struct FakeB {
    parts: Mutex<Option<LegParts>>,
    accepted: Arc<AtomicBool>,
    rejected: Arc<Mutex<Option<u16>>>,
    cancel: Mutex<Option<oneshot::Receiver<()>>>,
}
impl BLeg for FakeB {
    fn cancelled(&self) -> oneshot::Receiver<()> {
        self.cancel.lock().unwrap().take().unwrap()
    }
    fn accept(self: Box<Self>) -> BoxFuture<'static, anyhow::Result<LegParts>> {
        Box::pin(async move {
            self.accepted.store(true, Ordering::SeqCst);
            Ok(self.parts.lock().unwrap().take().unwrap())
        })
    }
    fn reject(self: Box<Self>, code: u16) {
        *self.rejected.lock().unwrap() = Some(code);
    }
}

type Dial = (String, Vec<(String, String)>);

/// What the C originator saw.
#[derive(Default)]
struct Dialled {
    calls: Mutex<Vec<Dial>>,
    /// When C was originated.
    at: Mutex<Option<std::time::Instant>>,
    /// The originate future was dropped before it resolved (the stack CANCELs C).
    abandoned: AtomicBool,
}

/// Flags `abandoned` if dropped while armed.
struct AbandonGuard(Arc<Dialled>, bool);
impl AbandonGuard {
    fn disarm(&mut self) {
        self.1 = false;
    }
}
impl Drop for AbandonGuard {
    fn drop(&mut self) {
        if self.1 {
            self.0.abandoned.store(true, Ordering::SeqCst);
        }
    }
}
struct FakeC {
    dialled: Arc<Dialled>,
    /// The call is answered when this fires; dropped sender = the call fails.
    answer: Mutex<Option<oneshot::Receiver<()>>>,
    parts: Mutex<Option<LegParts>>,
}
impl COriginator for FakeC {
    fn originate(
        &self,
        target: &str,
        headers: Vec<(String, String)>,
    ) -> BoxFuture<'_, anyhow::Result<LegParts>> {
        self.dialled
            .calls
            .lock()
            .unwrap()
            .push((target.to_string(), headers));
        *self.dialled.at.lock().unwrap() = Some(std::time::Instant::now());
        let gate = self.answer.lock().unwrap().take();
        let mut guard = AbandonGuard(self.dialled.clone(), true);
        Box::pin(async move {
            if let Some(g) = gate {
                let r = g.await;
                guard.disarm();
                r.map_err(|_| anyhow::anyhow!("C was not answered"))?;
            }
            guard.disarm();
            Ok(self.parts.lock().unwrap().take().unwrap())
        })
    }
}

struct Rig {
    anchor: Anchor,
    metrics: Arc<Metrics>,
    b: Arc<Leg>,
    c: Arc<Leg>,
    b_accepted: Arc<AtomicBool>,
    b_rejected: Arc<Mutex<Option<u16>>>,
    dialled: Arc<Dialled>,
    answer: Option<oneshot::Sender<()>>,
    b_box: Option<Box<dyn BLeg>>,
    _b_cancel: oneshot::Sender<()>,
}

impl Rig {
    /// `gated`: C is answered only when the test calls `answer_c`.
    fn new(gated: bool, tap_capacity: usize) -> Rig {
        Self::with_cfg(gated, tap_capacity, |_| {})
    }

    fn with_cfg(gated: bool, tap_capacity: usize, tweak: impl FnOnce(&mut AnchorConfig)) -> Rig {
        let metrics = Arc::new(Metrics::default());
        let (b, b_parts) = Leg::new();
        let (c, c_parts) = Leg::new();
        let dialled = Arc::new(Dialled::default());
        let (ans_tx, ans_rx) = oneshot::channel();
        let (answer, gate) = if gated {
            (Some(ans_tx), Some(ans_rx))
        } else {
            (None, None)
        };
        let originator = Arc::new(FakeC {
            dialled: dialled.clone(),
            answer: Mutex::new(gate),
            parts: Mutex::new(Some(c_parts)),
        });
        let mut cfg = AnchorConfig::new(
            "sip:router.example:5060",
            Arc::new(|id: &str| ah::c_headers(&HeaderNames::default(), id)),
        );
        cfg.tap_capacity = tap_capacity;
        cfg.media_watch = None;
        cfg.c_after_trying = Duration::ZERO;
        tweak(&mut cfg);
        let anchor = Anchor::new(cfg, originator, metrics.clone());
        let accepted = Arc::new(AtomicBool::new(false));
        let rejected = Arc::new(Mutex::new(None));
        let (ctx, crx) = oneshot::channel();
        let b_box: Box<dyn BLeg> = Box::new(FakeB {
            parts: Mutex::new(Some(b_parts)),
            accepted: accepted.clone(),
            rejected: rejected.clone(),
            cancel: Mutex::new(Some(crx)),
        });
        Rig {
            anchor,
            metrics,
            b,
            c,
            b_accepted: accepted,
            b_rejected: rejected,
            dialled,
            answer,
            b_box: Some(b_box),
            _b_cancel: ctx,
        }
    }

    fn answer_c(&mut self) {
        let _ = self.answer.take().unwrap().send(());
    }

    async fn anchored(
        &mut self,
        anchor_id: &str,
        forks: Vec<ForkEntry>,
    ) -> media_engine::anchor::AnchoredCall {
        let b = self.b_box.take().unwrap();
        within(self.anchor.accept_b_leg(b, anchor_id.to_string(), forks))
            .await
            .expect("anchor")
    }

    fn counter(&self, name: &'static str) -> u64 {
        self.metrics
            .counters
            .get(name)
            .map_or(0, |c| c.load(Ordering::Relaxed))
    }
}

fn frame(v: i16) -> Vec<i16> {
    vec![v; 160]
}

#[tokio::test]
async fn b_answered_only_after_c() {
    let mut rig = Rig::new(true, 64);
    let b = rig.b_box.take().unwrap();
    let anchor = rig.anchor.clone();
    let task = tokio::spawn(async move { anchor.accept_b_leg(b, "aid-1".into(), vec![]).await });
    wait_until("C dialled", || {
        !rig.dialled.calls.lock().unwrap().is_empty()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        !rig.b_accepted.load(Ordering::SeqCst),
        "B answered before C"
    );
    assert!(!task.is_finished());
    rig.answer_c();
    let call = within(task).await.unwrap().expect("anchored");
    assert!(rig.b_accepted.load(Ordering::SeqCst));
    assert_eq!(call.anchor_id, "aid-1");
    assert_eq!(rig.counter("anchor_calls_total"), 1);
}

#[tokio::test]
async fn c_failure_rejects_b_and_counts() {
    let mut rig = Rig::new(true, 64);
    let b = rig.b_box.take().unwrap();
    let anchor = rig.anchor.clone();
    let task = tokio::spawn(async move { anchor.accept_b_leg(b, "aid-f".into(), vec![]).await });
    wait_until("C dialled", || {
        !rig.dialled.calls.lock().unwrap().is_empty()
    })
    .await;
    let t0 = std::time::Instant::now();
    drop(rig.answer.take()); // C fails
    assert!(within(task).await.unwrap().is_err());
    // The router's fallback after a 100 is bounded only by its 30 s setup timeout: B must fail fast.
    assert!(
        t0.elapsed() < Duration::from_millis(200),
        "B answered {:?} after C was refused",
        t0.elapsed()
    );
    assert!(!rig.b_accepted.load(Ordering::SeqCst));
    assert_eq!(*rig.b_rejected.lock().unwrap(), Some(502));
    assert_eq!(rig.counter("anchor_failures_total"), 1);
    assert_eq!(rig.counter("anchor_calls_total"), 0);
}

#[tokio::test]
async fn c_carries_anchor_return_and_id() {
    let mut rig = Rig::new(false, 64);
    let _call = rig.anchored("aid-7", vec![]).await;
    let calls = rig.dialled.calls.lock().unwrap();
    let (target, headers) = &calls[0];
    assert_eq!(target, "sip:router.example:5060");
    let h = |n: &str| ah::header(headers, n).map(str::to_string);
    assert_eq!(h("X-Anchor-Id").as_deref(), Some("aid-7"));
    assert_eq!(h("X-Anchor-Return").as_deref(), Some("aid-7"));
}

#[tokio::test]
async fn relay_both_directions() {
    let mut rig = Rig::new(false, 64);
    let _call = rig.anchored("aid-r", vec![]).await;
    rig.b.send.send(frame(1)).await.unwrap();
    assert_eq!(rig.c.next().await, frame(1), "B to C");
    rig.c.send.send(frame(2)).await.unwrap();
    assert_eq!(rig.b.next().await, frame(2), "C to B");
    assert_eq!(rig.counter("anchor_frames_b_to_c_total"), 1);
    assert_eq!(rig.counter("anchor_frames_c_to_b_total"), 1);
}

#[tokio::test]
async fn c_reinvite_emits_handler_changed_and_keeps_audio() {
    let mut rig = Rig::new(false, 64);
    assert!(
        rig.metrics
            .render()
            .lines()
            .any(|l| l == "anchor_handler_changes_total 0"),
        "registered at zero before the first handover"
    );
    let mut call = rig.anchored("aid-h", vec![]).await;
    // audio before the handover
    rig.b.send.send(frame(1)).await.unwrap();
    assert_eq!(rig.c.next().await, frame(1));
    // the handover re-INVITE on C: late offer (no SDP), new handler headers
    rig.c
        .reinvite
        .send(ReinviteSignal {
            headers: vec![
                ("X-Handover-Seq".into(), "2".into()),
                ("X-Handover-Id".into(), "bot-2".into()),
                ("X-Handover-Node".into(), "node-b".into()),
            ],
            remote_sdp: None,
        })
        .await
        .unwrap();
    let ev = within(call.events.recv()).await.expect("event");
    let AnchorEvent::CLegReinvite(sig) = ev else {
        panic!("expected a C re-INVITE event, got {ev:?}");
    };
    assert!(
        sig.remote_sdp.is_none(),
        "late offer: no SDP in the re-INVITE"
    );
    let change = ah::HandlerChange::from_headers(&sig.headers, &HeaderNames::default());
    assert_eq!(change.seq, Some(2));
    assert_eq!(change.id.as_deref(), Some("bot-2"));
    assert_eq!(change.node.as_deref(), Some("node-b"));
    // audio keeps flowing both ways, without a gap, and the call is still up
    rig.b.send.send(frame(3)).await.unwrap();
    assert_eq!(rig.c.next().await, frame(3));
    rig.c.send.send(frame(4)).await.unwrap();
    assert_eq!(rig.b.next().await, frame(4));
    assert_eq!(rig.b.hangups.load(Ordering::SeqCst), 0);
    assert_eq!(rig.c.hangups.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn bye_on_b_or_c_ends_both() {
    for end_b in [true, false] {
        let mut rig = Rig::new(false, 64);
        let mut call = rig.anchored("aid-e", vec![]).await;
        let anchored = rig.anchor.registry().get("aid-e").expect("registered");
        if end_b {
            rig.b.bye();
        } else {
            rig.c.bye();
        }
        wait_until("both ended", || {
            rig.b.hangups.load(Ordering::SeqCst) + rig.c.hangups.load(Ordering::SeqCst) >= 1
                && rig.b.end.lock().unwrap().is_none()
                && rig.c.end.lock().unwrap().is_none()
        })
        .await;
        // the leg that did not end by itself was hung up exactly once; forks are told
        let (by_us, by_peer) = if end_b {
            (&rig.c, &rig.b)
        } else {
            (&rig.b, &rig.c)
        };
        assert_eq!(by_us.hangups.load(Ordering::SeqCst), 1);
        assert_eq!(by_peer.hangups.load(Ordering::SeqCst), 0);
        within(anchored.ended()).await;
        assert!(rig.anchor.registry().get("aid-e").is_none(), "unregistered");
        let ev = within(async {
            loop {
                match call.events.recv().await {
                    Some(AnchorEvent::Ended { .. }) => return true,
                    Some(_) => {}
                    None => return false,
                }
            }
        })
        .await;
        assert!(ev, "Ended event");
    }
}

#[tokio::test]
async fn taps_drop_oldest_when_slow() {
    let mut rig = Rig::new(false, 4);
    let call = rig.anchored("aid-t", vec![]).await;
    let (mut from_caller, mut to_caller) = call.taps.subscribe();
    // 50 frames from the caller while the subscriber reads nothing: the relay never stalls.
    for i in 0..50i16 {
        rig.b.send.send(frame(i)).await.unwrap();
    }
    for i in 0..50i16 {
        assert_eq!(rig.c.next().await, frame(i), "relay forwarded frame {i}");
    }
    match from_caller.recv().await {
        Err(broadcast::error::RecvError::Lagged(n)) => assert!(n >= 40, "lagged {n}"),
        other => panic!("expected Lagged, got {other:?}"),
    }
    // after the lag the newest frames are still there, oldest gone
    let f = from_caller.recv().await.unwrap();
    assert!(f[0] >= 46, "oldest frames dropped, got {}", f[0]);
    assert!(
        to_caller.try_recv().is_err(),
        "nothing flowed to the caller"
    );
    // the other direction is tapped too
    rig.c.send.send(frame(9)).await.unwrap();
    assert_eq!(rig.b.next().await, frame(9));
    assert_eq!(to_caller.recv().await.unwrap()[0], 9);
}

#[tokio::test]
async fn dtmf_is_relayed_between_legs() {
    let mut rig = Rig::new(false, 64);
    let _call = rig.anchored("aid-d", vec![]).await;
    rig.b.dtmf_tx.send(('5', 0)).await.unwrap();
    wait_until("digit on C", || {
        *rig.c.dtmf_out.lock().unwrap() == vec!['5']
    })
    .await;
    rig.c.dtmf_tx.send(('#', 0)).await.unwrap();
    wait_until("digit on B", || {
        *rig.b.dtmf_out.lock().unwrap() == vec!['#']
    })
    .await;
}

#[test]
fn bad_fork_allow_header_ignored() {
    let metrics = Metrics::default();
    let hdrs = |obs: &str| {
        vec![
            ("X-Anchor-Id".to_string(), "aid-9".to_string()),
            ("X-Fork-Allow".to_string(), obs.to_string()),
        ]
    };
    // invalid JSON: anchored, with no forks allowed, counted
    match ah::classify(&hdrs("{not json"), &HeaderNames::default(), &metrics) {
        ah::Role::Anchor {
            anchor_id,
            allow: forks,
        } => {
            assert_eq!(anchor_id, "aid-9");
            assert!(forks.is_empty());
        }
        other => panic!("expected Anchor, got {other:?}"),
    }
    assert!(
        metrics
            .render()
            .lines()
            .any(|l| l == "anchor_fork_allow_invalid_total 1")
    );
    // wrong shape is invalid too
    assert!(matches!(
        ah::classify(&hdrs("[{\"id\":1}]"), &HeaderNames::default(), &metrics),
        ah::Role::Anchor { allow: forks, .. } if forks.is_empty()
    ));
    assert!(
        metrics
            .render()
            .lines()
            .any(|l| l == "anchor_fork_allow_invalid_total 2")
    );
    // a good one parses
    match ah::classify(
        &hdrs(
            r#"[{"id":"rec1","type":"recorder","streams":"dual","expected_source":"10.0.0.0/8"}]"#,
        ),
        &HeaderNames::default(),
        &metrics,
    ) {
        ah::Role::Anchor { allow: forks, .. } => {
            assert_eq!(
                forks,
                vec![ForkEntry {
                    id: "rec1".into(),
                    kind: "recorder".into(),
                    streams: Streams::Dual,
                    expected_source: "10.0.0.0/8".into(),
                }]
            );
        }
        other => panic!("expected Anchor, got {other:?}"),
    }
    assert!(
        metrics
            .render()
            .lines()
            .any(|l| l == "anchor_fork_allow_invalid_total 2")
    );
}

#[test]
fn roles_follow_the_headers() {
    let m = Metrics::default();
    let h = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    };
    assert!(matches!(
        ah::classify(&h(&[]), &HeaderNames::default(), &m),
        ah::Role::Hosted
    ));
    assert!(matches!(
        ah::classify(&h(&[("x-fork-auth", "t")]), &HeaderNames::default(), &m),
        ah::Role::Fork
    ));
    // Fork-allow without an anchor id is malformed
    assert!(matches!(
        ah::classify(&h(&[("X-Fork-Allow", "[]")]), &HeaderNames::default(), &m),
        ah::Role::Invalid
    ));
    // an anchor id alone is just a hosted call that carries it
    assert!(matches!(
        ah::classify(&h(&[("X-Anchor-Id", "i")]), &HeaderNames::default(), &m),
        ah::Role::Hosted
    ));
}

#[test]
fn source_matching_and_secret_stripping() {
    let ip = |s: &str| s.parse().unwrap();
    assert!(ah::source_matches("10.1.2.3", ip("10.1.2.3")));
    assert!(!ah::source_matches("10.1.2.3", ip("10.1.2.4")));
    assert!(ah::source_matches("10.0.0.0/8", ip("10.9.9.9")));
    assert!(!ah::source_matches("10.0.0.0/8", ip("11.0.0.1")));
    assert!(ah::source_matches("198.51.100.0/24", ip("198.51.100.10")));
    assert!(!ah::source_matches("garbage", ip("10.0.0.1")));
    let kept = ah::strip_secret_headers(
        vec![
            ("X-Fork-Auth".into(), "jwt".into()),
            ("x-fork-auth".into(), "jwt".into()),
            ("Authorization".into(), "Bearer x".into()),
            ("X-Anchor-Id".into(), "i".into()),
        ],
        &HeaderNames::default(),
    );
    assert_eq!(kept, vec![("X-Anchor-Id".to_string(), "i".to_string())]);
}

/// Cross-repo contract: the stack's automatic 100 Trying on B goes out before C
/// is originated, so the router never sees C before B's 100.
#[tokio::test]
async fn c_is_originated_only_after_the_trying_window() {
    assert!(
        AnchorConfig::new(
            "sip:x",
            Arc::new(|id: &str| ah::c_headers(&HeaderNames::default(), id))
        )
        .c_after_trying
            > Duration::from_millis(200),
        "the default window covers rvoip's 200 ms Timer-100"
    );
    let mut rig = Rig::with_cfg(false, 64, |c| c.c_after_trying = Duration::from_millis(300));
    let t0 = std::time::Instant::now();
    let _call = rig.anchored("aid-100", vec![]).await;
    let at = rig.dialled.at.lock().unwrap().expect("C dialled");
    assert!(
        at.duration_since(t0) >= Duration::from_millis(300),
        "C originated {:?} after B arrived",
        at.duration_since(t0)
    );
}

/// A caller CANCEL inside the 100 Trying window: 487, C never dialled.
#[tokio::test]
async fn cancel_inside_the_trying_window_never_dials_c() {
    let mut rig = Rig::with_cfg(false, 64, |c| c.c_after_trying = Duration::from_secs(3));
    let b = rig.b_box.take().unwrap();
    let anchor = rig.anchor.clone();
    let task = tokio::spawn(async move { anchor.accept_b_leg(b, "aid-x".into(), vec![]).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (tx, _) = oneshot::channel::<()>();
    let _ = std::mem::replace(&mut rig._b_cancel, tx).send(());
    assert!(within(task).await.unwrap().is_err());
    assert_eq!(*rig.b_rejected.lock().unwrap(), Some(487));
    assert!(rig.dialled.calls.lock().unwrap().is_empty());
}

/// I1: a B still setting up C when shutdown starts gets 503 and C is cancelled; shutdown waits
/// for it.
#[tokio::test]
async fn shutdown_while_c_is_ringing_answers_b_503_and_cancels_c() {
    let mut rig = Rig::new(true, 64);
    let b = rig.b_box.take().unwrap();
    let anchor = rig.anchor.clone();
    let task = tokio::spawn(async move { anchor.accept_b_leg(b, "aid-s".into(), vec![]).await });
    wait_until("C dialled", || {
        !rig.dialled.calls.lock().unwrap().is_empty()
    })
    .await;
    within(rig.anchor.shutdown()).await;
    assert_eq!(*rig.b_rejected.lock().unwrap(), Some(503));
    assert!(rig.dialled.abandoned.load(Ordering::SeqCst), "C cancelled");
    assert!(task.is_finished(), "shutdown waited for the B leg in setup");
    assert!(!rig.b_accepted.load(Ordering::SeqCst));
}

/// I1: C answers at the moment shutdown starts: B gets 503 and the answered C gets BYE.
#[tokio::test]
async fn c_answered_as_shutdown_starts_is_hung_up_and_b_gets_503() {
    let mut rig = Rig::new(true, 64);
    let b = rig.b_box.take().unwrap();
    let anchor = rig.anchor.clone();
    let task = tokio::spawn(async move { anchor.accept_b_leg(b, "aid-s2".into(), vec![]).await });
    wait_until("C dialled", || {
        !rig.dialled.calls.lock().unwrap().is_empty()
    })
    .await;
    rig.answer_c(); // answered, and before the anchor task runs again shutdown has started
    within(rig.anchor.shutdown()).await;
    assert!(within(task).await.unwrap().is_err());
    assert_eq!(*rig.b_rejected.lock().unwrap(), Some(503));
    assert_eq!(
        rig.c.hangups.load(Ordering::SeqCst),
        1,
        "BYE on the answered C"
    );
    assert!(!rig.b_accepted.load(Ordering::SeqCst));
    assert!(rig.anchor.registry().is_empty());
}

/// I1: shutdown ends live anchored calls (BYE on both legs) and waits for the BYEs.
#[tokio::test]
async fn shutdown_ends_live_calls_and_waits_for_their_byes() {
    let mut rig = Rig::new(false, 64);
    let _call = rig.anchored("aid-l", vec![]).await;
    rig.c.hang_delay_ms.store(300, Ordering::SeqCst);
    let t0 = std::time::Instant::now();
    within(rig.anchor.shutdown()).await;
    assert!(
        t0.elapsed() >= Duration::from_millis(300),
        "waited for C's BYE"
    );
    assert_eq!(rig.b.hangups.load(Ordering::SeqCst), 1);
    assert_eq!(rig.c.hangups.load(Ordering::SeqCst), 1);
    assert!(rig.anchor.registry().is_empty());
}

/// M2: once a call is ending it is neither live nor registered, even while a BYE is still in
/// retransmission (a vanished peer: ~32 s).
#[tokio::test]
async fn ending_call_is_not_live_while_its_bye_is_in_flight() {
    let mut rig = Rig::new(false, 64);
    let _call = rig.anchored("aid-m2", vec![]).await;
    let r = rig.anchor.registry().get("aid-m2").unwrap();
    assert!(r.is_live());
    rig.c.hang_delay_ms.store(1_500, Ordering::SeqCst);
    rig.b.bye();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!r.is_live(), "an ending call is not live");
    assert!(
        rig.anchor.registry().get("aid-m2").is_none(),
        "an ending call is unregistered (no attach, not `up` in the Calls API)"
    );
    assert!(!r.is_ended(), "C's BYE still in flight");
    wait_until("ended", || r.is_ended()).await;
}

/// The next-hop URI is logged without userinfo, parameters or headers.
#[test]
fn next_hop_uri_logged_without_userinfo() {
    use media_engine::anchor::sip_uri_for_log as f;
    assert_eq!(f("sip:198.51.100.10:5060"), "sip:198.51.100.10:5060");
    assert_eq!(
        f("sip:user:secret@router.example.com:5070"),
        "sip:router.example.com:5070"
    );
    assert_eq!(f("<sips:u@h;transport=tls?X-A=b>"), "sips:h");
    assert_eq!(f("sip:a@b@host"), "sip:host");
    assert_eq!(f("http://h"), "<invalid sip uri>");
    assert_eq!(f("sip:u@"), "<invalid sip uri>");
    assert!(!f("sip:user:secret@h").contains("secret"));
}
