//! Fakes shared by the fork and Calls API tests: an anchored call over in-memory legs B and
//! C (the anchor, relay and taps are the real code) and a fake fork dial-in INVITE.
#![allow(dead_code)]

use media_engine::anchor::{
    Anchor, AnchorConfig, AnchoredCall, BLeg, COriginator, ForkEntry, LegParts, ReinviteSignal,
    Streams,
};
use media_engine::anchor_headers::{self as ah, HeaderNames};
use media_engine::bridge::{AudioIn, AudioOut, BoxFuture, CallMediaIo};
use media_engine::engine::{Activity, Hangup, MediaProbe};
use media_engine::fork_token::{self, Hs256Verifier};
use media_engine::forks::{ForkDoor, ForkInvite, ForkMedia, RateLimiter};
use engine_calls::service::EndReason;
use engine_common::health::Metrics;
use rvoip_sip::{OfferedStream, StreamAnswer, StreamDirection};
use serde_json::json;
use std::net::IpAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, oneshot};

pub const KEY: &[u8] = b"test-fork-key-not-a-secret";
pub const ANCHOR_ID: &str = "anchor-obs-1";
pub const FORK_SOURCE: &str = "198.51.100.50";

pub async fn within<F: std::future::Future>(f: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(5), f)
        .await
        .expect("timed out")
}

pub async fn wait_until(what: &str, mut f: impl FnMut() -> bool) {
    for _ in 0..250 {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("condition not met: {what}");
}

pub fn now_s() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

static JTI: AtomicUsize = AtomicUsize::new(0);

/// A valid token for `anchor_id`/`fork_id`, fresh `jti`.
pub fn token(anchor_id: &str, fork_id: &str) -> String {
    let iat = now_s();
    token_with(json!({
        "anchor_id": anchor_id, "fork_id": fork_id, "scope": "recvonly", "tenant": "t1",
        "iat": iat, "exp": iat + 60,
        "jti": format!("jti-{}", JTI.fetch_add(1, Ordering::SeqCst)),
    }))
}

pub fn token_with(claims: serde_json::Value) -> String {
    fork_token::sign(&claims, KEY)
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

/// The test's handle on one fake call leg.
pub struct Leg {
    pub send: mpsc::Sender<Vec<i16>>,
    pub got: tokio::sync::Mutex<mpsc::UnboundedReceiver<Vec<i16>>>,
    pub hangups: AtomicUsize,
    /// Our BYE on this leg takes this long (a slow or vanished peer).
    pub hang_delay_ms: std::sync::atomic::AtomicU64,
    end: Mutex<Option<oneshot::Sender<EndReason>>>,
    pub reinvite: mpsc::Sender<ReinviteSignal>,
}

impl Leg {
    fn new() -> (Arc<Leg>, LegParts) {
        let (send, rx) = mpsc::channel(4096);
        let (out_tx, got) = mpsc::unbounded_channel();
        let (_dtmf_tx, dtmf) = mpsc::channel(8);
        let (end_tx, end_rx) = oneshot::channel();
        let (rtx, rrx) = mpsc::channel(8);
        let leg = Arc::new(Leg {
            send,
            got: tokio::sync::Mutex::new(got),
            hangups: AtomicUsize::new(0),
            hang_delay_ms: std::sync::atomic::AtomicU64::new(0),
            end: Mutex::new(Some(end_tx)),
            reinvite: rtx,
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
            dtmf_out: None,
        };
        (leg, parts)
    }
    pub fn bye(&self) {
        if let Some(t) = self.end.lock().unwrap().take() {
            let _ = t.send(EndReason::RemoteBye);
        }
    }
    /// Drain what the engine sent to this leg so far.
    pub async fn drain(&self) -> Vec<Vec<i16>> {
        let mut g = self.got.lock().await;
        let mut v = vec![];
        while let Ok(f) = g.try_recv() {
            v.push(f);
        }
        v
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
struct Probe;
impl MediaProbe for Probe {
    fn activity(&self) -> BoxFuture<'_, Option<Activity>> {
        Box::pin(async { None })
    }
}

struct FakeB {
    parts: Mutex<Option<LegParts>>,
    gate: Mutex<Option<oneshot::Receiver<()>>>,
    _cancel: oneshot::Sender<()>,
    cancel: Mutex<Option<oneshot::Receiver<()>>>,
}
impl BLeg for FakeB {
    fn cancelled(&self) -> oneshot::Receiver<()> {
        self.cancel.lock().unwrap().take().unwrap()
    }
    fn accept(self: Box<Self>) -> BoxFuture<'static, anyhow::Result<LegParts>> {
        Box::pin(async move {
            let gate = self.gate.lock().unwrap().take();
            if let Some(g) = gate {
                let _ = g.await;
            }
            Ok(self.parts.lock().unwrap().take().unwrap())
        })
    }
    fn reject(self: Box<Self>, _: u16) {}
    fn call_id(&self) -> Option<String> {
        Some("b-call-id-1".into())
    }
}

struct FakeC(Mutex<Option<LegParts>>);
impl COriginator for FakeC {
    fn originate(
        &self,
        _: &str,
        _: Vec<(String, String)>,
    ) -> BoxFuture<'_, anyhow::Result<LegParts>> {
        let p = self.0.lock().unwrap().take();
        Box::pin(async move { p.ok_or_else(|| anyhow::anyhow!("C used")) })
    }
}

pub fn allowlist() -> Vec<ForkEntry> {
    vec![ForkEntry {
        id: "rec1".into(),
        kind: "recorder".into(),
        streams: Streams::Dual,
        expected_source: "198.51.100.0/24".into(),
    }]
}

/// One anchored call (live once `answer_b` fired, immediately when not gated) and the door.
pub struct Rig {
    pub metrics: Arc<Metrics>,
    pub anchor: Anchor,
    pub door: Arc<ForkDoor>,
    pub b: Arc<Leg>,
    pub c: Arc<Leg>,
    pub answer_b: Option<oneshot::Sender<()>>,
    pub call: Option<tokio::task::JoinHandle<AnchoredCall>>,
}

impl Rig {
    pub async fn new() -> Rig {
        Self::build(false, 64, RateLimiter::default()).await
    }

    pub async fn build(gated_b: bool, tap_capacity: usize, rate: RateLimiter) -> Rig {
        let metrics = Arc::new(Metrics::default());
        let (b, b_parts) = Leg::new();
        let (c, c_parts) = Leg::new();
        let mut acfg = AnchorConfig::new(
            "sip:next-hop.test:5060",
            Arc::new(|id: &str| ah::c_headers(&HeaderNames::default(), id)),
        );
        acfg.media_watch = None;
        acfg.tap_capacity = tap_capacity;
        let anchor = Anchor::new(
            acfg,
            Arc::new(FakeC(Mutex::new(Some(c_parts)))),
            metrics.clone(),
        );
        let door = Arc::new(
            ForkDoor::new(
                Arc::new(Hs256Verifier::new(KEY)),
                anchor.registry().clone(),
                metrics.clone(),
                Arc::new(HeaderNames::default()),
            )
            .with_rate(rate),
        );
        let (gate_tx, gate_rx) = oneshot::channel();
        let (ctx, crx) = oneshot::channel();
        let fb = FakeB {
            parts: Mutex::new(Some(b_parts)),
            gate: Mutex::new(gated_b.then_some(gate_rx)),
            _cancel: ctx,
            cancel: Mutex::new(Some(crx)),
        };
        let a2 = anchor.clone();
        let call = tokio::spawn(async move {
            a2.accept_b_leg(Box::new(fb), ANCHOR_ID.into(), allowlist())
                .await
                .expect("anchored")
        });
        let mut rig = Rig {
            metrics,
            anchor,
            door,
            b,
            c,
            answer_b: gated_b.then_some(gate_tx),
            call: Some(call),
        };
        if gated_b {
            wait_until("registered", || {
                rig.anchor.registry().get(ANCHOR_ID).is_some()
            })
            .await;
        } else {
            let call = within(rig.call.take().unwrap()).await.unwrap();
            // Keep the event receiver alive for the call's life.
            std::mem::forget(call);
            assert!(rig.anchor.registry().get(ANCHOR_ID).unwrap().is_live());
        }
        rig
    }

    pub fn counter(&self, n: &str) -> u64 {
        self.metrics
            .counters
            .get(n)
            .map_or(0, |c| c.load(Ordering::Relaxed))
    }
}

/// A fake dial-in INVITE. `got[i]` receives what the engine sent on answered stream `i`.
pub struct Invite {
    pub headers: Vec<(String, String)>,
    pub source: IpAddr,
    pub offer: Vec<OfferedStream>,
    pub out: Arc<InviteOutcome>,
    /// Sink capacity per stream (a full sink refuses frames, like rvoip's send queue).
    pub sink_capacity: usize,
}

#[derive(Default)]
pub struct InviteOutcome {
    pub rejected: Mutex<Option<u16>>,
    pub answers: Mutex<Option<Vec<StreamAnswer>>>,
    pub got: Mutex<Vec<mpsc::Receiver<Vec<i16>>>>,
    pub hangups: AtomicUsize,
    /// Our BYE to the fork target never completes (a vanished fork target: BYE retransmissions).
    pub bye_hangs: std::sync::atomic::AtomicBool,
    /// Our BYE to the fork target takes this long to complete.
    pub bye_delay_ms: std::sync::atomic::AtomicU64,
    /// Our BYE to the fork target completed.
    pub bye_done: std::sync::atomic::AtomicBool,
    /// Fire to make the fork target send BYE.
    pub bye: Mutex<Option<oneshot::Sender<()>>>,
}

pub fn recvonly(index: usize, label: &str) -> OfferedStream {
    OfferedStream {
        index,
        label: Some(label.into()),
        direction: StreamDirection::RecvOnly,
        codecs: vec![0, 8],
    }
}

impl Invite {
    /// A dial-in that passes every check (valid token, two recvonly m-lines, allowlisted).
    pub fn good() -> Invite {
        Invite::with_token(&token(ANCHOR_ID, "rec1"))
    }

    pub fn with_token(tok: &str) -> Invite {
        Invite {
            headers: vec![
                ("X-Fork-Auth".into(), tok.into()),
                ("X-Anchor-Id".into(), ANCHOR_ID.into()),
                ("X-Fork-Id".into(), "rec1".into()),
                ("X-Fork-Type".into(), "recorder".into()),
                ("X-Fork-Streams".into(), "dual".into()),
            ],
            source: FORK_SOURCE.parse().unwrap(),
            offer: vec![recvonly(0, "caller"), recvonly(1, "handler")],
            out: Arc::new(InviteOutcome::default()),
            sink_capacity: 4096,
        }
    }

    pub fn set_header(mut self, k: &str, v: &str) -> Invite {
        self.headers.retain(|(n, _)| !n.eq_ignore_ascii_case(k));
        self.headers.push((k.into(), v.into()));
        self
    }
}

struct Sink(mpsc::Sender<Vec<i16>>);
impl AudioOut for Sink {
    fn try_send(&mut self, pcm: Vec<i16>) -> bool {
        self.0.try_send(pcm).is_ok()
    }
}

struct ForkHang(Arc<InviteOutcome>);
impl Hangup for ForkHang {
    fn hangup(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.0.hangups.fetch_add(1, Ordering::SeqCst);
            if self.0.bye_hangs.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            let d = self.0.bye_delay_ms.load(Ordering::SeqCst);
            if d > 0 {
                tokio::time::sleep(Duration::from_millis(d)).await;
            }
            self.0.bye_done.store(true, Ordering::SeqCst);
        })
    }
}

impl ForkInvite for Invite {
    fn headers(&self) -> &[(String, String)] {
        &self.headers
    }
    fn source(&self) -> IpAddr {
        self.source
    }
    fn offered_streams(&self) -> Vec<OfferedStream> {
        self.offer.clone()
    }
    fn accept_streams(
        self: Box<Self>,
        answers: Vec<StreamAnswer>,
    ) -> BoxFuture<'static, anyhow::Result<ForkMedia>> {
        Box::pin(async move {
            let mut outs: Vec<Box<dyn AudioOut>> = vec![];
            let mut got = vec![];
            for _ in &answers {
                let (tx, rx) = mpsc::channel(self.sink_capacity);
                outs.push(Box::new(Sink(tx)));
                got.push(rx);
            }
            *self.out.answers.lock().unwrap() = Some(answers);
            *self.out.got.lock().unwrap() = got;
            let (bye_tx, bye_rx) = oneshot::channel::<()>();
            *self.out.bye.lock().unwrap() = Some(bye_tx);
            Ok(ForkMedia {
                outs,
                ended: Box::pin(async move {
                    let _ = bye_rx.await;
                }),
                hangup: Box::new(ForkHang(self.out.clone())),
            })
        })
    }
    fn reject(self: Box<Self>, code: u16) {
        *self.out.rejected.lock().unwrap() = Some(code);
    }
}

/// Feed `n` frames of value `v` into a leg, paced `every` apart (zero = as fast as possible).
pub async fn feed(leg: &Leg, v: i16, n: usize, every: Duration) {
    for _ in 0..n {
        leg.send.send(vec![v; 160]).await.unwrap();
        if !every.is_zero() {
            tokio::time::sleep(every).await;
        } else {
            tokio::task::yield_now().await;
        }
    }
}
