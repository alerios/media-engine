//! `Engine::handle`'s anchor branch with fake legs: trust, role classification and the drain.

use engine_calls::service::{Config, Direction, EndReason, NewCall};
use engine_common::health::Metrics;
use media_engine::anchor::{Anchor, AnchorConfig, BLeg, COriginator, LegParts};
use media_engine::anchor_headers::{self as ah, HeaderNames, TrustedSources as Trust};
use media_engine::bridge::{AudioIn, AudioOut, BoxFuture, CallMediaIo};
use media_engine::engine::{
    Accepted, Activity, CallSource, Engine, Hangup, Incoming, MediaProbe, MediaWatch,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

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

/// A fake leg; `hangups` counts our BYEs, which also end the leg like a real one.
struct Leg {
    hangups: AtomicUsize,
    /// Our BYE takes this long (a slow or vanished peer).
    hang_delay_ms: std::sync::atomic::AtomicU64,
    end: Mutex<Option<oneshot::Sender<EndReason>>>,
    _keep: mpsc::Sender<Vec<i16>>,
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
            if let Some(t) = self.0.end.lock().unwrap().take() {
                let _ = t.send(EndReason::RemoteBye);
            }
        })
    }
}
fn leg() -> (Arc<Leg>, LegParts) {
    let (tx, rx) = mpsc::channel(8);
    let (_d, dtmf) = mpsc::channel(1);
    let (end_tx, end_rx) = oneshot::channel();
    let (_r, reinvites) = mpsc::channel(1);
    let l = Arc::new(Leg {
        hangups: AtomicUsize::new(0),
        hang_delay_ms: std::sync::atomic::AtomicU64::new(0),
        end: Mutex::new(Some(end_tx)),
        _keep: tx,
    });
    let parts = LegParts {
        io: CallMediaIo {
            audio_in: Box::new(In(rx)),
            audio_out: Box::new(Out),
            dtmf,
        },
        ended: end_rx,
        hangup: Box::new(Hang(l.clone())),
        media: Box::new(Probe),
        reinvites,
        dtmf_out: None,
    };
    (l, parts)
}

#[derive(Default)]
struct FakeC(Mutex<Option<LegParts>>, Mutex<Vec<(String, String)>>);
impl COriginator for FakeC {
    fn originate(
        &self,
        _: &str,
        headers: Vec<(String, String)>,
    ) -> BoxFuture<'_, anyhow::Result<LegParts>> {
        *self.1.lock().unwrap() = headers;
        let p = self.0.lock().unwrap().take();
        Box::pin(async move { p.ok_or_else(|| anyhow::anyhow!("C already used")) })
    }
}

struct BFake {
    parts: Mutex<Option<LegParts>>,
    _cancel: oneshot::Sender<()>,
    cancel_rx: Mutex<Option<oneshot::Receiver<()>>>,
}
impl BLeg for BFake {
    fn cancelled(&self) -> oneshot::Receiver<()> {
        self.cancel_rx.lock().unwrap().take().unwrap()
    }
    fn accept(self: Box<Self>) -> BoxFuture<'static, anyhow::Result<LegParts>> {
        Box::pin(async move { Ok(self.parts.lock().unwrap().take().unwrap()) })
    }
    fn reject(self: Box<Self>, _: u16) {}
}

struct Inc {
    info: NewCall,
    rejected: Arc<Mutex<Option<u16>>>,
    b: Mutex<Option<LegParts>>,
    cancel: Mutex<Option<oneshot::Receiver<()>>>,
    _cancel_tx: oneshot::Sender<()>,
}
impl Incoming for Inc {
    fn info(&self) -> NewCall {
        self.info.clone()
    }
    fn cancelled(&self) -> oneshot::Receiver<()> {
        self.cancel
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| oneshot::channel().1)
    }
    fn accept(self: Box<Self>) -> BoxFuture<'static, anyhow::Result<Accepted>> {
        Box::pin(async { Err(anyhow::anyhow!("not used")) })
    }
    fn reject(self: Box<Self>, code: u16) {
        *self.rejected.lock().unwrap() = Some(code);
    }
    fn anchor_b(self: Box<Self>) -> Option<Box<dyn BLeg>> {
        let parts = self.b.lock().unwrap().take()?;
        let (tx, rx) = oneshot::channel();
        Some(Box::new(BFake {
            parts: Mutex::new(Some(parts)),
            _cancel: tx,
            cancel_rx: Mutex::new(Some(rx)),
        }))
    }
}

struct Source(tokio::sync::Mutex<mpsc::UnboundedReceiver<Box<dyn Incoming>>>);
impl CallSource for Source {
    fn next_call(&self) -> BoxFuture<'_, Option<Box<dyn Incoming>>> {
        Box::pin(async move { self.0.lock().await.recv().await })
    }
}

struct Env {
    engine: Engine,
    metrics: Arc<Metrics>,
    anchor: Anchor,
    invites: mpsc::UnboundedSender<Box<dyn Incoming>>,
    c: Arc<Leg>,
    b: Arc<Leg>,
    b_parts: Mutex<Option<LegParts>>,
    c_orig: Arc<FakeC>,
}

struct Sent {
    rejected: Arc<Mutex<Option<u16>>>,
}

impl Env {
    async fn new(trust: Vec<&str>) -> Env {
        Self::with_names(trust, HeaderNames::default()).await
    }

    async fn with_names(trust: Vec<&str>, names: HeaderNames) -> Env {
        let names = Arc::new(names);
        let metrics = Arc::new(Metrics::default());
        let (c, c_parts) = leg();
        let (b, b_parts) = leg();
        let mut acfg = AnchorConfig::new(
            "sip:router.example:5060",
            Arc::new({
                let names = names.clone();
                move |id: &str| ah::c_headers(&names, id)
            }),
        );
        acfg.media_watch = None;
        let c_orig = Arc::new(FakeC(Mutex::new(Some(c_parts)), Mutex::default()));
        let anchor = Anchor::new(acfg, c_orig.clone(), metrics.clone());
        let engine = Engine::new(Config::default(), metrics.clone())
            .with_media_watch(MediaWatch::from_secs(0))
            .with_header_names(names)
            .with_anchor(
                anchor.clone(),
                Trust(trust.into_iter().map(String::from).collect()),
            );
        let (invites, rx) = mpsc::unbounded_channel();
        let src = Arc::new(Source(tokio::sync::Mutex::new(rx)));
        let e2 = engine.clone();
        tokio::spawn(async move { e2.run(src).await });
        Env {
            engine,
            metrics,
            anchor,
            invites,
            c,
            b,
            b_parts: Mutex::new(Some(b_parts)),
            c_orig,
        }
    }

    fn invite(&self, source: &str, headers: &[(&str, &str)]) -> Sent {
        let rejected = Arc::new(Mutex::new(None));
        let (ctx, crx) = oneshot::channel();
        let inc = Inc {
            info: NewCall {
                call_id: "c1".into(),
                from: "<sip:a@example.com>".into(),
                to: "<sip:b@example.com>".into(),
                request_uri: String::new(),
                headers: headers
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
                source: source.parse().unwrap(),
                direction: Direction::Inbound,
                route_key: None,
            },
            rejected: rejected.clone(),
            b: Mutex::new(self.b_parts.lock().unwrap().take()),
            cancel: Mutex::new(Some(crx)),
            _cancel_tx: ctx,
        };
        self.invites.send(Box::new(inc)).ok().unwrap();
        Sent { rejected }
    }

    fn counter(&self, n: &'static str) -> u64 {
        self.metrics
            .counters
            .get(n)
            .map_or(0, |c| c.load(Ordering::Relaxed))
    }
}

impl Sent {
    async fn code(&self) -> Option<u16> {
        for _ in 0..100 {
            if let Some(c) = *self.rejected.lock().unwrap() {
                return Some(c);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        None
    }
}

const ANCHOR_HDRS: [(&str, &str); 2] = [("X-Anchor-Id", "aid-1"), ("X-Fork-Allow", "[]")];

#[tokio::test]
async fn untrusted_source_is_refused_403_and_counted() {
    let env = Env::new(vec!["198.51.100.0/24"]).await;
    let s = env.invite("192.0.2.10:5060", &ANCHOR_HDRS);
    assert_eq!(s.code().await, Some(403));
    assert_eq!(env.counter("anchor_untrusted_total"), 1);
    assert_eq!(env.counter("anchor_calls_total"), 0);
    assert!(env.anchor.registry().is_empty());
}

#[tokio::test]
async fn trusted_source_is_anchored() {
    let env = Env::new(vec!["198.51.100.0/24"]).await;
    let s = env.invite("198.51.100.10:5060", &ANCHOR_HDRS);
    wait_until("anchored", || env.anchor.registry().get("aid-1").is_some()).await;
    assert_eq!(*s.rejected.lock().unwrap(), None);
    assert_eq!(env.counter("anchor_untrusted_total"), 0);
}

#[tokio::test]
async fn empty_trust_list_fails_closed() {
    let env = Env::new(vec![]).await;
    let s = env.invite("127.0.0.1:5060", &ANCHOR_HDRS);
    assert_eq!(s.code().await, Some(403));
    assert_eq!(env.counter("anchor_untrusted_total"), 1);
    assert!(!Trust::default().allows("127.0.0.1".parse().unwrap()));
}

#[tokio::test]
async fn invalid_anchor_and_fork_dial_in_get_their_codes() {
    let env = Env::new(vec!["127.0.0.1"]).await;
    // fork-allow without an anchor id
    let s = env.invite("127.0.0.1:5060", &[("X-Fork-Allow", "[]")]);
    assert_eq!(s.code().await, Some(400));
    // fork dial-in on an engine without a fork front door: refused 404, never routed
    let env = Env::new(vec!["127.0.0.1"]).await;
    let s = env.invite("127.0.0.1:5060", &[("X-Fork-Auth", "jwt")]);
    assert_eq!(s.code().await, Some(404));
    assert!(env.anchor.registry().is_empty());
}

#[tokio::test]
async fn shutdown_hangs_up_anchored_calls_and_refuses_new_anchors() {
    let env = Env::new(vec!["127.0.0.1"]).await;
    let _s = env.invite("127.0.0.1:5060", &ANCHOR_HDRS);
    wait_until("anchored", || env.anchor.registry().get("aid-1").is_some()).await;
    env.engine.shutdown(Duration::from_secs(3)).await;
    assert_eq!(env.b.hangups.load(Ordering::SeqCst), 1, "BYE on B");
    assert_eq!(env.c.hangups.load(Ordering::SeqCst), 1, "BYE on C");
    assert!(env.anchor.registry().is_empty());
    // a new anchor B INVITE while draining gets 503
    let s = env.invite(
        "127.0.0.1:5060",
        &[("X-Anchor-Id", "aid-2"), ("X-Fork-Allow", "[]")],
    );
    assert_eq!(s.code().await, Some(503));
}

/// I1: the hosted drain and the anchor drain run together inside ONE wait: while an anchored
/// call's BYE is still in flight, a new hosted INVITE already gets 503.
#[tokio::test]
async fn shutdown_refuses_hosted_invites_at_once_and_drains_within_one_wait() {
    let env = Env::new(vec!["127.0.0.1"]).await;
    let _s = env.invite("127.0.0.1:5060", &ANCHOR_HDRS);
    wait_until("anchored", || {
        env.anchor
            .registry()
            .get("aid-1")
            .is_some_and(|c| c.is_live())
    })
    .await;
    env.b.hang_delay_ms.store(1_500, Ordering::SeqCst);
    let engine = env.engine.clone();
    let t0 = std::time::Instant::now();
    let drain = tokio::spawn(async move { engine.shutdown(Duration::from_secs(3)).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let hosted = env.invite("192.0.2.20:5060", &[]);
    let code = hosted.code().await;
    assert_eq!(code, Some(503), "hosted INVITE during the drain");
    assert!(
        t0.elapsed() < Duration::from_millis(1_000),
        "503 came {:?} after shutdown started (not after the anchor drain)",
        t0.elapsed()
    );
    within(drain).await.unwrap();
    assert!(t0.elapsed() < Duration::from_secs(3), "one wait, not two");
    assert_eq!(env.b.hangups.load(Ordering::SeqCst), 1);
    assert_eq!(env.c.hangups.load(Ordering::SeqCst), 1);
}

async fn within<F: std::future::Future>(f: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(5), f)
        .await
        .expect("timed out")
}

/// Custom header names (as `HeaderNames::from_env` would produce) reach the engine: a B leg
/// carrying them is anchored, and the outbound C leg carries the custom anchor-id and return names.
#[tokio::test]
async fn header_names_from_env_reach_engine() {
    let vars = [
        ("SIP_HDR_ANCHOR_ID", "X-Acme-Call"),
        ("SIP_HDR_ANCHOR_RETURN", "X-Acme-Return"),
        ("SIP_HDR_FORK_ALLOW", "X-Acme-Allow"),
    ];
    let names = HeaderNames::from_lookup(|k| {
        vars.iter()
            .find(|(n, _)| *n == k)
            .map(|(_, v)| v.to_string())
    })
    .unwrap();
    let env = Env::with_names(vec!["127.0.0.1"], names).await;
    let s = env.invite(
        "127.0.0.1:5060",
        &[("X-Acme-Call", "acme-1"), ("X-Acme-Allow", "[]")],
    );
    wait_until("anchored", || env.anchor.registry().get("acme-1").is_some()).await;
    assert_eq!(*s.rejected.lock().unwrap(), None);
    let c = env.c_orig.1.lock().unwrap().clone();
    let h = |n: &str| ah::header(&c, n).map(str::to_string);
    assert_eq!(h("X-Acme-Call").as_deref(), Some("acme-1"), "{c:?}");
    assert_eq!(h("X-Acme-Return").as_deref(), Some("acme-1"), "{c:?}");
    assert!(
        h("X-Anchor-Id").is_none() && h("X-Anchor-Return").is_none(),
        "{c:?}"
    );
}
