//! The anchor: one call, two participants, bridged inside media-engine.
//!
//! The engine answers an inbound leg **B**, originates an outbound leg **C**, and relays the
//! decoded PCM between them in its own code. B is answered only after C is answered (so the far
//! side of B hears ringback/early media only as the far side of C allows). The relay can be
//! *tapped* (media forks, recorders, the Calls API): [`AnchorTaps::subscribe`] hands out bounded,
//! drop-oldest broadcast receivers that can never block the relay.
//!
//! This module has no protocol-specific knowledge: which headers go on C, which INVITE is a B leg
//! and who may observe is decided by an adapter (see [`crate::anchor_headers`]). The SIP stack sits behind
//! [`BLeg`] and [`COriginator`] so tests drive it with in-memory legs.
//!
//! **Re-INVITEs on C.** The far side of C may re-INVITE (a handover: new media and headers). The
//! SIP stack reports them as [`ReinviteSignal`]s on [`LegParts::reinvites`]; the relay turns each
//! into [`AnchorEvent::CLegReinvite`] and keeps relaying, so audio resumes as soon as the stack
//! has re-pointed C's media. Neither A nor B is ever re-INVITEd.
//!
//! **Setup order.** B's 100 Trying comes from the SIP stack's INVITE server transaction
//! (rvoip Timer-100, 200 ms after the INVITE arrived). C is originated only after
//! [`AnchorConfig::c_after_trying`], which makes the far side seeing B's 100 before C likely, not
//! guaranteed (under load the two timers slip together, and rvoip has no API to send a plain 100).
//! A refused or failed C fails B at once (502); an unanswered C after [`AnchorConfig::c_timeout`] (504).
//!
//! **Shutdown.** [`Anchor::shutdown`] refuses new B legs (503), answers a B that is still setting
//! up C with 503 (C is cancelled, or hung up if it was just answered), ends every live call (BYE
//! on B and C) and waits for all of it, including the CANCELs of abandoned C legs.

use crate::bridge::{AudioOut, BoxFuture, CallMediaIo};
use crate::engine::{Activity, Hangup, MediaProbe, MediaWatch};
use anyhow::{Result, anyhow};
use engine_common::health::Metrics;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};
use tokio_util::task::TaskTracker;

/// One 8 kHz mono 20 ms PCM frame, shared between the relay and its tap subscribers.
pub type Frame = Arc<Vec<i16>>;

/// How many streams a fork wants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Streams {
    /// Caller and handler separately.
    Dual,
    /// Both mixed into one stream.
    Mono,
}

/// One entry of a call's fork allowlist: who may attach, from where. Never a dial list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForkEntry {
    pub id: String,
    pub kind: String,
    pub streams: Streams,
    /// An IP address or CIDR the fork target must attach from.
    pub expected_source: String,
}

/// A re-INVITE the far side of C sent mid-call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReinviteSignal {
    /// The re-INVITE's headers (name, value) as received.
    pub headers: Vec<(String, String)>,
    /// The SDP offer, or `None` for a late-offer re-INVITE (the answer-bearing SDP is then in the ACK).
    pub remote_sdp: Option<String>,
}

#[derive(Debug)]
pub enum AnchorEvent {
    /// The far side of C re-INVITEd (e.g. a handler handover).
    CLegReinvite(ReinviteSignal),
    /// The anchored call ended; both legs are down.
    Ended { by: Side },
}

/// Which side ended an anchored call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    B,
    C,
    /// Torn down by us (shutdown, `AnchoredCallRef::end`).
    Local,
    /// The caller's RTP stopped.
    Idle,
}

/// Sends a DTMF digit on a leg.
pub trait DtmfSink: Send + Sync {
    fn send(&self, digit: char) -> BoxFuture<'_, ()>;
}

/// An answered leg, ready to be relayed.
pub struct LegParts {
    pub io: CallMediaIo,
    /// Fires when the leg ended on the SIP side (BYE, failure); a dropped sender counts too.
    pub ended: oneshot::Receiver<engine_calls::service::EndReason>,
    pub hangup: Box<dyn Hangup>,
    pub media: Box<dyn MediaProbe>,
    /// Re-INVITEs the far side sends on this leg.
    pub reinvites: mpsc::Receiver<ReinviteSignal>,
    /// Where the other leg's DTMF digits go.
    pub dtmf_out: Option<Box<dyn DtmfSink>>,
}

/// The inbound leg B, not yet answered.
pub trait BLeg: Send {
    /// Fires if the caller cancels before B is answered.
    fn cancelled(&self) -> oneshot::Receiver<()>;
    fn accept(self: Box<Self>) -> BoxFuture<'static, Result<LegParts>>;
    fn reject(self: Box<Self>, code: u16);
    /// The leg's SIP Call-ID, if known (shown by the Calls API).
    fn call_id(&self) -> Option<String> {
        None
    }
}

/// Originates the outbound leg C. Resolves when C is answered. Dropping the future abandons
/// the attempt (the implementation must cancel the outgoing call).
pub trait COriginator: Send + Sync + 'static {
    fn originate(
        &self,
        target: &str,
        headers: Vec<(String, String)>,
    ) -> BoxFuture<'_, Result<LegParts>>;

    /// Wait for the stack's work on abandoned attempts (the CANCELs of dropped `originate`
    /// futures). Called at shutdown, after every anchored call is down.
    fn drain(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

pub type CHeaders = Arc<dyn Fn(&str) -> Vec<(String, String)> + Send + Sync>;

#[derive(Clone)]
pub struct AnchorConfig {
    /// SIP URI C is sent to.
    pub c_target: String,
    /// Headers for C of anchored call `anchor_id`.
    pub c_headers: CHeaders,
    /// Give up on C after this long (B is then rejected).
    pub c_timeout: Duration,
    /// Wait this long after B arrived before originating C, so that B's automatic 100 Trying
    /// (rvoip Timer-100: 200 ms) is on the wire before C. 0 disables the wait.
    pub c_after_trying: Duration,
    /// Per-subscriber backlog of a tap before the oldest frames are dropped.
    pub tap_capacity: usize,
    /// Hang up an anchored call whose caller RTP stopped (outside hold).
    pub media_watch: Option<MediaWatch>,
}

/// A SIP URI for logs: scheme, host and port only. Userinfo (`user:password@`), parameters and
/// headers are dropped, so a credential in `ANCHOR_NEXT_HOP_URI` is never logged.
pub fn sip_uri_for_log(uri: &str) -> String {
    let u = uri.trim().trim_start_matches('<');
    let (scheme, rest) = match u.split_once(':') {
        Some((s, r)) if s.eq_ignore_ascii_case("sip") || s.eq_ignore_ascii_case("sips") => (s, r),
        _ => return "<invalid sip uri>".into(),
    };
    let rest = rest.split(['>', ';', '?']).next().unwrap_or("");
    let host_port = rest.rsplit('@').next().unwrap_or("");
    if host_port.is_empty() {
        return "<invalid sip uri>".into();
    }
    format!("{scheme}:{host_port}")
}

impl AnchorConfig {
    pub fn new(c_target: &str, c_headers: CHeaders) -> AnchorConfig {
        AnchorConfig {
            c_target: c_target.to_string(),
            c_headers,
            c_timeout: Duration::from_secs(10),
            c_after_trying: Duration::from_millis(250),
            tap_capacity: 64,
            media_watch: MediaWatch::from_secs(crate::voip::DEFAULT_RTP_TIMEOUT),
        }
    }
}

/// Subscription point for the relay's audio. Cheap to clone.
#[derive(Clone)]
pub struct AnchorTaps {
    from_caller: broadcast::Sender<Frame>,
    to_caller: broadcast::Sender<Frame>,
}

impl AnchorTaps {
    fn new(capacity: usize) -> AnchorTaps {
        AnchorTaps {
            from_caller: broadcast::channel(capacity.max(1)).0,
            to_caller: broadcast::channel(capacity.max(1)).0,
        }
    }

    /// `(frames from the caller (B), frames to the caller (from C))`. Bounded: a subscriber that
    /// falls behind gets `RecvError::Lagged(n)` and then the newest frames; the relay never waits.
    pub fn subscribe(&self) -> (broadcast::Receiver<Frame>, broadcast::Receiver<Frame>) {
        (self.from_caller.subscribe(), self.to_caller.subscribe())
    }
}

/// What the registry keeps of a live anchored call (for forks and the Calls API).
#[derive(Clone)]
pub struct AnchoredCallRef {
    pub anchor_id: String,
    pub forks: Arc<Vec<ForkEntry>>,
    pub taps: AnchorTaps,
    /// SIP Call-ID of leg B, if the stack reported one.
    pub b_call_id: Option<String>,
    started: std::time::Instant,
    started_at: std::time::SystemTime,
    /// Set once B is answered (C already is): both legs up, the relay running.
    live: Arc<std::sync::atomic::AtomicBool>,
    /// The latest re-INVITE the far side of C sent (see [`AnchorEvent::CLegReinvite`]).
    last_reinvite: Arc<Mutex<Option<ReinviteSignal>>>,
    stop: CancellationToken,
    /// Set by the first [`AnchoredCallRef::end_once`].
    end_requested: Arc<std::sync::atomic::AtomicBool>,
    /// Cancelled when the relay stops, before the legs' BYEs (which a vanished peer can keep in
    /// retransmission for ~32 s).
    ending: CancellationToken,
    ended: CancellationToken,
}

impl AnchoredCallRef {
    /// The latest re-INVITE the far side of C sent, if any.
    pub fn last_reinvite(&self) -> Option<ReinviteSignal> {
        self.last_reinvite
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }
    /// Resolves as soon as the call is ending (the relay stopped; BYEs may still be in flight).
    pub fn ending(&self) -> WaitForCancellationFutureOwned {
        self.ending.clone().cancelled_owned()
    }
    /// Resolves when the call is over (both legs down).
    pub fn ended(&self) -> WaitForCancellationFutureOwned {
        self.ended.clone().cancelled_owned()
    }
    pub fn is_ended(&self) -> bool {
        self.ended.is_cancelled()
    }
    /// Tear the call down (hangs up both legs).
    pub fn end(&self) {
        self.stop.cancel();
    }
    /// End the call unless it is already ending or another caller got here first: true for
    /// exactly one caller (concurrent hangups through the Calls API get one 204).
    pub fn end_once(&self) -> bool {
        if self.is_ending()
            || self
                .end_requested
                .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            return false;
        }
        self.end();
        true
    }
    /// [`AnchoredCallRef::end`] was called or the relay already stopped.
    pub fn is_ending(&self) -> bool {
        self.stop.is_cancelled() || self.ending.is_cancelled()
    }
    pub fn age(&self) -> Duration {
        self.started.elapsed()
    }
    /// When the anchor was set up (wall clock).
    pub fn started_at(&self) -> std::time::SystemTime {
        self.started_at
    }
    /// Both legs are answered and the call is not ending. An entry is registered before B is
    /// answered; forks attach only to live calls.
    pub fn is_live(&self) -> bool {
        self.live.load(std::sync::atomic::Ordering::SeqCst) && !self.ending.is_cancelled()
    }
}

/// Live anchored calls by anchor id.
#[derive(Clone, Default)]
pub struct Registry(Arc<Mutex<HashMap<String, AnchoredCallRef>>>);

impl Registry {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, AnchoredCallRef>> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }
    pub fn get(&self, anchor_id: &str) -> Option<AnchoredCallRef> {
        self.lock().get(anchor_id).cloned()
    }
    pub fn len(&self) -> usize {
        self.lock().len()
    }
    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }
    /// All live calls.
    pub fn all(&self) -> Vec<AnchoredCallRef> {
        self.lock().values().cloned().collect()
    }
    fn insert(&self, r: AnchoredCallRef) -> bool {
        let mut g = self.lock();
        if g.contains_key(&r.anchor_id) {
            return false;
        }
        g.insert(r.anchor_id.clone(), r);
        true
    }
    fn remove(&self, anchor_id: &str) {
        self.lock().remove(anchor_id);
    }
}

/// A live anchored call, as returned to the caller of `accept_b`.
pub struct AnchoredCall {
    pub anchor_id: String,
    pub forks: Vec<ForkEntry>,
    pub taps: AnchorTaps,
    pub events: mpsc::Receiver<AnchorEvent>,
}

#[derive(Clone)]
pub struct Anchor {
    cfg: Arc<AnchorConfig>,
    originator: Arc<dyn COriginator>,
    registry: Registry,
    metrics: Arc<Metrics>,
    /// Cancelled by [`Anchor::shutdown`]; every relay's stop token is a child of it.
    shutdown: CancellationToken,
    /// B legs in setup and running relays.
    tasks: TaskTracker,
}

const COUNTERS: &[(&str, &str)] = &[
    (
        "anchor_handler_changes_total",
        "Re-INVITEs received on leg C (handler handovers)",
    ),
    (
        "anchor_calls_total",
        "Anchored calls established (B and C answered)",
    ),
    (
        "anchor_failures_total",
        "Anchored calls that failed before B was answered",
    ),
    (
        "anchor_fork_allow_invalid_total",
        "fork-allow headers that were not a valid fork list",
    ),
    (
        "anchor_frames_b_to_c_total",
        "PCM frames relayed from the caller (B) to C",
    ),
    (
        "anchor_frames_c_to_b_total",
        "PCM frames relayed from C to the caller (B)",
    ),
    (
        "anchor_relay_dropped_total",
        "Relayed frames the receiving leg did not accept",
    ),
    (
        "anchor_untrusted_total",
        "Anchor INVITEs refused because of their source address",
    ),
    (
        "fork_frames_dropped_total",
        "Frames dropped for fork targets that fell behind",
    ),
];

impl Anchor {
    pub fn new(
        cfg: AnchorConfig,
        originator: Arc<dyn COriginator>,
        metrics: Arc<Metrics>,
    ) -> Anchor {
        for &(n, h) in COUNTERS {
            metrics.describe(n, h);
            metrics.register_counter(n);
        }
        Anchor {
            cfg: Arc::new(cfg),
            originator,
            registry: Registry::default(),
            metrics,
            shutdown: CancellationToken::new(),
            tasks: TaskTracker::new(),
        }
    }

    /// Refuse new B legs (503), fail the ones setting up C (503; C cancelled or hung up), end
    /// every live anchored call, and wait until all of that is done, including the C CANCELs.
    /// Bound it with a timeout: a BYE to a vanished peer retransmits for ~32 s.
    pub async fn shutdown(&self) {
        self.shutdown.cancel();
        self.tasks.close();
        self.tasks.wait().await;
        self.originator.drain().await;
    }

    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    /// Anchor the rvoip inbound call `inbound` as leg B of anchored call `anchor_id`.
    pub async fn accept_b(
        &self,
        inbound: crate::voip::InboundCall,
        anchor_id: String,
        forks: Vec<ForkEntry>,
    ) -> Result<AnchoredCall> {
        self.accept_b_leg(Box::new(crate::engine::RvoipB(inbound)), anchor_id, forks)
            .await
    }

    /// [`Anchor::accept_b`] over any B leg. Originates C first (after the 100 Trying window); B
    /// is answered only once C is. On any failure B is rejected (487 cancelled, 502 C failed, 504
    /// C timeout, 503 shutting down) and `anchor_failures_total` counts it.
    pub async fn accept_b_leg(
        &self,
        b: Box<dyn BLeg>,
        anchor_id: String,
        forks: Vec<ForkEntry>,
    ) -> Result<AnchoredCall> {
        // Tracked from here on: shutdown waits for a B still setting up C.
        self.tasks
            .track_future(self.setup(b, anchor_id, forks))
            .await
    }

    async fn setup(
        &self,
        b: Box<dyn BLeg>,
        anchor_id: String,
        forks: Vec<ForkEntry>,
    ) -> Result<AnchoredCall> {
        if self.shutdown.is_cancelled() {
            return Err(self.fail(b, 503, "shutting down"));
        }
        let cancel = b.cancelled();
        // Completes only on a real CANCEL (a dropped sender is not one), so it can be polled by
        // several selects.
        let cancelled = async move {
            if cancel.await.is_err() {
                std::future::pending::<()>().await;
            }
        };
        tokio::pin!(cancelled);
        // B's 100 Trying goes out (stack Timer-100) before C is originated.
        tokio::select! {
            biased;
            _ = &mut cancelled => return Err(self.fail(b, 487, "caller cancelled before C was originated")),
            _ = self.shutdown.cancelled() => return Err(self.fail(b, 503, "shutting down")),
            _ = tokio::time::sleep(self.cfg.c_after_trying) => {}
        }
        let originate = self
            .originator
            .originate(&self.cfg.c_target, (self.cfg.c_headers)(&anchor_id));
        // Dropping `originate` cancels the outgoing C call.
        let c = tokio::select! {
            biased;
            _ = &mut cancelled => {
                return Err(self.fail(b, 487, "caller cancelled before C answered"));
            }
            r = tokio::time::timeout(self.cfg.c_timeout, originate) => match r {
                Ok(Ok(c)) => c,
                Ok(Err(e)) => return Err(self.fail(b, 502, &format!("C failed: {e}"))),
                Err(_) => return Err(self.fail(b, 504, "C was not answered in time")),
            },
            _ = self.shutdown.cancelled() => {
                return Err(self.fail(b, 503, "shutting down while C was set up (C cancelled)"));
            }
        };
        if self.shutdown.is_cancelled() {
            let e = self.fail(b, 503, "shutting down as C answered (C hung up)");
            c.hangup.hangup().await;
            return Err(e);
        }

        // A child of the anchor's shutdown token: shutdown stops every relay, including one
        // whose B is being answered right now.
        let stop = self.shutdown.child_token();
        let ending = CancellationToken::new();
        let ended = CancellationToken::new();
        let taps = AnchorTaps::new(self.cfg.tap_capacity);
        let forks_arc = Arc::new(forks.clone());
        let live = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let last_reinvite = Arc::new(Mutex::new(None));
        let entry = AnchoredCallRef {
            anchor_id: anchor_id.clone(),
            forks: forks_arc,
            taps: taps.clone(),
            b_call_id: b.call_id(),
            started: std::time::Instant::now(),
            started_at: std::time::SystemTime::now(),
            live: live.clone(),
            last_reinvite: last_reinvite.clone(),
            stop: stop.clone(),
            end_requested: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            ending: ending.clone(),
            ended: ended.clone(),
        };
        if !self.registry.insert(entry) {
            c.hangup.hangup().await;
            return Err(self.fail(b, 482, "anchor id is already anchored"));
        }
        let b_parts = match b.accept().await {
            Ok(p) => p,
            Err(e) => {
                ending.cancel();
                self.registry.remove(&anchor_id);
                c.hangup.hangup().await;
                ended.cancel();
                self.metrics.inc("anchor_failures_total");
                return Err(anyhow!("accepting B failed: {e}"));
            }
        };
        self.metrics.inc("anchor_calls_total");
        live.store(true, std::sync::atomic::Ordering::SeqCst);
        let (ev_tx, ev_rx) = mpsc::channel(16);
        self.tasks.spawn(relay(
            b_parts,
            c,
            taps.clone(),
            ev_tx,
            Relay {
                anchor_id: anchor_id.clone(),
                stop,
                ending,
                ended,
                registry: self.registry.clone(),
                metrics: self.metrics.clone(),
                watch: self.cfg.media_watch,
                last_reinvite,
            },
        ));
        Ok(AnchoredCall {
            anchor_id,
            forks,
            taps,
            events: ev_rx,
        })
    }

    fn fail(&self, b: Box<dyn BLeg>, code: u16, why: &str) -> anyhow::Error {
        self.metrics.inc("anchor_failures_total");
        tracing::warn!(event = "voice.anchor.failed", code, why, "anchor failed");
        b.reject(code);
        anyhow!("{why}")
    }
}

struct Relay {
    anchor_id: String,
    stop: CancellationToken,
    ending: CancellationToken,
    ended: CancellationToken,
    registry: Registry,
    metrics: Arc<Metrics>,
    watch: Option<MediaWatch>,
    last_reinvite: Arc<Mutex<Option<ReinviteSignal>>>,
}

/// Idle detection of the caller's RTP (same rule as the engine's own watchdog).
struct Idle {
    w: MediaWatch,
    last: Option<u64>,
    since: tokio::time::Instant,
}

impl Idle {
    /// True once the probe shows no new RTP for `w.timeout` outside a hold.
    async fn expired(&mut self, probe: &dyn MediaProbe) -> bool {
        let now = tokio::time::Instant::now();
        match probe.activity().await {
            Some(Activity {
                on_hold: true,
                packets_received,
            }) => {
                self.since = now;
                self.last = Some(packets_received);
            }
            Some(a) => {
                if self.last != Some(a.packets_received) {
                    self.last = Some(a.packets_received);
                    self.since = now;
                }
            }
            None => self.since = now,
        }
        now.duration_since(self.since) >= self.w.timeout
    }
}

fn forward(
    tap: &broadcast::Sender<Frame>,
    pcm: Vec<i16>,
    out: &mut dyn AudioOut,
    metrics: &Metrics,
    relayed: &'static str,
) {
    if tap.receiver_count() > 0 {
        let _ = tap.send(Arc::new(pcm.clone()));
    }
    if out.try_send(pcm) {
        metrics.inc(relayed);
    } else {
        metrics.inc("anchor_relay_dropped_total");
    }
}

async fn relay(
    mut b: LegParts,
    mut c: LegParts,
    taps: AnchorTaps,
    events: mpsc::Sender<AnchorEvent>,
    r: Relay,
) {
    let mut idle = r.watch.map(|w| Idle {
        w,
        last: None,
        since: tokio::time::Instant::now(),
    });
    let mut poll = r.watch.map(|w| tokio::time::interval(w.poll));
    let (mut b_gone, mut c_gone) = (false, false);
    let by = loop {
        tokio::select! {
            _ = r.stop.cancelled() => break Side::Local,
            f = b.io.audio_in.recv() => match f {
                Some(pcm) => forward(&taps.from_caller, pcm, &mut *c.io.audio_out, &r.metrics, "anchor_frames_b_to_c_total"),
                None => { b_gone = true; break Side::B }
            },
            f = c.io.audio_in.recv() => match f {
                Some(pcm) => forward(&taps.to_caller, pcm, &mut *b.io.audio_out, &r.metrics, "anchor_frames_c_to_b_total"),
                None => { c_gone = true; break Side::C }
            },
            _ = &mut b.ended => { b_gone = true; break Side::B }
            _ = &mut c.ended => { c_gone = true; break Side::C }
            Some((d, _)) = b.io.dtmf.recv() => {
                if let Some(s) = &c.dtmf_out { s.send(d).await; }
            }
            Some((d, _)) = c.io.dtmf.recv() => {
                if let Some(s) = &b.dtmf_out { s.send(d).await; }
            }
            Some(sig) = c.reinvites.recv() => {
                tracing::info!(
                    anchor_id = %r.anchor_id,
                    late_offer = sig.remote_sdp.is_none(),
                    "re-INVITE on leg C"
                );
                *r.last_reinvite.lock().unwrap_or_else(|p| p.into_inner()) = Some(sig.clone());
                if events.try_send(AnchorEvent::CLegReinvite(sig)).is_err() {
                    tracing::warn!(anchor_id = %r.anchor_id, "anchor event queue full: C re-INVITE event dropped");
                }
            }
            _ = async {
                match poll.as_mut() {
                    Some(p) => { p.tick().await; }
                    None => std::future::pending::<()>().await,
                }
            } => {
                if let Some(i) = idle.as_mut() && i.expired(&*b.media).await {
                    tracing::warn!(anchor_id = %r.anchor_id, "no inbound RTP from the caller: ending the anchored call");
                    break Side::Idle;
                }
            }
        }
    };
    // Ending: no longer live (no new forks, not `up` in the Calls API) and unregistered at
    // once, not after the BYEs (a vanished peer keeps a BYE in retransmission for ~32 s).
    r.ending.cancel();
    r.registry.remove(&r.anchor_id);
    // Both legs down, whichever side ended first; a leg that ended by itself is not hung up.
    let hb = async {
        if !b_gone {
            b.hangup.hangup().await;
        }
    };
    let hc = async {
        if !c_gone {
            c.hangup.hangup().await;
        }
    };
    tokio::join!(hb, hc);
    let _ = events.try_send(AnchorEvent::Ended { by });
    r.ended.cancel();
    tracing::info!(anchor_id = %r.anchor_id, ?by, "anchored call ended");
}
