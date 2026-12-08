//! Media forks: copying an anchored call's audio to read-only fork targets.
//!
//! Two layers:
//! - the **fork core** ([`fork`]): copies an [`AnchorTaps`] pair to one or two [`AudioOut`]s
//!   (`Dual`: caller and handler separately; `Mono`: mixed). Bounded and drop-oldest end to end
//!   (tap broadcast lag, then the sink's own `try_send`); it never waits on a sink, so a slow or
//!   vanished fork target cannot stall the relay. It knows nothing about SIP, so the Calls API
//!   (WebSocket fork targets) or a call app's `listen` can reuse it.
//! - the **SIP dial-in front door** ([`ForkDoor::handle_dialin`]): an INVITE carrying the fork-auth
//!   header (default `X-Fork-Auth`) with a `recvonly` offer. Checks, in order, each refused with
//!   its code, `voice.fork.denied` and `fork_denied_total{reason}`:
//!   1. token signature and `exp` (401 `bad_token`);
//!   2. `scope == recvonly` and every offered audio m-line `recvonly` (488 `not_recvonly`);
//!   3. anchor-id claim == the anchor-id header (default `X-Anchor-Id`) and anchored live here
//!      (404 `unknown_anchor`);
//!   4. fork-id claim == the fork-id header (default `X-Fork-Id`) and in the call's fork
//!      allowlist (403 `fork_not_allowed`);
//!   5. source address matches that entry's `expected_source` (403 `wrong_source`);
//!   6. per-anchored-call attach rate <= 5/min (429 `rate_limited`);
//!   7. `jti` never seen (401 `replayed`).
//!
//!   Accepted: each answered m-line `sendonly`; `dual` = two m-lines, the first `caller` (audio
//!   from the caller, leg B), the second `handler` (audio to the caller, from leg C); `mono` = one
//!   m-line, both mixed. The fork leg ends on its BYE, when the anchored call ends, or on
//!   [`ForkTable::detach`] (the engine then BYEs it); `voice.fork.attached` / `voice.fork.detached`
//!   (reason `normal`).
//!
//! A re-INVITE from the fork target renegotiates only its primary (first) stream in rvoip; the
//! extra stream keeps its port and keeps sending (rvoip fork limitation, documented).

use crate::anchor::{AnchorTaps, AnchoredCallRef, ForkEntry, Frame, Registry, Streams};
use crate::anchor_headers::{HeaderNames, header, source_matches};
use crate::bridge::{AudioOut, BoxFuture};
use crate::engine::Hangup;
use crate::fork_token::{ForkTokenError, ForkVerifier};
use engine_common::health::Metrics;
use rvoip_sip::{OfferedStream, StreamAnswer, StreamDirection};
use std::collections::{HashMap, VecDeque};
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::{broadcast, oneshot};
use tokio_util::sync::CancellationToken;

/// Stream labels of an accepted dial-in.
pub const LABEL_CALLER: &str = "caller";
pub const LABEL_HANDLER: &str = "handler";
pub const LABEL_MIXED: &str = "mixed";

/// Attaches per anchored call per window.
pub const RATE_MAX: usize = 5;
pub const RATE_WINDOW: Duration = Duration::from_secs(60);

// ---------------------------------------------------------------- fork core

/// Copy the anchored call's audio into `outs` until `stop` resolves.
///
/// `Dual`: `outs[0]` gets the caller's audio (from B), `outs[1]` the audio played to the caller
/// (from C). `Mono`: `outs[0]` gets both mixed (saturating sum; a side with no frame is silence).
/// Frames a subscriber lost to lag and frames a sink refused are added to
/// `fork_frames_dropped_total`; delivered ones to `fork_frames_out_total`.
pub async fn fork(
    taps: &AnchorTaps,
    layout: Streams,
    mut outs: Vec<Box<dyn AudioOut>>,
    stop: impl std::future::Future<Output = ()>,
    metrics: &Metrics,
) {
    let (mut from_caller, mut to_caller) = taps.subscribe();
    tokio::pin!(stop);
    let (mut caller_open, mut handler_open) = (true, true);
    // Mono: one pending frame per side, mixed with the other side's next frame.
    let mut pending: [Option<Frame>; 2] = [None, None];
    let mut deliver = |side: usize, f: Frame, outs: &mut Vec<Box<dyn AudioOut>>| match layout {
        Streams::Dual => {
            if let Some(o) = outs.get_mut(side) {
                send(&mut **o, f.to_vec(), metrics);
            }
        }
        Streams::Mono => {
            let other = 1 - side;
            if let Some(prev) = pending[side].take() {
                // This side got ahead: flush its older frame alone (mixed with silence).
                if let Some(o) = outs.get_mut(0) {
                    send(&mut **o, prev.to_vec(), metrics);
                }
            }
            match pending[other].take() {
                Some(o_f) => {
                    if let Some(o) = outs.get_mut(0) {
                        send(&mut **o, mix(&f, &o_f), metrics);
                    }
                }
                None => pending[side] = Some(f),
            }
        }
    };
    loop {
        tokio::select! {
            _ = &mut stop => return,
            r = from_caller.recv(), if caller_open => match r {
                Ok(f) => deliver(0, f, &mut outs),
                Err(broadcast::error::RecvError::Lagged(n)) => metrics.add("fork_frames_dropped_total", n),
                Err(broadcast::error::RecvError::Closed) => caller_open = false,
            },
            r = to_caller.recv(), if handler_open => match r {
                Ok(f) => deliver(1, f, &mut outs),
                Err(broadcast::error::RecvError::Lagged(n)) => metrics.add("fork_frames_dropped_total", n),
                Err(broadcast::error::RecvError::Closed) => handler_open = false,
            },
            else => { (&mut stop).await; return; }
        }
    }
}

fn send(out: &mut dyn AudioOut, pcm: Vec<i16>, metrics: &Metrics) {
    if out.try_send(pcm) {
        metrics.inc("fork_frames_out_total");
    } else {
        metrics.inc("fork_frames_dropped_total");
    }
}

fn mix(a: &[i16], b: &[i16]) -> Vec<i16> {
    let n = a.len().max(b.len());
    (0..n)
        .map(|i| {
            let x = a.get(i).copied().unwrap_or(0);
            let y = b.get(i).copied().unwrap_or(0);
            x.saturating_add(y)
        })
        .collect()
}

// ---------------------------------------------------------------- the SIP front door

/// A dial-in INVITE, not answered yet. rvoip's [`crate::voip::InboundCall`] implements it; tests
/// use fakes.
pub trait ForkInvite: Send + 'static {
    fn headers(&self) -> &[(String, String)];
    fn source(&self) -> IpAddr;
    /// The offer's audio m-lines, in order.
    fn offered_streams(&self) -> Vec<OfferedStream>;
    /// Answer with `answers` (unanswered audio m-lines get port 0).
    fn accept_streams(
        self: Box<Self>,
        answers: Vec<StreamAnswer>,
    ) -> BoxFuture<'static, anyhow::Result<ForkMedia>>;
    fn reject(self: Box<Self>, code: u16);
}

/// An answered fork leg.
pub struct ForkMedia {
    /// One sink per answer, in answer order.
    pub outs: Vec<Box<dyn AudioOut>>,
    /// Resolves when the fork target ended the leg (BYE, failure).
    pub ended: BoxFuture<'static, ()>,
    /// BYE to the fork target.
    pub hangup: Box<dyn Hangup>,
}

/// A refused dial-in: the SIP status sent and the reason (metric label / event field).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reject {
    pub code: u16,
    pub reason: &'static str,
}

/// Who ended a fork leg.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DetachedBy {
    /// The fork target sent BYE (or its leg failed).
    Fork,
    /// The anchored call ended; the engine sent BYE to the fork target.
    Call,
    /// [`ForkTable::detach`] (the Calls API); the engine sent BYE to the fork target.
    Api,
}

impl DetachedBy {
    fn as_str(self) -> &'static str {
        match self {
            DetachedBy::Fork => "fork",
            DetachedBy::Call => "call",
            DetachedBy::Api => "api",
        }
    }
}

/// An accepted fork leg. Runs on its own task; [`ForkLeg::finished`] waits for its end.
pub struct ForkLeg {
    pub anchor_id: String,
    pub fork_id: String,
    pub layout: Streams,
    done: oneshot::Receiver<DetachedBy>,
}

impl ForkLeg {
    pub async fn finished(self) -> DetachedBy {
        self.done.await.unwrap_or(DetachedBy::Fork)
    }
}

/// `jti`s of accepted tokens, kept until the token would have expired anyway.
#[derive(Default)]
pub struct JtiCache(Mutex<HashMap<String, u64>>);

impl JtiCache {
    /// True if `jti` is new (it is then remembered until `exp`); false for a replay.
    pub fn insert_if_new(&self, jti: &str, exp: u64, now: u64) -> bool {
        let mut m = self.0.lock().unwrap_or_else(|p| p.into_inner());
        m.retain(|_, e| *e >= now);
        if m.contains_key(jti) {
            return false;
        }
        m.insert(jti.to_string(), exp);
        true
    }
    pub fn len(&self) -> usize {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Sliding-window attach rate per anchored call.
pub struct RateLimiter {
    max: usize,
    window: Duration,
    seen: Mutex<HashMap<String, VecDeque<Instant>>>,
}

impl Default for RateLimiter {
    fn default() -> Self {
        RateLimiter::new(RATE_MAX, RATE_WINDOW)
    }
}

impl RateLimiter {
    pub fn new(max: usize, window: Duration) -> RateLimiter {
        RateLimiter {
            max,
            window,
            seen: Mutex::new(HashMap::new()),
        }
    }
    /// Count one attempt for `key` at `now`; false when it exceeds the rate.
    pub fn allow(&self, key: &str, now: Instant) -> bool {
        let mut m = self.seen.lock().unwrap_or_else(|p| p.into_inner());
        let window = self.window;
        m.retain(|_, q| {
            while q
                .front()
                .is_some_and(|t| now.saturating_duration_since(*t) >= window)
            {
                q.pop_front();
            }
            !q.is_empty()
        });
        let q = m.entry(key.to_string()).or_default();
        if q.len() >= self.max {
            return false;
        }
        q.push_back(now);
        true
    }
}

/// How a fork target receives the audio.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForkKind {
    /// A SIP dial-in (sendonly RTP streams).
    Sip,
    /// A WebSocket fork target (Calls API).
    WebSocket,
}

/// One fork of an anchored call, as the Calls API shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForkState {
    pub id: String,
    pub kind: ForkKind,
    /// SIP: `attached` or `detached`. WebSocket: `connecting`, `active`, `closed` or `failed`.
    pub state: &'static str,
    pub since: SystemTime,
    /// Where the audio goes (WebSocket forks); `None` for SIP forks.
    pub target: Option<String>,
}

/// Fork states by anchor id, for the Calls API: SIP forks (`attached`, `detached`) and
/// WebSocket forks (`connecting`, `active`, `closed`, `failed`).
#[derive(Clone, Default)]
pub struct ForkTable(
    Arc<Mutex<TableMap>>,
    Arc<std::sync::atomic::AtomicU64>,
    /// Running WebSocket fork jobs (shutdown waits for their Close 1000).
    tokio_util::task::TaskTracker,
);

/// States of a fork that is (still) running: counted against the per-call cap, stoppable.
const LIVE_STATES: [&str; 3] = ["attached", "connecting", "active"];

/// One fork leg in the table.
struct TableEntry {
    leg: u64,
    state: ForkState,
    /// Ends the leg (BYE to the fork target); taken by the first [`ForkTable::detach`].
    detach: Option<CancellationToken>,
}

/// Fork legs by anchor id.
type TableMap = HashMap<String, Vec<TableEntry>>;

impl ForkTable {
    fn lock(&self) -> std::sync::MutexGuard<'_, TableMap> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }
    /// A leg number unique in this table.
    fn next_leg(&self) -> u64 {
        self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1
    }
    /// Register a WebSocket fork (`connecting`) unless `anchor_id` already has `max` running
    /// forks of any kind; the count and the insert are one step. Returns its leg number.
    pub(crate) fn add_ws(
        &self,
        anchor_id: &str,
        id: &str,
        target: &str,
        detach: CancellationToken,
        max: usize,
    ) -> Option<u64> {
        let leg = self.next_leg();
        let mut m = self.lock();
        let v = m.entry(anchor_id.to_string()).or_default();
        if v.iter()
            .filter(|e| LIVE_STATES.contains(&e.state.state))
            .count()
            >= max
        {
            return None;
        }
        v.push(TableEntry {
            leg,
            state: ForkState {
                id: id.to_string(),
                kind: ForkKind::WebSocket,
                state: "connecting",
                since: SystemTime::now(),
                target: Some(target.to_string()),
            },
            detach: Some(detach),
        });
        Some(leg)
    }
    /// A WebSocket fork's new state; `closed`/`failed` are final (no longer stoppable).
    pub(crate) fn set_ws_state(&self, anchor_id: &str, leg: u64, state: &'static str) {
        let mut m = self.lock();
        if let Some(e) = m
            .get_mut(anchor_id)
            .and_then(|v| v.iter_mut().find(|e| e.leg == leg))
        {
            if !LIVE_STATES.contains(&e.state.state) {
                return;
            }
            e.state.state = state;
            e.state.since = SystemTime::now();
            if !LIVE_STATES.contains(&state) {
                e.detach = None;
            }
        }
    }
    /// Forget the fork leg `leg` of `anchor_id` (its call ended), and the anchor once it has no
    /// legs left. Only this leg: another call reusing the anchor id keeps its own entries.
    pub(crate) fn forget_leg(&self, anchor_id: &str, leg: u64) {
        let mut m = self.lock();
        if let Some(v) = m.get_mut(anchor_id) {
            v.retain(|e| e.leg != leg);
            if v.is_empty() {
                m.remove(anchor_id);
            }
        }
    }
    /// Run a WebSocket fork job, tracked for [`ForkTable::drain`].
    pub(crate) fn spawn_job(&self, job: impl std::future::Future<Output = ()> + Send + 'static) {
        self.2.spawn(job);
    }
    /// Wait until every WebSocket fork job is over (their calls end at shutdown; bound it with
    /// a timeout).
    pub async fn drain(&self) {
        self.2.close();
        self.2.wait().await;
    }
    fn attached(&self, anchor_id: &str, leg: u64, id: &str, detach: CancellationToken) {
        self.lock()
            .entry(anchor_id.to_string())
            .or_default()
            .push(TableEntry {
                leg,
                state: ForkState {
                    id: id.to_string(),
                    kind: ForkKind::Sip,
                    state: "attached",
                    since: SystemTime::now(),
                    target: None,
                },
                detach: Some(detach),
            });
    }
    fn detached(&self, anchor_id: &str, leg: u64) {
        let mut m = self.lock();
        if let Some(e) = m
            .get_mut(anchor_id)
            .and_then(|v| v.iter_mut().find(|e| e.leg == leg))
        {
            e.state.state = "detached";
            e.state.since = SystemTime::now();
            e.detach = None;
        }
    }
    /// Forks of `anchor_id`, in attach order.
    pub fn get(&self, anchor_id: &str) -> Vec<ForkState> {
        self.lock()
            .get(anchor_id)
            .map(|v| v.iter().map(|e| e.state.clone()).collect())
            .unwrap_or_default()
    }
    /// Stop the running forks `fork_id` of `anchor_id`: a SIP fork target gets a BYE and the leg
    /// detaches (`voice.fork.detached`, `fork_detached_total`, by `api`); a WebSocket fork is
    /// closed with 1000. False when no such fork is running (or its stop is already under way).
    /// The anchored call itself continues. True may also mean the fork was already ending.
    pub fn detach(&self, anchor_id: &str, fork_id: &str) -> bool {
        let tokens: Vec<CancellationToken> = {
            let mut m = self.lock();
            let Some(v) = m.get_mut(anchor_id) else {
                return false;
            };
            v.iter_mut()
                .filter(|e| e.state.id == fork_id && LIVE_STATES.contains(&e.state.state))
                .filter_map(|e| e.detach.take())
                .collect()
        };
        for t in &tokens {
            t.cancel();
        }
        !tokens.is_empty()
    }
    /// Forget anchored calls that are no longer registered.
    fn prune(&self, registry: &Registry) {
        self.lock()
            .retain(|anchor_id, _| registry.get(anchor_id).is_some());
    }
}

/// The fork dial-in front door.
pub struct ForkDoor {
    verifier: Arc<dyn ForkVerifier>,
    registry: Registry,
    jti: JtiCache,
    rate: RateLimiter,
    metrics: Arc<Metrics>,
    table: ForkTable,
    /// Running fork legs (shutdown waits for their BYEs).
    tasks: tokio_util::task::TaskTracker,
    /// Header names read from a dial-in INVITE.
    names: Arc<HeaderNames>,
}

const DENY_REASONS: [&str; 9] = [
    "fork_denied_total{reason=\"bad_token\"}",
    "fork_denied_total{reason=\"not_recvonly\"}",
    "fork_denied_total{reason=\"unknown_anchor\"}",
    "fork_denied_total{reason=\"fork_not_allowed\"}",
    "fork_denied_total{reason=\"wrong_source\"}",
    "fork_denied_total{reason=\"rate_limited\"}",
    "fork_denied_total{reason=\"replayed\"}",
    "fork_denied_total{reason=\"not_configured\"}",
    "fork_denied_total{reason=\"draining\"}",
];

fn deny_metric(reason: &str) -> &'static str {
    DENY_REASONS
        .iter()
        .find(|m| m.contains(&format!("\"{reason}\"")))
        .copied()
        .unwrap_or("fork_denied_total{reason=\"other\"}")
}

/// The answers for a validated offer: `Dual` = first two audio m-lines (`caller`, `handler`),
/// `Mono` = the first (`mixed`); all `sendonly`.
fn answers_for(offer: &[OfferedStream], layout: Streams) -> Vec<StreamAnswer> {
    let labels: &[&str] = match layout {
        Streams::Dual => &[LABEL_CALLER, LABEL_HANDLER],
        Streams::Mono => &[LABEL_MIXED],
    };
    offer
        .iter()
        .zip(labels)
        .map(|(s, l)| StreamAnswer {
            index: s.index,
            label: (*l).to_string(),
            direction: StreamDirection::SendOnly,
        })
        .collect()
}

/// Check 2's offer half: every offered audio m-line `recvonly`, enough of them for the layout.
/// The layout is the fork-streams header (`dual` / `mono`); without the header it follows the offer
/// (two or more m-lines = dual).
fn offer_layout(offer: &[OfferedStream], streams_hdr: Option<&str>) -> Option<Streams> {
    if offer.is_empty()
        || offer
            .iter()
            .any(|s| s.direction != StreamDirection::RecvOnly)
    {
        return None;
    }
    let layout = match streams_hdr.map(|s| s.trim().to_ascii_lowercase()) {
        Some(s) if s == "dual" => Streams::Dual,
        Some(s) if s == "mono" => Streams::Mono,
        Some(_) => return None,
        None if offer.len() >= 2 => Streams::Dual,
        None => Streams::Mono,
    };
    let need = if layout == Streams::Dual { 2 } else { 1 };
    (offer.len() >= need).then_some(layout)
}

const COUNTERS: [(&str, &str); 4] = [
    ("fork_attached_total", "Fork dial-ins accepted"),
    ("fork_detached_total", "Fork legs ended"),
    ("fork_frames_out_total", "PCM frames handed to fork streams"),
    (
        "fork_frames_dropped_total",
        "Frames dropped for fork targets that fell behind",
    ),
];

impl ForkDoor {
    /// `registry`: the anchor's live calls (forks attach only to those). `names`: the header
    /// names read from a dial-in INVITE (the engine's own).
    pub fn new(
        verifier: Arc<dyn ForkVerifier>,
        registry: Registry,
        metrics: Arc<Metrics>,
        names: Arc<HeaderNames>,
    ) -> ForkDoor {
        for (n, h) in COUNTERS {
            metrics.describe(n, h);
            metrics.register_counter(n);
        }
        metrics.describe("fork_denied_total", "Fork dial-ins refused, by reason");
        for n in DENY_REASONS {
            metrics.register_counter(n);
        }
        ForkDoor {
            verifier,
            registry,
            jti: JtiCache::default(),
            rate: RateLimiter::default(),
            metrics,
            table: ForkTable::default(),
            tasks: tokio_util::task::TaskTracker::new(),
            names,
        }
    }

    /// Wait until every fork leg is over, including the engine's BYE to it. Fork legs
    /// end with their call, so run this alongside (or after) ending the anchored calls, and bound
    /// it with a timeout (a BYE to a vanished fork target retransmits for ~32 s).
    pub async fn drain(&self) {
        self.tasks.close();
        // WebSocket forks (Calls API) live in the same table.
        tokio::join!(self.tasks.wait(), self.table.drain());
    }

    /// Replace the attach rate limit (tests).
    pub fn with_rate(mut self, rate: RateLimiter) -> ForkDoor {
        self.rate = rate;
        self
    }

    pub fn table(&self) -> ForkTable {
        self.table.clone()
    }

    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    /// Refuse a dial-in with `code`/`reason` (event + metric). For refusals decided outside the
    /// checks (e.g. the engine is draining).
    pub fn deny(&self, call: Box<dyn ForkInvite>, code: u16, reason: &'static str) -> Reject {
        self.deny_with(call, code, reason, "", None)
    }

    fn deny_with(
        &self,
        call: Box<dyn ForkInvite>,
        code: u16,
        reason: &'static str,
        detail: &str,
        anchor_id: Option<&str>,
    ) -> Reject {
        self.metrics.inc(deny_metric(reason));
        tracing::warn!(
            event = "voice.fork.denied",
            reason,
            code,
            detail,
            anchor_id = anchor_id.unwrap_or(""),
            source = %call.source(),
            "fork dial-in refused"
        );
        call.reject(code);
        Reject { code, reason }
    }

    /// The dial-in: run the checks in order, answer, and start the fork leg.
    pub async fn handle_dialin(&self, call: Box<dyn ForkInvite>) -> Result<ForkLeg, Reject> {
        self.handle_dialin_at(call, SystemTime::now()).await
    }

    /// [`ForkDoor::handle_dialin`] at wall-clock time `now` (token expiry).
    pub async fn handle_dialin_at(
        &self,
        call: Box<dyn ForkInvite>,
        now: SystemTime,
    ) -> Result<ForkLeg, Reject> {
        if !self.verifier.is_configured() {
            return Err(self.deny_with(call, 503, "not_configured", "no token key", None));
        }
        let (token, h_streams, h_anchor, h_fork) = {
            let h = |n: &str| header(call.headers(), n).map(str::to_string);
            (
                h(&self.names.fork_auth).unwrap_or_default(),
                h(&self.names.fork_streams),
                h(&self.names.anchor_id),
                h(&self.names.fork_id),
            )
        };
        // 1 + 2a: signature, exp (401), scope (488).
        let claims = match self.verifier.verify(&token, now) {
            Ok(c) => c,
            Err(ForkTokenError::WrongScope) => {
                return Err(self.deny_with(call, 488, "not_recvonly", "scope", None));
            }
            Err(e) => return Err(self.deny_with(call, 401, "bad_token", e.as_str(), None)),
        };
        drop(token);
        let anchor_id = claims.anchor_id.as_str();
        // 2b: every offered m-line recvonly, enough of them.
        let offer = call.offered_streams();
        let Some(layout) = offer_layout(&offer, h_streams.as_deref()) else {
            return Err(self.deny_with(call, 488, "not_recvonly", "offer", Some(anchor_id)));
        };
        // 3: the anchor-id claim is this INVITE's anchored call, anchored live here.
        let anchored = (h_anchor.as_deref() == Some(anchor_id))
            .then(|| self.registry.get(anchor_id))
            .flatten()
            .filter(AnchoredCallRef::is_live);
        let Some(anchored) = anchored else {
            return Err(self.deny_with(call, 404, "unknown_anchor", "", Some(anchor_id)));
        };
        // 4: the fork-id claim is this INVITE's fork, on the call's fork allowlist.
        let entry: Option<ForkEntry> = (h_fork.as_deref() == Some(claims.fork_id.as_str()))
            .then(|| {
                anchored
                    .forks
                    .iter()
                    .find(|o| o.id == claims.fork_id)
                    .cloned()
            })
            .flatten();
        let Some(entry) = entry else {
            return Err(self.deny_with(call, 403, "fork_not_allowed", "", Some(anchor_id)));
        };
        // 5: from the entry's expected source.
        if !source_matches(&entry.expected_source, call.source()) {
            return Err(self.deny_with(call, 403, "wrong_source", "", Some(anchor_id)));
        }
        // 6: attach rate per anchored call.
        if !self.rate.allow(anchor_id, Instant::now()) {
            return Err(self.deny_with(call, 429, "rate_limited", "", Some(anchor_id)));
        }
        // 7: one use per token.
        let now_s = now
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        if !self.jti.insert_if_new(&claims.jti, claims.exp, now_s) {
            return Err(self.deny_with(call, 401, "replayed", "jti", Some(anchor_id)));
        }

        let answers = answers_for(&offer, layout);
        let media = match call.accept_streams(answers).await {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!(event = "voice.fork.failed", anchor_id, fork_id = %claims.fork_id, error = %e, "answering the fork target failed");
                return Err(Reject {
                    code: 500,
                    reason: "accept_failed",
                });
            }
        };
        Ok(self.start(anchored, claims.fork_id, claims.tenant, layout, media))
    }

    fn start(
        &self,
        call: AnchoredCallRef,
        fork_id: String,
        tenant: String,
        layout: Streams,
        media: ForkMedia,
    ) -> ForkLeg {
        let leg_no = self.table.next_leg();
        let anchor_id = call.anchor_id.clone();
        let detach = CancellationToken::new();
        self.table.prune(&self.registry);
        self.table
            .attached(&anchor_id, leg_no, &fork_id, detach.clone());
        self.metrics.inc("fork_attached_total");
        tracing::info!(
            event = "voice.fork.attached",
            anchor_id = %anchor_id,
            fork_id = %fork_id,
            tenant = %tenant,
            streams = if layout == Streams::Dual { "dual" } else { "mono" },
            "fork attached"
        );
        let (done_tx, done) = oneshot::channel();
        let metrics = self.metrics.clone();
        let table = self.table.clone();
        let (anchor_id2, fork_id2) = (anchor_id.clone(), fork_id.clone());
        self.tasks.spawn(async move {
            let ForkMedia {
                outs,
                ended,
                hangup,
            } = media;
            // The anchored call is over for the fork as soon as it is ending (not after the
            // legs' BYEs complete).
            let call_over = call.ending();
            let by = tokio::select! {
                _ = ended => DetachedBy::Fork,
                _ = call_over => DetachedBy::Call,
                _ = detach.cancelled() => DetachedBy::Api,
                _ = fork(&call.taps, layout, outs, std::future::pending::<()>(), &metrics) => DetachedBy::Fork,
            };
            table.detached(&anchor_id2, leg_no);
            metrics.inc("fork_detached_total");
            tracing::info!(
                event = "voice.fork.detached",
                anchor_id = %anchor_id2,
                fork_id = %fork_id2,
                reason = "normal",
                by = by.as_str(),
                "fork detached"
            );
            let _ = done_tx.send(by);
            // The detach is recorded first: a vanished fork target can keep a BYE in
            // retransmission for ~32 s, which must delay neither the event nor anything waiting
            // on the leg.
            if by != DetachedBy::Fork {
                hangup.hangup().await;
            }
        });
        ForkLeg {
            anchor_id,
            fork_id,
            layout,
            done,
        }
    }
}

// ---------------------------------------------------------------- rvoip adapter

impl ForkInvite for crate::voip::InboundCall {
    fn headers(&self) -> &[(String, String)] {
        &self.headers
    }
    fn source(&self) -> IpAddr {
        self.source.ip()
    }
    fn offered_streams(&self) -> Vec<OfferedStream> {
        self.inner.offered_streams()
    }
    fn accept_streams(
        self: Box<Self>,
        answers: Vec<StreamAnswer>,
    ) -> BoxFuture<'static, anyhow::Result<ForkMedia>> {
        Box::pin(async move {
            let labels: Vec<String> = answers.iter().map(|a| a.label.clone()).collect();
            let handle = (*self).accept_streams(answers).await?;
            let mut outs = Vec::with_capacity(labels.len());
            for l in &labels {
                match handle.stream_audio_sender(l).await {
                    Ok(tx) => outs.push(crate::media_io::audio_out(tx)),
                    Err(e) => {
                        let _ = handle.hangup().await;
                        anyhow::bail!("stream `{l}`: {e}");
                    }
                }
            }
            let h2 = handle.clone();
            Ok(ForkMedia {
                outs,
                ended: Box::pin(async move {
                    let _ = h2.wait_for_end(None).await;
                }),
                hangup: Box::new(crate::engine::RvoipHangup(handle)),
            })
        })
    }
    fn reject(self: Box<Self>, code: u16) {
        crate::voip::InboundCall::reject(*self, code);
    }
}
