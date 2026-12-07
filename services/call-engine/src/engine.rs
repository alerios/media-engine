//! The call engine: INVITE -> call app (jambonz-compatible) -> accept + bridge, wired in-process.
//!
//! One task per INVITE runs [`CallService::new_call`]; on `Answer` the INVITE is accepted, a
//! [`bridge`] is attached to the call's audio and the service starts running the application's
//! verbs. [`CallControl`] (stream start/stop, hangup) is implemented here on top of the bridge and
//! the rvoip session. SIP-level reject codes (404, 480, 486, 487, 503) come from the service; see
//! its module docs.
//!
//! The SIP stack is behind [`CallSource`] / [`Incoming`] so tests can drive the engine with fakes.

use crate::anchor::{Anchor, AnchorEvent, BLeg, COriginator, DtmfSink, LegParts};
use crate::anchor_headers::{self as ah, HeaderNames, StripPrefixes, TrustedSources};
use crate::bridge::{self, BoxFuture, BridgeConfig, BridgeEvent, BridgeHandle, CallMediaIo};
use crate::directory::{AnchoredDirectory, CallDirectory, CallInfo, CallKind, LegInfo};
use crate::forks::{ForkDoor, ForkInvite};
use crate::media_io;
use crate::outbound::{
    Outbound, OutboundConfig, OutboundDialer, OutboundRequest, OutboundState, Outcome, PlaceError,
};
use crate::voip::{InboundCall, Voip};
use anyhow::Result;
use engine_calls::actions::ListenAction;
use engine_calls::service::{
    CallControl, CallService, Config, Direction, EndReason, MediaEvent, NewCall, Reject,
};
use engine_common::health::Metrics;
use engine_stream::listen::ListenConfig;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

/// Hangs up one accepted call. Idempotent.
pub trait Hangup: Send + Sync + 'static {
    fn hangup(&self) -> BoxFuture<'_, ()>;
}

/// An accepted call: its audio/DTMF, a way to hang it up, and the end-of-call signal.
pub struct Accepted {
    pub io: CallMediaIo,
    /// Fires when the call ended on the SIP side: `RemoteBye` (BYE, failure, event stream
    /// closed) or `Timeout` (rvoip released it because its RTP stopped; rvoip sent the BYE).
    /// A dropped sender counts as `RemoteBye`.
    pub ended: oneshot::Receiver<EndReason>,
    pub hangup: Box<dyn Hangup>,
    /// Inbound media activity, for the engine's own RTP inactivity watchdog.
    pub media: Box<dyn MediaProbe>,
}

impl From<LegParts> for Accepted {
    /// An answered leg as a hosted call: re-INVITEs and the DTMF relay (anchoring only) are dropped.
    fn from(p: LegParts) -> Accepted {
        Accepted {
            io: p.io,
            ended: p.ended,
            hangup: p.hangup,
            media: p.media,
        }
    }
}

/// A snapshot of a call's inbound media.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Activity {
    /// RTP packets received so far (monotonic).
    pub packets_received: u64,
    /// The call is on hold: silence is expected, the watchdog does not count it.
    pub on_hold: bool,
}

/// Reads a call's inbound media activity. `None` = unknown (never counted as idle).
pub trait MediaProbe: Send + Sync + 'static {
    fn activity(&self) -> BoxFuture<'_, Option<Activity>>;
}

/// The engine's own RTP inactivity watchdog (fallback behind rvoip's, which any re-INVITE or
/// UPDATE, including an RFC 4028 session refresh, disarms for the rest of the call).
#[derive(Debug, Clone, Copy)]
pub struct MediaWatch {
    /// No new inbound RTP for this long (outside hold) ends the call.
    pub timeout: Duration,
    /// Sampling period; detection takes `timeout` to `timeout + poll`.
    pub poll: Duration,
}

impl MediaWatch {
    /// `RTP_TIMEOUT_SECS` semantics: 0 disables; polls every 2 s (less for short timeouts).
    pub fn from_secs(secs: u64) -> Option<MediaWatch> {
        (secs > 0).then(|| MediaWatch {
            timeout: Duration::from_secs(secs),
            poll: Duration::from_millis((secs * 1000 / 3).clamp(200, 2000)),
        })
    }
}

/// An INVITE that has not been answered yet.
pub trait Incoming: Send + 'static {
    fn info(&self) -> NewCall;
    /// Fires if the caller cancels before the call is answered. Dropping the receiver stops
    /// the watch.
    fn cancelled(&self) -> oneshot::Receiver<()>;
    fn accept(self: Box<Self>) -> BoxFuture<'static, Result<Accepted>>;
    fn reject(self: Box<Self>, code: u16);
    /// Take this INVITE as leg B of an anchored call; `None` if the stack cannot (the INVITE is
    /// dropped). Fakes keep the default.
    fn anchor_b(self: Box<Self>) -> Option<Box<dyn BLeg>> {
        None
    }
    /// Take this INVITE as a fork dial-in; `None` if the stack cannot (the INVITE is
    /// dropped). Fakes keep the default.
    fn fork(self: Box<Self>) -> Option<Box<dyn ForkInvite>> {
        None
    }
}

pub trait CallSource: Send + Sync + 'static {
    /// Next INVITE; `None` when the SIP stack stopped.
    fn next_call(&self) -> BoxFuture<'_, Option<Box<dyn Incoming>>>;
}

// ---------------------------------------------------------------- rvoip adapter

pub(crate) struct RvoipHangup(pub(crate) rvoip_sip::SessionHandle);

impl Hangup for RvoipHangup {
    fn hangup(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Err(e) = self.0.hangup().await {
                tracing::debug!(error = %e, "hangup");
            }
        })
    }
}

/// rvoip media counters plus hold state. `is_on_hold()` is only a LOCAL hold (the engine never
/// holds); a peer hold (re-INVITE with sendonly/inactive) comes from rvoip's `RemoteCallOnHold` /
/// `RemoteCallResumed` events via the voip router. A lost `Resumed` leaves the flag set, which
/// fails safe: the call is just not timed out by this watchdog.
struct RvoipProbe {
    handle: rvoip_sip::SessionHandle,
    remote_hold: Arc<std::sync::atomic::AtomicBool>,
}

impl MediaProbe for RvoipProbe {
    fn activity(&self) -> BoxFuture<'_, Option<Activity>> {
        Box::pin(async move {
            let q = self.handle.media_quality().await?;
            let remote = self.remote_hold.load(std::sync::atomic::Ordering::SeqCst);
            Some(Activity {
                packets_received: q.packets_received,
                on_hold: remote || self.handle.is_on_hold().await,
            })
        })
    }
}

struct RvoipIncoming(InboundCall);

impl Incoming for RvoipIncoming {
    fn info(&self) -> NewCall {
        NewCall {
            call_id: self.0.call_id.clone(),
            from: self.0.from.clone(),
            to: self.0.to.clone(),
            request_uri: self.0.request_uri.clone(),
            headers: self.0.headers.clone(),
            source: self.0.source,
            direction: Direction::Inbound,
            route_key: None,
        }
    }
    fn cancelled(&self) -> oneshot::Receiver<()> {
        self.0.cancelled()
    }
    fn accept(self: Box<Self>) -> BoxFuture<'static, Result<Accepted>> {
        Box::pin(async move {
            let parts = media_io::into_parts(self.0.accept().await?);
            Ok(Accepted {
                io: parts.io,
                ended: parts.ended,
                media: Box::new(RvoipProbe {
                    handle: parts.handle.clone(),
                    remote_hold: parts.remote_hold,
                }),
                hangup: Box::new(RvoipHangup(parts.handle)),
            })
        })
    }
    fn reject(self: Box<Self>, code: u16) {
        self.0.reject(code);
    }
    fn anchor_b(self: Box<Self>) -> Option<Box<dyn BLeg>> {
        Some(Box::new(RvoipB(self.0)))
    }
    fn fork(self: Box<Self>) -> Option<Box<dyn ForkInvite>> {
        Some(Box::new(self.0))
    }
}

/// An rvoip inbound call as an anchor B leg.
pub(crate) struct RvoipB(pub(crate) InboundCall);

impl BLeg for RvoipB {
    fn cancelled(&self) -> oneshot::Receiver<()> {
        self.0.cancelled()
    }
    fn accept(self: Box<Self>) -> BoxFuture<'static, Result<LegParts>> {
        Box::pin(async move {
            let parts = media_io::into_parts(self.0.accept().await?);
            Ok(leg_from_parts(parts))
        })
    }
    fn reject(self: Box<Self>, code: u16) {
        self.0.reject(code);
    }
    fn call_id(&self) -> Option<String> {
        Some(self.0.call_id.clone())
    }
}

struct RvoipDtmf(rvoip_sip::SessionHandle);

impl DtmfSink for RvoipDtmf {
    fn send(&self, digit: char) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Err(e) = self.0.send_dtmf(digit).await {
                tracing::debug!(error = %e, "relaying DTMF");
            }
        })
    }
}

fn leg_from_parts(parts: media_io::CallParts) -> LegParts {
    LegParts {
        io: parts.io,
        ended: parts.ended,
        media: Box::new(RvoipProbe {
            handle: parts.handle.clone(),
            remote_hold: parts.remote_hold,
        }),
        dtmf_out: Some(Box::new(RvoipDtmf(parts.handle.clone()))),
        hangup: Box::new(RvoipHangup(parts.handle)),
        reinvites: parts.reinvites,
    }
}

/// Leg C of an anchored call, originated through rvoip.
impl COriginator for Voip {
    fn originate(
        &self,
        target: &str,
        headers: Vec<(String, String)>,
    ) -> BoxFuture<'_, Result<LegParts>> {
        let target = target.to_string();
        Box::pin(async move {
            let call = Voip::originate(self, &target, headers).await?;
            Ok(leg_from_parts(media_io::into_parts(call)))
        })
    }
    fn drain(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.drain_abandoned())
    }
}

impl CallSource for Voip {
    fn next_call(&self) -> BoxFuture<'_, Option<Box<dyn Incoming>>> {
        Box::pin(async move {
            Voip::next_call(self)
                .await
                .map(|c| Box::new(RvoipIncoming(c)) as Box<dyn Incoming>)
        })
    }
}

// ---------------------------------------------------------------- engine

/// How [`Engine::serve`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Served {
    /// The stop signal fired and the drain ran.
    Stopped,
    /// The SIP stack stopped on its own; active calls were hung up. Exit non-zero.
    SipStopped,
}

struct Slot {
    bridge: tokio::sync::Mutex<Option<BridgeHandle>>,
    hangup: Box<dyn Hangup>,
    /// Cancelled when the slot is removed (stops the watcher).
    gone: CancellationToken,
    /// When the call was accepted (wall clock, for the Calls API).
    since: SystemTime,
}

/// A call whose `accept()` is in flight.
struct Accepting {
    /// A hangup was requested meanwhile: the call is hung up once accepted.
    hangup: bool,
    /// When the accept started.
    since: SystemTime,
}

#[derive(Default)]
struct SlotMaps {
    map: HashMap<String, Arc<Slot>>,
    /// Calls whose `accept()` is in flight.
    accepting: HashMap<String, Accepting>,
}

/// What [`Slots::take_or_flag`] did.
enum Taken {
    /// The call was tracked: the caller now owns its teardown.
    Slot(Arc<Slot>),
    /// The call is being accepted: it is hung up once accepted.
    Flagged,
    /// The call is being accepted and a hangup was already requested.
    AlreadyFlagged,
    /// Not a call of this engine (or already gone).
    Unknown,
}

/// Accepted calls and calls being accepted, under ONE lock: moving a call from "accepting" to
/// "accepted" and a hangup looking for it can never interleave.
#[derive(Default)]
struct Slots(Mutex<SlotMaps>);

impl Slots {
    fn lock(&self) -> std::sync::MutexGuard<'_, SlotMaps> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }
    fn begin_accept(&self, id: &str) {
        self.lock().accepting.insert(
            id.to_string(),
            Accepting {
                hangup: false,
                since: SystemTime::now(),
            },
        );
    }
    /// The accept failed: forget it.
    fn abort_accept(&self, id: &str) {
        self.lock().accepting.remove(id);
    }
    /// The accept succeeded: the call becomes tracked, built by `make` from the accept's start
    /// time (the call's `since` does not move). Returns the slot and whether a hangup was
    /// requested while it was being accepted.
    fn finish_accept(&self, id: &str, make: impl FnOnce(SystemTime) -> Slot) -> (Arc<Slot>, bool) {
        let mut g = self.lock();
        let (since, requested) = g
            .accepting
            .remove(id)
            .map_or((SystemTime::now(), false), |a| (a.since, a.hangup));
        let slot = Arc::new(make(since));
        g.map.insert(id.to_string(), slot.clone());
        (slot, requested)
    }
    /// Take a tracked call, or flag one being accepted so it is hung up once accepted.
    fn take_or_flag(&self, id: &str) -> Taken {
        let mut g = self.lock();
        if let Some(s) = g.map.remove(id) {
            return Taken::Slot(s);
        }
        match g.accepting.get_mut(id) {
            Some(a) if a.hangup => Taken::AlreadyFlagged,
            Some(a) => {
                a.hangup = true;
                Taken::Flagged
            }
            None => Taken::Unknown,
        }
    }

    /// Hosted calls as the Calls API shows them: tracked calls and calls being accepted,
    /// except those already being hung up.
    fn infos(&self) -> Vec<CallInfo> {
        let g = self.lock();
        let tracked = g
            .map
            .iter()
            .map(|(id, s)| hosted_info(id, s.since, "active"));
        let accepting = g
            .accepting
            .iter()
            .filter(|(_, a)| !a.hangup)
            .map(|(id, a)| hosted_info(id, a.since, "setup"));
        tracked.chain(accepting).collect()
    }
    fn info(&self, id: &str) -> Option<CallInfo> {
        let g = self.lock();
        if let Some(s) = g.map.get(id) {
            return Some(hosted_info(id, s.since, "active"));
        }
        g.accepting
            .get(id)
            .filter(|a| !a.hangup)
            .map(|a| hosted_info(id, a.since, "setup"))
    }

    fn get(&self, id: &str) -> Option<Arc<Slot>> {
        self.lock().map.get(id).cloned()
    }
    fn take(&self, id: &str) -> Option<Arc<Slot>> {
        self.lock().map.remove(id)
    }
    fn all(&self) -> Vec<String> {
        self.lock().map.keys().cloned().collect()
    }
}

fn hosted_info(id: &str, since: SystemTime, state: &'static str) -> CallInfo {
    CallInfo {
        call_id: id.to_string(),
        kind: CallKind::Hosted,
        anchor_id: None,
        since,
        legs: vec![LegInfo {
            leg: "A",
            role: "caller",
            state,
        }],
        direction: "inbound",
        state: "answered",
    }
}

impl Slot {
    /// Stop the watcher and close the bridge.
    async fn retire(&self) {
        self.gone.cancel();
        if let Some(b) = self.bridge.lock().await.take() {
            b.close().await;
        }
    }

    /// Our side ends the call: the bridge and listen stream are closed first, so they never
    /// outlive the call even if the BYE hangs (the service gives up on it after 2 s).
    async fn end_local(&self) {
        self.retire().await;
        self.hangup.hangup().await;
    }
}

/// The engine VAD pool, set once at startup (`Engine::with_vad_pool`); empty = VAD not offered.
type VadCell = Arc<std::sync::OnceLock<Arc<engine_vad::VadPool>>>;

struct Control(Arc<Slots>, VadCell);

/// The stream config for a `listen` action. `capabilities` is present only when the action asked
/// for `vad` or `maxBufferMs`; `vad` is on only when the pool exists.
pub fn listen_config(
    l: &ListenAction,
    url: url::Url,
    metadata: Value,
    pool_present: bool,
) -> ListenConfig {
    let max_buffer_ms = if l.bidirectional.enabled {
        l.bidirectional.max_buffer_ms.unwrap_or(2000)
    } else {
        2000
    };
    let vad_on = l.vad.is_some() && pool_present;
    let asked = l.vad.is_some() || l.bidirectional.max_buffer_ms.is_some();
    ListenConfig {
        url,
        sample_rate: l.sample_rate,
        bidirectional: l.bidirectional.enabled,
        metadata,
        max_buffer_ms,
        capabilities: asked.then(
            || serde_json::json!({"vad": vad_on, "marks": true, "maxBufferMs": max_buffer_ms}),
        ),
        vad_params: if vad_on { l.vad.clone() } else { None },
    }
}

impl CallControl for Control {
    fn start_stream<'a>(
        &'a self,
        call_id: &'a str,
        l: &'a ListenAction,
    ) -> engine_calls::service::BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let url = url::Url::parse(&l.url).map_err(|_| "url is not a valid URL".to_string())?;
            if url.scheme() != "ws" {
                return Err("only ws:// stream urls are supported".into());
            }
            if l.sample_rate < 50 || l.sample_rate > 96_000 || !l.sample_rate.is_multiple_of(50) {
                return Err("sample_rate must be a multiple of 50 up to 96000".into());
            }
            let slot = self.0.get(call_id).ok_or("call is gone")?;
            let guard = slot.bridge.lock().await;
            let bridge = guard.as_ref().ok_or("call is gone")?;
            // The application's metadata fields sit at the top level of the first frame, next to
            // callSid/callId/from/to (already merged into `l.metadata` by the service).
            let meta = Value::Object(l.metadata.clone());
            bridge.set_suppress_dtmf(!l.pass_dtmf);
            bridge
                .start_stream(listen_config(l, url, meta, self.1.get().is_some()))
                .await
                .map_err(|e| e.to_string())
        })
    }

    fn stop_stream<'a>(&'a self, call_id: &'a str) -> engine_calls::service::BoxFuture<'a, ()> {
        Box::pin(async move {
            if let Some(slot) = self.0.get(call_id)
                && let Some(b) = slot.bridge.lock().await.as_ref()
            {
                b.stop_stream().await;
            }
        })
    }

    fn hangup<'a>(&'a self, call_id: &'a str) -> engine_calls::service::BoxFuture<'a, ()> {
        Box::pin(async move {
            // Removing the slot first means the SIP-side end event this triggers is not
            // reported back to the service as a second end of the call.
            // Not accepted yet: the hangup is applied as soon as the accept completes.
            if let Taken::Slot(slot) = self.0.take_or_flag(call_id) {
                slot.end_local().await;
            }
        })
    }
}

#[derive(Clone)]
pub struct Engine {
    svc: CallService,
    slots: Arc<Slots>,
    metrics: Arc<Metrics>,
    media_watch: Option<MediaWatch>,
    /// Media anchoring (`ANCHOR_NEXT_HOP_URI` set): B legs are anchored instead of routed to an application.
    anchor: Option<(Anchor, TrustedSources)>,
    /// The fork dial-in front door (needs the anchor: forks attach to anchored calls).
    forks: Option<Arc<ForkDoor>>,
    /// Set by `shutdown`: anchor B legs are refused with 503 from then on.
    draining: Arc<std::sync::atomic::AtomicBool>,
    /// Sources whose anchor, fork and handover headers are believed (`ANCHOR_TRUSTED_SOURCES`). Hosted INVITEs from
    /// anyone else reach the application without them. Empty = nobody.
    trust: TrustedSources,
    /// Header names the engine reads (neutral defaults unless configured).
    names: Arc<HeaderNames>,
    /// Header prefixes removed from hosted INVITEs of untrusted sources.
    strip: StripPrefixes,
    /// Outbound calling (`OUTBOUND_*`); `None` = off.
    outbound: Option<Arc<Outbound>>,
    /// Engine VAD pool for hosted listen streams (`VAD_MODEL_PATH`); unset = not offered.
    vad: VadCell,
}

impl Engine {
    pub fn new(cfg: Config, metrics: Arc<Metrics>) -> Engine {
        for (n, h) in [
            ("sip_invites_total", "INVITEs received"),
            ("sip_answered_total", "INVITEs answered with 200 OK"),
            ("sip_rejects_total", "INVITEs rejected"),
            (
                "rtp_timeouts_total",
                "Calls released because their RTP stopped (RTP_TIMEOUT_SECS)",
            ),
            (
                "rtp_timeouts_engine_total",
                "RTP timeouts detected by the engine's own watchdog (subset of rtp_timeouts_total)",
            ),
        ] {
            metrics.describe(n, h);
            metrics.register_counter(n);
        }
        for n in [
            "rtp_packets_in_total",
            "rtp_packets_out_total",
            "rtp_silence_frames_out_total",
            "stream_frames_in_total",
            "stream_frames_out_total",
            "stream_send_dropped_frames_total",
            "stream_kill_audio_total",
            "playout_dropped_frames_total",
            "bridge_events_dropped_total",
        ] {
            metrics.register_counter(n);
        }
        crate::vad::register_metrics(&metrics);
        let slots = Arc::new(Slots::default());
        let vad: VadCell = Arc::default();
        let svc = CallService::new(
            cfg,
            metrics.clone(),
            Arc::new(Control(slots.clone(), vad.clone())),
        );
        Engine {
            svc,
            slots,
            metrics,
            media_watch: MediaWatch::from_secs(crate::voip::DEFAULT_RTP_TIMEOUT),
            anchor: None,
            forks: None,
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            trust: TrustedSources::default(),
            names: Arc::new(HeaderNames::default()),
            strip: StripPrefixes::default(),
            outbound: None,
            vad,
        }
    }

    /// Offer engine VAD on hosted `listen` streams (call once, before serving). Starts the sync of
    /// the pool's counters into `/metrics`; needs a tokio runtime.
    pub fn with_vad_pool(self, pool: Arc<engine_vad::VadPool>) -> Engine {
        if self.vad.set(pool.clone()).is_ok() {
            crate::vad::spawn_stats_sync(pool, self.metrics.clone());
        }
        self
    }

    /// Enable outbound calling: [`OutboundDialer::place`] originates through `orig`, then runs the
    /// call as a hosted call whose app is the requested `APP_ROUTES` key.
    pub fn with_outbound(mut self, cfg: OutboundConfig, orig: Arc<dyn COriginator>) -> Engine {
        crate::outbound::register_metrics(&self.metrics);
        self.outbound = Some(Arc::new(Outbound::new(cfg, orig)));
        self
    }

    /// How long a finished outbound call stays readable (default 60 s). Call right after
    /// [`Engine::with_outbound`], before the engine is cloned.
    pub fn with_outbound_retention(mut self, d: Duration) -> Engine {
        if let Some(o) = self.outbound.as_mut().and_then(Arc::get_mut) {
            o.retention = d;
        }
        self
    }

    /// Sources whose anchor, fork and handover headers reach the hosted application (`ANCHOR_TRUSTED_SOURCES`);
    /// from any other source they are removed. Set by [`Engine::with_anchor`] too.
    pub fn with_trust(mut self, trust: TrustedSources) -> Engine {
        self.trust = trust;
        self
    }

    /// Read and write the anchoring headers under these names (default: neutral names).
    pub fn with_header_names(mut self, names: Arc<HeaderNames>) -> Engine {
        self.names = names;
        self
    }

    /// Header prefixes removed from hosted INVITEs of untrusted sources (`UNTRUSTED_STRIP_PREFIXES`).
    pub fn with_strip_prefixes(mut self, strip: StripPrefixes) -> Engine {
        self.strip = strip;
        self
    }

    /// Enable anchoring: an INVITE carrying the fork-allow and anchor-id headers from a
    /// `trust`ed source becomes leg B of an anchored call (leg C goes to the anchor's target).
    /// Without this, every INVITE takes the route path exactly as before.
    pub fn with_anchor(mut self, anchor: Anchor, trust: TrustedSources) -> Engine {
        self.trust = trust.clone();
        self.anchor = Some((anchor, trust));
        self
    }

    /// Enable fork dial-ins (the fork-auth header) through `door`. Only used together with
    /// [`Engine::with_anchor`]; without a door a dial-in is refused 404.
    pub fn with_forks(mut self, door: Arc<ForkDoor>) -> Engine {
        self.forks = Some(door);
        self
    }

    /// Set (or with `None` disable) the engine's own RTP inactivity watchdog. Call before
    /// `run`/`serve`; the default follows `RTP_TIMEOUT_SECS`'s default (30 s).
    pub fn with_media_watch(mut self, w: Option<MediaWatch>) -> Engine {
        self.media_watch = w;
        self
    }

    pub fn service(&self) -> &CallService {
        &self.svc
    }

    /// The engine's active calls, hosted and (when anchoring is on) anchored, for the Calls API.
    /// Call after [`Engine::with_anchor`].
    pub fn directory(&self) -> Arc<dyn CallDirectory> {
        Arc::new(EngineDirectory {
            slots: self.slots.clone(),
            svc: self.svc.clone(),
            outbound: self.outbound.clone(),
            anchored: self
                .anchor
                .as_ref()
                .map(|(a, _)| AnchoredDirectory::new(a.registry().clone())),
        })
    }

    /// Accept INVITEs until the source ends.
    pub async fn run(&self, source: Arc<dyn CallSource>) {
        while let Some(call) = source.next_call().await {
            self.metrics.inc("sip_invites_total");
            tokio::spawn(self.clone().handle(call));
        }
    }

    /// Accept INVITEs until `stop` fires, then drain: the accept loop keeps running (new INVITEs
    /// get 503) while active calls are hung up, for up to `drain`.
    ///
    /// If the SIP stack stops first, active calls are hung up (same drain) and
    /// [`Served::SipStopped`] is returned: the process must then exit non-zero.
    pub async fn serve(
        &self,
        source: Arc<dyn CallSource>,
        stop: impl std::future::Future<Output = ()>,
        drain: Duration,
    ) -> Served {
        let e = self.clone();
        let mut run = tokio::spawn(async move { e.run(source).await });
        let outcome = tokio::select! {
            _ = &mut run => {
                tracing::error!(active_calls = self.svc.active_calls(), "SIP stack stopped; hanging up active calls");
                Served::SipStopped
            }
            _ = stop => Served::Stopped,
        };
        self.shutdown(drain).await;
        run.abort();
        // Calls the service no longer tracks but that are still bridged (should not happen).
        // Bounded so the whole stop stays inside the compose grace period (drain + 2 s < 15 s).
        let leftovers = async {
            for id in self.slots.all() {
                if let Some(slot) = self.slots.take(&id) {
                    slot.end_local().await;
                }
            }
        };
        let _ = tokio::time::timeout(Duration::from_secs(2), leftovers).await;
        outcome
    }

    /// Stop accepting (new INVITEs get 503), hang up active calls, wait up to `wait` in total.
    ///
    /// Hosted calls, anchored calls, fork legs and outbound attempts still dialing (their CANCELs
    /// are sent) drain concurrently inside the same `wait`: new hosted INVITEs, anchor B legs and
    /// dial-ins get 503 at once; an anchor B still setting up C gets 503 (C cancelled or hung up);
    /// live anchored calls get BYE on B and C; fork legs get BYE when their call ends. All BYEs
    /// are awaited until `wait` runs out.
    pub async fn shutdown(&self, wait: Duration) {
        self.draining
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let anchors = async {
            if let Some((anchor, _)) = &self.anchor {
                anchor.shutdown().await;
            }
        };
        let forks = async {
            if let Some(door) = &self.forks {
                door.drain().await;
            }
        };
        let outbound = async {
            if let Some(o) = &self.outbound {
                o.drain().await;
            }
        };
        let all = async {
            tokio::join!(self.svc.shutdown(wait), anchors, forks, outbound);
        };
        if tokio::time::timeout(wait, all).await.is_err() {
            tracing::warn!(
                active_calls = self.svc.active_calls(),
                "calls still up after the drain wait"
            );
        }
    }

    /// An anchored B leg: C is originated, B answered once C is, then the relay runs.
    async fn handle_anchor(
        self,
        call: Box<dyn Incoming>,
        anchor_id: String,
        forks: Vec<crate::anchor::ForkEntry>,
    ) {
        let Some((anchor, _)) = &self.anchor else {
            return call.reject(500);
        };
        let Some(b) = call.anchor_b() else {
            tracing::error!(anchor_id = %anchor_id, "this call source cannot anchor");
            return;
        };
        match anchor.accept_b_leg(b, anchor_id.clone(), forks).await {
            Ok(mut a) => {
                self.metrics.inc("sip_answered_total");
                tracing::info!(event = "voice.anchor.started", anchor_id = %a.anchor_id, forks = a.forks.len(), "call anchored");
                while let Some(ev) = a.events.recv().await {
                    match ev {
                        AnchorEvent::CLegReinvite(sig) => {
                            self.metrics.inc("anchor_handler_changes_total");
                            let h = ah::HandlerChange::from_headers(&sig.headers, &self.names);
                            tracing::info!(event = "voice.anchor.handler_changed", anchor_id = %anchor_id, seq = ?h.seq, handler = ?h.id, node = ?h.node, "handler changed on leg C");
                        }
                        AnchorEvent::Ended { by } => {
                            tracing::info!(event = "voice.anchor.ended", anchor_id = %anchor_id, ?by, "anchored call ended");
                            break;
                        }
                    }
                }
            }
            Err(e) => {
                self.metrics.inc("sip_rejects_total");
                tracing::warn!(anchor_id = %anchor_id, error = %e, "anchor failed");
            }
        }
    }

    /// A fork dial-in: answered with send-only streams of an anchored call, or refused.
    /// Runs until the fork leg ends.
    async fn handle_fork(self, call: Box<dyn Incoming>) {
        let Some(door) = self.forks.clone() else {
            // Unreachable from `handle` (refused 404 before classification); kept fail-closed.
            self.metrics.inc("sip_rejects_total");
            return call.reject(404);
        };
        let Some(inv) = call.fork() else {
            tracing::error!("this call source cannot take fork dial-ins");
            return;
        };
        if self.draining.load(std::sync::atomic::Ordering::SeqCst) {
            self.metrics.inc("sip_rejects_total");
            door.deny(inv, 503, "draining");
            return;
        }
        match door.handle_dialin(inv).await {
            Ok(leg) => {
                self.metrics.inc("sip_answered_total");
                leg.finished().await;
            }
            Err(_) => self.metrics.inc("sip_rejects_total"),
        }
    }

    async fn handle(self, call: Box<dyn Incoming>) {
        let mut info = call.info();
        // A dial-in never takes the route path: without a fork front door (no anchoring on
        // this instance) it is refused, so a recorder can never end up recording a hosted call.
        if self.forks.is_none() && ah::header(&info.headers, &self.names.fork_auth).is_some() {
            self.metrics.inc("sip_rejects_total");
            tracing::warn!(
                event = "voice.fork.denied",
                reason = "no_fork_door",
                code = 404,
                source = %info.source.ip(),
                "fork dial-in on an instance without the fork front door"
            );
            return call.reject(404);
        }
        if let Some((_, trust)) = &self.anchor {
            match ah::classify(&info.headers, &self.names, &self.metrics) {
                ah::Role::Anchor {
                    anchor_id,
                    allow: forks,
                } => {
                    if self.draining.load(std::sync::atomic::Ordering::SeqCst) {
                        self.metrics.inc("sip_rejects_total");
                        return call.reject(503);
                    }
                    if !trust.allows(info.source.ip()) {
                        self.metrics.inc("anchor_untrusted_total");
                        self.metrics.inc("sip_rejects_total");
                        tracing::warn!(source = %info.source.ip(), "anchor INVITE from an untrusted source refused");
                        return call.reject(403);
                    }
                    return self.handle_anchor(call, anchor_id, forks).await;
                }
                ah::Role::Invalid => {
                    self.metrics.inc("sip_rejects_total");
                    return call.reject(400);
                }
                // Fork dial-in: the door runs its own ordered checks (token, offer, anchor id,
                // allowlist, source, rate, jti); the anchor trust list does not apply.
                ah::Role::Fork => return self.handle_fork(call).await,
                ah::Role::Hosted => {}
            }
        }
        // Credentials never reach the hosted application.
        info.headers = ah::strip_secret_headers(info.headers, &self.names);
        // Nor anchor, fork and handover headers from a source that is not trusted to set them.
        if !self.trust.allows(info.source.ip()) {
            let before = info.headers.len();
            info.headers = self.strip.strip_untrusted(info.headers, &self.names);
            if info.headers.len() != before {
                tracing::debug!(source = %info.source.ip(), "untrusted-prefix headers from an untrusted source removed");
            }
        }
        let id = info.call_id.clone();
        let mut cancel = call.cancelled();
        let mut cancel_seen = false;
        let setup = self.svc.new_call(info);
        tokio::pin!(setup);
        let res = loop {
            tokio::select! {
                biased;
                r = &mut setup => break r,
                c = &mut cancel, if !cancel_seen => {
                    cancel_seen = true;
                    if c.is_ok() {
                        self.svc.call_ended(&id, EndReason::Cancelled);
                    }
                }
            }
        };
        drop(cancel);
        match res {
            Err(Reject { code }) => {
                self.metrics.inc("sip_rejects_total");
                call.reject(code);
            }
            Ok(_) => {
                self.slots.begin_accept(&id);
                match call.accept().await {
                    Err(e) => {
                        self.slots.abort_accept(&id);
                        tracing::warn!(call_id = %id, error = %e, "accept failed");
                        self.svc.call_ended(&id, EndReason::Failed);
                    }
                    Ok(acc) => {
                        self.metrics.inc("sip_answered_total");
                        self.attach(id, acc).await;
                    }
                }
            }
        }
    }

    async fn attach(&self, id: String, acc: Accepted) -> CancellationToken {
        let Accepted {
            io,
            ended,
            hangup,
            media,
        } = acc;
        let bridge = bridge::spawn(
            io,
            BridgeConfig {
                vad_pool: self.vad.get().cloned(),
                ..Default::default()
            },
            self.metrics.clone(),
        );
        let events = bridge.events();
        let (slot, hangup_requested) = self.slots.finish_accept(&id, |since| Slot {
            bridge: tokio::sync::Mutex::new(Some(bridge)),
            hangup,
            gone: CancellationToken::new(),
            since,
        });
        tokio::spawn(
            self.clone()
                .watch(id.clone(), events, ended, slot.gone.clone()),
        );
        if let Some(w) = self.media_watch {
            tokio::spawn(
                self.clone()
                    .watch_media(id.clone(), media, w, slot.gone.clone()),
            );
        }
        if hangup_requested || !self.svc.call_answered(&id) {
            // The call ended while it was being accepted: tear the accepted call down.
            if let Some(slot) = self.slots.take(&id) {
                slot.end_local().await;
            }
        }
        slot.gone.clone()
    }

    /// One outbound attempt: originate, then hand the answered leg to the call app.
    async fn dial(
        self,
        ob: Arc<Outbound>,
        id: String,
        req: OutboundRequest,
        target: String,
        cancel: CancellationToken,
    ) {
        // `biased` + cancel first: an attempt started after the drain began never originates.
        let res = tokio::select! {
            biased;
            _ = cancel.cancelled() => None,
            r = tokio::time::timeout(req.timeout, ob.orig.originate(&target, req.headers.clone())) => Some(r),
        };
        let parts = match res {
            None => return self.dial_end(&ob, &id, Outcome::Cancelled),
            Some(Err(_)) => return self.dial_end(&ob, &id, Outcome::Timeout),
            Some(Ok(Err(e))) => {
                tracing::warn!(call_id = %id, error = %e, "outbound call failed");
                return self.dial_end(&ob, &id, Outcome::Failed);
            }
            Some(Ok(Ok(p))) => p,
        };
        // Cancelled (hang up, drain) just as the callee answered: BYE it, the app is never told.
        if cancel.is_cancelled() {
            parts.hangup.hangup().await;
            return self.dial_end(&ob, &id, Outcome::Cancelled);
        }
        let source = crate::outbound::uri_host(&req.to)
            .and_then(|h| h.parse::<std::net::IpAddr>().ok())
            .map_or_else(|| ([0, 0, 0, 0], 0).into(), |ip| (ip, 0).into());
        let info = NewCall {
            call_id: id.clone(),
            from: req.from.clone().unwrap_or_default(),
            to: req.to.clone(),
            request_uri: req.to.clone(),
            headers: req.headers.clone(),
            source,
            direction: Direction::Outbound,
            route_key: Some(req.app.clone()),
        };
        if self.svc.new_call(info).await.is_err() {
            // The callee answered but the app will not take the call: BYE it. The service has
            // already sent the app its one `completed` (if the app got `session:new`), so none
            // is sent from here.
            parts.hangup.hangup().await;
            return self.dial_end(&ob, &id, Outcome::AppDeclined);
        }
        // A hang up or the drain during the app handshake (the call still shows as `dialing`):
        // the service already tracks the call, so it hears the end, and the callee gets BYE.
        if !ob.mark_answered(&id) {
            self.svc.call_ended(&id, EndReason::Cancelled);
            parts.hangup.hangup().await;
            return self.dial_end(&ob, &id, Outcome::Cancelled);
        }
        self.metrics.inc(Outcome::Answered.metric());
        self.slots.begin_accept(&id);
        let gone = self.attach(id.clone(), Accepted::from(parts)).await;
        // The call lives on as a hosted call; when its slot is retired it is completed.
        tokio::spawn(async move {
            gone.cancelled().await;
            ob.set_state(&id, OutboundState::Completed);
        });
    }

    fn dial_end(&self, ob: &Outbound, id: &str, outcome: Outcome) {
        self.metrics.inc(outcome.metric());
        ob.set_state(id, OutboundState::Failed);
    }

    /// The engine's RTP inactivity watchdog for one call. Ends with the call (`gone`). When it
    /// fires it owns the teardown only if it takes the slot (as every other end path does):
    /// the service hears `Timeout` (call:status completed), the bridge closes, the caller gets BYE.
    async fn watch_media(
        self,
        id: String,
        probe: Box<dyn MediaProbe>,
        w: MediaWatch,
        gone: CancellationToken,
    ) {
        let mut last: Option<u64> = None;
        let mut idle_since = tokio::time::Instant::now();
        loop {
            tokio::select! {
                _ = gone.cancelled() => return,
                _ = tokio::time::sleep(w.poll) => {}
            }
            let now = tokio::time::Instant::now();
            match probe.activity().await {
                Some(a) if a.on_hold => {
                    idle_since = now;
                    last = Some(a.packets_received);
                }
                Some(a) => {
                    if last != Some(a.packets_received) {
                        last = Some(a.packets_received);
                        idle_since = now;
                    }
                }
                None => idle_since = now, // unknown: never counted as idle
            }
            if now.duration_since(idle_since) < w.timeout {
                continue;
            }
            if let Some(slot) = self.slots.take(&id) {
                self.metrics.inc("rtp_timeouts_total");
                self.metrics.inc("rtp_timeouts_engine_total");
                tracing::warn!(call_id = %id, timeout_s = w.timeout.as_secs_f64(), "no inbound RTP: hanging up");
                self.svc.call_ended(&id, EndReason::Timeout);
                slot.end_local().await;
            }
            return;
        }
    }

    /// Forwards bridge events to the service and reports the end of the call.
    async fn watch(
        self,
        id: String,
        mut events: tokio::sync::mpsc::Receiver<BridgeEvent>,
        mut ended: oneshot::Receiver<EndReason>,
        gone: CancellationToken,
    ) {
        let mut events_open = true;
        loop {
            tokio::select! {
                _ = gone.cancelled() => return,
                e = events.recv(), if events_open => match e {
                    Some(BridgeEvent::StreamClosed { code, reason }) => {
                        self.svc.media_event(&id, MediaEvent::StreamClosed { code, reason });
                    }
                    Some(BridgeEvent::Dtmf { digit, .. }) => {
                        self.svc.media_event(&id, MediaEvent::Dtmf { digit });
                    }
                    None => events_open = false,
                },
                why = &mut ended => {
                    let why = why.unwrap_or(EndReason::RemoteBye);
                    // Only a call still tracked here ended remotely; one we hung up is gone.
                    if let Some(slot) = self.slots.take(&id) {
                        if why == EndReason::Timeout {
                            self.metrics.inc("rtp_timeouts_total");
                            tracing::warn!(call_id = %id, "RTP timeout: rvoip released the call");
                        }
                        self.svc.call_ended(&id, why);
                        slot.retire().await;
                    }
                    return;
                }
            }
        }
    }
}

impl OutboundDialer for Engine {
    fn place(&self, req: OutboundRequest) -> Result<String, PlaceError> {
        self.place_call(req).inspect_err(|e| {
            self.metrics.inc(crate::outbound::reject_metric(e));
            tracing::info!(reason = e.reason(), "outbound call refused");
        })
    }

    fn knows_app(&self, key: &str) -> bool {
        self.svc.has_route(key)
    }
}

impl Engine {
    /// The checks, in order: off, draining, invalid, destination not allowed, too many live
    /// calls, rate. Then the attempt runs in a tracked task; the call id is returned at once.
    pub fn place_call(&self, req: OutboundRequest) -> Result<String, PlaceError> {
        let Some(ob) = self.outbound.clone() else {
            return Err(PlaceError::Disabled);
        };
        if self.draining.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(PlaceError::Draining);
        }
        let Some(host) = crate::outbound::uri_host(&req.to) else {
            return Err(PlaceError::Invalid("to must be a sip: URI".into()));
        };
        if req.timeout.is_zero() || req.timeout > OutboundRequest::MAX_TIMEOUT {
            return Err(PlaceError::Invalid(
                "timeout must be between 1 ms and 120 s".into(),
            ));
        }
        if !ob.allows(host) {
            return Err(PlaceError::NotAllowed);
        }
        let Some(target) = ob.target(&req.to) else {
            return Err(PlaceError::Invalid("to must be a sip: URI".into()));
        };
        let id = uuid::Uuid::new_v4().to_string();
        let cancel = ob.admit(&id)?;
        let task = self
            .clone()
            .dial(ob.clone(), id.clone(), req, target, cancel);
        ob.tasks.spawn(task);
        Ok(id)
    }
}

// ---------------------------------------------------------------- call directory

/// Hosted calls (the engine's slots) and anchored calls (the anchor's registry).
struct EngineDirectory {
    slots: Arc<Slots>,
    svc: CallService,
    outbound: Option<Arc<Outbound>>,
    anchored: Option<AnchoredDirectory>,
}

impl EngineDirectory {
    /// A hosted call that was placed by us is outbound and its leg is the callee.
    fn tag(&self, mut i: CallInfo) -> CallInfo {
        if self
            .outbound
            .as_ref()
            .is_some_and(|o| o.is_outbound(&i.call_id))
        {
            i.direction = "outbound";
            for l in &mut i.legs {
                l.role = "callee";
            }
        }
        i
    }
}

impl CallDirectory for EngineDirectory {
    fn list(&self) -> Vec<CallInfo> {
        let mut v: Vec<CallInfo> = self
            .slots
            .infos()
            .into_iter()
            .map(|i| self.tag(i))
            .collect();
        // Outbound calls not (yet or any more) hosted: dialing, finished.
        if let Some(o) = &self.outbound {
            let have: std::collections::HashSet<String> =
                v.iter().map(|i| i.call_id.clone()).collect();
            v.extend(o.infos().into_iter().filter(|i| !have.contains(&i.call_id)));
        }
        v.sort_by(|a, b| a.since.cmp(&b.since).then(a.call_id.cmp(&b.call_id)));
        if let Some(a) = &self.anchored {
            v.extend(a.list());
        }
        v
    }

    fn get(&self, call_id: &str) -> Option<CallInfo> {
        self.slots
            .info(call_id)
            .map(|i| self.tag(i))
            .or_else(|| self.outbound.as_ref().and_then(|o| o.info(call_id)))
            .or_else(|| self.anchored.as_ref().and_then(|a| a.get(call_id)))
    }

    fn anchored(&self, call_id: &str) -> Option<crate::anchor::AnchoredCallRef> {
        if self.slots.info(call_id).is_some() {
            return None;
        }
        self.anchored.as_ref().and_then(|a| a.anchored(call_id))
    }

    /// A hosted call is ended exactly as on a SIP-side end: whoever takes the slot (here, the
    /// call's watcher on a remote BYE, the media watchdog, the call app's hangup) owns the
    /// teardown, so the caller gets one BYE and the call app one `completed`. A call still being
    /// accepted is flagged under the same lock and hung up as soon as its accept completes.
    fn hang_up(&self, call_id: &str) -> BoxFuture<'_, bool> {
        let call_id = call_id.to_string();
        Box::pin(async move {
            match self.slots.take_or_flag(&call_id) {
                Taken::Slot(slot) => {
                    tracing::info!(call_id = %call_id, "hangup requested through the Calls API");
                    // The call app hears the end (`completed`); its own hangup then finds no slot.
                    self.svc.call_ended(&call_id, EndReason::RemoteBye);
                    // The BYE can retransmit for a while: never hold the API request on it.
                    tokio::spawn(async move { slot.end_local().await });
                    true
                }
                Taken::Flagged => {
                    tracing::info!(call_id = %call_id, "hangup requested through the Calls API during accept");
                    // The service ends the call now; `attach` sends the BYE once the 200 OK is out.
                    self.svc.call_ended(&call_id, EndReason::RemoteBye);
                    true
                }
                Taken::AlreadyFlagged => false,
                Taken::Unknown => {
                    // Still dialing: abandon the attempt (CANCEL).
                    if self
                        .outbound
                        .as_ref()
                        .is_some_and(|o| o.cancel_dialing(&call_id))
                    {
                        return true;
                    }
                    match &self.anchored {
                        Some(a) => a.hang_up(&call_id).await,
                        None => false,
                    }
                }
            }
        })
    }
}

#[cfg(test)]
mod listen_config_tests {
    use super::*;

    fn action(vad: bool, bidi: bool, max_buffer: Option<u32>) -> ListenAction {
        let mut v = serde_json::json!({
            "verb": "listen", "url": "ws://x/y", "sampleRate": 16000,
            "bidirectionalAudio": {"enabled": bidi}
        });
        if let Some(m) = max_buffer {
            v["bidirectionalAudio"]["maxBufferMs"] = m.into();
        }
        if vad {
            v["vad"] = serde_json::json!({"enabled": true});
        }
        match engine_calls::actions::parse_actions(&v).remove(0) {
            engine_calls::actions::Action::Listen(l) => l,
            _ => panic!("not a listen"),
        }
    }

    fn cfg(l: &ListenAction, pool: bool) -> ListenConfig {
        listen_config(l, "ws://x/y".parse().unwrap(), Value::Null, pool)
    }

    #[test]
    fn plain_listen_is_unchanged() {
        let c = cfg(&action(false, true, None), true);
        assert!(c.capabilities.is_none() && c.vad_params.is_none());
        assert_eq!(c.max_buffer_ms, 2000);
    }

    #[test]
    fn vad_disabled_block_is_plain_listen() {
        let mut v = serde_json::json!({
            "verb": "listen", "url": "ws://x/y", "sampleRate": 16000,
            "vad": {"enabled": false}
        });
        let l = match engine_calls::actions::parse_actions(&v).remove(0) {
            engine_calls::actions::Action::Listen(l) => l,
            _ => panic!("not a listen"),
        };
        v["vad"] = serde_json::Value::Null;
        let c = cfg(&l, true);
        assert!(c.capabilities.is_none() && c.vad_params.is_none());
    }

    #[test]
    fn vad_capability_follows_the_pool() {
        let l = action(true, false, None);
        let c = cfg(&l, true);
        assert_eq!(
            c.capabilities.unwrap(),
            serde_json::json!({"vad": true, "marks": true, "maxBufferMs": 2000})
        );
        assert!(c.vad_params.is_some());
        let c = cfg(&l, false);
        assert_eq!(c.capabilities.unwrap()["vad"], false);
        assert!(c.vad_params.is_none());
    }

    #[test]
    fn max_buffer_applies_only_when_bidirectional() {
        let c = cfg(&action(false, true, Some(60000)), false);
        assert_eq!(c.max_buffer_ms, 60000);
        assert_eq!(c.capabilities.unwrap()["maxBufferMs"], 60000);
        let c = cfg(&action(false, false, Some(60000)), false);
        assert_eq!(c.max_buffer_ms, 2000);
        assert_eq!(c.capabilities.unwrap()["maxBufferMs"], 2000);
    }
}
