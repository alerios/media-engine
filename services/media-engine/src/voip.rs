//! Thin wrapper over rvoip-sip's `UnifiedCoordinator` in full media mode (`MediaMode::Enabled`).
//! Per-call audio comes from `SessionHandle::audio()` (decoded 8 kHz PCM `AudioFrame`s).
//!
//! Events: rvoip publishes every session event on one broadcast bus, and every subscriber sees
//! every event of every call (a lagging subscriber loses events). So the engine holds exactly
//! two subscriptions, whatever the number of calls: the control stream that yields INVITEs, and
//! one [`Router`] that forwards CANCEL and DTMF to the call they belong to. The end of a call is
//! not taken from the bus at all: `SessionHandle::wait_for_end` reads the session's exact
//! lifecycle, which cannot be lost.

use crate::anchor::ReinviteSignal;
use anyhow::{Context, anyhow};
use rvoip_sip::{
    AudioReceiver, AudioSender, Config, Event, EventReceiver, MediaMode, SessionHandle,
    UnifiedCoordinator,
};
use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};

/// Default RFC 4028 Session-Expires (seconds) and Min-SE.
pub const DEFAULT_SESSION_EXPIRES: u32 = 1200;
pub const DEFAULT_MIN_SE: u32 = 90;
/// Default RTP inactivity timeout (seconds).
pub const DEFAULT_RTP_TIMEOUT: u64 = 30;

/// Prefixes of the teardown reasons rvoip's active-call media watchdog uses
/// (`rvoip-sip` 0.5.1, `schedule_active_call_media_timeout_if_current`). The engine keeps that
/// watchdog off, but should it ever be enabled its end is still reported as a timeout.
const RTP_TIMEOUT_REASONS: [&str; 2] = [
    "Active call released after RTP was idle",
    "Active call released after no RTP was received",
];

/// True if rvoip ended the call because its RTP stopped (or never started).
pub fn is_rtp_timeout(reason: &str) -> bool {
    RTP_TIMEOUT_REASONS.iter().any(|p| reason.starts_with(p))
}

#[derive(Debug, Clone)]
pub struct VoipConfig {
    /// SIP listen address (UDP and TCP).
    pub sip_bind: SocketAddr,
    /// Address advertised in Via/Contact and in the SDP `c=`/`o=` lines. May be an address that
    /// is not on any interface (EC2 elastic IP, docker/k8s node IP).
    pub advertise_ip: IpAddr,
    /// Interface address the RTP sockets bind to (`MEDIA_BIND_IP`, default: the `SIP_BIND` IP).
    /// Must be an address of this host (or unspecified).
    pub media_bind_ip: IpAddr,
    pub rtp_port_min: u16,
    pub rtp_port_max: u16,
    /// RFC 4028 Session-Expires offered (seconds); 0 disables.
    pub session_expires: u32,
    pub min_se: u32,
    /// Hang up an answered call whose RTP stopped, or never started, for this many seconds
    /// outside a hold; 0 disables. Enforced by the engine (`engine::MediaWatch`), not rvoip.
    pub rtp_timeout_secs: u64,
}

fn parse_or<T: std::str::FromStr>(
    get: &dyn Fn(&str) -> Option<String>,
    key: &str,
    default: &str,
) -> anyhow::Result<T>
where
    T::Err: std::fmt::Display,
{
    let v = get(key).unwrap_or_else(|| default.to_string());
    v.parse::<T>()
        .map_err(|e| anyhow!("invalid {key}={v:?}: {e}"))
}

impl VoipConfig {
    /// Loopback-friendly config for tests: bind, advertise and RTP all on `sip_bind`'s IP.
    pub fn local(sip_bind: SocketAddr, rtp_port_min: u16, rtp_port_max: u16) -> VoipConfig {
        VoipConfig {
            sip_bind,
            advertise_ip: sip_bind.ip(),
            media_bind_ip: sip_bind.ip(),
            rtp_port_min,
            rtp_port_max,
            session_expires: DEFAULT_SESSION_EXPIRES,
            min_se: DEFAULT_MIN_SE,
            rtp_timeout_secs: DEFAULT_RTP_TIMEOUT,
        }
    }

    pub fn from_env() -> anyhow::Result<Self> {
        Self::from_lookup(&|k| std::env::var(k).ok())
    }

    /// [`VoipConfig::from_env`] over any variable source.
    pub fn from_lookup(get: &dyn Fn(&str) -> Option<String>) -> anyhow::Result<Self> {
        let sip_bind: SocketAddr = parse_or(get, "SIP_BIND", "0.0.0.0:5060")?;
        let advertise_ip: IpAddr = match get("SIP_ADVERTISE_IP").or_else(|| get("ADVERTISE_IP")) {
            Some(v) => v
                .parse()
                .map_err(|e| anyhow!("invalid SIP_ADVERTISE_IP: {e}"))?,
            None if sip_bind.ip().is_unspecified() => {
                tracing::warn!(
                    "SIP_BIND is {} and SIP_ADVERTISE_IP is unset: advertising 127.0.0.1 in \
                     Via/Contact/SDP, so only local callers can reach this engine; set \
                     SIP_ADVERTISE_IP to the address callers use",
                    sip_bind.ip()
                );
                "127.0.0.1".parse().unwrap()
            }
            None => sip_bind.ip(),
        };
        let media_bind_ip: IpAddr = match get("MEDIA_BIND_IP") {
            Some(v) => v
                .parse()
                .map_err(|e| anyhow!("invalid MEDIA_BIND_IP: {e}"))?,
            None => sip_bind.ip(),
        };
        Ok(Self {
            sip_bind,
            advertise_ip,
            media_bind_ip,
            rtp_port_min: parse_or(get, "RTP_PORT_MIN", "20000")?,
            rtp_port_max: parse_or(get, "RTP_PORT_MAX", "20999")?,
            session_expires: parse_or(
                get,
                "SESSION_EXPIRES",
                &DEFAULT_SESSION_EXPIRES.to_string(),
            )?,
            min_se: parse_or(get, "MIN_SE", &DEFAULT_MIN_SE.to_string())?,
            rtp_timeout_secs: parse_or(get, "RTP_TIMEOUT_SECS", &DEFAULT_RTP_TIMEOUT.to_string())?,
        })
    }

    /// The rvoip configuration. rvoip binds the RTP sockets to `local_ip` (so it must be a local
    /// address) and advertises `media_public_addr` in SDP; port 0 there keeps each call's own
    /// RTP port (rvoip test `public_rtp_addr_with_zero_port_keeps_local_port`).
    pub fn rvoip_config(&self) -> Config {
        let adv = self.advertise_ip;
        let port = self.sip_bind.port();
        let mut c = Config::local("engine", port);
        c.local_ip = self.media_bind_ip;
        c.bind_addr = self.sip_bind;
        c.local_uri = format!("sip:engine@{adv}:{port}");
        c.sip_advertised_addr = Some(SocketAddr::new(adv, port));
        c.media_public_addr = Some(SocketAddr::new(adv, 0));
        c.media_port_start = self.rtp_port_min;
        c.media_port_end = self.rtp_port_max;
        c.media_mode = MediaMode::Enabled;
        c.auto_180_ringing = false;
        // The INVITE server transaction sends 100 Trying at once (a router upstream may arm a 1 s timer on an
        // anchor B leg that only 100/180 disarms; B's 200 waits for C).
        c.auto_100_trying = true;
        if self.session_expires > 0 {
            c.session_timer_secs = Some(self.session_expires);
            c.session_timer_min_se = self.min_se;
        }
        // rvoip's active-call media watchdogs stay OFF: they ignore a peer hold (a re-INVITE with
        // a=inactive/sendonly; SIPp `sipp_peer_hold_longer_than_rtp_timeout_...` saw rvoip BYE a
        // held call), and other re-INVITEs/UPDATEs disarm them for the rest of the call.
        // `RTP_TIMEOUT_SECS` is enforced by the engine's own watchdog (`engine::MediaWatch`).
        c.active_call_no_media_timeout_secs = 0;
        c.active_call_media_idle_timeout_secs = 0;
        c
    }
}

// ---------------------------------------------------------------- event router

/// CANCELs seen for calls not (yet) registered, kept for the INVITE that is about to be handed out.
const EARLY_CANCELS: usize = 256;

#[derive(Default)]
struct Route {
    cancel: Option<oneshot::Sender<()>>,
    dtmf: Option<mpsc::Sender<char>>,
    /// Re-INVITEs the peer sent on this call (see [`Router::reinvite`]).
    reinvite: Option<mpsc::Sender<ReinviteSignal>>,
    /// The peer put the call on hold (its SDP direction is sendonly/inactive).
    held: Arc<AtomicBool>,
}

#[derive(Default)]
struct Routes {
    calls: HashMap<String, Route>,
    early_cancels: VecDeque<String>,
}

/// One bus subscription that forwards CANCEL and DTMF to the call they belong to.
#[derive(Default)]
struct Router(Mutex<Routes>);

impl Router {
    fn lock(&self) -> std::sync::MutexGuard<'_, Routes> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Register call `sid`. `reinvites`: the call consumes its re-INVITEs (only originated legs
    /// do: leg C of an anchored call). For the others rvoip answers re-INVITEs (session refresh,
    /// hold/resume) by itself and the signal is ignored without noise.
    fn register(
        self: &Arc<Self>,
        sid: &str,
        reinvites: bool,
    ) -> (
        RouteGuard,
        oneshot::Receiver<()>,
        mpsc::Receiver<char>,
        mpsc::Receiver<ReinviteSignal>,
    ) {
        let (ctx, crx) = oneshot::channel();
        let (dtx, drx) = mpsc::channel(32);
        let (rtx, rrx) = mpsc::channel(8);
        let mut r = self.lock();
        let mut route = Route {
            cancel: Some(ctx),
            dtmf: Some(dtx),
            reinvite: reinvites.then_some(rtx),
            held: Arc::new(AtomicBool::new(false)),
        };
        if let Some(i) = r.early_cancels.iter().position(|s| s == sid) {
            r.early_cancels.remove(i);
            if let Some(c) = route.cancel.take() {
                let _ = c.send(());
            }
        }
        let held = route.held.clone();
        r.calls.insert(sid.to_string(), route);
        (
            RouteGuard {
                router: self.clone(),
                sid: sid.to_string(),
                held,
            },
            crx,
            drx,
            rrx,
        )
    }

    /// Hand a re-INVITE the peer sent to the call it belongs to (leg C of an anchored call
    /// consumes them). Fed from rvoip's `Event::ReinviteReceived` in [`Router::dispatch`]; rvoip
    /// itself answers the re-INVITE and re-points the media.
    fn reinvite(&self, sid: &str, sig: ReinviteSignal) -> Reinvite {
        let g = self.lock();
        let Some(tx) = g.calls.get(sid).and_then(|r| r.reinvite.as_ref()) else {
            tracing::debug!(session = %sid, "re-INVITE on a call that does not consume them");
            return Reinvite::Ignored;
        };
        match tx.try_send(sig) {
            Ok(()) => Reinvite::Delivered,
            Err(mpsc::error::TrySendError::Closed(_)) => {
                tracing::debug!(session = %sid, "re-INVITE after the call's consumer is gone");
                Reinvite::Ignored
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                tracing::warn!(session = %sid, "re-INVITE queue full, signal dropped");
                Reinvite::Dropped
            }
        }
    }

    fn set_held(&self, sid: &str, on: bool) {
        if let Some(r) = self.lock().calls.get(sid) {
            r.held.store(on, Ordering::SeqCst);
            tracing::info!(session = %sid, held = on, "peer hold state");
        }
    }

    fn dispatch(&self, e: Event) {
        match e {
            Event::CallCancelled { call_id } => {
                let sid = call_id.as_str();
                let mut r = self.lock();
                match r.calls.get_mut(sid) {
                    Some(route) => {
                        if let Some(c) = route.cancel.take() {
                            let _ = c.send(());
                        }
                    }
                    None => {
                        if r.early_cancels.len() >= EARLY_CANCELS {
                            r.early_cancels.pop_front();
                        }
                        r.early_cancels.push_back(sid.to_string());
                    }
                }
            }
            Event::ReinviteReceived {
                call_id,
                headers,
                sdp,
                ..
            } => {
                self.reinvite(
                    call_id.as_str(),
                    ReinviteSignal {
                        headers: headers.into_iter().collect(),
                        remote_sdp: sdp,
                    },
                );
            }
            Event::RemoteCallOnHold { call_id } => self.set_held(call_id.as_str(), true),
            Event::RemoteCallResumed { call_id } => self.set_held(call_id.as_str(), false),
            Event::DtmfReceived { call_id, digit } => {
                if let Some(tx) = self
                    .lock()
                    .calls
                    .get(call_id.as_str())
                    .and_then(|r| r.dtmf.as_ref())
                    && tx.try_send(digit).is_err()
                {
                    tracing::warn!("dtmf queue full, digit dropped");
                }
            }
            _ => {}
        }
    }

    async fn run(self: Arc<Self>, mut ev: EventReceiver) {
        while let Some(e) = ev.next().await {
            self.dispatch(e);
        }
        tracing::debug!("rvoip event router stopped");
    }
}

/// What became of a re-INVITE signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reinvite {
    Delivered,
    /// The call does not consume re-INVITEs (hosted calls, anchor B legs), or its consumer is
    /// gone: rvoip answered it anyway; logged at debug only.
    Ignored,
    /// The consumer's queue is full (WARN).
    Dropped,
}

/// Removes a call's route when dropped.
struct RouteGuard {
    router: Arc<Router>,
    sid: String,
    held: Arc<AtomicBool>,
}

impl Drop for RouteGuard {
    fn drop(&mut self) {
        self.router.lock().calls.remove(&self.sid);
    }
}

// ---------------------------------------------------------------- voip

pub struct Voip {
    coord: Arc<UnifiedCoordinator>,
    incoming: tokio::sync::Mutex<EventReceiver>,
    router: Arc<Router>,
    /// CANCELs (or BYEs) of abandoned outgoing calls, so shutdown can wait for them.
    abandoned: tokio_util::task::TaskTracker,
}

impl Voip {
    pub async fn start(cfg: VoipConfig) -> anyhow::Result<Voip> {
        let coord = UnifiedCoordinator::new(cfg.rvoip_config())
            .await
            .context("rvoip coordinator")?;
        let incoming = coord.events().await.context("rvoip events")?;
        let router = Arc::new(Router::default());
        let observed = coord.events().await.context("rvoip events")?;
        tokio::spawn(router.clone().run(observed));
        Ok(Voip {
            coord,
            incoming: tokio::sync::Mutex::new(incoming),
            router,
            abandoned: tokio_util::task::TaskTracker::new(),
        })
    }

    /// Next inbound INVITE (not yet answered). `None` when the coordinator stops.
    pub async fn next_call(&self) -> Option<InboundCall> {
        let mut rx = self.incoming.lock().await;
        let call = match self.coord.next_incoming_call(&mut rx).await {
            Ok(Some(c)) => c,
            _ => return None,
        };
        drop(rx);
        // Inbound calls never consume re-INVITEs (rvoip answers them): no channel, no noise.
        let (route, cancel, dtmf, reinvites) = self.router.register(call.call_id.as_str(), false);
        let call_id = call
            .raw_request()
            .and_then(|r| r.call_id().map(|c| c.to_string()))
            .unwrap_or_else(|| call.call_id.as_str().to_string());
        let source = call
            .transport_security_context()
            .remote_addr
            .as_deref()
            .and_then(|s| s.parse().ok())
            .unwrap_or_else(|| "0.0.0.0:0".parse().unwrap());
        Some(InboundCall {
            call_id,
            from: call.from.clone(),
            to: call.to.clone(),
            request_uri: call
                .raw_request()
                .map(|r| r.uri().to_string())
                .unwrap_or_default(),
            headers: header_pairs(&call),
            source,
            inner: call,
            cancel: Mutex::new(Some(cancel)),
            dtmf,
            reinvites,
            route,
        })
    }
}

/// Hangs up an outgoing call that was abandoned (dropped future, or failed after the answer).
struct PendingOutbound(Option<SessionHandle>, tokio_util::task::TaskTracker);

impl PendingOutbound {
    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for PendingOutbound {
    fn drop(&mut self) {
        if let Some(h) = self.0.take() {
            self.1.spawn(async move {
                // On an unanswered outgoing call hangup is a CANCEL; on an answered one a BYE.
                let _ = h.hangup().await;
            });
        }
    }
}

impl Voip {
    /// Wait for the CANCELs/BYEs of abandoned outgoing calls (shutdown).
    pub async fn drain_abandoned(&self) {
        self.abandoned.close();
        self.abandoned.wait().await;
    }

    /// Send an INVITE to `target` with `headers` (rvoip's SDP offer) and wait for the answer.
    /// Dropping the returned future cancels the call.
    pub async fn originate(
        &self,
        target: &str,
        headers: Vec<(String, String)>,
    ) -> anyhow::Result<CallMedia> {
        use rvoip_sip::SipRequestOptions;
        let mut b = self.coord.invite(None, target.to_string());
        for (k, v) in headers {
            b = b
                .with_raw_header(rvoip_sip::HeaderName::Other(k.clone()), v)
                .map_err(|e| anyhow!("header {k}: {e:?}"))?;
        }
        let id = b.send().await.map_err(|e| anyhow!("INVITE failed: {e}"))?;
        let mut pending = PendingOutbound(Some(self.coord.session(&id)), self.abandoned.clone());
        let handle = self
            .coord
            .session(&id)
            .wait_for_answered(None)
            .await
            .map_err(|e| anyhow!("call not answered: {e}"))?;
        // Still armed: if the media setup fails the answered call gets BYE (never leaked).
        let (audio_tx, audio_rx) = handle
            .audio()
            .await
            .map_err(|e| anyhow!("audio tap: {e}"))?
            .split();
        pending.disarm();
        let (route, _cancel, dtmf, reinvites) = self.router.register(id.as_str(), true);
        Ok(CallMedia {
            handle,
            audio_tx,
            audio_rx,
            reinvites,
            watch: Some((dtmf, route)),
        })
    }
}

/// Header lines of the INVITE, minus credentials.
fn header_pairs(req: &rvoip_sip::IncomingCall) -> Vec<(String, String)> {
    let Some(r) = req.raw_request() else {
        return Vec::new();
    };
    let text = r.to_string();
    let head = text.split("\r\n\r\n").next().unwrap_or("");
    head.split("\r\n")
        .skip(1)
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        .filter(|(k, _)| {
            !k.eq_ignore_ascii_case("authorization")
                && !k.eq_ignore_ascii_case("proxy-authorization")
        })
        .collect()
}

pub struct InboundCall {
    /// SIP Call-ID header (falls back to the rvoip session id).
    pub call_id: String,
    pub from: String,
    pub to: String,
    /// Request-URI of the INVITE (empty when not available).
    pub request_uri: String,
    pub headers: Vec<(String, String)>,
    pub source: SocketAddr,
    pub inner: rvoip_sip::IncomingCall,
    cancel: Mutex<Option<oneshot::Receiver<()>>>,
    dtmf: mpsc::Receiver<char>,
    reinvites: mpsc::Receiver<ReinviteSignal>,
    route: RouteGuard,
}

impl InboundCall {
    pub async fn accept(self) -> anyhow::Result<CallMedia> {
        let InboundCall {
            inner,
            dtmf,
            reinvites,
            route,
            ..
        } = self;
        let handle = inner
            .accept()
            .await
            .map_err(|e| anyhow!("accept failed: {e}"))?;
        let (audio_tx, audio_rx) = handle
            .audio()
            .await
            .map_err(|e| anyhow!("audio tap: {e}"))?
            .split();
        Ok(CallMedia {
            handle,
            audio_tx,
            audio_rx,
            reinvites,
            watch: Some((dtmf, route)),
        })
    }

    /// Answer several audio m-lines of the offer (rvoip fork `accept_streams`): each answer on
    /// its own RTP port, unanswered ones with port 0. Used for fork dial-ins; the extra
    /// streams are send-only (fed through `SessionHandle::stream_audio_sender`).
    pub async fn accept_streams(
        self,
        answers: Vec<rvoip_sip::StreamAnswer>,
    ) -> anyhow::Result<SessionHandle> {
        self.inner
            .accept_streams(answers)
            .await
            .map_err(|e| anyhow!("accept failed: {e}"))
    }

    /// Fires when the caller cancels (CANCEL) before the call is answered. Callable once; a
    /// second call returns a receiver that never fires.
    pub fn cancelled(&self) -> oneshot::Receiver<()> {
        match self.cancel.lock().unwrap_or_else(|p| p.into_inner()).take() {
            Some(rx) => rx,
            None => oneshot::channel().1,
        }
    }

    pub fn reject(self, code: u16) {
        let reason = match code {
            404 => "Not Found",
            480 => "Temporarily Unavailable",
            486 => "Busy Here",
            487 => "Request Terminated",
            403 => "Forbidden",
            400 => "Bad Request",
            482 => "Loop Detected",
            501 => "Not Implemented",
            401 => "Unauthorized",
            429 => "Too Many Requests",
            488 => "Not Acceptable Here",
            500 => "Server Internal Error",
            502 => "Bad Gateway",
            504 => "Server Time-out",
            503 => "Service Unavailable",
            _ => "Rejected",
        };
        self.inner.reject(code, reason);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MediaEvent {
    Dtmf(char),
    /// The call ended; `rtp_timeout` when rvoip released it because RTP stopped.
    Ended {
        rtp_timeout: bool,
    },
}

pub struct CallMedia {
    pub handle: SessionHandle,
    pub audio_tx: AudioSender,
    pub audio_rx: AudioReceiver,
    /// Re-INVITEs the peer sends (see [`Router::reinvite`]).
    pub reinvites: mpsc::Receiver<ReinviteSignal>,
    watch: Option<(mpsc::Receiver<char>, RouteGuard)>,
}

impl CallMedia {
    /// True while the peer holds the call (rvoip `RemoteCallOnHold` .. `RemoteCallResumed`).
    /// rvoip's `SessionHandle::is_on_hold` only reflects a LOCAL hold. Call before `events()`;
    /// afterwards a flag that stays false is returned.
    pub fn remote_hold(&self) -> Arc<AtomicBool> {
        match &self.watch {
            Some((_, g)) => g.held.clone(),
            None => Arc::new(AtomicBool::new(false)),
        }
    }

    /// Per-call event stream: DTMF, then exactly one `Ended`. Callable once; later calls
    /// return a closed channel.
    pub fn events(&mut self) -> mpsc::Receiver<MediaEvent> {
        let (tx, rx) = mpsc::channel(64);
        let Some((mut dtmf, route)) = self.watch.take() else {
            return rx;
        };
        let handle = self.handle.clone();
        tokio::spawn(async move {
            let _route = route;
            let end = handle.wait_for_end(None);
            tokio::pin!(end);
            loop {
                tokio::select! {
                    biased;
                    Some(d) = dtmf.recv() => {
                        if tx.send(MediaEvent::Dtmf(d)).await.is_err() {
                            return;
                        }
                    }
                    r = &mut end => {
                        let reason = r.unwrap_or_else(|e| e.to_string());
                        tracing::debug!(%reason, "call ended");
                        let _ = tx
                            .send(MediaEvent::Ended { rtp_timeout: is_rtp_timeout(&reason) })
                            .await;
                        return;
                    }
                }
            }
        });
        rx
    }

    pub async fn hangup(&self) -> anyhow::Result<()> {
        self.handle
            .hangup()
            .await
            .map_err(|e| anyhow!("hangup failed: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn cfg(vars: &[(&str, &str)]) -> VoipConfig {
        let m: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        VoipConfig::from_lookup(&|k| m.get(k).cloned()).unwrap()
    }

    #[test]
    fn advertised_ip_is_not_the_rtp_bind_address() {
        // EC2: the elastic IP is not on any interface; RTP must bind to the private address.
        let v = cfg(&[
            ("SIP_BIND", "10.0.1.5:5060"),
            ("SIP_ADVERTISE_IP", "203.0.113.7"),
        ]);
        let c = v.rvoip_config();
        assert_eq!(
            c.local_ip,
            "10.0.1.5".parse::<IpAddr>().unwrap(),
            "RTP bind"
        );
        assert_eq!(c.bind_addr, "10.0.1.5:5060".parse().unwrap());
        assert_eq!(
            c.sip_advertised_addr,
            Some("203.0.113.7:5060".parse().unwrap())
        );
        assert_eq!(
            c.media_public_addr,
            Some("203.0.113.7:0".parse().unwrap()),
            "SDP advertises the public IP, port 0 keeps each call's RTP port"
        );
        assert_eq!(c.local_uri, "sip:engine@203.0.113.7:5060");
        c.validate().expect("rvoip accepts the config");
    }

    #[test]
    fn wildcard_bind_binds_rtp_on_all_interfaces() {
        // docker bridge / k8s: SIP_BIND 0.0.0.0, the node IP advertised.
        let v = cfg(&[
            ("SIP_BIND", "0.0.0.0:5060"),
            ("SIP_ADVERTISE_IP", "198.51.100.9"),
        ]);
        let c = v.rvoip_config();
        assert!(c.local_ip.is_unspecified());
        assert_eq!(c.media_public_addr, Some("198.51.100.9:0".parse().unwrap()));
        c.validate().expect("rvoip accepts the config");
    }

    #[test]
    fn media_bind_ip_overrides_the_rtp_bind_address() {
        let v = cfg(&[
            ("SIP_BIND", "0.0.0.0:5060"),
            ("SIP_ADVERTISE_IP", "203.0.113.7"),
            ("MEDIA_BIND_IP", "10.0.1.5"),
        ]);
        assert_eq!(
            v.rvoip_config().local_ip,
            "10.0.1.5".parse::<IpAddr>().unwrap()
        );
    }

    #[test]
    fn unset_advertise_with_wildcard_bind_falls_back_to_loopback() {
        let v = cfg(&[]);
        assert_eq!(v.advertise_ip, "127.0.0.1".parse::<IpAddr>().unwrap());
        assert!(v.media_bind_ip.is_unspecified());
        let v = cfg(&[("SIP_BIND", "192.0.2.4:5070")]);
        assert_eq!(v.advertise_ip, "192.0.2.4".parse::<IpAddr>().unwrap());
        assert_eq!(
            v.rvoip_config().sip_advertised_addr,
            Some("192.0.2.4:5070".parse().unwrap())
        );
    }

    #[test]
    fn rvoip_media_watchdogs_stay_off_rtp_timeout_is_the_engines() {
        // rvoip's watchdogs ignore a peer hold: the engine's own (hold-aware) one enforces it.
        let v = cfg(&[]);
        assert_eq!(v.rtp_timeout_secs, 30);
        let c = v.rvoip_config();
        assert_eq!(c.active_call_no_media_timeout_secs, 0);
        assert_eq!(c.active_call_media_idle_timeout_secs, 0);
        let c = cfg(&[("RTP_TIMEOUT_SECS", "5")]).rvoip_config();
        assert_eq!(c.active_call_no_media_timeout_secs, 0);
        assert_eq!(c.active_call_media_idle_timeout_secs, 0);
        assert!(
            VoipConfig::from_lookup(&|k| (k == "RTP_TIMEOUT_SECS").then(|| "x".into())).is_err()
        );
    }

    #[test]
    fn session_timer_mapping() {
        let c = cfg(&[("SESSION_EXPIRES", "600"), ("MIN_SE", "120")]).rvoip_config();
        assert_eq!(c.session_timer_secs, Some(600));
        assert_eq!(c.session_timer_min_se, 120);
        let c = cfg(&[("SESSION_EXPIRES", "0")]).rvoip_config();
        assert_eq!(c.session_timer_secs, None);
    }

    #[test]
    fn rtp_timeout_reasons_are_recognised() {
        assert!(is_rtp_timeout(
            "Active call released after RTP was idle for 30s"
        ));
        assert!(is_rtp_timeout(
            "Active call released after no RTP was received within 30s after answer"
        ));
        assert!(!is_rtp_timeout("Remote BYE"));
        assert!(!is_rtp_timeout("Local hangup"));
    }

    #[test]
    fn router_hands_a_reinvite_to_its_call_only() {
        let r = Arc::new(Router::default());
        let (_g1, _c1, _d1, mut r1) = r.register("s1", true);
        let (_g2, _c2, _d2, mut r2) = r.register("s2", true);
        let sig = ReinviteSignal {
            headers: vec![("x-handover-seq".into(), "2".into())],
            remote_sdp: None,
        };
        assert_eq!(r.reinvite("s2", sig.clone()), Reinvite::Delivered);
        assert_eq!(r2.try_recv().unwrap(), sig);
        assert!(r1.try_recv().is_err());
        assert_eq!(r.reinvite("gone", sig), Reinvite::Ignored); // no call: no panic
    }

    /// M1: a hosted call (or anchor B) never consumes re-INVITEs: a session refresh or a
    /// hold/resume is ignored quietly, never "dropped" with a WARN, however many arrive.
    #[test]
    fn reinvites_on_calls_that_do_not_consume_them_are_ignored_quietly() {
        let r = Arc::new(Router::default());
        let (_g, _c, _d, mut rx) = r.register("hosted", false);
        let sig = ReinviteSignal {
            headers: vec![("session-expires".into(), "1200".into())],
            remote_sdp: None,
        };
        for _ in 0..20 {
            assert_eq!(r.reinvite("hosted", sig.clone()), Reinvite::Ignored);
        }
        assert!(rx.try_recv().is_err());
        // a consumer that went away: quiet too
        let (_g2, _c2, _d2, rx2) = r.register("c-leg", true);
        drop(rx2);
        assert_eq!(r.reinvite("c-leg", sig.clone()), Reinvite::Ignored);
        // only a full queue of a real consumer is a dropped signal
        let (_g3, _c3, _d3, _rx3) = r.register("busy", true);
        for _ in 0..8 {
            assert_eq!(r.reinvite("busy", sig.clone()), Reinvite::Delivered);
        }
        assert_eq!(r.reinvite("busy", sig), Reinvite::Dropped);
    }

    #[test]
    fn router_routes_cancel_dtmf_and_peer_hold() {
        let r = Arc::new(Router::default());
        r.dispatch(Event::CallCancelled {
            call_id: rvoip_sip::SessionId("s1".into()),
        });
        let (_g, mut cancel, _d, _r) = r.register("s1", false);
        assert!(cancel.try_recv().is_ok());
        let (_g2, mut c2, mut d2, _r2) = r.register("s2", false);
        r.dispatch(Event::DtmfReceived {
            call_id: rvoip_sip::SessionId("s2".into()),
            digit: '5',
        });
        assert_eq!(d2.try_recv().unwrap(), '5');
        assert!(c2.try_recv().is_err());
        let held = _g2.held.clone();
        r.dispatch(Event::RemoteCallOnHold {
            call_id: rvoip_sip::SessionId("s2".into()),
        });
        assert!(held.load(Ordering::SeqCst), "peer hold sets the flag");
        r.dispatch(Event::RemoteCallResumed {
            call_id: rvoip_sip::SessionId("s2".into()),
        });
        assert!(!held.load(Ordering::SeqCst), "peer resume clears it");
        drop(_g2);
        assert!(
            !r.lock().calls.contains_key("s2"),
            "guard removes the route"
        );
    }
}
