//! Outbound calling: configuration (`OUTBOUND_*`).
//!
//! Outbound is ON when `OUTBOUND_PROXY_URI` or `OUTBOUND_TO_ALLOW` is set, never both (startup
//! error). Proxy mode: every INVITE goes to the proxy as `sip:<user of to>@<proxy host:port>`; the
//! `to` host is not used and destination filtering is the proxy's/SBC's job. Direct mode: the
//! INVITE goes straight to the `to` host, which must be in the allowlist. Both unset: outbound is
//! off.

use crate::anchor::COriginator;
use crate::anchor_headers::{source_matches, source_spec_valid};
use crate::directory::{CallInfo, CallKind, LegInfo};
use std::collections::{HashMap, VecDeque};
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

const DEFAULT_MAX_CONCURRENT: usize = 100;
const DEFAULT_CPS: u32 = 10;

/// Where outbound INVITEs go.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutboundMode {
    /// Every INVITE goes to this SIP URI.
    Proxy(String),
    /// The INVITE goes to the `to` host, which must be in the allowlist.
    Direct,
}

/// Destination addresses or CIDRs outbound calls may reach.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllowList(Vec<String>);

impl AllowList {
    pub fn contains(&self, ip: IpAddr) -> bool {
        self.0.iter().any(|s| source_matches(s, ip))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboundConfig {
    pub mode: OutboundMode,
    /// Set in direct mode only (proxy mode refuses `OUTBOUND_TO_ALLOW`).
    pub allow: Option<AllowList>,
    pub max_concurrent: usize,
    pub cps: u32,
}

fn positive<T: std::str::FromStr + PartialOrd + Default>(
    get: &dyn Fn(&str) -> Option<String>,
    var: &str,
    default: T,
) -> Result<T, String> {
    match get(var)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
    {
        None => Ok(default),
        Some(v) => match v.parse::<T>() {
            Ok(n) if n > T::default() => Ok(n),
            _ => Err(format!("{var} must be a positive integer")),
        },
    }
}

impl OutboundConfig {
    /// `Ok(None)` when outbound is off (neither proxy nor allowlist set). Both set is an error.
    pub fn from_lookup(
        get: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Option<OutboundConfig>, String> {
        let set = |var: &str| {
            get(var)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let proxy = set("OUTBOUND_PROXY_URI");
        let allow_raw = set("OUTBOUND_TO_ALLOW");
        if let Some(p) = &proxy {
            if !p.starts_with("sip:") {
                return Err("OUTBOUND_PROXY_URI must be a SIP URI starting with sip:".into());
            }
            if uri_host(p).is_none() {
                return Err("OUTBOUND_PROXY_URI must be a SIP URI with a host".into());
            }
            if allow_raw.is_some() {
                return Err(
                    "OUTBOUND_TO_ALLOW applies to direct mode only; filter destinations \
                     in the SBC/proxy (unset OUTBOUND_TO_ALLOW or OUTBOUND_PROXY_URI)"
                        .into(),
                );
            }
        }
        let allow = match allow_raw {
            None => None,
            Some(raw) => {
                let specs: Vec<String> = raw
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
                if specs.is_empty() || !specs.iter().all(|s| source_spec_valid(s)) {
                    return Err(
                        "OUTBOUND_TO_ALLOW must be comma-separated IP addresses or CIDRs".into(),
                    );
                }
                Some(AllowList(specs))
            }
        };
        let max_concurrent = positive(get, "OUTBOUND_MAX_CONCURRENT", DEFAULT_MAX_CONCURRENT)?;
        let cps = positive(get, "OUTBOUND_CPS", DEFAULT_CPS)?;
        let mode = match proxy {
            Some(uri) => OutboundMode::Proxy(uri),
            None if allow.is_some() => OutboundMode::Direct,
            None => return Ok(None),
        };
        Ok(Some(OutboundConfig {
            mode,
            allow,
            max_concurrent,
            cps,
        }))
    }

    pub fn from_env() -> Result<Option<OutboundConfig>, String> {
        OutboundConfig::from_lookup(&|k| std::env::var(k).ok())
    }
}

// ---------------------------------------------------------------- dialer types

/// How long a finished outbound call (completed or failed) stays readable.
pub const DEFAULT_RETENTION: Duration = Duration::from_secs(60);

/// One outbound call to place.
#[derive(Debug, Clone)]
pub struct OutboundRequest {
    /// The callee, a `sip:` URI.
    pub to: String,
    /// The caller identity shown to the app as `from` (the SIP From of the INVITE is rvoip's own).
    pub from: Option<String>,
    /// The `APP_ROUTES` key of the application that runs the call.
    pub app: String,
    /// How long the callee may take to answer (default 30 s, max 120 s).
    pub timeout: Duration,
    /// Extra headers on the INVITE.
    pub headers: Vec<(String, String)>,
}

impl OutboundRequest {
    pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
    pub const MAX_TIMEOUT: Duration = Duration::from_secs(120);
}

/// Why a call was not placed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlaceError {
    Disabled,
    Draining,
    NotAllowed,
    TooMany,
    RateLimited,
    Invalid(String),
}

impl PlaceError {
    /// The `reason` label of `outbound_rejected_total`.
    pub fn reason(&self) -> &'static str {
        match self {
            PlaceError::Disabled => "disabled",
            PlaceError::Draining => "draining",
            PlaceError::NotAllowed => "not_allowed",
            PlaceError::TooMany => "too_many",
            PlaceError::RateLimited => "rate_limited",
            PlaceError::Invalid(_) => "invalid",
        }
    }
}

/// Where an outbound call is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboundState {
    Dialing,
    Answered,
    Completed,
    Failed,
}

impl OutboundState {
    pub fn as_str(self) -> &'static str {
        match self {
            OutboundState::Dialing => "dialing",
            OutboundState::Answered => "answered",
            OutboundState::Completed => "completed",
            OutboundState::Failed => "failed",
        }
    }
}

/// Places outbound calls. Implemented by the engine.
pub trait OutboundDialer: Send + Sync {
    /// Start dialing; returns the call id at once. The call is tracked until it ends.
    fn place(&self, req: OutboundRequest) -> Result<String, PlaceError>;
    /// Whether `key` is an `APP_ROUTES` key (check it before `place`).
    fn knows_app(&self, key: &str) -> bool;
}

const REJECT_METRICS: [&str; 6] = [
    "outbound_rejected_total{reason=\"disabled\"}",
    "outbound_rejected_total{reason=\"draining\"}",
    "outbound_rejected_total{reason=\"not_allowed\"}",
    "outbound_rejected_total{reason=\"too_many\"}",
    "outbound_rejected_total{reason=\"rate_limited\"}",
    "outbound_rejected_total{reason=\"invalid\"}",
];

const OUTCOME_METRICS: [&str; 5] = [
    "outbound_calls_total{outcome=\"answered\"}",
    "outbound_calls_total{outcome=\"failed\"}",
    "outbound_calls_total{outcome=\"timeout\"}",
    "outbound_calls_total{outcome=\"app_declined\"}",
    "outbound_calls_total{outcome=\"cancelled\"}",
];

/// How an attempt ended (each counted once).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Answered,
    Failed,
    Timeout,
    AppDeclined,
    Cancelled,
}

impl Outcome {
    pub fn metric(self) -> &'static str {
        OUTCOME_METRICS[self as usize]
    }
}

pub fn reject_metric(e: &PlaceError) -> &'static str {
    REJECT_METRICS[match e {
        PlaceError::Disabled => 0,
        PlaceError::Draining => 1,
        PlaceError::NotAllowed => 2,
        PlaceError::TooMany => 3,
        PlaceError::RateLimited => 4,
        PlaceError::Invalid(_) => 5,
    }]
}

/// Registers the outbound counters at 0.
pub fn register_metrics(m: &engine_common::health::Metrics) {
    m.describe(
        "outbound_calls_total",
        "Outbound call attempts by outcome (answered, failed, timeout, app_declined, cancelled)",
    );
    m.describe(
        "outbound_rejected_total",
        "Outbound calls refused before dialing, by reason",
    );
    for n in REJECT_METRICS.iter().chain(OUTCOME_METRICS.iter()) {
        m.register_counter(n);
    }
}

// ---------------------------------------------------------------- SIP URI helpers

/// `(user, host, rest-after-@)` of a `sip:`/`sips:` URI; the host has no brackets or port.
fn split_uri(uri: &str) -> Option<(Option<&str>, &str, &str)> {
    if uri
        .chars()
        .any(|c| c.is_whitespace() || c == '<' || c == '>')
    {
        return None;
    }
    let lower = uri.get(..5).map(str::to_ascii_lowercase);
    let rest = match lower.as_deref() {
        Some("sips:") => &uri[5..],
        _ if uri.get(..4).is_some_and(|p| p.eq_ignore_ascii_case("sip:")) => &uri[4..],
        _ => return None,
    };
    let rest = rest.split('?').next().unwrap_or("");
    let (user, hostpart) = match rest.rfind('@') {
        Some(i) => (Some(&rest[..i]), &rest[i + 1..]),
        None => (None, rest),
    };
    let hostport = hostpart.split(';').next().unwrap_or("");
    let host = match hostport.strip_prefix('[') {
        Some(r) => r.split(']').next()?,
        None => hostport.split(':').next().unwrap_or(""),
    };
    (!host.is_empty()).then_some((user, host, hostpart))
}

/// The host of a SIP URI (None when it is not a valid `sip:`/`sips:` URI).
pub fn uri_host(uri: &str) -> Option<&str> {
    split_uri(uri).map(|(_, h, _)| h)
}

/// Where the INVITE for `to` is sent in proxy mode.
///
/// rvoip's `invite()` takes only the Request-URI and has no separate outbound-proxy setting
/// (a `Route` header is not used for next-hop resolution), so the proxy is the INVITE target and
/// the callee's user part is carried in the Request-URI user: `sip:<user of to>@<proxy host:port>`.
/// The callee's host is dropped: the proxy routes by the user part, like the anchor's leg C.
pub fn proxy_target(proxy: &str, to: &str) -> Option<String> {
    let (_, _, proxy_hostpart) = split_uri(proxy)?;
    let (user, _, _) = split_uri(to)?;
    let user = user.map(|u| u.split(':').next().unwrap_or(u));
    Some(match user {
        Some(u) if !u.is_empty() => format!("sip:{u}@{proxy_hostpart}"),
        _ => format!("sip:{proxy_hostpart}"),
    })
}

// ---------------------------------------------------------------- tracking

/// `cps` tokens per second, burst `cps`.
struct TokenBucket {
    cap: f64,
    tokens: f64,
    last: Instant,
}

impl TokenBucket {
    fn new(cps: u32) -> TokenBucket {
        TokenBucket {
            cap: cps as f64,
            tokens: cps as f64,
            last: Instant::now(),
        }
    }
    fn take(&mut self) -> bool {
        let now = Instant::now();
        let dt = now.duration_since(self.last).as_secs_f64();
        self.last = now;
        self.tokens = (self.tokens + dt * self.cap).min(self.cap);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

struct Rec {
    state: OutboundState,
    since: SystemTime,
    /// When it completed or failed.
    finished: Option<Instant>,
    cancel: CancellationToken,
}

/// The call map plus the finished calls in finish order, so a prune only touches expired entries.
#[derive(Default)]
struct Table {
    calls: HashMap<String, Rec>,
    /// `(finished at, id)`, oldest first; an entry is stale if the record is gone or finished again.
    finished: VecDeque<(Instant, String)>,
}

/// The outbound state shared by the engine: config, originator, live and recently finished calls.
pub struct Outbound {
    pub cfg: OutboundConfig,
    pub orig: Arc<dyn COriginator>,
    pub retention: Duration,
    /// Dialing tasks (the drain waits for their CANCELs).
    pub tasks: TaskTracker,
    /// Cancelled at shutdown: every dialing attempt is abandoned.
    pub cancel: CancellationToken,
    bucket: Mutex<TokenBucket>,
    calls: Mutex<Table>,
}

fn leg(state: OutboundState) -> LegInfo {
    LegInfo {
        leg: "A",
        role: "callee",
        state: match state {
            OutboundState::Dialing => "setup",
            OutboundState::Answered => "active",
            OutboundState::Completed | OutboundState::Failed => "ended",
        },
    }
}

fn info(id: &str, r: &Rec) -> CallInfo {
    CallInfo {
        call_id: id.to_string(),
        kind: CallKind::Hosted,
        anchor_id: None,
        since: r.since,
        legs: vec![leg(r.state)],
        direction: "outbound",
        state: r.state.as_str(),
    }
}

impl Outbound {
    pub fn new(cfg: OutboundConfig, orig: Arc<dyn COriginator>) -> Outbound {
        let bucket = Mutex::new(TokenBucket::new(cfg.cps));
        Outbound {
            cfg,
            orig,
            retention: DEFAULT_RETENTION,
            tasks: TaskTracker::new(),
            cancel: CancellationToken::new(),
            bucket,
            calls: Mutex::default(),
        }
    }

    /// Locks the table after dropping finished calls older than `retention` (amortised O(1)).
    fn lock(&self) -> std::sync::MutexGuard<'_, Table> {
        let mut g = self.calls.lock().unwrap_or_else(|p| p.into_inner());
        let keep = self.retention;
        while g.finished.front().is_some_and(|(t, _)| t.elapsed() >= keep) {
            if let Some((t, id)) = g.finished.pop_front()
                && g.calls.get(&id).is_some_and(|r| r.finished == Some(t))
            {
                g.calls.remove(&id);
            }
        }
        g
    }

    /// Checks `to` against the allowlist (a host that is not an IP literal never passes when set).
    pub fn allows(&self, host: &str) -> bool {
        match &self.cfg.allow {
            None => true,
            Some(a) => host.parse::<IpAddr>().is_ok_and(|ip| a.contains(ip)),
        }
    }

    /// The INVITE target for `to`.
    pub fn target(&self, to: &str) -> Option<String> {
        match &self.cfg.mode {
            OutboundMode::Direct => Some(to.to_string()),
            OutboundMode::Proxy(p) => proxy_target(p, to),
        }
    }

    /// Admits a call (live count, then rate) and tracks it as dialing. Returns its cancel token.
    pub fn admit(&self, id: &str) -> Result<CancellationToken, PlaceError> {
        let mut g = self.lock();
        let live = g
            .calls
            .values()
            .filter(|r| matches!(r.state, OutboundState::Dialing | OutboundState::Answered))
            .count();
        if live >= self.cfg.max_concurrent {
            return Err(PlaceError::TooMany);
        }
        if !self.bucket.lock().unwrap_or_else(|p| p.into_inner()).take() {
            return Err(PlaceError::RateLimited);
        }
        let cancel = self.cancel.child_token();
        g.calls.insert(
            id.to_string(),
            Rec {
                state: OutboundState::Dialing,
                since: SystemTime::now(),
                finished: None,
                cancel: cancel.clone(),
            },
        );
        Ok(cancel)
    }

    pub fn set_state(&self, id: &str, state: OutboundState) {
        let mut g = self.lock();
        if let Some(r) = g.calls.get_mut(id) {
            r.state = state;
            if matches!(state, OutboundState::Completed | OutboundState::Failed) {
                let now = Instant::now();
                r.finished = Some(now);
                g.finished.push_back((now, id.to_string()));
            }
        }
    }

    /// The app took the call: `Answered`, unless a cancel (hang up, drain) came in meanwhile.
    /// Decided under the table lock, so a `cancel_dialing` that returned true is never lost.
    pub fn mark_answered(&self, id: &str) -> bool {
        match self.lock().calls.get_mut(id) {
            Some(r) if !r.cancel.is_cancelled() => {
                r.state = OutboundState::Answered;
                true
            }
            _ => false,
        }
    }

    pub fn is_outbound(&self, id: &str) -> bool {
        self.lock().calls.contains_key(id)
    }

    pub fn info(&self, id: &str) -> Option<CallInfo> {
        self.lock().calls.get(id).map(|r| info(id, r))
    }

    pub fn infos(&self) -> Vec<CallInfo> {
        self.lock()
            .calls
            .iter()
            .map(|(id, r)| info(id, r))
            .collect()
    }

    /// Abandon a call that is still dialing. False for any other state or an unknown id.
    pub fn cancel_dialing(&self, id: &str) -> bool {
        match self.lock().calls.get(id) {
            Some(r) if r.state == OutboundState::Dialing && !r.cancel.is_cancelled() => {
                r.cancel.cancel();
                true
            }
            _ => false,
        }
    }

    /// Shutdown: abandon every dialing attempt and wait for the CANCELs to go out.
    pub async fn drain(&self) {
        self.cancel.cancel();
        self.tasks.close();
        self.tasks.wait().await;
        self.orig.drain().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn cfg(pairs: &[(&str, &str)]) -> Result<Option<OutboundConfig>, String> {
        let m: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        OutboundConfig::from_lookup(&|k| m.get(k).cloned())
    }

    #[test]
    fn off_when_both_unset() {
        assert_eq!(cfg(&[]), Ok(None));
    }

    #[test]
    fn proxy_mode() {
        let c = cfg(&[("OUTBOUND_PROXY_URI", "sip:10.0.0.5:5060")])
            .unwrap()
            .unwrap();
        assert_eq!(c.mode, OutboundMode::Proxy("sip:10.0.0.5:5060".into()));
        assert_eq!(c.max_concurrent, 100);
        assert_eq!(c.cps, 10);
        assert!(c.allow.is_none());
    }

    #[test]
    fn direct_mode_needs_allowlist() {
        let c = cfg(&[("OUTBOUND_TO_ALLOW", "10.1.0.0/16,127.0.0.1")])
            .unwrap()
            .unwrap();
        assert_eq!(c.mode, OutboundMode::Direct);
        let a = c.allow.unwrap();
        assert!(a.contains("10.1.2.3".parse().unwrap()));
        assert!(!a.contains("10.2.0.1".parse().unwrap()));
        assert!(a.contains("127.0.0.1".parse().unwrap()));
    }

    #[test]
    fn rejects_bad_values() {
        assert!(
            cfg(&[
                ("OUTBOUND_TO_ALLOW", "127.0.0.1"),
                ("OUTBOUND_MAX_CONCURRENT", "0")
            ])
            .is_err()
        );
        assert!(cfg(&[("OUTBOUND_TO_ALLOW", "127.0.0.1"), ("OUTBOUND_CPS", "abc")]).is_err());
        assert!(cfg(&[("OUTBOUND_PROXY_URI", "http://x")]).is_err());
        assert!(cfg(&[("OUTBOUND_TO_ALLOW", "not-an-ip")]).is_err());
        assert!(cfg(&[("OUTBOUND_TO_ALLOW", "10.0.0.0/33")]).is_err());
    }

    #[test]
    fn allowlist_with_proxy_is_refused() {
        let e = cfg(&[
            ("OUTBOUND_PROXY_URI", "sip:p:5060"),
            ("OUTBOUND_TO_ALLOW", "10.0.0.0/8"),
        ])
        .unwrap_err();
        assert!(
            e.contains("OUTBOUND_TO_ALLOW applies to direct mode only"),
            "{e}"
        );
        assert!(e.contains("filter destinations in the SBC/proxy"), "{e}");
    }

    #[test]
    fn proxy_uri_needs_a_host() {
        for bad in ["sip:", "sip:u@", "sip:;lr", "sip:u@:5060"] {
            let e = cfg(&[("OUTBOUND_PROXY_URI", bad)]).unwrap_err();
            assert!(e.contains("with a host"), "{bad}: {e}");
        }
        assert!(cfg(&[("OUTBOUND_PROXY_URI", "sip:p.example;lr")]).is_ok());
        assert!(cfg(&[("OUTBOUND_PROXY_URI", "sip:[2001:db8::1]:5060")]).is_ok());
    }

    #[test]
    fn uri_host_forms() {
        assert_eq!(uri_host("sip:+15551@10.1.2.3"), Some("10.1.2.3"));
        assert_eq!(
            uri_host("sip:+15551@10.1.2.3:5070;transport=udp"),
            Some("10.1.2.3")
        );
        assert_eq!(uri_host("sips:bob@host.example"), Some("host.example"));
        assert_eq!(uri_host("sip:[2001:db8::1]:5060"), Some("2001:db8::1"));
        assert_eq!(uri_host("sip:a@b?X=1"), Some("b"));
        assert_eq!(uri_host("tel:+1555"), None);
        assert_eq!(uri_host("sip:"), None);
        assert_eq!(uri_host("sip:a@"), None);
        assert_eq!(uri_host("sip:a b@c"), None);
    }

    #[test]
    fn proxy_target_keeps_user_drops_host() {
        assert_eq!(
            proxy_target("sip:10.0.0.5:5060", "sip:+15551@carrier.example").as_deref(),
            Some("sip:+15551@10.0.0.5:5060")
        );
        assert_eq!(
            proxy_target("sip:u@10.0.0.5:5060;lr", "sip:+15551:pw@1.2.3.4").as_deref(),
            Some("sip:+15551@10.0.0.5:5060;lr")
        );
        assert_eq!(
            proxy_target("sip:10.0.0.5", "sip:1.2.3.4").as_deref(),
            Some("sip:10.0.0.5")
        );
    }

    #[test]
    fn token_bucket_bursts_then_refuses() {
        let mut b = TokenBucket::new(2);
        assert!(b.take());
        assert!(b.take());
        assert!(!b.take());
    }
}

#[cfg(test)]
mod prune_tests {
    use super::*;
    use crate::anchor::LegParts;
    use crate::bridge::BoxFuture;

    struct NoOrig;
    impl COriginator for NoOrig {
        fn originate(
            &self,
            _target: &str,
            _headers: Vec<(String, String)>,
        ) -> BoxFuture<'_, anyhow::Result<LegParts>> {
            Box::pin(async { Err(anyhow::anyhow!("unused")) })
        }
    }

    fn ob(retention: Duration) -> Outbound {
        let cfg = OutboundConfig {
            mode: OutboundMode::Direct,
            allow: None,
            max_concurrent: 100_000,
            cps: 1_000_000,
        };
        let mut o = Outbound::new(cfg, Arc::new(NoOrig));
        o.retention = retention;
        o
    }

    fn finish(o: &Outbound, n: usize) {
        for i in 0..n {
            let id = format!("f{i}");
            o.admit(&id).unwrap();
            o.set_state(&id, OutboundState::Completed);
        }
    }

    #[test]
    fn finished_calls_are_pruned_after_retention() {
        let o = ob(Duration::from_millis(5));
        finish(&o, 3);
        std::thread::sleep(Duration::from_millis(50));
        assert!(o.infos().is_empty());
    }

    #[test]
    fn live_calls_are_never_pruned() {
        let o = ob(Duration::from_millis(5));
        o.admit("dial").unwrap();
        o.admit("ans").unwrap();
        assert!(o.mark_answered("ans"));
        finish(&o, 1000);
        std::thread::sleep(Duration::from_millis(50));
        let mut ids: Vec<_> = o.infos().into_iter().map(|i| i.call_id).collect();
        ids.sort();
        assert_eq!(ids, ["ans", "dial"]);
    }

    #[test]
    fn prune_touches_only_expired_entries() {
        let o = ob(Duration::from_millis(5));
        finish(&o, 10_000);
        std::thread::sleep(Duration::from_millis(50));
        o.admit("live").unwrap();
        let g = o.lock();
        assert!(g.finished.is_empty());
        assert_eq!(g.calls.len(), 1);
        assert!(g.calls.contains_key("live"));
    }
}
