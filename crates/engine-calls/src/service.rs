//! Per-call state machine of the call-app client (jambonz-compatible protocol; in-process, no gRPC).
//!
//! Lifecycle: `Trying` ([`CallService::new_call`] in flight: app socket opened, `session:new`
//! sent) -> `Answering` (`Answer` returned, the engine is accepting the INVITE; waiting for
//! [`CallService::call_answered`]) -> `Answered` (actions running) <-> `Streaming` (listen
//! stream active) -> `Ended`.
//!
//! * Every call has one owner task (`new_call`, then [`Actor`]). Events reach it through a
//!   channel; a terminal one that arrives before `new_call` registered the call is remembered
//!   (bounded, with TTL) and replayed at registration.
//! * Cleanup is exactly once: `Actor::end` sends `call:status completed` once, closes the
//!   app socket, and the registration guard removes the call. Child tasks are abort-on-drop.
//! * `APP_ACK_TIMEOUT_MS` (default 4000 ms, capped at 4500) bounds the `session:new` ack wait so a
//!   caller never waits long for an unresponsive application; `verb:hook` keeps 5 s.
//!
//! Reject codes returned by `new_call` (the engine sends them as the SIP final response):
//!
//! | code | cause |
//! |------|-------|
//! | 503  | draining (shutdown, also for setups still waiting on the application), more than `max_setups` concurrent setups, application unreachable |
//! | 404  | no route for the dialled number |
//! | 480  | application did not ack in time, errored, or answered with an unusable first verb |
//! | 486  | duplicate call id |
//! | 487  | the caller cancelled / the call ended before the application was contacted or acked |

use crate::actions::{Action, ListenAction};
use crate::app_socket::{ACK_TIMEOUT, AppError, AppSocket};
use crate::routes::{Routes, redact};
use engine_common::{config::env_or, health::Metrics};
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinHandle;

pub const ACCOUNT_SID: &str = "media-engine-dev";
/// Most `verb:hook` round trips in one call (guards listen -> fail -> hook -> listen loops).
const MAX_HOOKS: u32 = 60;
/// Largest accepted APP_ACK_TIMEOUT_MS: a longer wait leaves the caller ringing too long.
const MAX_ACK_TIMEOUT_MS: u64 = 4500;
/// Longest wait for a `CallControl::stop_stream` while ending a call.
const STOP_TIMEOUT: Duration = Duration::from_secs(2);

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// What the call state machine needs from the engine that owns the SIP/RTP side.
pub trait CallControl: Send + Sync + 'static {
    /// Connect the listen stream. `l.metadata` already carries `callSid`, `callId`, `from`, `to`.
    /// A later connect failure is reported as `MediaEvent::StreamClosed`.
    fn start_stream<'a>(
        &'a self,
        call_id: &'a str,
        l: &'a ListenAction,
    ) -> BoxFuture<'a, Result<(), String>>;
    fn stop_stream<'a>(&'a self, call_id: &'a str) -> BoxFuture<'a, ()>;
    /// End the call (BYE). Idempotent.
    fn hangup<'a>(&'a self, call_id: &'a str) -> BoxFuture<'a, ()>;
}

/// Which side originated the call; reported to the app as `data.direction`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Inbound,
    Outbound,
}

impl Direction {
    pub fn as_str(self) -> &'static str {
        match self {
            Direction::Inbound => "inbound",
            Direction::Outbound => "outbound",
        }
    }
}

/// An INVITE handed to the service.
#[derive(Clone, Debug)]
pub struct NewCall {
    pub call_id: String,
    pub from: String,
    pub to: String,
    /// The INVITE's Request-URI (empty when unknown). Hosted calls are routed by its user part first.
    pub request_uri: String,
    pub headers: Vec<(String, String)>,
    pub source: SocketAddr,
    pub direction: Direction,
    /// When set, the app route is exactly this `APP_ROUTES` key (no Request-URI/To/`*` lookup); unknown = 404.
    pub route_key: Option<String>,
}

/// "Accept the INVITE now."
#[derive(Debug, PartialEq, Eq)]
pub struct Answer;

/// "Refuse the INVITE with this SIP status code."
#[derive(Debug, PartialEq, Eq)]
pub struct Reject {
    pub code: u16,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MediaEvent {
    Dtmf { digit: char },
    StreamClosed { code: u16, reason: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndReason {
    RemoteBye,
    Cancelled,
    /// Media or session timeout: the far end may be gone, so the call is also hung up.
    Timeout,
    /// The accept failed.
    Failed,
}

#[derive(Clone)]
pub struct Config {
    pub routes: Routes,
    /// Wait for the `session:new` ack (`new_call` path).
    pub app_ack_timeout: Duration,
    /// Wait for a `verb:hook` ack.
    pub hook_timeout: Duration,
    /// Longest wait between `Answer` and `call_answered` (about SIP Timer H).
    pub answering_timeout: Duration,
    /// INVITEs being set up at once; more get 503.
    pub max_setups: usize,
    pub early_ttl: Duration,
    pub early_cap: usize,
    pub early_sweep: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            routes: Routes::with_default("ws://127.0.0.1:8100/app"),
            app_ack_timeout: Duration::from_millis(4000),
            hook_timeout: ACK_TIMEOUT,
            answering_timeout: Duration::from_secs(32),
            max_setups: 200,
            early_ttl: Duration::from_secs(30),
            early_cap: 10_000,
            early_sweep: Duration::from_secs(5),
        }
    }
}

impl Config {
    /// Fails on an invalid `APP_ROUTES`.
    pub fn from_env() -> Result<Config, String> {
        let d = Config::default();
        let mut ack_ms = env_or("APP_ACK_TIMEOUT_MS", 4000u64).max(100);
        if ack_ms > MAX_ACK_TIMEOUT_MS {
            tracing::warn!(
                requested = ack_ms,
                cap = MAX_ACK_TIMEOUT_MS,
                "APP_ACK_TIMEOUT_MS capped"
            );
            ack_ms = MAX_ACK_TIMEOUT_MS;
        }
        Ok(Config {
            routes: Routes::from_env()?,
            app_ack_timeout: Duration::from_millis(ack_ms),
            answering_timeout: Duration::from_secs(env_or("ANSWERING_TIMEOUT_SECS", 32u64).max(1)),
            max_setups: env_or("SIP_MAX_CONCURRENT_SETUPS", d.max_setups).max(1),
            ..d
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Answered,
    Ended(EndReason),
}

impl Kind {
    fn terminal(self) -> bool {
        !matches!(self, Kind::Answered)
    }
}

enum CallMsg {
    Event(Kind),
    Media(MediaEvent),
    Shutdown,
}

#[derive(Default)]
struct Registry {
    calls: HashMap<String, mpsc::UnboundedSender<CallMsg>>,
    early: HashMap<String, (Instant, Vec<Kind>)>,
}

struct Inner {
    cfg: Config,
    metrics: Arc<Metrics>,
    reg: Mutex<Registry>,
    control: Arc<dyn CallControl>,
    setups: Arc<Semaphore>,
    shutting_down: AtomicBool,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

#[derive(Clone)]
pub struct CallService {
    inner: Arc<Inner>,
}

/// Removes the call from the registry (and the active gauge) when dropped.
struct Registration {
    inner: Arc<Inner>,
    call_id: String,
}

impl Drop for Registration {
    fn drop(&mut self) {
        lock(&self.inner.reg).calls.remove(&self.call_id);
        self.inner.metrics.gauge_dec("active_calls");
    }
}

/// Armed once `session:new` is on the wire. If the `new_call` future is dropped (the engine
/// aborted the setup) before the call is handed to the actor, the app still gets `call:status completed` and the socket is closed.
struct CompletedGuard {
    sock: Arc<AppSocket>,
    data: Option<Value>,
}

impl CompletedGuard {
    fn fire(&mut self) {
        if let Some(d) = self.data.take() {
            self.sock.notify("call:status", d);
            let s = self.sock.clone();
            // Close can take up to 2 s: never block the caller (or a Drop) on it.
            if let Ok(h) = tokio::runtime::Handle::try_current() {
                h.spawn(async move { s.close().await });
            }
        }
    }
    fn disarm(&mut self) {
        self.data = None;
    }
}

impl Drop for CompletedGuard {
    fn drop(&mut self) {
        self.fire();
    }
}

struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Inner {
    /// Remember a terminal event for a call that is not registered. Bounded and TTL'd.
    fn remember(&self, reg: &mut Registry, call_id: &str, kind: Kind) {
        let now = Instant::now();
        if reg.early.len() >= self.cfg.early_cap {
            let ttl = self.cfg.early_ttl;
            reg.early.retain(|_, (t, _)| now.duration_since(*t) < ttl);
        }
        if let Some((_, v)) = reg.early.get_mut(call_id) {
            if v.len() < 4 {
                v.push(kind);
            }
        } else if reg.early.len() < self.cfg.early_cap {
            reg.early.insert(call_id.to_string(), (now, vec![kind]));
        } else {
            tracing::warn!("early call event table full, event dropped");
        }
    }

    /// Register a call; replays remembered events. `None` if the id is already active.
    fn register(
        self: &Arc<Self>,
        call_id: &str,
        tx: &mpsc::UnboundedSender<CallMsg>,
    ) -> Option<Registration> {
        let mut reg = lock(&self.reg);
        if reg.calls.contains_key(call_id) {
            return None;
        }
        reg.calls.insert(call_id.to_string(), tx.clone());
        self.metrics.gauge_inc("active_calls");
        if let Some((t, kinds)) = reg.early.remove(call_id)
            && t.elapsed() < self.cfg.early_ttl
        {
            for k in kinds {
                let _ = tx.send(CallMsg::Event(k));
            }
        }
        Some(Registration {
            inner: self.clone(),
            call_id: call_id.to_string(),
        })
    }
}

impl CallService {
    pub fn new(cfg: Config, metrics: Arc<Metrics>, control: Arc<dyn CallControl>) -> CallService {
        for (n, h) in [
            ("callapi_calls_total", "INVITEs handed to the call service"),
            ("active_calls", "Calls currently tracked"),
            (
                "callapi_app_ack_timeouts_total",
                "Application acks that timed out",
            ),
            ("callapi_rejects_total", "Calls rejected"),
            ("callapi_streams_started_total", "listen streams started"),
            (
                "callapi_app_errors_total",
                "Application protocol or connection errors",
            ),
        ] {
            metrics.describe(n, h);
        }
        let inner = Arc::new(Inner {
            setups: Arc::new(Semaphore::new(cfg.max_setups)),
            cfg,
            metrics,
            reg: Mutex::default(),
            control,
            shutting_down: AtomicBool::new(false),
        });
        // Periodic TTL sweep of remembered early events; ends when the service is dropped.
        let weak = Arc::downgrade(&inner);
        let every = inner.cfg.early_sweep;
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                let Some(i) = weak.upgrade() else { return };
                let ttl = i.cfg.early_ttl;
                lock(&i.reg).early.retain(|_, (t, _)| t.elapsed() < ttl);
            }
        });
        CallService { inner }
    }

    /// Whether `key` is an `APP_ROUTES` key (exact match, `*` included).
    pub fn has_route(&self, key: &str) -> bool {
        self.inner.cfg.routes.get_key(key).is_some()
    }

    pub fn active_calls(&self) -> usize {
        lock(&self.inner.reg).calls.len()
    }

    /// Remembered terminal events for calls not (yet) registered.
    pub fn early_len(&self) -> usize {
        lock(&self.inner.reg).early.len()
    }

    /// End every call (hangup + `completed`) and wait up to `wait` for them to finish.
    /// New calls are rejected with 503 from here on.
    pub async fn shutdown(&self, wait: Duration) {
        self.inner.shutting_down.store(true, Ordering::SeqCst);
        for tx in lock(&self.inner.reg).calls.values() {
            let _ = tx.send(CallMsg::Shutdown);
        }
        let end = Instant::now() + wait;
        while self.active_calls() > 0 && Instant::now() < end {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// The INVITE was accepted (200 OK sent): start running the application's actions.
    /// Returns false if the call is no longer tracked (it ended meanwhile); the caller must then
    /// hang the accepted call up itself.
    pub fn call_answered(&self, call_id: &str) -> bool {
        match lock(&self.inner.reg).calls.get(call_id) {
            Some(tx) => tx.send(CallMsg::Event(Kind::Answered)).is_ok(),
            None => false,
        }
    }

    /// The call ended on the SIP side (BYE, CANCEL, timeout, failed accept).
    pub fn call_ended(&self, call_id: &str, reason: EndReason) {
        let mut reg = lock(&self.inner.reg);
        match reg.calls.get(call_id) {
            Some(tx) => {
                let _ = tx.send(CallMsg::Event(Kind::Ended(reason)));
            }
            None => self.inner.remember(&mut reg, call_id, Kind::Ended(reason)),
        }
    }

    /// A media-side event (DTMF, listen stream closed) of a tracked call; others are dropped.
    pub fn media_event(&self, call_id: &str, ev: MediaEvent) {
        if let Some(tx) = lock(&self.inner.reg).calls.get(call_id) {
            let _ = tx.send(CallMsg::Media(ev));
        }
    }
}

fn call_data(call_sid: &str, req: &NewCall, status: &str, extra: Option<(&str, Value)>) -> Value {
    let mut d = json!({
        "call_sid": call_sid, "direction": req.direction.as_str(), "from": req.from, "to": req.to,
        "call_id": req.call_id, "call_status": status, "account_sid": ACCOUNT_SID,
    });
    if let Some((k, v)) = extra {
        d[k] = v;
    }
    d
}

enum Waited<T> {
    Done(T),
    /// The call ended (BYE, CANCEL, ...): 487.
    Ended,
    /// The engine is shutting down: 503, so the SBC/dispatcher fails the call over.
    Shutdown,
}

/// Wait for the next terminal event or shutdown; `Answered` is queued in `pend`.
async fn terminal<T>(
    rx: &mut mpsc::UnboundedReceiver<CallMsg>,
    pend: &mut VecDeque<Kind>,
) -> Waited<T> {
    loop {
        match rx.recv().await {
            Some(CallMsg::Event(k)) if !k.terminal() => pend.push_back(k),
            Some(CallMsg::Media(_)) => {}
            Some(CallMsg::Shutdown) | None => return Waited::Shutdown,
            Some(CallMsg::Event(_)) => return Waited::Ended,
        }
    }
}

impl CallService {
    /// Decide what to do with an INVITE: contact the application, then `Answer` (accept now)
    /// or `Reject` (see the module docs for the codes). On `Answer` the call stays tracked until
    /// it ends; the engine reports `call_answered` / `call_ended` / `media_event` for it.
    pub async fn new_call(&self, req: NewCall) -> Result<Answer, Reject> {
        let inner = &self.inner;
        inner.metrics.inc("callapi_calls_total");
        let reject = |code: u16| {
            inner.metrics.inc("callapi_rejects_total");
            Err(Reject { code })
        };
        if inner.shutting_down.load(Ordering::SeqCst) {
            return reject(503);
        }
        // Held until this setup finishes (answered, rejected or dropped).
        let Ok(_permit) = inner.setups.clone().try_acquire_owned() else {
            tracing::warn!(call_id = %req.call_id, "too many concurrent setups; rejecting 503");
            return reject(503);
        };
        let resolved = match &req.route_key {
            Some(k) => inner.cfg.routes.get_key(k),
            None => inner.cfg.routes.resolve_call(&req.request_uri, &req.to),
        };
        let Some(url) = resolved.map(str::to_string) else {
            tracing::warn!(call_id = %req.call_id, "no route for call");
            return reject(404);
        };
        let (tx, mut rx) = mpsc::unbounded_channel();
        let Some(reg) = inner.register(&req.call_id, &tx) else {
            tracing::warn!(call_id = %req.call_id, "duplicate call id");
            return reject(486);
        };
        // `shutdown` sets the flag before it signals the registered calls: a call registered
        // after that signal sees the flag here.
        if inner.shutting_down.load(Ordering::SeqCst) {
            return reject(503);
        }
        let call_sid = uuid::Uuid::new_v4().to_string();
        let mut pend: VecDeque<Kind> = VecDeque::new();

        // A terminal event that overtook this NewCall: nothing to start, no session yet.
        while let Ok(m) = rx.try_recv() {
            match m {
                CallMsg::Event(k) if !k.terminal() => pend.push_back(k),
                CallMsg::Shutdown => return reject(503),
                _ => {
                    tracing::info!(call_id = %req.call_id, "call ended before the application was contacted");
                    return reject(487);
                }
            }
        }

        let deadline = tokio::time::Instant::now() + inner.cfg.app_ack_timeout;
        // 1. connect
        let opened = tokio::select! {
            biased;
            w = terminal(&mut rx, &mut pend) => w,
            r = tokio::time::timeout_at(deadline, AppSocket::open(&url, &call_sid)) => Waited::Done(r),
        };
        let sock = match opened {
            Waited::Ended => return reject(487), // no session existed
            Waited::Shutdown => return reject(503),
            Waited::Done(Ok(Ok(s))) => Arc::new(s),
            Waited::Done(Ok(Err(e))) => {
                inner.metrics.inc("callapi_app_errors_total");
                tracing::warn!(call_id = %req.call_id, app = %redact(&url), error = %e, "application unreachable");
                return reject(503);
            }
            Waited::Done(Err(_)) => {
                inner.metrics.inc("callapi_app_ack_timeouts_total");
                return reject(480);
            }
        };
        let cmds = sock.commands();

        // 2. session:new and its ack
        let mut data = call_data(&call_sid, &req, "trying", None);
        data["application_sid"] = json!(&url_app_sid(&url));
        data["originating_sip_ip"] = json!(req.source.ip().to_string());
        let headers: serde_json::Map<String, Value> = req
            .headers
            .iter()
            .map(|(k, v)| (k.clone(), json!(v)))
            .collect();
        data["sip"] = json!({ "headers": headers });
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let mut guard = CompletedGuard {
            sock: sock.clone(),
            data: Some(call_data(&call_sid, &req, "completed", None)),
        };
        let acked = tokio::select! {
            biased;
            w = terminal(&mut rx, &mut pend) => w,
            r = sock.request_with("session:new", None, data, remaining) => Waited::Done(r),
        };
        // Reply first, close the socket afterwards in a task: closing can take up to 2 s and the
        // NewCall reply has a 5 s deadline. `completed` is queued before the close flushes it.
        let mut finish = |code: u16| {
            guard.fire();
            reject(code)
        };
        let actions = match acked {
            Waited::Ended => {
                tracing::info!(call_id = %req.call_id, %call_sid, "call ended during the application ack wait");
                return finish(487);
            }
            Waited::Shutdown => {
                tracing::info!(call_id = %req.call_id, %call_sid, "shutting down during the application ack wait");
                return finish(503);
            }
            Waited::Done(Ok(a)) => a,
            Waited::Done(Err(AppError::Timeout)) => {
                inner.metrics.inc("callapi_app_ack_timeouts_total");
                tracing::warn!(call_id = %req.call_id, %call_sid, "application ack timed out");
                return finish(480);
            }
            Waited::Done(Err(_)) => {
                inner.metrics.inc("callapi_app_errors_total");
                return finish(480);
            }
        };
        if let Some(Action::Listen(l)) = actions.first()
            && let Err(m) = l.validate()
        {
            sock.notify("jambonz:error", json!({ "message": m }));
            inner.metrics.inc("callapi_app_errors_total");
            tracing::info!(call_id = %req.call_id, %call_sid, "first listen action invalid, rejecting");
            return finish(480);
        }
        match actions.first() {
            Some(Action::Answer | Action::Listen(_) | Action::Pause { .. }) => {}
            first => {
                if let Some(Action::Unsupported(n)) = first {
                    sock.notify(
                        "jambonz:error",
                        json!({"message": format!("unsupported verb {n}")}),
                    );
                    inner.metrics.inc("callapi_app_errors_total");
                }
                tracing::info!(call_id = %req.call_id, %call_sid, "application declined the call");
                return finish(480);
            }
        }

        guard.disarm();
        let actor = Actor {
            inner: inner.clone(),
            req,
            call_sid: call_sid.clone(),
            sock,
            rx,
            cmds,
            state: State::Answering,
            answering_deadline: tokio::time::Instant::now() + inner.cfg.answering_timeout,
            pending: actions,
            backlog: pend,
            runner: None,
            stashed: None,
            listen_sent: Arc::new(AtomicBool::new(false)),
            hook: Arc::default(),
            hooks: 0,
            _reg: reg,
        };
        tracing::info!(call_id = %actor.req.call_id, %call_sid, app = %redact(&url), "call accepted");
        tokio::spawn(actor.run());
        Ok(Answer)
    }
}

fn url_app_sid(url: &str) -> String {
    redact(url)
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum State {
    Answering,
    Answered,
    Streaming,
    Ended,
}

enum Work {
    Actions(Vec<Action>),
    Redirect(Vec<Action>),
    Hook {
        hook: Option<String>,
        reason: String,
        code: u32,
    },
}

enum Outcome {
    Streaming,
    Hangup,
}

enum Ev {
    Msg(Option<CallMsg>),
    AppClosed,
    Redirect(Vec<Action>),
    Runner(Result<Outcome, tokio::task::JoinError>),
    AnsweringTimeout,
}

struct Actor {
    inner: Arc<Inner>,
    req: NewCall,
    call_sid: String,
    sock: Arc<AppSocket>,
    rx: mpsc::UnboundedReceiver<CallMsg>,
    cmds: mpsc::Receiver<Vec<Action>>,
    state: State,
    answering_deadline: tokio::time::Instant,
    pending: Vec<Action>,
    backlog: VecDeque<Kind>,
    runner: Option<AbortOnDrop<Outcome>>,
    stashed: Option<(String, u32)>,
    listen_sent: Arc<AtomicBool>,
    hook: Arc<Mutex<Option<String>>>,
    hooks: u32,
    _reg: Registration,
}

impl Actor {
    async fn next(&mut self) -> Ev {
        let Actor {
            rx,
            sock,
            cmds,
            runner,
            state,
            answering_deadline,
            ..
        } = self;
        tokio::select! {
            biased;
            m = rx.recv() => Ev::Msg(m),
            r = async { match runner { Some(r) => (&mut r.0).await, None => std::future::pending().await } } => Ev::Runner(r),
            _ = sock.closed() => Ev::AppClosed,
            Some(a) = cmds.recv() => Ev::Redirect(a),
            _ = tokio::time::sleep_until(*answering_deadline), if *state == State::Answering => Ev::AnsweringTimeout,
        }
    }

    async fn run(mut self) {
        while let Some(k) = self.backlog.pop_front() {
            if self.on_kind(k).await {
                return;
            }
        }
        loop {
            let done = match self.next().await {
                Ev::Msg(Some(CallMsg::Event(k))) => self.on_kind(k).await,
                Ev::Msg(Some(CallMsg::Media(m))) => self.on_media(m),
                Ev::Msg(Some(CallMsg::Shutdown) | None) => self.end(true).await,
                Ev::AnsweringTimeout => {
                    tracing::warn!(call_id = %self.req.call_id, "no ANSWERED event in time, ending call");
                    self.end(true).await
                }
                Ev::AppClosed => {
                    self.inner.metrics.inc("callapi_app_errors_total");
                    tracing::info!(call_id = %self.req.call_id, "application closed the socket");
                    self.end(true).await
                }
                Ev::Redirect(a) => {
                    self.redirect(a);
                    false
                }
                Ev::Runner(r) => {
                    self.runner = None;
                    match r {
                        Ok(Outcome::Streaming) => {
                            self.state = State::Streaming;
                            match self.stashed.take() {
                                Some((reason, code)) => self.stream_closed(reason, code),
                                None => false,
                            }
                        }
                        Ok(Outcome::Hangup) | Err(_) => self.end(true).await,
                    }
                }
            };
            if done {
                return;
            }
        }
    }

    /// Returns true when the call ended.
    async fn on_kind(&mut self, k: Kind) -> bool {
        match k {
            Kind::Ended(EndReason::Timeout) => {
                tracing::warn!(call_id = %self.req.call_id, "media or session timeout, hanging up");
                self.end(true).await
            }
            Kind::Ended(_) => self.end(false).await,
            Kind::Answered => {
                if self.state != State::Answering {
                    return false;
                }
                self.state = State::Answered;
                self.sock.notify(
                    "call:status",
                    call_data(&self.call_sid, &self.req, "in-progress", None),
                );
                let acts = std::mem::take(&mut self.pending);
                self.spawn_runner(Work::Actions(acts));
                false
            }
        }
    }

    fn on_media(&mut self, m: MediaEvent) -> bool {
        match m {
            MediaEvent::StreamClosed { code, reason } => {
                self.stream_closed(reason, u32::from(code))
            }
            MediaEvent::Dtmf { .. } => false,
        }
    }

    fn stream_closed(&mut self, reason: String, code: u32) -> bool {
        tracing::info!(call_id = %self.req.call_id, code, reason = %reason.chars().take(80).collect::<String>(), "listen stream closed");
        match self.state {
            State::Streaming => {
                self.state = State::Answered;
                self.hooks += 1;
                let hook = lock(&self.hook).clone();
                if self.hooks > MAX_HOOKS {
                    tracing::warn!(call_id = %self.req.call_id, "too many hooks, hanging up");
                    self.spawn_runner(Work::Actions(vec![Action::Hangup]));
                } else {
                    self.spawn_runner(Work::Hook { hook, reason, code });
                }
            }
            _ if self.runner.is_some() => self.stashed = Some((reason, code)),
            _ => {}
        }
        false
    }

    fn redirect(&mut self, acts: Vec<Action>) {
        tracing::info!(call_id = %self.req.call_id, n = acts.len(), "redirect command");
        self.runner = None;
        self.stashed = None;
        match self.state {
            State::Answering => self.pending = acts,
            State::Ended => {}
            _ => {
                self.state = State::Answered;
                self.spawn_runner(Work::Redirect(acts));
            }
        }
    }

    fn run_ctx(&self) -> RunCtx {
        RunCtx {
            inner: self.inner.clone(),
            req: self.req.clone(),
            call_sid: self.call_sid.clone(),
            sock: self.sock.clone(),
            listen_sent: self.listen_sent.clone(),
            hook: self.hook.clone(),
        }
    }

    fn spawn_runner(&mut self, work: Work) {
        let ctx = self.run_ctx();
        self.runner = Some(AbortOnDrop(tokio::spawn(run_work(ctx, work))));
    }

    /// Exactly-once teardown. `hangup`: BYE the caller (via the control) first.
    async fn end(&mut self, hangup: bool) -> bool {
        if self.state == State::Ended {
            return true;
        }
        self.state = State::Ended;
        self.runner = None;
        // Best effort, in parallel: stop a stream that was started or attempted and hang up.
        let stop = async {
            if self.listen_sent.load(Ordering::SeqCst) {
                let _ = tokio::time::timeout(
                    STOP_TIMEOUT,
                    self.inner.control.stop_stream(&self.req.call_id),
                )
                .await;
            }
        };
        let hang = async {
            if hangup {
                let _ = tokio::time::timeout(
                    STOP_TIMEOUT,
                    self.inner.control.hangup(&self.req.call_id),
                )
                .await;
            }
        };
        tokio::join!(stop, hang);
        self.sock.notify(
            "call:status",
            call_data(&self.call_sid, &self.req, "completed", None),
        );
        self.sock.close().await;
        tracing::info!(call_id = %self.req.call_id, call_sid = %self.call_sid, "call ended");
        true
    }
}

#[derive(Clone)]
struct RunCtx {
    inner: Arc<Inner>,
    req: NewCall,
    call_sid: String,
    sock: Arc<AppSocket>,
    listen_sent: Arc<AtomicBool>,
    hook: Arc<Mutex<Option<String>>>,
}

impl RunCtx {
    fn error(&self, msg: String) {
        self.inner.metrics.inc("callapi_app_errors_total");
        self.sock.notify("jambonz:error", json!({ "message": msg }));
    }

    async fn stop_stream(&self) {
        self.inner.control.stop_stream(&self.req.call_id).await;
    }

    async fn start_stream(&self, l: &ListenAction) -> Result<(), String> {
        let mut l = l.clone();
        l.metadata.insert("callSid".into(), json!(self.call_sid));
        l.metadata.insert("callId".into(), json!(self.req.call_id));
        l.metadata.insert("from".into(), json!(self.req.from));
        l.metadata.insert("to".into(), json!(self.req.to));
        self.listen_sent.store(true, Ordering::SeqCst);
        self.inner
            .control
            .start_stream(&self.req.call_id, &l)
            .await?;
        self.inner.metrics.inc("callapi_streams_started_total");
        Ok(())
    }
}

async fn run_work(ctx: RunCtx, work: Work) -> Outcome {
    let mut actions: VecDeque<Action> = match work {
        Work::Actions(v) => v.into(),
        Work::Redirect(v) => {
            if ctx.listen_sent.load(Ordering::SeqCst) {
                ctx.stop_stream().await;
            }
            v.into()
        }
        Work::Hook { hook, reason, code } => {
            let Some(hook) = hook else {
                return Outcome::Hangup;
            };
            let data = call_data(
                &ctx.call_sid,
                &ctx.req,
                "in-progress",
                Some(("reason", json!(format!("{reason} ({code})")))),
            );
            match ctx
                .sock
                .request_with("verb:hook", Some(&hook), data, ctx.inner.cfg.hook_timeout)
                .await
            {
                Ok(a) => a.into(),
                Err(e) => {
                    ctx.inner.metrics.inc("callapi_app_errors_total");
                    if matches!(e, AppError::Timeout) {
                        ctx.inner.metrics.inc("callapi_app_ack_timeouts_total");
                    }
                    tracing::warn!(call_id = %ctx.req.call_id, error = %e, "verb:hook failed");
                    return Outcome::Hangup;
                }
            }
        }
    };
    while let Some(a) = actions.pop_front() {
        match a {
            Action::Answer => {}
            Action::Pause { length } => {
                tokio::time::sleep(Duration::from_secs(u64::from(length))).await
            }
            Action::Hangup => return Outcome::Hangup,
            Action::Unsupported(n) => ctx.error(format!("unsupported verb {n}")),
            Action::Listen(l) => {
                if let Err(m) = l.validate() {
                    ctx.error(m);
                    return Outcome::Hangup;
                }
                *lock(&ctx.hook) = l.action_hook.clone();
                if let Err(e) = ctx.start_stream(&l).await {
                    tracing::warn!(call_id = %ctx.req.call_id, error = %e, "start_stream failed");
                    ctx.error(format!("could not start the listen stream: {e}"));
                    return Outcome::Hangup;
                }
                return Outcome::Streaming;
            }
        }
    }
    // Verbs exhausted: the call-app protocol ends the call.
    Outcome::Hangup
}
