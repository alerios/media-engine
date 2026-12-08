//! Listen stream client: a WebSocket to the application (call-app media socket, jambonz-compatible).
//!
//! * First frame: text JSON metadata (see [`ListenConfig::metadata`]).
//! * Engine -> app: binary L16 little-endian mono frames, DTMF, mark and VAD events as text JSON.
//!   Writer priority: DTMF, then the ordered event queue (events and `speechEnd` + utterance
//!   pairs, bounded and never dropped), then audio.
//! * App -> engine: binary L16 audio of any size (re-chunked into 20 ms frames into a
//!   bounded [`Playout`]) and text `killAudio` (flushes playout, reports cleared marks),
//!   `mark` and `vad` controls.
//!
//! Only plain `ws://` is supported until EN5; `wss://` is rejected with an error.
//! URLs (which may carry tokens) are never logged; only `host:port`.

use crate::playout::Playout;
use anyhow::{Context, Result, bail};
use engine_vad::{VadParams, VadUpdate};
use futures_util::{SinkExt, StreamExt};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use url::Url;

const OUTBOUND_QUEUE: usize = 256; // ~5 s of 20 ms frames
const DTMF_QUEUE: usize = 32;
const EVENT_QUEUE: usize = 64;
const MAX_MARK_NAME: usize = 64;
const EVENT_OVERFLOW_REASON: &str = "event queue overflow: the application stopped reading";
const CLOSE_GRACE: Duration = Duration::from_secs(1);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// A single send to the application that takes longer than this closes the stream: a peer that
/// stays connected but stops reading must not pin the writer (and its queues) forever.
pub const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
/// Largest WebSocket message / frame accepted from the application. A 20 ms frame at 96 kHz is
/// 3.8 kB, so 1 MiB is generous.
pub const MAX_INBOUND_BYTES: usize = 1 << 20;

pub struct ListenConfig {
    pub url: Url,
    pub sample_rate: u32,
    /// When false, audio sent by the application is ignored (not played out).
    pub bidirectional: bool,
    /// JSON object sent as the first text frame after the engine sets `sampleRate`.
    /// It should carry `callSid`, `from`, `to`, `callId` (missing ones are sent as
    /// empty strings) and optionally the application's `metadata` object (default `{}`).
    /// A non-object value is sent as the `metadata` field.
    pub metadata: serde_json::Value,
    /// Per-call playout cap in ms (2000 when the app did not ask for more).
    pub max_buffer_ms: u32,
    /// Inserted into the first frame as `"capabilities"` when `Some`.
    pub capabilities: Option<serde_json::Value>,
    /// The VAD params the call started with. `Some` means engine VAD is on for this stream:
    /// `{"type":"vad"}` controls are then parsed, validated against these params (kept up to
    /// date with every accepted update) and forwarded to [`ListenStream::vad_updates`].
    pub vad_params: Option<VadParams>,
}

enum Event {
    Text(String),
    /// A `speechEnd` text and its binary, written back to back.
    Utterance(String, Vec<u8>),
}

/// The ordered, bounded, never-dropping queue of text events and utterances.
struct Events {
    q: Mutex<VecDeque<Event>>,
    wake: Arc<Notify>,
    overflows: AtomicU64,
    closed_tx: Arc<watch::Sender<Option<CloseInfo>>>,
}

impl Events {
    fn push(&self, e: Event) {
        if self.closed_tx.borrow().is_some() {
            return;
        }
        let mut q = self.q.lock().unwrap_or_else(|p| p.into_inner());
        if q.len() >= EVENT_QUEUE {
            drop(q);
            let set = self.closed_tx.send_if_modified(|c| {
                if c.is_none() {
                    *c = Some(CloseInfo {
                        reason: EVENT_OVERFLOW_REASON.into(),
                        code: None,
                    });
                    true
                } else {
                    false
                }
            });
            if set {
                self.overflows.fetch_add(1, Ordering::Relaxed);
                tracing::warn!("event queue full, closing the listen stream");
            }
            return;
        }
        q.push_back(e);
        drop(q);
        self.wake.notify_one();
    }

    fn text(&self, v: serde_json::Value) {
        self.push(Event::Text(v.to_string()));
    }

    fn pop(&self) -> Option<Event> {
        self.q.lock().unwrap_or_else(|p| p.into_inner()).pop_front()
    }
}

fn mark_event(name: &str, state: &str) -> serde_json::Value {
    serde_json::json!({"event": "mark", "name": name, "state": state})
}

fn opt_bool(v: &serde_json::Value, k: &str) -> Result<Option<bool>, ()> {
    match v.get(k) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(b) => b.as_bool().map(Some).ok_or(()),
    }
}

fn opt_ms(v: &serde_json::Value, k: &str) -> Result<Option<u32>, ()> {
    match v.get(k) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(n) => n
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .map(Some)
            .ok_or(()),
    }
}

fn parse_vad_update(v: &serde_json::Value) -> Result<VadUpdate, ()> {
    Ok(VadUpdate {
        armed: opt_bool(v, "armed")?,
        reset: opt_bool(v, "reset")?.unwrap_or(false),
        end_silence_ms: opt_ms(v, "endSilenceMs")?,
        max_utterance_ms: opt_ms(v, "maxUtteranceMs")?,
        trailing_ms: opt_ms(v, "trailingMs")?,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloseInfo {
    pub reason: String,
    pub code: Option<u16>,
}

pub struct ListenStream {
    tx: mpsc::Sender<Message>,
    playout: Arc<Playout>,
    send_dropped: Arc<AtomicU64>,
    /// DTMF has its own small queue, drained by the writer ahead of audio.
    dtmf: Arc<Mutex<VecDeque<String>>>,
    wake: Arc<Notify>,
    shutdown: Arc<Notify>,
    /// Set on drop so the writer stops draining queued events at once.
    stopping: Arc<AtomicBool>,
    closed_rx: watch::Receiver<Option<CloseInfo>>,
    kill_audio: Arc<AtomicU64>,
    events: Arc<Events>,
    vad_rx: mpsc::UnboundedReceiver<VadUpdate>,
    control_invalid: Arc<AtomicU64>,
    marks_sent: Arc<AtomicU64>,
    tasks: Vec<JoinHandle<()>>,
}

type Sink = futures_util::stream::SplitSink<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    Message,
>;

/// Send one message within `limit`. On a timeout (peer stopped reading) the stream is reported
/// closed; on an error the reader reports the cause. False means the writer must stop.
async fn send_bounded(
    sink: &mut Sink,
    m: Message,
    limit: Duration,
    closed_tx: &watch::Sender<Option<CloseInfo>>,
) -> bool {
    match tokio::time::timeout(limit, sink.send(m)).await {
        Ok(Ok(())) => true,
        Ok(Err(_)) => false,
        Err(_) => {
            closed_tx.send_if_modified(|c| {
                if c.is_none() {
                    *c = Some(CloseInfo {
                        reason: "write timed out: the application stopped reading".into(),
                        code: None,
                    });
                    true
                } else {
                    false
                }
            });
            false
        }
    }
}

fn first_frame(cfg: &ListenConfig) -> String {
    let mut obj = match &cfg.metadata {
        serde_json::Value::Object(m) => m.clone(),
        other => {
            let mut m = serde_json::Map::new();
            m.insert("metadata".into(), other.clone());
            m
        }
    };
    for k in ["callSid", "from", "to", "callId"] {
        obj.entry(k).or_insert_with(|| "".into());
    }
    obj.entry("metadata")
        .or_insert_with(|| serde_json::json!({}));
    obj.insert("sampleRate".into(), cfg.sample_rate.into());
    if let Some(c) = &cfg.capabilities {
        obj.insert("capabilities".into(), c.clone());
    }
    serde_json::Value::Object(obj).to_string()
}

pub async fn connect(cfg: ListenConfig) -> Result<ListenStream> {
    connect_with_write_timeout(cfg, WRITE_TIMEOUT).await
}

/// [`connect`] with an explicit per-send timeout (tests use a short one).
pub async fn connect_with_write_timeout(
    cfg: ListenConfig,
    write_timeout: Duration,
) -> Result<ListenStream> {
    if cfg.url.scheme() != "ws" {
        bail!(
            "unsupported listen url scheme {:?}: only ws:// is supported (wss arrives in EN5)",
            cfg.url.scheme()
        );
    }
    if cfg.sample_rate < 50 || !cfg.sample_rate.is_multiple_of(50) {
        bail!(
            "invalid listen sample_rate {}: must be a multiple of 50 (20 ms frames)",
            cfg.sample_rate
        );
    }
    let target = format!(
        "{}:{}",
        cfg.url.host_str().unwrap_or("?"),
        cfg.url.port_or_known_default().unwrap_or(80)
    );
    let (ws, _) = tokio::time::timeout(
        CONNECT_TIMEOUT,
        tokio_tungstenite::connect_async_with_config(
            cfg.url.as_str(),
            Some(
                WebSocketConfig::default()
                    .max_message_size(Some(MAX_INBOUND_BYTES))
                    .max_frame_size(Some(MAX_INBOUND_BYTES)),
            ),
            false,
        ),
    )
    .await
    .with_context(|| format!("listen connect to {target} timed out"))?
    .with_context(|| format!("listen connect to {target} failed"))?;
    tracing::info!(%target, "listen stream connected");
    let (mut sink, mut stream) = ws.split();
    sink.send(Message::text(first_frame(&cfg)))
        .await
        .context("sending listen metadata")?;

    let frame_samples = (cfg.sample_rate / 50) as usize;
    let playout = Arc::new(Playout::new(cfg.max_buffer_ms, frame_samples));
    let (closed_tx, closed_rx) = watch::channel(None::<CloseInfo>);
    let closed_tx = Arc::new(closed_tx);
    let (tx, mut rx) = mpsc::channel::<Message>(OUTBOUND_QUEUE);

    let dtmf: Arc<Mutex<VecDeque<String>>> = Arc::default();
    let wake = Arc::new(Notify::new());
    let events = Arc::new(Events {
        q: Mutex::default(),
        wake: wake.clone(),
        overflows: AtomicU64::new(0),
        closed_tx: closed_tx.clone(),
    });
    let shutdown = Arc::new(Notify::new());
    let stopping = Arc::new(AtomicBool::new(false));
    let w_stopping = stopping.clone();

    // Writer: DTMF first (priority), then audio; on shutdown/teardown sends Close(1000).
    let mut w_closed = closed_rx.clone();
    let w_closed_tx = closed_tx.clone();
    let (w_dtmf, w_wake, w_shutdown) = (dtmf.clone(), wake.clone(), shutdown.clone());
    let w_events = events.clone();
    let writer = tokio::spawn(async move {
        let mut graceful = true;
        'run: loop {
            // Priority: DTMF, then the ordered event queue, then audio.
            loop {
                if w_closed.borrow().is_some() {
                    graceful = false;
                    break 'run;
                }
                // Dropped: do not keep sending up to 64 queued events; go straight to Close.
                if w_stopping.load(Ordering::Acquire) {
                    break 'run;
                }
                let next = w_dtmf.lock().unwrap_or_else(|p| p.into_inner()).pop_front();
                if let Some(d) = next {
                    if !send_bounded(&mut sink, Message::text(d), write_timeout, &w_closed_tx).await
                    {
                        graceful = false;
                        break 'run;
                    }
                    continue;
                }
                let Some(e) = w_events.pop() else { break };
                let (text, bin) = match e {
                    Event::Text(t) => (t, None),
                    Event::Utterance(t, b) => (t, Some(b)),
                };
                let mut ok =
                    send_bounded(&mut sink, Message::text(text), write_timeout, &w_closed_tx).await;
                if ok && let Some(b) = bin {
                    ok = send_bounded(
                        &mut sink,
                        Message::Binary(b.into()),
                        write_timeout,
                        &w_closed_tx,
                    )
                    .await;
                }
                if !ok {
                    graceful = false;
                    break 'run;
                }
            }
            tokio::select! {
                biased;
                _ = w_wake.notified() => {}
                _ = w_shutdown.notified() => break,
                _ = async { let _ = w_closed.wait_for(|c| c.is_some()).await; } => {
                    graceful = false;
                    break;
                }
                m = rx.recv() => match m {
                    Some(m) => if !send_bounded(&mut sink, m, write_timeout, &w_closed_tx).await { graceful = false; break; },
                    None => break,
                },
            }
        }
        if graceful {
            let close = Message::Close(Some(CloseFrame {
                code: CloseCode::Normal,
                reason: "".into(),
            }));
            let _ = tokio::time::timeout(CLOSE_GRACE, sink.send(close)).await;
        }
        let _ = tokio::time::timeout(CLOSE_GRACE, sink.close()).await;
    });

    let kill_audio = Arc::new(AtomicU64::new(0));
    let r_kill = kill_audio.clone();
    let control_invalid = Arc::new(AtomicU64::new(0));
    let marks_sent = Arc::new(AtomicU64::new(0));
    let (vad_tx, vad_rx) = mpsc::unbounded_channel::<VadUpdate>();
    let (r_events, r_invalid, r_marks) =
        (events.clone(), control_invalid.clone(), marks_sent.clone());
    let mut vad_current = cfg.vad_params.clone();
    // Reader: audio -> playout, killAudio -> flush, close/error -> CloseInfo.
    let r_playout = playout.clone();
    let bidirectional = cfg.bidirectional;
    let reader = tokio::spawn(async move {
        let info = loop {
            match stream.next().await {
                Some(Ok(Message::Binary(b))) => {
                    if bidirectional {
                        // A trailing odd byte cannot form a sample and is dropped.
                        let samples: Vec<i16> = b
                            .as_chunks::<2>()
                            .0
                            .iter()
                            .map(|c| i16::from_le_bytes(*c))
                            .collect();
                        r_playout.push(&samples);
                    }
                }
                Some(Ok(Message::Text(t))) => {
                    let v = serde_json::from_str::<serde_json::Value>(t.as_str()).ok();
                    let kind = v.as_ref().and_then(|v| v.get("type")?.as_str());
                    match (kind, v.as_ref()) {
                        (Some("killAudio"), _) => {
                            r_kill.fetch_add(1, Ordering::Relaxed);
                            r_playout.flush_notify(|names| {
                                for n in names {
                                    r_events.text(mark_event(n, "cleared"));
                                }
                            });
                        }
                        (Some("mark"), Some(v)) => {
                            let name = v
                                .get("name")
                                .and_then(|n| n.as_str())
                                .filter(|n| !n.is_empty() && n.chars().count() <= MAX_MARK_NAME);
                            match name {
                                Some(n) if bidirectional && r_playout.mark(n.to_string()) => {
                                    r_marks.fetch_add(1, Ordering::Relaxed);
                                }
                                _ => {
                                    r_invalid.fetch_add(1, Ordering::Relaxed);
                                    tracing::debug!("invalid mark control");
                                }
                            }
                        }
                        (Some("vad"), Some(v)) => {
                            // Ignored (not counted) when engine VAD is off for this stream.
                            if let Some(cur) = vad_current.as_mut() {
                                let ok = parse_vad_update(v)
                                    .ok()
                                    .filter(|u| engine_vad::validate_update(u, cur).is_ok());
                                match ok {
                                    Some(u) => {
                                        *cur = engine_vad::merge_update(cur, &u);
                                        let _ = vad_tx.send(u);
                                    }
                                    None => {
                                        r_invalid.fetch_add(1, Ordering::Relaxed);
                                        tracing::debug!("invalid vad control");
                                    }
                                }
                            } else {
                                tracing::debug!("ignoring vad control: engine vad is off");
                            }
                        }
                        _ => {
                            r_invalid.fetch_add(1, Ordering::Relaxed);
                            tracing::debug!(len = t.len(), "ignoring listen text frame");
                        }
                    }
                }
                Some(Ok(Message::Close(f))) => {
                    break match f {
                        Some(f) => CloseInfo {
                            reason: f.reason.to_string(),
                            code: Some(u16::from(f.code)),
                        },
                        None => CloseInfo {
                            reason: "closed by peer".into(),
                            code: None,
                        },
                    };
                }
                Some(Ok(_)) => {}
                Some(Err(e)) => {
                    break CloseInfo {
                        reason: format!("connection error: {e}"),
                        code: None,
                    };
                }
                None => {
                    break CloseInfo {
                        reason: "connection dropped".into(),
                        code: None,
                    };
                }
            }
        };
        closed_tx.send_if_modified(|c| {
            if c.is_none() {
                *c = Some(info);
                true
            } else {
                false
            }
        });
    });

    Ok(ListenStream {
        tx,
        playout,
        send_dropped: Arc::new(AtomicU64::new(0)),
        dtmf,
        wake,
        shutdown,
        stopping,
        closed_rx,
        kill_audio,
        events,
        vad_rx,
        control_invalid,
        marks_sent,
        tasks: vec![reader, writer],
    })
}

impl ListenStream {
    /// One 20 ms frame at the stream rate. Never blocks: if the outbound queue is
    /// full (slow application) the frame is dropped and counted in [`Self::send_dropped_frames`].
    pub fn send_audio(&self, pcm: &[i16]) {
        let mut buf = Vec::with_capacity(pcm.len() * 2);
        for s in pcm {
            buf.extend_from_slice(&s.to_le_bytes());
        }
        self.enqueue(Message::Binary(buf.into()));
    }

    /// DTMF uses a separate bounded queue (32 digits) that the writer drains before
    /// any audio, so a slow application cannot make audio pressure lose a digit.
    /// If a stalled application lets 32 digits pile up, the OLDEST is discarded with a
    /// payload-free warning and `false` is returned; otherwise `true` ("queued").
    pub fn send_dtmf(&self, digit: char, duration_ms: u32) -> bool {
        let m = serde_json::json!({"event": "dtmf", "dtmf": digit.to_string(), "duration": duration_ms});
        let mut q = self.dtmf.lock().unwrap_or_else(|p| p.into_inner());
        let overflow = q.len() >= DTMF_QUEUE;
        if overflow {
            q.pop_front();
            tracing::warn!("dtmf queue full, dropped oldest event");
        }
        q.push_back(m.to_string());
        drop(q);
        self.wake.notify_one();
        !overflow
    }

    fn enqueue(&self, m: Message) {
        if self.tx.try_send(m).is_err() {
            self.send_dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// A text event (VAD, mark) on the ordered events queue (bounded at 64, never dropped; a
    /// full queue closes the stream, see [`Self::event_overflows`]).
    pub fn send_event(&self, v: serde_json::Value) {
        self.events.text(v);
    }

    /// A `speechEnd` text and its binary utterance (L16 LE) as ONE queue item: the writer sends
    /// them back to back.
    pub fn send_utterance(&self, end: serde_json::Value, pcm: &[i16]) {
        let mut buf = Vec::with_capacity(pcm.len() * 2);
        for s in pcm {
            buf.extend_from_slice(&s.to_le_bytes());
        }
        self.events.push(Event::Utterance(end.to_string(), buf));
    }

    /// Next 20 ms frame from the application, or `None` when the buffer is empty. Every mark
    /// reached by this tick is reported `played` on the events queue.
    pub fn next_playout(&self) -> Option<Vec<i16>> {
        // Events are queued under the playout lock so a concurrent killAudio cannot emit
        // `cleared` for a later mark ahead of `played` for an earlier one.
        self.playout.pop_notify(|names| {
            for n in names {
                self.events.text(mark_event(n, "played"));
            }
        })
    }

    /// Parsed, validated `{"type":"vad"}` messages (only when the stream was started with
    /// `vad_params`).
    pub fn vad_updates(&mut self) -> &mut mpsc::UnboundedReceiver<VadUpdate> {
        &mut self.vad_rx
    }

    /// Control messages rejected (bad mark, bad vad numbers, unknown or unparsable text).
    pub fn control_invalid(&self) -> u64 {
        self.control_invalid.load(Ordering::Relaxed)
    }

    /// Marks accepted from the application.
    pub fn marks_sent(&self) -> u64 {
        self.marks_sent.load(Ordering::Relaxed)
    }

    /// Times the events queue overflowed (the stream is closed on the first).
    pub fn event_overflows(&self) -> u64 {
        self.events.overflows.load(Ordering::Relaxed)
    }

    /// Resolves with the close reason (every call after the close resolves immediately).
    pub async fn closed(&self) -> CloseInfo {
        let mut rx = self.closed_rx.clone();
        let got = rx.wait_for(|c| c.is_some()).await.map(|g| g.clone());
        match got {
            Ok(Some(info)) => info,
            _ => CloseInfo {
                reason: "listen stream torn down".into(),
                code: None,
            },
        }
    }

    /// `killAudio` control frames processed so far.
    pub fn kill_audio_frames(&self) -> u64 {
        self.kill_audio.load(Ordering::Relaxed)
    }

    /// Application frames dropped because playout was full.
    pub fn dropped_frames(&self) -> u64 {
        self.playout.dropped()
    }

    /// Outbound frames dropped because the application was too slow.
    pub fn send_dropped_frames(&self) -> u64 {
        self.send_dropped.load(Ordering::Relaxed)
    }
}

impl Drop for ListenStream {
    fn drop(&mut self) {
        // Best effort: the writer sends Close(1000) (bounded by CLOSE_GRACE) and exits on
        // its own; the reader is aborted immediately.
        self.stopping.store(true, Ordering::Release);
        self.shutdown.notify_one();
        if let Some(reader) = self.tasks.first() {
            reader.abort();
        }
    }
}
