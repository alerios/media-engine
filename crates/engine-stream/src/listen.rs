//! Listen stream client: a WebSocket to the application (call-app media socket, jambonz-compatible).
//!
//! * First frame: text JSON metadata (see [`ListenConfig::metadata`]).
//! * Engine -> app: binary L16 little-endian mono frames, DTMF as text JSON.
//! * App -> engine: binary L16 audio of any size (re-chunked into 20 ms frames into a
//!   bounded [`Playout`]) and text `{"type":"killAudio"}` which flushes playout.
//!
//! Only plain `ws://` is supported until EN5; `wss://` is rejected with an error.
//! URLs (which may carry tokens) are never logged; only `host:port`.

use crate::playout::Playout;
use anyhow::{Context, Result, bail};
use futures_util::{SinkExt, StreamExt};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use url::Url;

const PLAYOUT_MAX_MS: u32 = 2000;
const OUTBOUND_QUEUE: usize = 256; // ~5 s of 20 ms frames
const DTMF_QUEUE: usize = 32;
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
    closed_rx: watch::Receiver<Option<CloseInfo>>,
    kill_audio: Arc<AtomicU64>,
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
    let playout = Arc::new(Playout::new(PLAYOUT_MAX_MS, frame_samples));
    let (closed_tx, closed_rx) = watch::channel(None::<CloseInfo>);
    let closed_tx = Arc::new(closed_tx);
    let (tx, mut rx) = mpsc::channel::<Message>(OUTBOUND_QUEUE);

    let dtmf: Arc<Mutex<VecDeque<String>>> = Arc::default();
    let wake = Arc::new(Notify::new());
    let shutdown = Arc::new(Notify::new());

    // Writer: DTMF first (priority), then audio; on shutdown/teardown sends Close(1000).
    let mut w_closed = closed_rx.clone();
    let w_closed_tx = closed_tx.clone();
    let (w_dtmf, w_wake, w_shutdown) = (dtmf.clone(), wake.clone(), shutdown.clone());
    let writer = tokio::spawn(async move {
        let mut graceful = true;
        'run: loop {
            loop {
                let next = w_dtmf.lock().unwrap_or_else(|p| p.into_inner()).pop_front();
                let Some(d) = next else { break };
                if !send_bounded(&mut sink, Message::text(d), write_timeout, &w_closed_tx).await {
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
                    let kill = serde_json::from_str::<serde_json::Value>(t.as_str())
                        .ok()
                        .and_then(|v| {
                            v.get("type")
                                .and_then(|t| t.as_str())
                                .map(|s| s == "killAudio")
                        })
                        .unwrap_or(false);
                    if kill {
                        r_kill.fetch_add(1, Ordering::Relaxed);
                        r_playout.flush();
                    } else {
                        tracing::debug!(len = t.len(), "ignoring listen text frame");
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
        closed_rx,
        kill_audio,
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

    /// Next 20 ms frame from the application, or `None` when the buffer is empty.
    pub fn next_playout(&self) -> Option<Vec<i16>> {
        self.playout.pop()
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
        self.shutdown.notify_one();
        if let Some(reader) = self.tasks.first() {
            reader.abort();
        }
    }
}
