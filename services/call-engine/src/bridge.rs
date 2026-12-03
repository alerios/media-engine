//! Joins one call's audio ([`CallMediaIo`]) with at most one [`ListenStream`].
//!
//! Ported from media-node's bridge: the RTP `Leg` is replaced by trait objects
//! so tests use fakes and production wraps rvoip (see `media_io.rs`).
//!
//! One bridge task per call owns all media state. Everything it does is
//! non-blocking (bounded channels, `try_send`), so a stalled application can
//! never wedge the call:
//!
//! * call -> app: 8 kHz frames are resampled to the stream rate and sent in
//!   20 ms frames; DTMF goes to the stream and to the events channel.
//! * app -> call: a 20 ms ticker pops at most ONE playout frame per tick,
//!   resamples it to 8 kHz and hands it to the call. When nothing is queued
//!   (no stream, stream idle or stalled) a silence frame is sent instead, so
//!   the call always receives exactly one frame per tick.
//! * stream closes: `StreamClosed` is emitted and the stream dropped; the call
//!   keeps receiving silence until `close()`.

use anyhow::{Result, anyhow};
use engine_common::health::Metrics;
use engine_media::resample::Resampler;
use engine_stream::listen::{
    CloseInfo, ListenConfig, ListenStream, WRITE_TIMEOUT, connect_with_write_timeout,
};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{MissedTickBehavior, interval};

const CALL_RATE: u32 = 8000;
const CALL_FRAME: usize = 160;
/// Most unsent call-bound samples kept if the resampler output ever drifts.
const MAX_BUF_FRAMES: usize = 8;
const EVENT_QUEUE: usize = 64;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Frames received from the remote party (8 kHz mono). `recv` must be cancel-safe.
pub trait AudioIn: Send {
    fn recv(&mut self) -> BoxFuture<'_, Option<Vec<i16>>>;
}

/// Frames sent to the remote party (8 kHz mono, 160 samples). Must never block;
/// returns false when the frame was not accepted.
pub trait AudioOut: Send {
    fn try_send(&mut self, pcm: Vec<i16>) -> bool;
}

/// Everything the bridge needs from one call. DTMF items are `(digit, duration_ms)`.
pub struct CallMediaIo {
    pub audio_in: Box<dyn AudioIn>,
    pub audio_out: Box<dyn AudioOut>,
    pub dtmf: mpsc::Receiver<(char, u32)>,
}

#[derive(Clone)]
pub struct BridgeConfig {
    /// Do not forward DTMF to the application (the events channel still gets it).
    pub suppress_dtmf: bool,
    /// Per-send timeout towards the application (tests use a short or long one).
    pub write_timeout: Duration,
}

impl Default for BridgeConfig {
    fn default() -> Self {
        Self {
            suppress_dtmf: false,
            write_timeout: WRITE_TIMEOUT,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BridgeEvent {
    StreamClosed { code: u16, reason: String },
    Dtmf { digit: char, duration_ms: u32 },
}

enum Cmd {
    StartStream(Box<ListenConfig>),
    StopStream,
    Close,
}

pub struct BridgeHandle {
    suppress_dtmf: Arc<AtomicBool>,
    cmd: mpsc::Sender<Cmd>,
    task: JoinHandle<()>,
    events: Mutex<Option<mpsc::Receiver<BridgeEvent>>>,
}

/// Start the bridge task for one call.
pub fn spawn(media: CallMediaIo, cfg: BridgeConfig, metrics: Arc<Metrics>) -> BridgeHandle {
    let (cmd_tx, cmd_rx) = mpsc::channel(8);
    let (ev_tx, ev_rx) = mpsc::channel(EVENT_QUEUE);
    let suppress_dtmf = Arc::new(AtomicBool::new(cfg.suppress_dtmf));
    let task = tokio::spawn(run(
        media,
        cfg,
        suppress_dtmf.clone(),
        cmd_rx,
        ev_tx,
        metrics,
    ));
    BridgeHandle {
        suppress_dtmf,
        cmd: cmd_tx,
        task,
        events: Mutex::new(Some(ev_rx)),
    }
}

impl BridgeHandle {
    /// Change whether DTMF is withheld from the application (per `listen` verb: `passDtmf`).
    pub fn set_suppress_dtmf(&self, suppress: bool) {
        self.suppress_dtmf.store(suppress, Ordering::Relaxed);
    }

    /// Connect (asynchronously) and bridge a new stream, replacing any current one.
    /// A connect failure arrives as `BridgeEvent::StreamClosed`.
    pub async fn start_stream(&self, cfg: ListenConfig) -> Result<()> {
        self.cmd
            .send(Cmd::StartStream(Box::new(cfg)))
            .await
            .map_err(|_| anyhow!("bridge is closed"))
    }

    pub async fn stop_stream(&self) {
        let _ = self.cmd.send(Cmd::StopStream).await;
    }

    /// The event channel. Callable once; later calls return a closed channel.
    pub fn events(&self) -> mpsc::Receiver<BridgeEvent> {
        self.events
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .unwrap_or_else(|| mpsc::channel(1).1)
    }

    /// Tear the bridge down and wait for its task.
    pub async fn close(self) {
        let _ = self.cmd.send(Cmd::Close).await;
        let _ = self.task.await;
    }
}

struct Active {
    stream: ListenStream,
    up: Option<Resampler>,
    down: Option<Resampler>,
    frame: usize,
    up_buf: Vec<i16>,
    down_buf: Vec<i16>,
    dropped_seen: u64,
    send_dropped_seen: u64,
    kill_seen: u64,
}

impl Active {
    fn new(stream: ListenStream, rate: u32) -> Self {
        let resample = rate != CALL_RATE;
        Self {
            stream,
            up: resample.then(|| Resampler::new(CALL_RATE, rate, 20)),
            down: resample.then(|| Resampler::new(rate, CALL_RATE, 20)),
            frame: (rate / 50) as usize,
            up_buf: Vec::new(),
            down_buf: Vec::new(),
            dropped_seen: 0,
            send_dropped_seen: 0,
            kill_seen: 0,
        }
    }

    fn feed(&mut self, pcm: &[i16], metrics: &Metrics) {
        match &mut self.up {
            Some(r) => r.process(pcm, &mut self.up_buf),
            None => self.up_buf.extend_from_slice(pcm),
        }
        while self.up_buf.len() >= self.frame {
            let f: Vec<i16> = self.up_buf.drain(..self.frame).collect();
            self.stream.send_audio(&f);
            metrics.inc("stream_frames_out_total");
        }
    }

    /// One 20 ms tick: at most one playout frame in, at most one call frame out.
    fn next_call_frame(&mut self, metrics: &Metrics) -> Option<Vec<i16>> {
        if let Some(f) = self.stream.next_playout() {
            metrics.inc("stream_frames_in_total");
            match &mut self.down {
                Some(r) => r.process(&f, &mut self.down_buf),
                None => self.down_buf.extend_from_slice(&f),
            }
        }
        let out = (self.down_buf.len() >= CALL_FRAME)
            .then(|| self.down_buf.drain(..CALL_FRAME).collect::<Vec<i16>>());
        let cap = CALL_FRAME * MAX_BUF_FRAMES;
        if self.down_buf.len() > cap {
            let excess = self.down_buf.len() - cap;
            self.down_buf.drain(..excess);
        }
        self.sync_drops(metrics);
        out
    }

    fn sync_drops(&mut self, metrics: &Metrics) {
        let d = self.stream.dropped_frames();
        if d > self.dropped_seen {
            metrics.add("playout_dropped_frames_total", d - self.dropped_seen);
            self.dropped_seen = d;
        }
        let s = self.stream.send_dropped_frames();
        if s > self.send_dropped_seen {
            metrics.add(
                "stream_send_dropped_frames_total",
                s - self.send_dropped_seen,
            );
            self.send_dropped_seen = s;
        }
        let k = self.stream.kill_audio_frames();
        if k > self.kill_seen {
            metrics.add("stream_kill_audio_total", k - self.kill_seen);
            self.kill_seen = k;
        }
    }
}

type Connected = (u64, u32, Result<ListenStream>);

/// Event delivery that never blocks the bridge. A `StreamClosed` that finds the
/// queue full is held and retried; a DTMF that does is dropped and counted.
struct Emitter {
    tx: mpsc::Sender<BridgeEvent>,
    pending: Option<BridgeEvent>,
}

impl Emitter {
    fn flush(&mut self) {
        if let Some(ev) = self.pending.take()
            && let Err(mpsc::error::TrySendError::Full(ev)) = self.tx.try_send(ev)
        {
            self.pending = Some(ev);
        }
    }

    fn emit(&mut self, ev: BridgeEvent, metrics: &Metrics) {
        self.flush();
        let terminal = matches!(ev, BridgeEvent::StreamClosed { .. });
        if let Err(mpsc::error::TrySendError::Full(ev)) = self.tx.try_send(ev) {
            if terminal {
                self.pending = Some(ev);
            } else {
                metrics.inc("bridge_events_dropped_total");
            }
        }
    }
}

async fn closed_of(active: &Option<Active>) -> CloseInfo {
    match active {
        Some(a) => a.stream.closed().await,
        None => std::future::pending().await,
    }
}

async fn run(
    media: CallMediaIo,
    cfg: BridgeConfig,
    suppress_dtmf: Arc<AtomicBool>,
    mut cmd_rx: mpsc::Receiver<Cmd>,
    ev_tx: mpsc::Sender<BridgeEvent>,
    metrics: Arc<Metrics>,
) {
    let CallMediaIo {
        mut audio_in,
        mut audio_out,
        mut dtmf,
    } = media;
    let mut emitter = Emitter {
        tx: ev_tx,
        pending: None,
    };
    let mut housekeeping = interval(Duration::from_millis(500));
    housekeeping.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut ticker = interval(Duration::from_millis(20));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut active: Option<Active> = None;
    let mut connecting: Option<JoinHandle<()>> = None;
    let mut generation = 0u64;
    let (conn_tx, mut conn_rx) = mpsc::channel::<Connected>(4);
    let (mut audio_done, mut dtmf_done) = (false, false);

    loop {
        tokio::select! {
            cmd = cmd_rx.recv() => match cmd {
                Some(Cmd::StartStream(lc)) => {
                    if let Some(c) = connecting.take() { c.abort(); }
                    active = None;
                    generation += 1;
                    let (g, rate, tx) = (generation, lc.sample_rate, conn_tx.clone());
                    let wt = cfg.write_timeout;
                    connecting = Some(tokio::spawn(async move {
                        let r = connect_with_write_timeout(*lc, wt).await;
                        let _ = tx.send((g, rate, r)).await;
                    }));
                }
                Some(Cmd::StopStream) => {
                    generation += 1;
                    if let Some(c) = connecting.take() { c.abort(); }
                    active = None;
                }
                Some(Cmd::Close) | None => break,
            },
            Some((g, rate, res)) = conn_rx.recv() => {
                if g != generation { continue; }
                connecting = None;
                match res {
                    Ok(stream) => active = Some(Active::new(stream, rate)),
                    Err(e) => emitter.emit(
                        BridgeEvent::StreamClosed { code: 0, reason: format!("{e:#}") },
                        &metrics,
                    ),
                }
            }
            frame = audio_in.recv(), if !audio_done => match frame {
                Some(pcm) => {
                    metrics.inc("rtp_packets_in_total");
                    if let Some(a) = &mut active { a.feed(&pcm, &metrics); }
                }
                // The call's audio is over; it stays registered until close().
                None => audio_done = true,
            },
            d = dtmf.recv(), if !dtmf_done => match d {
                Some((digit, duration_ms)) => {
                    if let Some(a) = &active
                        && !suppress_dtmf.load(Ordering::Relaxed)
                        && !a.stream.send_dtmf(digit, duration_ms)
                    {
                        tracing::warn!("stream dtmf queue overflowed, oldest digit dropped");
                    }
                    emitter.emit(BridgeEvent::Dtmf { digit, duration_ms }, &metrics);
                }
                None => dtmf_done = true,
            },
            _ = housekeeping.tick() => {
                emitter.flush();
                if let Some(a) = &mut active { a.sync_drops(&metrics); }
            }
            _ = ticker.tick() => {
                let playout = active.as_mut().and_then(|a| a.next_call_frame(&metrics));
                // `rtp_packets_out_total` counts only frames carrying app audio;
                // silence fill has its own counter.
                let (frame, name) = match playout {
                    Some(f) => (f, "rtp_packets_out_total"),
                    None => (vec![0; CALL_FRAME], "rtp_silence_frames_out_total"),
                };
                if audio_out.try_send(frame) {
                    metrics.inc(name);
                }
            }
            info = closed_of(&active) => {
                if let Some(mut a) = active.take() {
                    a.sync_drops(&metrics);
                }
                emitter.emit(BridgeEvent::StreamClosed {
                    code: info.code.unwrap_or(0),
                    reason: info.reason,
                }, &metrics);
            }
        }
    }

    if let Some(c) = connecting.take() {
        c.abort();
    }
    if let Some(mut a) = active.take() {
        a.sync_drops(&metrics);
    }
    emitter.flush();
}
