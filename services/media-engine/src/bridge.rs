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
use engine_vad::{Detector, VadEvent, VadParams, VadPool, VadRate, VadSlot, VadUpdate};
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
    /// The engine VAD pool (`VAD_MODEL_PATH`); `None` = streams are continuous even if VAD was asked for.
    pub vad_pool: Option<Arc<VadPool>>,
}

impl Default for BridgeConfig {
    fn default() -> Self {
        Self {
            suppress_dtmf: false,
            write_timeout: WRITE_TIMEOUT,
            vad_pool: None,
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

/// Engine VAD for one stream. The detector and its pool slot live and die together, so a chunk in
/// flight can never outlive the detector waiting for it (a restart drops both).
struct VadState {
    det: Detector,
    slot: VadSlot,
    updates: mpsc::UnboundedReceiver<VadUpdate>,
    metrics: Arc<Metrics>,
}

impl Drop for VadState {
    fn drop(&mut self) {
        self.metrics.gauge_dec("vad_streams_active");
    }
}

impl VadState {
    /// Hand every chunk the detector lets go (up to `MAX_IN_FLIGHT` in flight) to the pool.
    fn submit(&mut self) {
        while let Some((g, chunk)) = self.det.next_for_inference() {
            self.slot.submit(g, chunk);
        }
    }
}

struct Active {
    stream: ListenStream,
    vad: Option<VadState>,
    marks_seen: u64,
    invalid_seen: u64,
    overflow_seen: u64,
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
    fn new(
        mut stream: ListenStream,
        rate: u32,
        vad: Option<(&VadPool, VadParams)>,
        metrics: &Arc<Metrics>,
    ) -> Self {
        let resample = rate != CALL_RATE;
        // `validate` admits VAD only at 8000 or 16000: the detector runs at the stream rate, so an
        // 8 kHz stream feeds the call's own audio with no resampling.
        let vad = vad.and_then(|(pool, params)| {
            let vrate = VadRate::from_hz(rate)?;
            metrics.gauge_inc("vad_streams_active");
            // The receiver moves into VadState so the select! can poll it next to the stream's
            // close signal (both would otherwise borrow the stream).
            let updates = std::mem::replace(stream.vad_updates(), mpsc::unbounded_channel().1);
            Some(VadState {
                det: Detector::new(params, vrate),
                slot: pool.open(vrate),
                updates,
                metrics: metrics.clone(),
            })
        });
        Self {
            stream,
            vad,
            marks_seen: 0,
            invalid_seen: 0,
            overflow_seen: 0,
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
        if let Some(v) = &mut self.vad {
            // Engine VAD: no continuous audio goes to the app, the detector gets the samples the
            // stream would have carried. At 8 kHz that is the call's own frame, with no copy.
            match &mut self.up {
                Some(r) => {
                    r.process(pcm, &mut self.up_buf);
                    v.det.push(&self.up_buf);
                    self.up_buf.clear();
                }
                None => v.det.push(pcm),
            }
            let skipped = v.det.skip_backlog();
            if skipped > 0 {
                metrics.add("vad_chunks_skipped_total", skipped as u64);
            }
            v.submit();
            return;
        }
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

    fn on_prob(&mut self, generation: u64, prob: f32, metrics: &Metrics) {
        let Some(v) = &mut self.vad else { return };
        let events = v.det.on_prob(generation, prob);
        v.submit();
        self.emit(events, metrics);
    }

    fn on_update(&mut self, u: VadUpdate, metrics: &Metrics) {
        let Some(v) = &mut self.vad else { return };
        let events = v.det.apply(&u);
        v.submit();
        self.emit(events, metrics);
    }

    fn emit(&self, events: Vec<VadEvent>, metrics: &Metrics) {
        for e in events {
            match e {
                VadEvent::SpeechStart { ms } => self
                    .stream
                    .send_event(serde_json::json!({"event":"vad","type":"speechStart","ms":ms})),
                VadEvent::Speaking { ms } => self
                    .stream
                    .send_event(serde_json::json!({"event":"vad","type":"speaking","ms":ms})),
                VadEvent::SpeechEnd {
                    reason,
                    ms,
                    duration_ms,
                    audio,
                } => {
                    self.stream.send_utterance(
                        serde_json::json!({
                            "event": "vad", "type": "speechEnd", "reason": reason.as_str(),
                            "ms": ms, "durationMs": duration_ms, "bytes": audio.len() * 2,
                        }),
                        &audio,
                    );
                    metrics.inc("vad_utterances_total");
                }
            }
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
        let m = self.stream.marks_sent();
        if m > self.marks_seen {
            metrics.add("stream_marks_total", m - self.marks_seen);
            self.marks_seen = m;
        }
        let i = self.stream.control_invalid();
        if i > self.invalid_seen {
            metrics.add("stream_control_invalid_total", i - self.invalid_seen);
            self.invalid_seen = i;
        }
        let o = self.stream.event_overflows();
        if o > self.overflow_seen {
            metrics.add("vad_queue_overflow_total", o - self.overflow_seen);
            self.overflow_seen = o;
        }
        let k = self.stream.kill_audio_frames();
        if k > self.kill_seen {
            metrics.add("stream_kill_audio_total", k - self.kill_seen);
            self.kill_seen = k;
        }
    }
}

type Connected = (u64, u32, Option<VadParams>, Result<ListenStream>);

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

enum ActiveEvent {
    Closed(CloseInfo),
    Prob(u64, f32),
    Update(VadUpdate),
}

/// The next thing the active stream has to say: it closed, the pool answered, or the app sent a
/// VAD control. One future so the stream's immutable and mutable borrows stay in one place.
async fn active_event(active: &mut Option<Active>) -> ActiveEvent {
    let Some(a) = active else {
        return std::future::pending().await;
    };
    let Active { stream, vad, .. } = a;
    tokio::select! {
        info = stream.closed() => ActiveEvent::Closed(info),
        ev = vad_next(vad) => ev,
    }
}

async fn vad_next(vad: &mut Option<VadState>) -> ActiveEvent {
    let Some(v) = vad else {
        return std::future::pending().await;
    };
    tokio::select! {
        r = v.slot.results().recv() => match r {
            Some((g, p)) => ActiveEvent::Prob(g, p),
            None => std::future::pending().await,
        },
        u = v.updates.recv() => match u {
            Some(u) => ActiveEvent::Update(u),
            None => std::future::pending().await,
        },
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
                Some(Cmd::StartStream(mut lc)) => {
                    if let Some(c) = connecting.take() { c.abort(); }
                    if let Some(mut a) = active.take() { a.sync_drops(&metrics); }
                    generation += 1;
                    let (g, rate, tx) = (generation, lc.sample_rate, conn_tx.clone());
                    // Engine VAD only when the action asked for it AND the pool exists.
                    let vp = lc.vad_params.clone().filter(|_| cfg.vad_pool.is_some());
                    lc.vad_params = vp.clone();
                    let wt = cfg.write_timeout;
                    connecting = Some(tokio::spawn(async move {
                        let r = connect_with_write_timeout(*lc, wt).await;
                        let _ = tx.send((g, rate, vp, r)).await;
                    }));
                }
                Some(Cmd::StopStream) => {
                    generation += 1;
                    if let Some(c) = connecting.take() { c.abort(); }
                    if let Some(mut a) = active.take() { a.sync_drops(&metrics); }
                }
                Some(Cmd::Close) | None => break,
            },
            Some((g, rate, vp, res)) = conn_rx.recv() => {
                if g != generation { continue; }
                connecting = None;
                match res {
                    Ok(stream) => {
                        let vad = cfg.vad_pool.as_deref().zip(vp);
                        if let Some(mut a) = active.take() { a.sync_drops(&metrics); }
                        active = Some(Active::new(stream, rate, vad, &metrics));
                    }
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
            ev = active_event(&mut active) => match ev {
                ActiveEvent::Closed(info) => {
                    if let Some(mut a) = active.take() {
                        a.sync_drops(&metrics);
                    }
                    emitter.emit(BridgeEvent::StreamClosed {
                        code: info.code.unwrap_or(0),
                        reason: info.reason,
                    }, &metrics);
                }
                ActiveEvent::Prob(g, p) => {
                    if let Some(a) = &mut active { a.on_prob(g, p, &metrics); }
                }
                ActiveEvent::Update(u) => {
                    if let Some(a) = &mut active { a.on_update(u, &metrics); }
                }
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
