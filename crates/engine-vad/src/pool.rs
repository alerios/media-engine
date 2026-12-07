//! Batched Silero inference on OS threads. Each thread owns one model and ticks on a fixed
//! 32 ms grid; every tick it batches the chunks its slots submitted since the last tick.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant};

use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use crate::{CHUNK, CHUNK_MS};

/// Samples of context Silero v5 wants in front of each chunk.
const CONTEXT: usize = 64;
const ROW_INPUT: usize = CONTEXT + CHUNK;
const STATE_ROW: usize = 128;
/// Largest batch handed to the model in one run.
const MAX_BATCH: usize = 256;
const TICK: Duration = Duration::from_millis(CHUNK_MS as u64);

/// One Silero model. `input` is `batch x 576` (64 context + 512 samples), `state` is
/// `2 x batch x 128` in Silero layout and is updated in place; returns `batch` probabilities.
pub trait Model: Send + 'static {
    fn run(&mut self, input: &[f32], state: &mut [f32], batch: usize) -> anyhow::Result<Vec<f32>>;
}

/// Builds one model per pool thread; called from several threads at once at startup.
pub type ModelFactory = Box<dyn Fn() -> anyhow::Result<Box<dyn Model>> + Send + Sync>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VadStats {
    pub batches: u64,
    pub chunks: u64,
    pub errors: u64,
}

#[derive(Default)]
struct Counters {
    batches: AtomicU64,
    chunks: AtomicU64,
    errors: AtomicU64,
}

enum Msg {
    Open(u64, UnboundedSender<(u64, f32)>),
    Submit(u64, u64, Vec<f32>),
    Release(u64),
}

pub struct VadPool {
    inboxes: Vec<mpsc::Sender<Msg>>,
    next_thread: AtomicUsize,
    next_slot: AtomicU64,
    counters: Arc<Counters>,
}

impl VadPool {
    /// Starts `threads` workers (at least one), each with its own model from `factory`. The
    /// models are built in parallel, so startup takes about one model build whatever `threads` is.
    pub fn start(factory: ModelFactory, threads: usize) -> anyhow::Result<Arc<VadPool>> {
        let counters = Arc::new(Counters::default());
        let factory = &factory;
        let models = std::thread::scope(|s| {
            let builds: Vec<_> = (0..threads.max(1)).map(|_| s.spawn(factory)).collect();
            builds
                .into_iter()
                .map(|b| {
                    b.join()
                        .unwrap_or_else(|_| Err(anyhow::anyhow!("VAD model build panicked")))
                })
                .collect::<anyhow::Result<Vec<_>>>()
        })?;
        let mut inboxes = Vec::new();
        for (i, model) in models.into_iter().enumerate() {
            let (tx, rx) = mpsc::channel();
            let c = counters.clone();
            std::thread::Builder::new()
                .name(format!("vad-{i}"))
                .spawn(move || worker(model, rx, c))?;
            inboxes.push(tx);
        }
        Ok(Arc::new(VadPool {
            inboxes,
            next_thread: AtomicUsize::new(0),
            next_slot: AtomicU64::new(0),
            counters,
        }))
    }

    /// A new slot on the next thread (round robin).
    pub fn open(&self) -> VadSlot {
        let t = self.next_thread.fetch_add(1, Ordering::Relaxed) % self.inboxes.len();
        let id = self.next_slot.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = unbounded_channel();
        let inbox = self.inboxes[t].clone();
        let _ = inbox.send(Msg::Open(id, tx));
        VadSlot { id, inbox, rx }
    }

    pub fn stats(&self) -> VadStats {
        VadStats {
            batches: self.counters.batches.load(Ordering::Relaxed),
            chunks: self.counters.chunks.load(Ordering::Relaxed),
            errors: self.counters.errors.load(Ordering::Relaxed),
        }
    }
}

pub struct VadSlot {
    id: u64,
    inbox: mpsc::Sender<Msg>,
    rx: UnboundedReceiver<(u64, f32)>,
}

impl VadSlot {
    /// Queues one 512-sample chunk for the next tick. Never blocks.
    pub fn submit(&self, generation: u64, chunk: Vec<f32>) {
        let _ = self.inbox.send(Msg::Submit(self.id, generation, chunk));
    }

    pub fn results(&mut self) -> &mut UnboundedReceiver<(u64, f32)> {
        &mut self.rx
    }
}

impl Drop for VadSlot {
    fn drop(&mut self) {
        let _ = self.inbox.send(Msg::Release(self.id));
    }
}

struct Row {
    tx: UnboundedSender<(u64, f32)>,
    state: [f32; 2 * STATE_ROW],
    context: [f32; CONTEXT],
    generation: Option<u64>,
}

struct Request {
    slot: u64,
    generation: u64,
    chunk: Vec<f32>,
}

fn worker(mut model: Box<dyn Model>, rx: mpsc::Receiver<Msg>, counters: Arc<Counters>) {
    let mut rows: HashMap<u64, Row> = HashMap::new();
    let mut pending: Vec<Request> = Vec::new();
    let mut next = Instant::now() + TICK;
    loop {
        // Collect until the grid point.
        loop {
            let wait = next.saturating_duration_since(Instant::now());
            match rx.recv_timeout(wait) {
                Ok(Msg::Open(id, tx)) => {
                    rows.insert(
                        id,
                        Row {
                            tx,
                            state: [0.0; 2 * STATE_ROW],
                            context: [0.0; CONTEXT],
                            generation: None,
                        },
                    );
                }
                Ok(Msg::Submit(slot, generation, chunk)) => pending.push(Request {
                    slot,
                    generation,
                    chunk,
                }),
                Ok(Msg::Release(id)) => {
                    rows.remove(&id);
                    pending.retain(|r| r.slot != id);
                }
                Err(RecvTimeoutError::Timeout) => break,
                Err(RecvTimeoutError::Disconnected) => return,
            }
        }
        process(
            &mut *model,
            &mut rows,
            std::mem::take(&mut pending),
            &counters,
        );
        // Fixed grid: never `now + 32 ms`. When more than one tick late, jump to the next future grid point.
        next += TICK;
        let now = Instant::now();
        if now > next + TICK {
            let skipped = (now - next).as_nanos() / TICK.as_nanos();
            next += TICK * (skipped as u32 + 1);
            if next < now {
                next += TICK;
            }
        }
    }
}

/// Runs everything submitted this tick. A slot appears at most once per batch (its chunks are
/// sequential through its state), so a second request of the same slot waits for the next round
/// of the same tick; rounds keep submission order, and each round updates the row's state and
/// context before the next one reads them.
fn process(
    model: &mut dyn Model,
    rows: &mut HashMap<u64, Row>,
    mut reqs: Vec<Request>,
    counters: &Counters,
) {
    reqs.retain(|r| rows.contains_key(&r.slot));
    let mut members: HashSet<u64> = HashSet::new();
    while !reqs.is_empty() {
        let mut batch: Vec<Request> = Vec::new();
        let mut rest: Vec<Request> = Vec::new();
        members.clear();
        for r in reqs {
            // A slot whose earlier request was deferred must not jump ahead of it.
            if batch.len() < MAX_BATCH && !members.contains(&r.slot) {
                members.insert(r.slot);
                batch.push(r);
            } else {
                rest.push(r);
            }
        }
        reqs = rest;
        run_batch(model, rows, batch, counters);
    }
}

fn run_batch(
    model: &mut dyn Model,
    rows: &mut HashMap<u64, Row>,
    batch: Vec<Request>,
    counters: &Counters,
) {
    let n = batch.len();
    let mut input = vec![0.0f32; n * ROW_INPUT];
    let mut state = vec![0.0f32; 2 * n * STATE_ROW];
    let mut valid = vec![true; n];
    for (b, r) in batch.iter().enumerate() {
        let Some(row) = rows.get_mut(&r.slot) else {
            continue;
        };
        if row.generation != Some(r.generation) {
            row.state = [0.0; 2 * STATE_ROW];
            row.context = [0.0; CONTEXT];
            row.generation = Some(r.generation);
        }
        if r.chunk.len() != CHUNK {
            valid[b] = false;
            continue;
        }
        input[b * ROW_INPUT..b * ROW_INPUT + CONTEXT].copy_from_slice(&row.context);
        input[b * ROW_INPUT + CONTEXT..(b + 1) * ROW_INPUT].copy_from_slice(&r.chunk);
        for l in 0..2 {
            let dst = (l * n + b) * STATE_ROW;
            state[dst..dst + STATE_ROW]
                .copy_from_slice(&row.state[l * STATE_ROW..(l + 1) * STATE_ROW]);
        }
    }
    counters.batches.fetch_add(1, Ordering::Relaxed);
    counters.chunks.fetch_add(n as u64, Ordering::Relaxed);
    // A panicking model must not kill the thread (and with it every slot on it): same as an error.
    let probs = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        model.run(&input, &mut state, n)
    })) {
        Ok(Ok(p)) if p.len() == n => Some(p),
        Ok(Ok(p)) => {
            tracing::error!(
                rows = n,
                got = p.len(),
                "VAD model returned the wrong number of probabilities"
            );
            None
        }
        Ok(Err(e)) => {
            tracing::error!(rows = n, error = %e, "VAD model run failed");
            None
        }
        Err(_) => {
            tracing::error!(rows = n, "VAD model panicked");
            None
        }
    };
    if probs.is_none() {
        counters.errors.fetch_add(n as u64, Ordering::Relaxed);
    }
    for (b, r) in batch.iter().enumerate() {
        let Some(row) = rows.get_mut(&r.slot) else {
            continue;
        };
        let prob = match (&probs, valid[b]) {
            (Some(p), true) => {
                for l in 0..2 {
                    let src = (l * n + b) * STATE_ROW;
                    row.state[l * STATE_ROW..(l + 1) * STATE_ROW]
                        .copy_from_slice(&state[src..src + STATE_ROW]);
                }
                row.context.copy_from_slice(&r.chunk[CHUNK - CONTEXT..]);
                p[b]
            }
            _ => 0.0,
        };
        let _ = row.tx.send((r.generation, prob));
    }
}
