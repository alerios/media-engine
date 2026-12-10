//! Batched Silero inference on OS threads. Each thread owns one model and ticks on a fixed
//! 32 ms grid; every tick it batches the chunks its slots submitted since the last tick.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant};

use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use crate::{CHUNK_MS, VadRate};

/// Longest context (16 kHz); an 8 kHz row uses the first 32 samples.
const MAX_CONTEXT: usize = 64;
const STATE_ROW: usize = 128;
/// Largest batch handed to the model in one run.
const MAX_BATCH: usize = 256;
const TICK: Duration = Duration::from_millis(CHUNK_MS as u64);

/// One Silero model. `input` is `batch x rate.row_input()` (context + chunk: 32 + 256 at 8 kHz,
/// 64 + 512 at 16 kHz), `state` is `2 x batch x 128` in Silero layout and is updated in place;
/// returns `batch` probabilities. Every row of one call has the same rate.
pub trait Model: Send + 'static {
    fn run(
        &mut self,
        rate: VadRate,
        input: &[f32],
        state: &mut [f32],
        batch: usize,
    ) -> anyhow::Result<Vec<f32>>;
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
    Open(u64, VadRate, UnboundedSender<(u64, f32)>),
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

    /// A new slot at `rate` on the next thread (round robin).
    pub fn open(&self, rate: VadRate) -> VadSlot {
        let t = self.next_thread.fetch_add(1, Ordering::Relaxed) % self.inboxes.len();
        let id = self.next_slot.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = unbounded_channel();
        let inbox = self.inboxes[t].clone();
        let _ = inbox.send(Msg::Open(id, rate, tx));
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
    /// Queues one 32 ms chunk (at the slot's rate) for the next tick. Never blocks.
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
    rate: VadRate,
    state: [f32; 2 * STATE_ROW],
    context: [f32; MAX_CONTEXT],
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
                Ok(Msg::Open(id, rate, tx)) => {
                    rows.insert(
                        id,
                        Row {
                            tx,
                            rate,
                            state: [0.0; 2 * STATE_ROW],
                            context: [0.0; MAX_CONTEXT],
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
    // A batch holds one rate (the model input width differs); a slot never changes rate, so
    // splitting keeps each slot's order.
    let (at8k, at16k): (Vec<Request>, Vec<Request>) = reqs
        .into_iter()
        .partition(|r| rows.get(&r.slot).map(|row| row.rate) == Some(VadRate::Hz8000));
    for (rate, group) in [(VadRate::Hz8000, at8k), (VadRate::Hz16000, at16k)] {
        process_rate(model, rows, rate, group, counters);
    }
}

fn process_rate(
    model: &mut dyn Model,
    rows: &mut HashMap<u64, Row>,
    rate: VadRate,
    mut reqs: Vec<Request>,
    counters: &Counters,
) {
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
        run_batch(model, rows, rate, batch, counters);
    }
}

fn run_batch(
    model: &mut dyn Model,
    rows: &mut HashMap<u64, Row>,
    rate: VadRate,
    batch: Vec<Request>,
    counters: &Counters,
) {
    let (chunk, ctx, row_input) = (rate.chunk(), rate.context(), rate.row_input());
    let n = batch.len();
    let mut input = vec![0.0f32; n * row_input];
    let mut state = vec![0.0f32; 2 * n * STATE_ROW];
    let mut valid = vec![true; n];
    for (b, r) in batch.iter().enumerate() {
        let Some(row) = rows.get_mut(&r.slot) else {
            continue;
        };
        if row.generation != Some(r.generation) {
            row.state = [0.0; 2 * STATE_ROW];
            row.context = [0.0; MAX_CONTEXT];
            row.generation = Some(r.generation);
        }
        if r.chunk.len() != chunk {
            valid[b] = false;
            continue;
        }
        input[b * row_input..b * row_input + ctx].copy_from_slice(&row.context[..ctx]);
        input[b * row_input + ctx..(b + 1) * row_input].copy_from_slice(&r.chunk);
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
        model.run(rate, &input, &mut state, n)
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
                row.context[..ctx].copy_from_slice(&r.chunk[chunk - ctx..]);
                p[b]
            }
            _ => 0.0,
        };
        let _ = row.tx.send((r.generation, prob));
    }
}
