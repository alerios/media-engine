use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use engine_vad::{Model, VadPool, VadSlot};

type Factory = Box<dyn FnMut() -> anyhow::Result<Box<dyn Model>> + Send>;

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Energy,
    EchoState,
    FirstInput,
    FailOnce,
    PanicOnce,
    Slow,
}

struct Fake {
    mode: Mode,
    batches: Arc<Mutex<Vec<usize>>>,
    times: Arc<Mutex<Vec<Instant>>>,
    failed: bool,
}

impl Model for Fake {
    fn run(&mut self, input: &[f32], state: &mut [f32], batch: usize) -> anyhow::Result<Vec<f32>> {
        self.batches.lock().unwrap().push(batch);
        self.times.lock().unwrap().push(Instant::now());
        assert_eq!(input.len(), batch * 576);
        assert_eq!(state.len(), 2 * batch * 128);
        match self.mode {
            Mode::Energy => Ok((0..batch)
                .map(|b| {
                    let row = &input[b * 576 + 64..(b + 1) * 576];
                    let m = row.iter().map(|x| x.abs()).sum::<f32>() / 512.0;
                    if m > 0.1 { 0.9 } else { 0.1 }
                })
                .collect()),
            Mode::EchoState => Ok((0..batch)
                .map(|b| {
                    let i = b * 128; // layer 0 of row b
                    state[i] += 1.0;
                    state[batch * 128 + i] += 1.0;
                    state[i]
                })
                .collect()),
            Mode::FirstInput => Ok((0..batch).map(|b| input[b * 576]).collect()),
            Mode::FailOnce => {
                if !self.failed {
                    self.failed = true;
                    anyhow::bail!("boom");
                }
                Ok(vec![0.7; batch])
            }
            Mode::PanicOnce => {
                if !self.failed {
                    self.failed = true;
                    panic!("model panic (expected in test)");
                }
                Ok(vec![0.6; batch])
            }
            Mode::Slow => {
                std::thread::sleep(Duration::from_millis(5));
                Ok(vec![0.5; batch])
            }
        }
    }
}

#[allow(clippy::type_complexity)]
fn pool(
    mode: Mode,
    threads: usize,
) -> (
    Arc<VadPool>,
    Arc<Mutex<Vec<usize>>>,
    Arc<Mutex<Vec<Instant>>>,
) {
    let batches = Arc::new(Mutex::new(Vec::new()));
    let times = Arc::new(Mutex::new(Vec::new()));
    let (b, t) = (batches.clone(), times.clone());
    let f: Factory = Box::new(move || {
        Ok(Box::new(Fake {
            mode,
            batches: b.clone(),
            times: t.clone(),
            failed: false,
        }) as Box<dyn Model>)
    });
    (VadPool::start(f, threads).unwrap(), batches, times)
}

async fn next(slot: &mut VadSlot) -> (u64, f32) {
    tokio::time::timeout(Duration::from_secs(2), slot.results().recv())
        .await
        .expect("result in time")
        .expect("channel open")
}

fn chunk(v: f32) -> Vec<f32> {
    vec![v; 512]
}

#[tokio::test]
async fn batches_many_slots_in_one_tick() {
    let (pool, batches, _) = pool(Mode::Energy, 1);
    let mut slots: Vec<VadSlot> = (0..64).map(|_| pool.open()).collect();
    for s in &slots {
        s.submit(1, chunk(0.5));
    }
    for s in &mut slots {
        assert_eq!(next(s).await, (1, 0.9));
    }
    let b = batches.lock().unwrap().clone();
    assert_eq!(b.iter().sum::<usize>(), 64, "{b:?}");
    assert!(*b.iter().max().unwrap() >= 32, "{b:?}");
    let st = pool.stats();
    assert_eq!((st.chunks, st.errors), (64, 0));
}

#[tokio::test]
async fn generation_change_zeroes_row() {
    let (pool, _, _) = pool(Mode::EchoState, 1);
    let mut s = pool.open();
    s.submit(7, chunk(0.0));
    assert_eq!(next(&mut s).await, (7, 1.0));
    s.submit(7, chunk(0.0));
    assert_eq!(next(&mut s).await, (7, 2.0));
    s.submit(8, chunk(0.0));
    assert_eq!(next(&mut s).await, (8, 1.0));
}

#[tokio::test]
async fn context_is_last_64_samples_of_previous_chunk() {
    let (pool, _, _) = pool(Mode::FirstInput, 1);
    let mut s = pool.open();
    let mut c1: Vec<f32> = (0..512).map(|i| i as f32).collect();
    c1[448] = 448.0;
    s.submit(1, c1);
    assert_eq!(next(&mut s).await, (1, 0.0)); // first chunk: zero context
    s.submit(1, chunk(0.0));
    assert_eq!(next(&mut s).await, (1, 448.0));
    s.submit(2, chunk(0.0)); // new generation: context zeroed again
    assert_eq!(next(&mut s).await, (2, 0.0));
}

#[tokio::test]
async fn dropped_slot_with_inflight_chunk() {
    let (pool, _, _) = pool(Mode::Energy, 2);
    let doomed = pool.open();
    doomed.submit(1, chunk(0.5));
    drop(doomed);
    let mut slots: Vec<VadSlot> = (0..100).map(|_| pool.open()).collect();
    for s in &slots {
        s.submit(1, chunk(0.5));
    }
    for s in &mut slots {
        assert_eq!(next(s).await, (1, 0.9));
    }
    let n = pool.stats().chunks;
    assert!((100..=101).contains(&n), "chunks {n}");
    // The doomed chunk may have been processed before the release arrived, but never counted twice or panicked.
}

#[tokio::test]
async fn model_error_answers_zero_and_counts() {
    let (pool, _, _) = pool(Mode::FailOnce, 1);
    let mut slots: Vec<VadSlot> = (0..3).map(|_| pool.open()).collect();
    for s in &slots {
        s.submit(1, chunk(0.5));
    }
    for s in &mut slots {
        assert_eq!(next(s).await, (1, 0.0));
    }
    assert_eq!(pool.stats().errors, 3);
    slots[0].submit(1, chunk(0.5));
    assert_eq!(next(&mut slots[0]).await, (1, 0.7));
}

#[tokio::test]
async fn grid_does_not_drift() {
    let start = Instant::now();
    let (pool, _, times) = pool(Mode::Slow, 1);
    let mut s = pool.open();
    for _ in 0..50 {
        s.submit(1, chunk(0.0));
        next(&mut s).await;
    }
    let t = times.lock().unwrap().clone();
    assert_eq!(t.len(), 50);
    // No tick starts before its grid point: tick n is never earlier than start + 32 ms x n
    // (the worker anchors after `start`). A late tick may be followed by a short gap, so n is
    // tracked by rounding the gaps, not assumed.
    let tick = Duration::from_millis(32);
    let mut n = (t[0].duration_since(start).as_millis() / 32) as u32;
    assert!(n >= 1);
    for k in 0..t.len() {
        if k > 0 {
            let gap = t[k].duration_since(t[k - 1]).as_micros();
            n += ((gap + 16_000) / 32_000).max(1) as u32;
        }
        let grid = start + tick * n;
        assert!(
            t[k] + Duration::from_millis(1) >= grid,
            "tick {k} (n={n}) early"
        );
    }
    // Cumulative drift: the 50th tick is 32 ms x 49 +- 16 ms after the first.
    let want = Duration::from_millis(32 * 49);
    let got = t[49].duration_since(t[0]);
    assert!(
        got.abs_diff(want) <= Duration::from_millis(16),
        "{got:?} vs {want:?}"
    );
}

#[tokio::test]
async fn model_panic_answers_zero_counts_and_thread_survives() {
    let (pool, _, _) = pool(Mode::PanicOnce, 1);
    let mut a = pool.open();
    a.submit(1, chunk(0.5));
    assert_eq!(next(&mut a).await, (1, 0.0));
    assert_eq!(pool.stats().errors, 1);
    a.submit(1, chunk(0.5));
    assert_eq!(next(&mut a).await, (1, 0.6));
}
