use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use engine_vad::{Model, VadPool, VadRate, VadSlot};

type Factory = engine_vad::ModelFactory;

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
    fn run(
        &mut self,
        rate: VadRate,
        input: &[f32],
        state: &mut [f32],
        batch: usize,
    ) -> anyhow::Result<Vec<f32>> {
        self.batches.lock().unwrap().push(batch);
        self.times.lock().unwrap().push(Instant::now());
        let (w, ctx, chunk) = (rate.row_input(), rate.context(), rate.chunk());
        assert_eq!(
            input.len(),
            batch * w,
            "a batch mixes rates or has the wrong width"
        );
        assert_eq!(state.len(), 2 * batch * 128);
        match self.mode {
            Mode::Energy => Ok((0..batch)
                .map(|b| {
                    let row = &input[b * w + ctx..(b + 1) * w];
                    let m = row.iter().map(|x| x.abs()).sum::<f32>() / chunk as f32;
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
            Mode::FirstInput => Ok((0..batch).map(|b| input[b * w]).collect()),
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
    let mut slots: Vec<VadSlot> = (0..64).map(|_| pool.open(VadRate::Hz16000)).collect();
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
    let mut s = pool.open(VadRate::Hz16000);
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
    let mut s = pool.open(VadRate::Hz16000);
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
    let doomed = pool.open(VadRate::Hz16000);
    doomed.submit(1, chunk(0.5));
    drop(doomed);
    let mut slots: Vec<VadSlot> = (0..100).map(|_| pool.open(VadRate::Hz16000)).collect();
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
    let mut slots: Vec<VadSlot> = (0..3).map(|_| pool.open(VadRate::Hz16000)).collect();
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
    let mut s = pool.open(VadRate::Hz16000);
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
    let mut a = pool.open(VadRate::Hz16000);
    a.submit(1, chunk(0.5));
    assert_eq!(next(&mut a).await, (1, 0.0));
    assert_eq!(pool.stats().errors, 1);
    a.submit(1, chunk(0.5));
    assert_eq!(next(&mut a).await, (1, 0.6));
}

#[tokio::test]
async fn same_slot_several_requests_one_tick_in_order() {
    // FirstInput answers context[0] = sample 448 of the previous chunk of that slot.
    let (pool, batches, times) = pool(Mode::FirstInput, 1);
    let mut s = pool.open(VadRate::Hz16000);
    let mut other = pool.open(VadRate::Hz16000);
    // Align with the grid: right after a tick answers, the next one is ~32 ms away.
    other.submit(0, chunk(0.0));
    next(&mut other).await;
    batches.lock().unwrap().clear();
    times.lock().unwrap().clear();
    for k in 1..=4 {
        s.submit(1, chunk(k as f32));
    }
    other.submit(1, chunk(9.0));
    let mut got = Vec::new();
    for _ in 0..4 {
        got.push(next(&mut s).await);
    }
    // In order, each with the previous chunk's tail as context.
    assert_eq!(got, vec![(1, 0.0), (1, 1.0), (1, 2.0), (1, 3.0)]);
    assert_eq!(next(&mut other).await, (1, 0.0));
    // One tick: four rounds back to back (the first carries the other slot too).
    let b = batches.lock().unwrap().clone();
    assert_eq!(b, vec![2, 1, 1, 1], "{b:?}");
    let t = times.lock().unwrap().clone();
    assert!(t[3].duration_since(t[0]) < Duration::from_millis(16));
    // State carries over between rounds of one tick.
    let (pool, _, _) = self::pool(Mode::EchoState, 1);
    let mut e = pool.open(VadRate::Hz16000);
    for _ in 0..3 {
        e.submit(5, chunk(0.0));
    }
    for want in [1.0, 2.0, 3.0] {
        assert_eq!(next(&mut e).await, (5, want));
    }
}

/// Bridge-style loop over the real pool: RTP arrives in bursts (one 1 s burst after a gap, then
/// 5 frames every 100 ms for 5 s). With several chunks in flight the backlog pays back.
#[tokio::test]
async fn bursty_arrival_catches_up_without_skips() {
    use engine_vad::{Detector, VadParams};
    let (pool, _, _) = pool(Mode::Energy, 1);
    let mut slot = pool.open(VadRate::Hz16000);
    let mut det = Detector::new(VadParams::default(), VadRate::Hz16000);
    let frame = vec![100i16; 320]; // 20 ms at 16 kHz
    let mut skipped = 0;
    let mut max_late = 0;
    let start = tokio::time::Instant::now();
    let pump = |det: &mut Detector, slot: &VadSlot| {
        while let Some((g, c)) = det.next_for_inference() {
            slot.submit(g, c);
        }
    };
    for burst in 0..51u32 {
        let frames = if burst == 0 { 50 } else { 5 };
        for _ in 0..frames {
            det.push(&frame);
        }
        skipped += det.skip_backlog();
        pump(&mut det, &slot);
        let until = start + Duration::from_millis(100 * u64::from(burst + 1));
        loop {
            tokio::select! {
                r = slot.results().recv() => {
                    let (g, p) = r.expect("open");
                    det.on_prob(g, p);
                    pump(&mut det, &slot);
                }
                _ = tokio::time::sleep_until(until) => break,
            }
        }
        // Backlog right before the next burst, once the 1 s burst has had 500 ms to drain.
        if burst >= 5 {
            max_late = max_late.max(det.backlog());
        }
    }
    let until = tokio::time::Instant::now() + Duration::from_millis(300);
    while det.backlog() > 0 {
        tokio::select! {
            r = slot.results().recv() => {
                let (g, p) = r.expect("open");
                det.on_prob(g, p);
                pump(&mut det, &slot);
            }
            _ = tokio::time::sleep_until(until) => break,
        }
    }
    assert_eq!(skipped, 0);
    assert_eq!(det.backlog(), 0);
    assert!(max_late <= 1, "backlog before a burst reached {max_late}");
}

#[tokio::test]
async fn models_are_built_in_parallel() {
    // Each model takes 300 ms to build: 4 threads in series would take 1.2 s.
    let f: Factory = Box::new(|| {
        std::thread::sleep(Duration::from_millis(300));
        Ok(Box::new(Fake {
            mode: Mode::Energy,
            batches: Arc::default(),
            times: Arc::default(),
            failed: false,
        }) as Box<dyn Model>)
    });
    let t = Instant::now();
    let pool = VadPool::start(f, 4).unwrap();
    let took = t.elapsed();
    assert!(took < Duration::from_millis(900), "start took {took:?}");
    let mut s = pool.open(VadRate::Hz16000);
    s.submit(1, chunk(0.5));
    assert_eq!(next(&mut s).await, (1, 0.9));
    // A failing build fails the start.
    let bad: Factory = Box::new(|| anyhow::bail!("no model"));
    assert!(VadPool::start(bad, 3).is_err());
}

fn chunk8k(v: f32) -> Vec<f32> {
    vec![v; 256]
}

#[tokio::test]
async fn rates_never_share_a_batch() {
    let (pool, batches, _) = pool(Mode::Energy, 1);
    let mut slots: Vec<(VadSlot, bool)> = (0..20)
        .map(|i| {
            let k8 = i % 2 == 0;
            (
                pool.open(if k8 {
                    VadRate::Hz8000
                } else {
                    VadRate::Hz16000
                }),
                k8,
            )
        })
        .collect();
    for (s, k8) in &slots {
        s.submit(1, if *k8 { chunk8k(0.5) } else { chunk(0.5) });
    }
    for (s, _) in &mut slots {
        assert_eq!(next(s).await, (1, 0.9));
    }
    let mut b = batches.lock().unwrap().clone();
    b.sort();
    assert_eq!(b, vec![10, 10], "one batch per rate");
}

#[tokio::test]
async fn context_at_8khz_is_last_32_samples() {
    let (pool, _, _) = pool(Mode::FirstInput, 1);
    let mut s = pool.open(VadRate::Hz8000);
    let c1: Vec<f32> = (0..256).map(|i| i as f32).collect();
    s.submit(1, c1);
    assert_eq!(next(&mut s).await, (1, 0.0));
    s.submit(1, chunk8k(0.0));
    assert_eq!(next(&mut s).await, (1, 224.0));
}

#[tokio::test]
async fn wrong_length_chunk_for_the_rate_gets_zero() {
    let (pool, _, _) = pool(Mode::Energy, 1);
    let mut s = pool.open(VadRate::Hz8000);
    s.submit(1, chunk(0.5)); // 512 samples on an 8 kHz slot
    assert_eq!(next(&mut s).await, (1, 0.0));
    s.submit(1, chunk8k(0.5));
    assert_eq!(next(&mut s).await, (1, 0.9));
}
