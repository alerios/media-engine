//! Silero v5 on tract-onnx (pure Rust, CPU).

use std::path::Path;

use anyhow::Context;
use std::sync::Arc;

use tract_onnx::prelude::*;

use crate::VadRate;
use crate::pool::{Model, ModelFactory};

type Plan = Arc<TypedRunnableModel>;

/// Batch sizes are compiled as fixed-shape power-of-two buckets (1, 2, 4 ... 256) and a batch is
/// zero-padded up to its bucket. The spike showed fixed shapes optimise fully in tract and the
/// padding costs at most 2x on a tick; a symbolic batch dimension was not needed.
struct Tract {
    /// Per rate (8 kHz, 16 kHz): plans for buckets 1, 2, 4 ... 256, all built up front.
    plans: [Vec<Plan>; 2],
}

fn compile(path: &Path, rate: VadRate, batch: usize) -> anyhow::Result<Plan> {
    tract_onnx::onnx()
        .model_for_path(path)?
        .with_input_fact(0, f32::fact([batch, rate.row_input()]).into())?
        .with_input_fact(1, f32::fact([2, batch, 128]).into())?
        .with_input_fact(2, tensor0(i64::from(rate.hz())).into())?
        .into_optimized()?
        .into_runnable()
}

impl Tract {
    /// Compiles every bucket (1..=256) at both rates up front so no tick ever compiles.
    fn new(path: &Path) -> anyhow::Result<Self> {
        let at = |rate| {
            (0..=8)
                .map(|i| compile(path, rate, 1usize << i))
                .collect::<anyhow::Result<Vec<_>>>()
        };
        Ok(Tract {
            plans: [at(VadRate::Hz8000)?, at(VadRate::Hz16000)?],
        })
    }
}

impl Model for Tract {
    fn run(
        &mut self,
        rate: VadRate,
        input: &[f32],
        state: &mut [f32],
        batch: usize,
    ) -> anyhow::Result<Vec<f32>> {
        let plans = &self.plans[rate.index()];
        let bucket = batch.next_power_of_two();
        let idx = bucket.trailing_zeros() as usize;
        anyhow::ensure!(batch >= 1 && idx < plans.len(), "unsupported batch {batch}");
        let width = rate.row_input();
        anyhow::ensure!(
            input.len() == batch * width,
            "input is not {batch} x {width}"
        );
        let plan = &plans[idx];
        // Pad rows to the bucket; state layout is [2, batch, 128].
        let mut x = input.to_vec();
        x.resize(bucket * width, 0.0);
        let mut s = vec![0.0f32; 2 * bucket * 128];
        for l in 0..2 {
            s[l * bucket * 128..l * bucket * 128 + batch * 128]
                .copy_from_slice(&state[l * batch * 128..(l + 1) * batch * 128]);
        }
        let out = plan.run(tvec!(
            Tensor::from_shape(&[bucket, width], &x)?.into(),
            Tensor::from_shape(&[2, bucket, 128], &s)?.into(),
            tensor0(i64::from(rate.hz())).into()
        ))?;
        let probs: Vec<f32> = out[0]
            .to_plain_array_view::<f32>()?
            .iter()
            .copied()
            .take(batch)
            .collect();
        let ns = out[1].to_plain_array_view::<f32>()?;
        let ns: Vec<f32> = ns.iter().copied().collect();
        anyhow::ensure!(
            probs.len() == batch && ns.len() == 2 * bucket * 128,
            "unexpected model output shape"
        );
        for l in 0..2 {
            state[l * batch * 128..(l + 1) * batch * 128]
                .copy_from_slice(&ns[l * bucket * 128..l * bucket * 128 + batch * 128]);
        }
        Ok(probs)
    }
}

/// Loads the model once and runs one zero batch per rate (the smoke run); the factory then builds
/// one model per pool thread.
pub fn load_tract(path: &Path) -> anyhow::Result<ModelFactory> {
    let path = path.to_path_buf();
    let mut first =
        Tract::new(&path).with_context(|| format!("loading VAD model {}", path.display()))?;
    for rate in [VadRate::Hz8000, VadRate::Hz16000] {
        let mut state = vec![0.0f32; 2 * 128];
        let p = first
            .run(rate, &vec![0.0f32; rate.row_input()], &mut state, 1)
            .with_context(|| format!("loading VAD model {}", path.display()))?;
        anyhow::ensure!(
            p.len() == 1 && p[0].is_finite(),
            "VAD model smoke run failed at {} Hz",
            rate.hz()
        );
    }
    // The smoke-run model serves the first thread; the others compile their own in parallel.
    let seed = std::sync::Mutex::new(Some(first));
    Ok(Box::new(move || {
        let taken = seed.lock().unwrap_or_else(|p| p.into_inner()).take();
        let m = match taken {
            Some(m) => m,
            None => Tract::new(&path)?,
        };
        Ok(Box::new(m) as Box<dyn Model>)
    }))
}
