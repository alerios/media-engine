//! Engine VAD startup: `VAD_MODEL_PATH` / `VAD_THREADS`, the pool and its metrics sync.

use engine_common::health::Metrics;
use engine_vad::VadPool;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

pub const MAX_THREADS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VadConfig {
    /// `None` = engine VAD is not offered.
    pub model_path: Option<PathBuf>,
    pub threads: usize,
}

impl VadConfig {
    pub fn from_env() -> Result<Self, String> {
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        Self::from_lookup(|k| std::env::var(k).ok(), cores)
    }

    /// `VAD_THREADS` defaults to `max(1, cores / 4)` (ruling R10: about 350 always-armed calls per
    /// thread on a laptop core); valid range 1..=64.
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>, cores: usize) -> Result<Self, String> {
        let model_path = get("VAD_MODEL_PATH")
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        let threads = match get("VAD_THREADS").map(|v| v.trim().to_string()) {
            None => (cores / 4).max(1),
            Some(v) if v.is_empty() => (cores / 4).max(1),
            Some(v) => match v.parse::<usize>() {
                Ok(n) if (1..=MAX_THREADS).contains(&n) => n,
                _ => return Err(format!("VAD_THREADS must be 1..={MAX_THREADS}")),
            },
        };
        Ok(Self {
            model_path,
            threads,
        })
    }
}

/// Loads the model and starts the pool. Blocks (about 2 s; the threads build their models in
/// parallel): call from `spawn_blocking`.
/// A load or smoke-run failure logs one error and returns `None` (the engine starts without VAD).
pub fn start_pool(cfg: &VadConfig) -> Option<Arc<VadPool>> {
    let path = cfg.model_path.as_ref()?;
    let started = engine_vad::load_tract(path).and_then(|f| VadPool::start(f, cfg.threads));
    match started {
        Ok(p) => {
            tracing::info!(threads = cfg.threads, "engine VAD on");
            Some(p)
        }
        Err(e) => {
            tracing::error!(error = %format!("{e:#}"), "engine VAD model failed to load: VAD is not offered");
            None
        }
    }
}

pub fn register_metrics(metrics: &Metrics) {
    for (n, h) in [
        (
            "vad_batches_total",
            "Model runs (batches) of the engine VAD pool",
        ),
        (
            "vad_chunks_total",
            "32 ms chunks run through the engine VAD model",
        ),
        (
            "vad_errors_total",
            "Engine VAD inference errors (their chunks got probability 0)",
        ),
        (
            "vad_chunks_skipped_total",
            "Chunks that skipped inference (probability 0) because a call's backlog passed 1 s",
        ),
        (
            "vad_queue_overflow_total",
            "Listen streams closed because the application stopped reading VAD events",
        ),
        (
            "vad_utterances_total",
            "Utterances (speechEnd + audio) sent to applications",
        ),
        (
            "stream_marks_total",
            "Playout marks accepted from applications",
        ),
        (
            "stream_control_invalid_total",
            "Invalid control messages from applications on listen streams",
        ),
    ] {
        metrics.describe(n, h);
        metrics.register_counter(n);
    }
    metrics.describe("vad_streams_active", "Listen streams with engine VAD on");
    metrics.gauge_set("vad_streams_active", 0);
}

/// Mirrors the pool's global counters into `metrics` every 500 ms.
pub fn spawn_stats_sync(pool: Arc<VadPool>, metrics: Arc<Metrics>) {
    tokio::spawn(async move {
        let mut seen = engine_vad::VadStats::default();
        let mut t = tokio::time::interval(Duration::from_millis(500));
        loop {
            t.tick().await;
            let s = pool.stats();
            metrics.add("vad_batches_total", s.batches.saturating_sub(seen.batches));
            metrics.add("vad_chunks_total", s.chunks.saturating_sub(seen.chunks));
            metrics.add("vad_errors_total", s.errors.saturating_sub(seen.errors));
            seen = s;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(pairs: &[(&str, &str)], cores: usize) -> Result<VadConfig, String> {
        let v: Vec<(String, String)> = pairs
            .iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect();
        VadConfig::from_lookup(
            |k| v.iter().find(|(a, _)| a == k).map(|(_, b)| b.clone()),
            cores,
        )
    }

    #[test]
    fn defaults() {
        let c = cfg(&[], 32).unwrap();
        assert_eq!(c.model_path, None);
        assert_eq!(c.threads, 8);
        assert_eq!(cfg(&[], 14).unwrap().threads, 3);
        assert_eq!(cfg(&[], 4).unwrap().threads, 1);
        assert_eq!(cfg(&[], 3).unwrap().threads, 1);
        assert_eq!(
            cfg(&[("VAD_MODEL_PATH", "  ")], 4).unwrap().model_path,
            None
        );
    }

    #[test]
    fn threads_range_and_path() {
        let c = cfg(&[("VAD_MODEL_PATH", "/m.onnx"), ("VAD_THREADS", "64")], 4).unwrap();
        assert_eq!(c.model_path, Some(PathBuf::from("/m.onnx")));
        assert_eq!(c.threads, 64);
        for bad in ["0", "65", "x", "-1", "1.5"] {
            assert!(cfg(&[("VAD_THREADS", bad)], 4).is_err(), "{bad}");
        }
    }

    #[test]
    fn unloadable_model_means_no_pool() {
        let c = VadConfig {
            model_path: Some(PathBuf::from("/nonexistent/model.onnx")),
            threads: 1,
        };
        assert!(start_pool(&c).is_none());
        let none = VadConfig {
            model_path: None,
            threads: 1,
        };
        assert!(start_pool(&none).is_none());
    }
}
