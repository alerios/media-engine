use axum::{Router, extract::State, routing::get};
use dashmap::DashMap;
use std::fmt::Write;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use tokio::task::JoinHandle;

/// Named monotonic counters and gauges, rendered as Prometheus text.
#[derive(Default)]
pub struct Metrics {
    pub counters: DashMap<&'static str, AtomicU64>,
    pub gauges: DashMap<&'static str, AtomicI64>,
    /// Optional `# HELP` text per metric name.
    pub help: DashMap<&'static str, &'static str>,
}

impl Metrics {
    pub fn inc(&self, name: &'static str) {
        self.add(name, 1);
    }

    pub fn add(&self, name: &'static str, n: u64) {
        if let Some(c) = self.counters.get(name) {
            c.fetch_add(n, Ordering::Relaxed);
            return;
        }
        self.counters
            .entry(name)
            .or_default()
            .fetch_add(n, Ordering::Relaxed);
    }

    /// Make a counter visible at 0 so `/metrics` lists it before its first increment.
    pub fn register_counter(&self, name: &'static str) {
        self.counters.entry(name).or_default();
    }

    /// Attach `# HELP` text to a metric name.
    pub fn describe(&self, name: &'static str, help: &'static str) {
        self.help.insert(name, help);
    }

    pub fn gauge_set(&self, name: &'static str, v: i64) {
        self.gauges
            .entry(name)
            .or_default()
            .store(v, Ordering::Relaxed);
    }

    pub fn gauge_inc(&self, name: &'static str) {
        self.gauge_add(name, 1);
    }

    pub fn gauge_dec(&self, name: &'static str) {
        self.gauge_add(name, -1);
    }

    pub fn gauge_add(&self, name: &'static str, n: i64) {
        self.gauges
            .entry(name)
            .or_default()
            .fetch_add(n, Ordering::Relaxed);
    }

    /// Current gauge value (0 if never set).
    pub fn gauge_get(&self, name: &'static str) -> i64 {
        self.gauges
            .get(name)
            .map_or(0, |g| g.load(Ordering::Relaxed))
    }

    fn write_help(&self, out: &mut String, name: &str) {
        if let Some(h) = self.help.get(name) {
            let _ = writeln!(out, "# HELP {name} {}", *h);
        }
    }

    pub fn render(&self) -> String {
        let mut rows: Vec<(&'static str, u64)> = self
            .counters
            .iter()
            .map(|e| (*e.key(), e.value().load(Ordering::Relaxed)))
            .collect();
        rows.sort_unstable();
        let mut out = String::new();
        // A name may carry labels (`family{k="v"}`): HELP/TYPE are written once per family.
        let mut family_done: Option<&str> = None;
        for (name, v) in rows {
            let family = name.split_once('{').map_or(name, |(f, _)| f);
            if family_done != Some(family) {
                self.write_help(&mut out, family);
                let _ = writeln!(out, "# TYPE {family} counter");
                family_done = Some(family);
            }
            let _ = writeln!(out, "{name} {v}");
        }
        let mut g: Vec<(&'static str, i64)> = self
            .gauges
            .iter()
            .map(|e| (*e.key(), e.value().load(Ordering::Relaxed)))
            .collect();
        g.sort_unstable();
        for (name, v) in g {
            self.write_help(&mut out, name);
            let _ = writeln!(out, "# TYPE {name} gauge");
            let _ = writeln!(out, "{name} {v}");
        }
        out
    }
}

/// The health router: `/healthz` and `/metrics`, with `extra` merged in (e.g. API docs).
pub fn router(metrics: Arc<Metrics>, extra: Router) -> Router {
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route(
            "/metrics",
            get(|State(m): State<Arc<Metrics>>| async move { m.render() }),
        )
        .with_state(metrics)
        .merge(extra)
}

/// Serve `/healthz` and `/metrics` on `addr` in a background task.
/// A bind or serve failure is logged and terminates the process with exit code 1,
/// so supervisors never see it as a clean exit.
pub fn serve(addr: SocketAddr, metrics: Arc<Metrics>) -> JoinHandle<()> {
    serve_with(addr, metrics, Router::new())
}

/// [`serve`], with the routes of `extra` merged into the same server.
pub fn serve_with(addr: SocketAddr, metrics: Arc<Metrics>, extra: Router) -> JoinHandle<()> {
    tokio::spawn(async move {
        let app = router(metrics, extra);
        match tokio::net::TcpListener::bind(addr).await {
            Ok(l) => {
                if let Err(e) = axum::serve(l, app).await {
                    tracing::error!(%addr, error = %e, "health server stopped");
                    std::process::exit(1);
                }
            }
            Err(e) => {
                tracing::error!(%addr, error = %e, "health bind failed");
                std::process::exit(1);
            }
        }
    })
}
