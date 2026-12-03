use engine_common::health::{self, Metrics};
use std::net::SocketAddr;
use std::sync::Arc;

fn free_local_addr() -> SocketAddr {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap()
}

#[tokio::test]
async fn healthz_and_metrics_respond() {
    let m = Arc::new(Metrics::default());
    m.inc("rtp_packets_in_total");
    let addr = free_local_addr();
    let _h = health::serve(addr, m.clone());
    let url = format!("http://{addr}/healthz");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let ok = loop {
        match reqwest::get(&url).await {
            Ok(r) => break r,
            Err(e) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "health server not ready in 5s: {e}"
                );
                tokio::time::sleep(std::time::Duration::from_millis(20)).await
            }
        }
    };
    assert_eq!(ok.status(), 200);
    let body = reqwest::get(format!("http://{addr}/metrics"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(body.contains("rtp_packets_in_total 1"));
}

/// Child half of `bind_failure_exits_nonzero`; only does work when spawned by it.
#[tokio::test]
async fn bind_failure_child() {
    let Ok(addr) = std::env::var("HEALTH_TEST_OCCUPIED_ADDR") else {
        return;
    };
    let _occupier = std::net::TcpListener::bind(&addr).unwrap();
    let h = health::serve(addr.parse().unwrap(), Arc::new(Metrics::default()));
    let _ = h.await;
    unreachable!("serve should have exited the process");
}

#[test]
fn bind_failure_exits_nonzero() {
    let addr = free_local_addr();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "bind_failure_child", "--nocapture"])
        .env("HEALTH_TEST_OCCUPIED_ADDR", addr.to_string())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(1));
}
