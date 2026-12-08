//! OpenAPI 3.1 document and Swagger UI for the Calls API.

use engine_common::health::{self, Metrics};
use media_engine::calls_api::{docs_router, openapi};
use serde_json::Value;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const COMMITTED: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/api/openapi.json");

fn doc() -> Value {
    serde_json::to_value(openapi()).unwrap()
}

#[test]
fn openapi_lists_every_route() {
    let d = doc();
    assert_eq!(d["openapi"], "3.1.0");
    let want = [
        ("/v1/calls", "get"),
        ("/v1/calls", "post"),
        ("/v1/calls/{callId}", "get"),
        ("/v1/calls/{callId}", "delete"),
        ("/v1/calls/{callId}/forks", "get"),
        ("/v1/calls/{callId}/forks", "post"),
        ("/v1/calls/{callId}/forks/{forkId}", "delete"),
        ("/healthz", "get"),
        ("/metrics", "get"),
    ];
    for (path, method) in want {
        assert!(
            d["paths"][path][method].is_object(),
            "missing {method} {path}"
        );
    }
    assert_eq!(
        d["paths"]["/v1/calls"]["servers"][0]["url"],
        "http://{host}:9080"
    );
    assert_eq!(
        d["paths"]["/healthz"]["servers"][0]["url"],
        "http://{host}:9001"
    );
}

#[test]
fn committed_openapi_matches_generated() {
    let generated = serde_json::to_string_pretty(&openapi()).unwrap();
    let committed = std::fs::read_to_string(COMMITTED).unwrap_or_default();
    assert!(
        committed == generated,
        "docs/api/openapi.json is stale; regenerate with: \
         heavy cargo test -p media-engine --test openapi -- --ignored regenerate"
    );
}

#[test]
#[ignore = "writes docs/api/openapi.json"]
fn regenerate() {
    let generated = serde_json::to_string_pretty(&openapi()).unwrap();
    std::fs::create_dir_all(std::path::Path::new(COMMITTED).parent().unwrap()).unwrap();
    std::fs::write(COMMITTED, generated).unwrap();
}

async fn get(addr: std::net::SocketAddr, path: &str) -> (u16, String) {
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    s.write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut buf = vec![];
    s.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf).into_owned();
    let status = text.split(' ').nth(1).unwrap().parse().unwrap();
    let body = text
        .split_once("\r\n\r\n")
        .map(|x| x.1)
        .unwrap_or("")
        .to_string();
    (status, body)
}

#[tokio::test]
async fn docs_and_spec_served_on_health_port() {
    let app = health::router(Arc::new(Metrics::default()), docs_router());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });

    let (st, body) = get(addr, "/healthz").await;
    assert_eq!((st, body.as_str()), (200, "ok"));
    let (st, _) = get(addr, "/docs").await;
    assert!(matches!(st, 200 | 303 | 307 | 308), "/docs gave {st}");
    let (st, body) = get(addr, "/docs/").await;
    assert_eq!(st, 200);
    assert!(body.to_lowercase().contains("<html") || body.contains("<!DOCTYPE"));
    let (st, body) = get(addr, "/openapi.json").await;
    assert_eq!(st, 200);
    let v: Value = serde_json::from_str(&body).expect("openapi.json parses");
    assert_eq!(v["openapi"], "3.1.0");
}

#[test]
fn bearer_scheme_declared() {
    let d = doc();
    let s = &d["components"]["securitySchemes"]["bearer"];
    assert_eq!(s["type"], "http");
    assert_eq!(s["scheme"], "bearer");
    for (path, item) in d["paths"].as_object().unwrap() {
        if !path.starts_with("/v1/") {
            continue;
        }
        for (method, op) in item.as_object().unwrap() {
            if method == "servers" || method == "parameters" {
                continue;
            }
            let sec = op["security"]
                .as_array()
                .unwrap_or_else(|| panic!("{method} {path}: no security"));
            assert!(
                sec.iter().any(|r| r.get("bearer").is_some()),
                "{method} {path}"
            );
        }
    }
}

#[test]
fn ws_fork_request_enums() {
    let d = doc();
    let p = &d["components"]["schemas"]["WsForkRequest"]["properties"];
    assert_eq!(
        d["components"]["schemas"]["StreamsDoc"]["enum"],
        serde_json::json!(["dual", "mono"])
    );
    // `streams` refers to it, possibly through a nullable oneOf.
    assert!(
        p["streams"].to_string().contains("schemas/StreamsDoc"),
        "{}",
        p["streams"]
    );
    let r = &p["sampleRate"];
    let ty = &r["type"];
    assert!(
        ty == "integer" || ty == &serde_json::json!(["integer", "null"]),
        "sampleRate type: {ty}"
    );
    assert_eq!(r["enum"], serde_json::json!([8000, 16000]));
    assert_eq!(r["default"], 8000);
}
