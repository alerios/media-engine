//! The Calls API (REST): hosted calls (real engine, fake SIP stack and call app) and an
//! anchored call (fake legs) with one fork attached.

#[path = "support/hosted.rs"]
mod hosted;
mod support;

use hosted::Hosted;
use media_engine::anchor_headers::{HeaderNames, TrustedSources};
use media_engine::calls_api::{self, CallsApi};
use media_engine::directory::{AnchoredDirectory, CallDirectory};
use media_engine::forks::ForkTable;
use media_engine::outbound::{OutboundDialer, OutboundRequest, PlaceError};
use serde_json::Value;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use support::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const API_TOKEN: &str = "calls-api-test-token";

async fn serve(dir: Arc<dyn CallDirectory>, forks: ForkTable) -> std::net::SocketAddr {
    let api = CallsApi::new(dir, forks, API_TOKEN).expect("token set");
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, api.router()).await.unwrap() });
    addr
}

/// The API over the rig's anchored call only.
async fn start(rig: &Rig) -> std::net::SocketAddr {
    serve(
        Arc::new(AnchoredDirectory::new(rig.anchor.registry().clone())),
        rig.door.table(),
    )
    .await
}

/// A hosted engine that also anchors (the rig's anchor), and the API over both.
async fn start_both(rig: &Rig) -> (Hosted, std::net::SocketAddr) {
    let anchor = rig.anchor.clone();
    let h = Hosted::build(move |e| e.with_anchor(anchor, TrustedSources(vec![]))).await;
    let addr = serve(h.engine.directory(), rig.door.table()).await;
    (h, addr)
}

/// (status, body) of `METHOD path` with an optional bearer token.
async fn req(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    bearer: Option<&str>,
) -> (u16, String) {
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let auth = bearer
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    s.write_all(
        format!("{method} {path} HTTP/1.1\r\nHost: test\r\n{auth}Connection: close\r\n\r\n")
            .as_bytes(),
    )
    .await
    .unwrap();
    let mut buf = String::new();
    within(s.read_to_string(&mut buf)).await.unwrap();
    let status = buf
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let body = buf.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
    (status, body)
}

async fn get(addr: std::net::SocketAddr, path: &str, bearer: Option<&str>) -> (u16, String) {
    req(addr, "GET", path, bearer).await
}

/// `GET path` with the token, as JSON (asserts 200).
async fn get_json(addr: std::net::SocketAddr, path: &str) -> Value {
    let (st, body) = get(addr, path, Some(API_TOKEN)).await;
    assert_eq!(st, 200, "{path}: {body}");
    serde_json::from_str(&body).expect("json")
}

async fn delete(addr: std::net::SocketAddr, path: &str) -> (u16, String) {
    req(addr, "DELETE", path, Some(API_TOKEN)).await
}

fn error_code(body: &str) -> String {
    let v: Value = serde_json::from_str(body).unwrap_or_else(|_| panic!("json: {body}"));
    assert!(v["detail"].is_string(), "detail: {body}");
    v["error"].as_str().unwrap_or_default().to_string()
}

/// Wait until `GET /v1/calls/{id}` answers 200.
async fn wait_listed(addr: std::net::SocketAddr, id: &str) {
    for _ in 0..250 {
        if get(addr, &format!("/v1/calls/{id}"), Some(API_TOKEN))
            .await
            .0
            == 200
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("call {id} never listed");
}

#[tokio::test]
async fn lookup_by_anchor_id() {
    let rig = Rig::new().await;
    rig.door
        .handle_dialin(Box::new(Invite::good()))
        .await
        .expect("fork attached");
    let addr = start(&rig).await;
    let v = get_json(addr, &format!("/v1/calls?anchorId={ANCHOR_ID}")).await;
    let calls = v.as_array().expect("array");
    assert_eq!(calls.len(), 1);
    let c = &calls[0];
    assert_eq!(c["callId"], "b-call-id-1");
    assert_eq!(c["kind"], "anchored");
    assert_eq!(c["anchorId"], ANCHOR_ID);
    let legs = c["legs"].as_array().unwrap();
    assert_eq!(legs.len(), 2);
    assert_eq!(legs[0]["leg"], "B");
    assert_eq!(legs[0]["role"], "caller");
    assert_eq!(legs[0]["state"], "up");
    assert_eq!(legs[1]["leg"], "C");
    assert_eq!(legs[1]["role"], "handler");
    let forks = c["forks"].as_array().unwrap();
    assert_eq!(forks.len(), 1);
    assert_eq!(forks[0]["forkId"], "rec1");
    assert_eq!(forks[0]["kind"], "sip");
    assert_eq!(forks[0]["state"], "active");
    assert!(forks[0].get("target").is_none(), "no target on SIP forks");
    assert!(forks[0]["since"].as_str().unwrap().ends_with('Z'));

    // unknown anchor id -> []; no filter -> every call
    let (st, body) = get(addr, "/v1/calls?anchorId=nope", Some(API_TOKEN)).await;
    assert_eq!((st, body.trim()), (200, "[]"));
    let all = get_json(addr, "/v1/calls").await;
    assert_eq!(all.as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn bad_token_401() {
    let rig = Rig::new().await;
    let addr = start(&rig).await;
    let path = format!("/v1/calls?anchorId={ANCHOR_ID}");
    for bearer in [
        None,
        Some("wrong"),
        Some(""),
        Some("calls-api-test-token-x"),
    ] {
        let (st, body) = get(addr, &path, bearer).await;
        assert_eq!(st, 401, "{bearer:?}");
        assert!(!body.contains(ANCHOR_ID), "no data without auth");
    }
    // the API is off without a token
    assert!(
        CallsApi::new(
            Arc::new(AnchoredDirectory::new(rig.anchor.registry().clone())),
            rig.door.table(),
            ""
        )
        .is_none()
    );
}

/// RFC 7235: the `Bearer` scheme matches whatever its case; the token itself does not.
#[tokio::test]
async fn bearer_scheme_is_case_insensitive() {
    let rig = Rig::new().await;
    let addr = start(&rig).await;
    for (scheme, token, want) in [
        ("bearer", API_TOKEN, 200),
        ("BEARER", API_TOKEN, 200),
        ("BeArEr", API_TOKEN, 200),
        ("Bearer", API_TOKEN, 200),
        ("Basic", API_TOKEN, 401),
        ("bearer", "CALLS-API-TEST-TOKEN", 401),
        ("Bearertoken", "", 401),
    ] {
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        let auth = if token.is_empty() {
            format!("Authorization: {scheme}{API_TOKEN}\r\n")
        } else {
            format!("Authorization: {scheme} {token}\r\n")
        };
        s.write_all(
            format!("GET /v1/calls HTTP/1.1\r\nHost: test\r\n{auth}Connection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
        let mut buf = String::new();
        within(s.read_to_string(&mut buf)).await.unwrap();
        let st: u16 = buf.split_whitespace().nth(1).unwrap().parse().unwrap();
        assert_eq!(st, want, "{scheme} {token}");
    }
}

/// A short CALLS_API_TOKEN is warned about, not refused.
#[test]
fn short_token_is_flagged_but_accepted() {
    assert!(calls_api::token_is_short("x"));
    assert!(calls_api::token_is_short("0123456789abcde"));
    assert!(!calls_api::token_is_short("0123456789abcdef"));
    assert!(!calls_api::token_is_short(""));
    let api = CallsApi::new(
        Arc::new(media_engine::directory::AnchoredDirectory::new(
            Default::default(),
        )),
        ForkTable::default(),
        "x",
    );
    assert!(api.is_some(), "a 1-byte token still turns the API on");
}

#[tokio::test]
async fn unauthorized_without_token() {
    let rig = Rig::new().await;
    rig.door
        .handle_dialin(Box::new(Invite::good()))
        .await
        .expect("fork attached");
    let addr = start(&rig).await;
    let routes = [
        ("GET", "/v1/calls".to_string()),
        ("GET", "/v1/calls/x".to_string()),
        ("DELETE", "/v1/calls/x".to_string()),
        ("GET", "/v1/calls/x/forks".to_string()),
        ("DELETE", "/v1/calls/x/forks/f".to_string()),
        // known ids too: auth comes before any lookup
        ("GET", "/v1/calls/b-call-id-1".to_string()),
        ("DELETE", "/v1/calls/b-call-id-1".to_string()),
        ("DELETE", "/v1/calls/b-call-id-1/forks/rec1".to_string()),
        ("GET", "/v1/nothing-here".to_string()),
    ];
    for bearer in [None, Some("wrong"), Some("")] {
        for (m, p) in &routes {
            let (st, body) = req(addr, m, p, bearer).await;
            assert_eq!(st, 401, "{m} {p} {bearer:?}: {body}");
            assert_eq!(error_code(&body), "unauthorized", "{m} {p}");
            assert!(!body.contains(ANCHOR_ID), "no data without auth");
        }
    }
    // nothing was ended by the unauthorized DELETEs
    assert!(rig.anchor.registry().get(ANCHOR_ID).unwrap().is_live());
    assert_eq!(rig.door.table().get(ANCHOR_ID)[0].state, "attached");
    assert_eq!(rig.b.hangups.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn list_includes_hosted_and_anchored() {
    let rig = Rig::new().await;
    let (h, addr) = start_both(&rig).await;
    let probe = h.invite("hosted-1", None);
    wait_until("accepted", || probe.accepted()).await;
    wait_listed(addr, "hosted-1").await;
    let v = get_json(addr, "/v1/calls").await;
    let calls = v.as_array().unwrap();
    assert_eq!(calls.len(), 2, "{v}");
    let hosted = calls.iter().find(|c| c["callId"] == "hosted-1").unwrap();
    assert_eq!(hosted["kind"], "hosted");
    assert!(hosted.get("anchorId").is_none(), "{hosted}");
    assert!(hosted["since"].as_str().unwrap().ends_with('Z'));
    let legs = hosted["legs"].as_array().unwrap();
    assert_eq!(legs.len(), 1);
    assert_eq!(legs[0]["leg"], "A");
    assert_eq!(legs[0]["role"], "caller");
    assert_eq!(legs[0]["state"], "active");
    assert_eq!(hosted["forks"], serde_json::json!([]));
    let anchored = calls.iter().find(|c| c["callId"] == "b-call-id-1").unwrap();
    assert_eq!(anchored["kind"], "anchored");
    assert_eq!(anchored["anchorId"], ANCHOR_ID);
    let legs = anchored["legs"].as_array().unwrap();
    assert_eq!(
        (legs[0]["leg"].clone(), legs[1]["leg"].clone()),
        ("B".into(), "C".into())
    );

    // one call by id, either kind
    let one = get_json(addr, "/v1/calls/hosted-1").await;
    assert_eq!(one["kind"], "hosted");
    let one = get_json(addr, "/v1/calls/b-call-id-1").await;
    assert_eq!(one["anchorId"], ANCHOR_ID);
}

#[tokio::test]
async fn filter_by_anchor_id() {
    let rig = Rig::new().await;
    let (h, addr) = start_both(&rig).await;
    let probe = h.invite("hosted-1", None);
    wait_until("accepted", || probe.accepted()).await;
    wait_listed(addr, "hosted-1").await;
    let v = get_json(addr, &format!("/v1/calls?anchorId={ANCHOR_ID}")).await;
    let calls = v.as_array().unwrap();
    assert_eq!(calls.len(), 1, "{v}");
    assert_eq!(calls[0]["callId"], "b-call-id-1");
    let v = get_json(addr, "/v1/calls?anchorId=other").await;
    assert_eq!(v, serde_json::json!([]));
}

#[tokio::test]
async fn get_unknown_is_404() {
    let rig = Rig::new().await;
    let (_h, addr) = start_both(&rig).await;
    for (m, p) in [
        ("GET", "/v1/calls/nope"),
        ("DELETE", "/v1/calls/nope"),
        ("GET", "/v1/calls/nope/forks"),
        ("DELETE", "/v1/calls/nope/forks/rec1"),
    ] {
        let (st, body) = req(addr, m, p, Some(API_TOKEN)).await;
        assert_eq!(st, 404, "{m} {p}: {body}");
        assert_eq!(error_code(&body), "not_found", "{m} {p}");
    }
}

#[tokio::test]
async fn delete_hosted_call_hangs_up() {
    let h = Hosted::new().await;
    let addr = serve(h.engine.directory(), ForkTable::default()).await;
    let probe = h.invite("hosted-1", None);
    wait_until("accepted", || probe.accepted()).await;
    wait_listed(addr, "hosted-1").await;
    wait_until("in-progress", || h.statuses("hosted-1", "in-progress") == 1).await;

    let (st, body) = delete(addr, "/v1/calls/hosted-1").await;
    assert_eq!((st, body.as_str()), (204, ""));
    wait_until("bye", || probe.hangups() == 1).await;
    wait_until("completed", || h.statuses("hosted-1", "completed") == 1).await;

    let (st, body) = delete(addr, "/v1/calls/hosted-1").await;
    assert_eq!(st, 404, "{body}");
    assert_eq!(error_code(&body), "not_found");
    let (st, _) = get(addr, "/v1/calls/hosted-1", Some(API_TOKEN)).await;
    assert_eq!(st, 404);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(probe.hangups(), 1, "exactly one BYE");
    assert_eq!(h.statuses("hosted-1", "completed"), 1, "completed once");
}

#[tokio::test]
async fn delete_anchored_call_ends_both_legs() {
    let rig = Rig::new().await;
    let inv = Invite::good();
    let out = inv.out.clone();
    rig.door
        .handle_dialin(Box::new(inv))
        .await
        .expect("fork attached");
    let addr = start(&rig).await;
    let (st, body) = delete(addr, "/v1/calls/b-call-id-1").await;
    assert_eq!((st, body.as_str()), (204, ""));
    wait_until("B bye", || rig.b.hangups.load(Ordering::SeqCst) == 1).await;
    wait_until("C bye", || rig.c.hangups.load(Ordering::SeqCst) == 1).await;
    wait_until("fork bye", || out.hangups.load(Ordering::SeqCst) == 1).await;
    let (st, body) = delete(addr, "/v1/calls/b-call-id-1").await;
    assert_eq!(st, 404, "{body}");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(rig.b.hangups.load(Ordering::SeqCst), 1);
    assert_eq!(rig.c.hangups.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn hangup_during_accept_ends_call_once() {
    let h = Hosted::new().await;
    let addr = serve(h.engine.directory(), ForkTable::default()).await;
    let (gate_tx, gate_rx) = tokio::sync::oneshot::channel();
    let probe = h.invite("hosted-1", Some(gate_rx));
    // listed (state "setup") while accept() waits on the gate
    wait_listed(addr, "hosted-1").await;
    assert!(!probe.accepted());
    let one = get_json(addr, "/v1/calls/hosted-1").await;
    assert_eq!(one["legs"][0]["state"], "setup");

    let (st, body) = delete(addr, "/v1/calls/hosted-1").await;
    assert_eq!((st, body.as_str()), (204, ""));
    // already being hung up: gone for the API
    let (st, _) = delete(addr, "/v1/calls/hosted-1").await;
    assert_eq!(st, 404);
    assert_eq!(probe.hangups(), 0, "no BYE before the 200 OK");

    let _ = gate_tx.send(());
    wait_until("accepted", || probe.accepted()).await;
    wait_until("bye", || probe.hangups() == 1).await;
    wait_until("completed", || h.statuses("hosted-1", "completed") == 1).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(probe.hangups(), 1, "exactly one BYE");
    assert_eq!(h.statuses("hosted-1", "completed"), 1);
    let (st, _) = get(addr, "/v1/calls/hosted-1", Some(API_TOKEN)).await;
    assert_eq!(st, 404);
}

#[tokio::test]
async fn delete_sip_fork_sends_bye() {
    let rig = Rig::new().await;
    let (h, addr) = start_both(&rig).await;
    let inv = Invite::good();
    let out = inv.out.clone();
    rig.door
        .handle_dialin(Box::new(inv))
        .await
        .expect("fork attached");

    let forks = get_json(addr, "/v1/calls/b-call-id-1/forks").await;
    assert_eq!(forks.as_array().unwrap().len(), 1, "{forks}");
    assert_eq!(forks[0]["forkId"], "rec1");
    assert_eq!(forks[0]["state"], "active");

    let (st, body) = delete(addr, "/v1/calls/b-call-id-1/forks/nope").await;
    assert_eq!(st, 404, "{body}");
    assert_eq!(error_code(&body), "not_found");

    let (st, body) = delete(addr, "/v1/calls/b-call-id-1/forks/rec1").await;
    assert_eq!((st, body.as_str()), (204, ""));
    wait_until("fork bye", || out.hangups.load(Ordering::SeqCst) == 1).await;
    for _ in 0..250 {
        let f = get_json(addr, "/v1/calls/b-call-id-1/forks").await;
        if f[0]["state"] == "closed" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let f = get_json(addr, "/v1/calls/b-call-id-1/forks").await;
    assert_eq!(f[0]["state"], "closed", "{f}");
    // a closed fork cannot be stopped again; the call itself continues
    let (st, _) = delete(addr, "/v1/calls/b-call-id-1/forks/rec1").await;
    assert_eq!(st, 404);
    assert!(rig.anchor.registry().get(ANCHOR_ID).unwrap().is_live());
    assert_eq!(rig.b.hangups.load(Ordering::SeqCst), 0);

    // a hosted call has no forks
    let probe = h.invite("hosted-1", None);
    wait_until("accepted", || probe.accepted()).await;
    wait_listed(addr, "hosted-1").await;
    let f = get_json(addr, "/v1/calls/hosted-1/forks").await;
    assert_eq!(f, serde_json::json!([]));
    let (st, body) = delete(addr, "/v1/calls/hosted-1/forks/rec1").await;
    assert_eq!(st, 404, "{body}");
    assert_eq!(probe.hangups(), 0);
}

#[tokio::test]
async fn api_starts_without_anchoring() {
    // No anchor configured (no ANCHOR_NEXT_HOP_URI): the engine's directory still serves the API.
    let h = Hosted::new().await;
    let addr = serve(h.engine.directory(), ForkTable::default()).await;
    let probe = h.invite("hosted-1", None);
    wait_until("accepted", || probe.accepted()).await;
    wait_listed(addr, "hosted-1").await;
    let v = get_json(addr, "/v1/calls").await;
    assert_eq!(v.as_array().unwrap().len(), 1, "{v}");
    assert_eq!(v[0]["callId"], "hosted-1");
    assert_eq!(v[0]["kind"], "hosted");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_delete_anchored_second_is_404() {
    let rig = Rig::new().await;
    let addr = start(&rig).await;
    let (a, b) = tokio::join!(
        tokio::spawn(delete(addr, "/v1/calls/b-call-id-1")),
        tokio::spawn(delete(addr, "/v1/calls/b-call-id-1")),
    );
    let mut st = [a.unwrap().0, b.unwrap().0];
    st.sort();
    assert_eq!(st, [204, 404], "exactly one DELETE wins");
    wait_until("B bye", || rig.b.hangups.load(Ordering::SeqCst) == 1).await;
}

#[tokio::test]
async fn end_once_is_true_once() {
    let rig = Rig::new().await;
    let c = rig.anchor.registry().get(ANCHOR_ID).unwrap();
    let c2 = c.clone();
    assert!(c.end_once());
    assert!(!c2.end_once(), "a clone shares the flag");
    assert!(!c.end_once());
    // a call already ended another way is not ended "once" again
    let rig = Rig::new().await;
    let c = rig.anchor.registry().get(ANCHOR_ID).unwrap();
    c.end();
    assert!(!c.end_once());
}

#[tokio::test]
async fn hosted_since_unchanged_from_setup_to_active() {
    let h = Hosted::new().await;
    let addr = serve(h.engine.directory(), ForkTable::default()).await;
    let (gate_tx, gate_rx) = tokio::sync::oneshot::channel();
    let probe = h.invite("hosted-1", Some(gate_rx));
    wait_listed(addr, "hosted-1").await;
    let setup = get_json(addr, "/v1/calls/hosted-1").await;
    assert_eq!(setup["legs"][0]["state"], "setup");
    // more than the 1 s resolution of `since`
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let _ = gate_tx.send(());
    wait_until("accepted", || probe.accepted()).await;
    for _ in 0..250 {
        if get_json(addr, "/v1/calls/hosted-1").await["legs"][0]["state"] == "active" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let active = get_json(addr, "/v1/calls/hosted-1").await;
    assert_eq!(active["legs"][0]["state"], "active");
    assert_eq!(active["since"], setup["since"], "since is the accept start");
}

#[tokio::test]
async fn unknown_path_wrong_method_bad_segment_are_json() {
    let rig = Rig::new().await;
    let addr = start(&rig).await;
    for (m, p, code, err) in [
        ("GET", "/v1/nothing-here", 404, "not_found"),
        ("GET", "/", 404, "not_found"),
        ("PUT", "/v1/calls", 405, "method_not_allowed"),
        ("PATCH", "/v1/calls/b-call-id-1", 405, "method_not_allowed"),
        (
            "POST",
            "/v1/calls/b-call-id-1/forks/rec1",
            405,
            "method_not_allowed",
        ),
        ("GET", "/v1/calls/%FF", 400, "invalid_request"),
        ("GET", "/v1/calls/%FF/forks", 400, "invalid_request"),
        (
            "DELETE",
            "/v1/calls/b-call-id-1/forks/%FE%FF",
            400,
            "invalid_request",
        ),
    ] {
        let (st, body) = req(addr, m, p, Some(API_TOKEN)).await;
        assert_eq!(st, code, "{m} {p}: {body}");
        assert_eq!(error_code(&body), err, "{m} {p}");
        // auth still first
        let (st, body) = req(addr, m, p, None).await;
        assert_eq!(st, 401, "{m} {p}: {body}");
        assert_eq!(error_code(&body), "unauthorized");
    }
    assert!(rig.anchor.registry().get(ANCHOR_ID).unwrap().is_live());
}

#[tokio::test]
async fn ending_anchored_call_is_not_listed() {
    // B gated: the call is registered (setup) and the relay is not running yet, so a DELETE
    // leaves it registered but ending until B is answered.
    let mut rig = Rig::build(true, 64, media_engine::forks::RateLimiter::default()).await;
    let addr = start(&rig).await;
    assert_eq!(
        get_json(addr, "/v1/calls").await.as_array().unwrap().len(),
        1
    );
    let (st, _) = delete(addr, "/v1/calls/b-call-id-1").await;
    assert_eq!(st, 204);
    assert!(
        rig.anchor.registry().get(ANCHOR_ID).is_some(),
        "still registered"
    );
    assert_eq!(get_json(addr, "/v1/calls").await, serde_json::json!([]));
    let (st, body) = get(addr, "/v1/calls/b-call-id-1", Some(API_TOKEN)).await;
    assert_eq!(st, 404, "{body}");
    let (st, _) = delete(addr, "/v1/calls/b-call-id-1").await;
    assert_eq!(st, 404);
    let _ = rig.answer_b.take().unwrap().send(());
}

#[test]
fn rfc3339_formats_utc() {
    let t = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_796_000_000);
    assert_eq!(calls_api::rfc3339(t), "2026-11-30T00:53:20Z");
    assert_eq!(
        calls_api::rfc3339(std::time::SystemTime::UNIX_EPOCH),
        "1970-01-01T00:00:00Z"
    );
}

/// Every key of `v` is a property of the schema `name`, and every required property is there.
fn check_schema(doc: &Value, name: &str, v: &Value, ctx: &str) {
    let schema = &doc["components"]["schemas"][name];
    let props = schema["properties"]
        .as_object()
        .unwrap_or_else(|| panic!("no schema {name}"));
    let obj = v
        .as_object()
        .unwrap_or_else(|| panic!("{ctx}: {name} is not an object: {v}"));
    for k in obj.keys() {
        assert!(
            props.contains_key(k),
            "{ctx}: `{k}` is not in schema {name}"
        );
    }
    for r in schema["required"].as_array().cloned().unwrap_or_default() {
        let r = r.as_str().unwrap();
        assert!(
            obj.contains_key(r),
            "{ctx}: required `{r}` missing from {name}: {v}"
        );
    }
}

fn check_call(doc: &Value, c: &Value, ctx: &str) {
    check_schema(doc, "Call", c, ctx);
    assert!(!c["legs"].as_array().unwrap().is_empty(), "{ctx}: no legs");
    for l in c["legs"].as_array().unwrap() {
        check_schema(doc, "Leg", l, ctx);
    }
    for f in c["forks"].as_array().unwrap() {
        check_schema(doc, "Fork", f, ctx);
    }
}

#[tokio::test]
async fn schemas_match_real_responses() {
    let doc = serde_json::to_value(calls_api::openapi()).unwrap();
    let rig = Rig::new().await;
    rig.door
        .handle_dialin(Box::new(Invite::good()))
        .await
        .expect("fork attached");
    let (h, addr) = start_both(&rig).await;
    let probe = h.invite("hosted-1", None);
    wait_until("accepted", || probe.accepted()).await;
    wait_listed(addr, "hosted-1").await;

    let calls = get_json(addr, "/v1/calls").await;
    assert_eq!(calls.as_array().unwrap().len(), 2);
    for c in calls.as_array().unwrap() {
        check_call(&doc, c, "GET /v1/calls");
    }
    check_call(
        &doc,
        &get_json(addr, "/v1/calls/b-call-id-1").await,
        "GET call",
    );
    let forks = get_json(addr, "/v1/calls/b-call-id-1/forks").await;
    assert_eq!(forks.as_array().unwrap().len(), 1);
    for f in forks.as_array().unwrap() {
        check_schema(&doc, "Fork", f, "GET forks");
    }
    let (st, body) = get(addr, "/v1/calls/nope", Some(API_TOKEN)).await;
    assert_eq!(st, 404);
    check_schema(&doc, "Error", &serde_json::from_str(&body).unwrap(), "404");
    let (st, body) = get(addr, "/v1/calls", None).await;
    assert_eq!(st, 401);
    check_schema(&doc, "Error", &serde_json::from_str(&body).unwrap(), "401");
}

// ------------------------------------------------------------- POST /v1/calls

/// A dialer that records what it was asked and answers with `result`.
struct FakeDialer {
    result: Result<String, PlaceError>,
    seen: std::sync::Mutex<Vec<OutboundRequest>>,
}

impl FakeDialer {
    fn new(result: Result<String, PlaceError>) -> Arc<FakeDialer> {
        Arc::new(FakeDialer {
            result,
            seen: Default::default(),
        })
    }
    fn calls(&self) -> usize {
        self.seen.lock().unwrap().len()
    }
}

impl OutboundDialer for FakeDialer {
    fn place(&self, req: OutboundRequest) -> Result<String, PlaceError> {
        self.seen.lock().unwrap().push(req);
        self.result.clone()
    }
    fn knows_app(&self, key: &str) -> bool {
        key == "main"
    }
}

async fn serve_outbound(dialer: Option<Arc<FakeDialer>>) -> std::net::SocketAddr {
    let dir: Arc<dyn CallDirectory> = Arc::new(AnchoredDirectory::new(
        media_engine::anchor::Registry::default(),
    ));
    let mut api = CallsApi::new(dir, ForkTable::default(), API_TOKEN).expect("token set");
    if let Some(d) = dialer {
        api = api.with_outbound(d, HeaderNames::default());
    }
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, api.router()).await.unwrap() });
    addr
}

/// (status, body) of `POST path` with a JSON body.
async fn post_json(
    addr: std::net::SocketAddr,
    path: &str,
    bearer: Option<&str>,
    body: &str,
) -> (u16, String) {
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let auth = bearer
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    s.write_all(
        format!(
            "POST {path} HTTP/1.1\r\nHost: test\r\n{auth}Content-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    let mut buf = String::new();
    within(s.read_to_string(&mut buf)).await.unwrap();
    let status = buf
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    (
        status,
        buf.split("\r\n\r\n").nth(1).unwrap_or("").to_string(),
    )
}

async fn post_call(addr: std::net::SocketAddr, body: &str) -> (u16, String) {
    post_json(addr, "/v1/calls", Some(API_TOKEN), body).await
}

#[tokio::test]
async fn post_calls_201() {
    let d = FakeDialer::new(Ok("c-1".into()));
    let addr = serve_outbound(Some(d.clone())).await;
    let (st, body) = post_call(addr, r#"{"to":"sip:+15551234@example.com","app":"main"}"#).await;
    assert_eq!(st, 201, "{body}");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v, serde_json::json!({"callId": "c-1", "state": "dialing"}));
    let seen = d.seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].app, "main");
    assert_eq!(seen[0].to, "sip:+15551234@example.com");
    assert_eq!(seen[0].timeout, Duration::from_secs(30));
    assert!(seen[0].headers.is_empty());
}

#[tokio::test]
async fn post_calls_passes_fields() {
    let d = FakeDialer::new(Ok("c-2".into()));
    let addr = serve_outbound(Some(d.clone())).await;
    let (st, body) = post_call(
        addr,
        r#"{"to":"sip:a@b","from":"+1555","app":"main","timeoutSecs":120,"headers":{"X-Ref":"r1"}}"#,
    )
    .await;
    assert_eq!(st, 201, "{body}");
    let seen = d.seen.lock().unwrap();
    assert_eq!(seen[0].from.as_deref(), Some("+1555"));
    assert_eq!(seen[0].timeout, Duration::from_secs(120));
    assert_eq!(
        seen[0].headers,
        vec![("X-Ref".to_string(), "r1".to_string())]
    );
}

#[tokio::test]
async fn post_calls_requires_bearer() {
    let d = FakeDialer::new(Ok("c-1".into()));
    let addr = serve_outbound(Some(d.clone())).await;
    let body = r#"{"to":"sip:a@b","app":"main"}"#;
    assert_eq!(post_json(addr, "/v1/calls", None, body).await.0, 401);
    assert_eq!(
        post_json(addr, "/v1/calls", Some("wrong"), body).await.0,
        401
    );
    assert_eq!(d.calls(), 0);
}

#[tokio::test]
async fn post_calls_errors() {
    let ok = r#"{"to":"sip:a@b","app":"main"}"#;
    for (err, status, code) in [
        (PlaceError::Disabled, 404, "outbound_disabled"),
        (PlaceError::Draining, 503, "draining"),
        (PlaceError::NotAllowed, 403, "to_not_allowed"),
        (PlaceError::TooMany, 429, "too_many_calls"),
        (PlaceError::RateLimited, 429, "rate_limited"),
        (PlaceError::Invalid("bad".into()), 400, "invalid_request"),
    ] {
        let addr = serve_outbound(Some(FakeDialer::new(Err(err.clone())))).await;
        let (st, body) = post_call(addr, ok).await;
        assert_eq!((st, error_code(&body).as_str()), (status, code), "{err:?}");
    }

    let d = FakeDialer::new(Ok("c-1".into()));
    let addr = serve_outbound(Some(d.clone())).await;
    for (body, code) in [
        (r#"{"app":"main"}"#, "invalid_request"),
        (r#"{"to":"http://x","app":"main"}"#, "invalid_request"),
        (r#"{"to":"sip:a@b"}"#, "invalid_request"),
        (
            r#"{"to":"sip:a@b","app":"main","timeoutSecs":0}"#,
            "invalid_request",
        ),
        (
            r#"{"to":"sip:a@b","app":"main","timeoutSecs":121}"#,
            "invalid_request",
        ),
        (
            r#"{"to":"sip:a@b","app":"main","extra":1}"#,
            "invalid_request",
        ),
        (r#"not json"#, "invalid_request"),
        (r#"{"to":"sip:a@b","app":"nope"}"#, "unknown_app"),
    ] {
        let (st, resp) = post_call(addr, body).await;
        assert_eq!(st, 400, "{body}: {resp}");
        assert_eq!(error_code(&resp), code, "{body}");
    }
    assert_eq!(d.calls(), 0, "no invalid request reached the dialer");
}

#[tokio::test]
async fn post_calls_rejects_spoofing_headers() {
    let d = FakeDialer::new(Ok("c-1".into()));
    let addr = serve_outbound(Some(d.clone())).await;
    for h in [
        r#"{"X-Fork-Auth":"x"}"#,
        r#"{"x-anchor-id":"a"}"#,
        r#"{"X-Handover-Seq":"1"}"#,
        r#"{"Authorization":"b"}"#,
        r#"{"Contact":"c"}"#,
        r#"{"X-Anchor-Foo":"1"}"#,
        r#"{"x-handover-bar":"1"}"#,
        r#"{"X-A":"1","x-a":"2"}"#,
        r#"{"X-Ok":"line\r\nInjected: 1"}"#,
    ] {
        let body = format!(r#"{{"to":"sip:a@b","app":"main","headers":{h}}}"#);
        let (st, resp) = post_call(addr, &body).await;
        assert_eq!(st, 400, "{h}: {resp}");
        assert_eq!(error_code(&resp), "invalid_request", "{h}");
    }
    let many: String = (0..11)
        .map(|i| format!(r#""X-H{i}":"v""#))
        .collect::<Vec<_>>()
        .join(",");
    let body = format!(r#"{{"to":"sip:a@b","app":"main","headers":{{{many}}}}}"#);
    assert_eq!(post_call(addr, &body).await.0, 400);
    let long = "v".repeat(257);
    let body = format!(r#"{{"to":"sip:a@b","app":"main","headers":{{"X-L":"{long}"}}}}"#);
    assert_eq!(post_call(addr, &body).await.0, 400);
    assert_eq!(d.calls(), 0, "the dialer was never called");
}

#[tokio::test]
async fn post_calls_disabled_without_dialer() {
    let addr = serve_outbound(None).await;
    let (st, body) = post_call(addr, r#"{"to":"sip:a@b","app":"main"}"#).await;
    assert_eq!(st, 404);
    assert_eq!(error_code(&body), "outbound_disabled");
}

#[tokio::test]
async fn post_calls_rejects_injection_in_to_and_from() {
    let d = FakeDialer::new(Ok("c-1".into()));
    let addr = serve_outbound(Some(d.clone())).await;
    let long = format!("sip:{}@h", "a".repeat(260));
    let long_from = "f".repeat(257);
    for body in [
        r#"{"to":"sip:a@h","app":"main","from":"a\r\nX: y"}"#.to_string(),
        r#"{"to":"sip:a b@1.2.3.4","app":"main"}"#.to_string(),
        r#"{"to":"sip:a@1.2.3.4>;x","app":"main"}"#.to_string(),
        r#"{"to":"sip:a@1.2.3.4\r\nX: y","app":"main"}"#.to_string(),
        r#"{"to":"sip:\"a@h","app":"main"}"#.to_string(),
        r#"{"to":"sip:a@1.2.3.4?X-Evil=1","app":"main"}"#.to_string(),
        r#"{"to":"sip:a@1.2.3.4;x?","app":"main"}"#.to_string(),
        format!(r#"{{"to":"{long}","app":"main"}}"#),
        format!(r#"{{"to":"sip:a@h","app":"main","from":"{long_from}"}}"#),
    ] {
        let (st, resp) = post_call(addr, &body).await;
        assert_eq!(st, 400, "{body}: {resp}");
        assert_eq!(error_code(&resp), "invalid_request");
    }
    assert_eq!(d.calls(), 0);
}

#[tokio::test]
async fn post_calls_rejects_oversized_body() {
    let d = FakeDialer::new(Ok("c-1".into()));
    let addr = serve_outbound(Some(d.clone())).await;
    let pad = "x".repeat(17 * 1024);
    let body = format!(r#"{{"to":"sip:a@b","app":"main","from":"{pad}"}}"#);
    let (st, _) = post_call(addr, &body).await;
    assert!(st == 413 || st == 400, "status {st}");
    assert_eq!(d.calls(), 0);
}
