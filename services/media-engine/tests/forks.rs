//! Media fork dial-in: token verification, the ordered attach checks, the answer, the fork
//! of the anchored call's audio, and the fork leg's end. Legs B/C and the fork INVITE are
//! fakes; the anchor, relay, taps, door and fork are the real code.

mod support;

use media_engine::anchor::ReinviteSignal;
use media_engine::fork_token::{self, ClaimNames, ForkTokenError};
use media_engine::forks::{DetachedBy, ForkKind, RateLimiter};
use rvoip_sip::StreamDirection;
use serde_json::json;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant, SystemTime};
use support::*;

fn at(secs: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(secs)
}

fn cn() -> ClaimNames {
    ClaimNames::default()
}

fn claims(iat: u64, exp: u64, scope: &str) -> serde_json::Value {
    json!({"anchor_id": "anchor-1", "fork_id": "rec1", "scope": scope, "tenant": "t1",
           "iat": iat, "exp": exp, "jti": "j-1"})
}

// ---------------------------------------------------------------- token

#[test]
fn verify_accepts_valid_token() {
    let t = fork_token::sign(&claims(1_000, 1_060, "recvonly"), KEY);
    let c = fork_token::verify(&t, KEY, at(1_030), &cn()).expect("valid");
    assert_eq!(c.anchor_id, "anchor-1");
    assert_eq!(c.fork_id, "rec1");
    assert_eq!(c.scope, "recvonly");
    assert_eq!(c.tenant, "t1");
    assert_eq!((c.iat, c.exp), (1_000, 1_060));
    assert_eq!(c.jti, "j-1");
    // a `Bearer ` prefix is tolerated
    assert!(fork_token::verify(&format!("Bearer {t}"), KEY, at(1_030), &cn()).is_ok());
}

#[test]
fn verify_rejects_expired_bad_sig_wrong_scope() {
    let good = fork_token::sign(&claims(1_000, 1_060, "recvonly"), KEY);
    // expired (at exp and after)
    assert_eq!(
        fork_token::verify(&good, KEY, at(1_060), &cn()),
        Err(ForkTokenError::Expired)
    );
    // bad signature: other key, tampered payload, tampered signature
    assert_eq!(
        fork_token::verify(&good, b"other-key", at(1_030), &cn()),
        Err(ForkTokenError::BadSignature)
    );
    let parts: Vec<&str> = good.split('.').collect();
    let mut other = claims(1_000, 1_060, "recvonly");
    other["fork_id"] = json!("rec9"); // tampered claim, original signature kept
    let forged_payload = fork_token::sign(&other, b"x");
    let fp: Vec<&str> = forged_payload.split('.').collect();
    let mixed = format!("{}.{}.{}", parts[0], fp[1], parts[2]);
    assert_eq!(
        fork_token::verify(&mixed, KEY, at(1_030), &cn()),
        Err(ForkTokenError::BadSignature)
    );
    let mut sig = parts[2].to_string();
    sig.replace_range(0..1, if sig.starts_with('A') { "B" } else { "A" });
    assert_eq!(
        fork_token::verify(
            &format!("{}.{}.{sig}", parts[0], parts[1]),
            KEY,
            at(1_030),
            &cn()
        ),
        Err(ForkTokenError::BadSignature)
    );
    // empty key verifies nothing
    assert_eq!(
        fork_token::verify(&good, b"", at(1_030), &cn()),
        Err(ForkTokenError::BadSignature)
    );
    // wrong scope (signature valid)
    let rw = fork_token::sign(&claims(1_000, 1_060, "sendrecv"), KEY);
    assert_eq!(
        fork_token::verify(&rw, KEY, at(1_030), &cn()),
        Err(ForkTokenError::WrongScope)
    );
    // a forged token with the wrong scope is a signature error, not a scope error
    let rw_forged = fork_token::sign(&claims(1_000, 1_060, "sendrecv"), b"x");
    assert_eq!(
        fork_token::verify(&rw_forged, KEY, at(1_030), &cn()),
        Err(ForkTokenError::BadSignature)
    );
    // lifetime > 60 s
    let long = fork_token::sign(&claims(1_000, 1_061, "recvonly"), KEY);
    assert_eq!(
        fork_token::verify(&long, KEY, at(1_030), &cn()),
        Err(ForkTokenError::BadLifetime)
    );
    // alg none / unsigned
    use base64::Engine as _;
    let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let none = format!(
        "{}.{}.",
        b64.encode(br#"{"alg":"none","typ":"JWT"}"#),
        parts[1]
    );
    assert_eq!(
        fork_token::verify(&none, KEY, at(1_030), &cn()),
        Err(ForkTokenError::BadAlgorithm)
    );
    // garbage
    for g in ["", "a.b", "a.b.c.d", "!!!.###.$$$"] {
        assert!(fork_token::verify(g, KEY, at(1_030), &cn()).is_err(), "{g}");
    }
}

// ---------------------------------------------------------------- dial-in

#[tokio::test]
async fn attach_accepted_answers_two_sendonly_streams() {
    let rig = Rig::new().await;
    let inv = Invite::good();
    let out = inv.out.clone();
    let leg = rig
        .door
        .handle_dialin(Box::new(inv))
        .await
        .expect("accepted");
    assert_eq!(leg.anchor_id, ANCHOR_ID);
    assert_eq!(leg.fork_id, "rec1");
    assert_eq!(*out.rejected.lock().unwrap(), None);
    let answers = out.answers.lock().unwrap().clone().expect("answered");
    assert_eq!(answers.len(), 2);
    assert_eq!((answers[0].index, answers[0].label.as_str()), (0, "caller"));
    assert_eq!(
        (answers[1].index, answers[1].label.as_str()),
        (1, "handler")
    );
    assert!(
        answers
            .iter()
            .all(|a| a.direction == StreamDirection::SendOnly)
    );
    assert_eq!(rig.counter("fork_attached_total"), 1);
    let api = rig.door.table().get(ANCHOR_ID);
    assert_eq!(api.len(), 1);
    assert_eq!((api[0].id.as_str(), api[0].state), ("rec1", "attached"));
    // a third offered m-line is left unanswered (port 0); mono answers one `mixed` stream
    let mut inv = Invite::good().set_header("X-Fork-Streams", "mono");
    inv.offer.push(recvonly(2, "x"));
    let out = inv.out.clone();
    rig.door.handle_dialin(Box::new(inv)).await.expect("mono");
    let answers = out.answers.lock().unwrap().clone().unwrap();
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0].label, "mixed");
}

#[tokio::test]
async fn streams_carry_caller_and_handler_audio() {
    let rig = Rig::new().await;
    let inv = Invite::good();
    let out = inv.out.clone();
    let _leg = rig
        .door
        .handle_dialin(Box::new(inv))
        .await
        .expect("accepted");
    let mut got = std::mem::take(&mut *out.got.lock().unwrap());
    feed(&rig.b, 111, 20, Duration::ZERO).await;
    feed(&rig.c, 222, 20, Duration::ZERO).await;
    for (i, want) in [(0usize, 111i16), (1, 222)] {
        for _ in 0..20 {
            let f = within(got[i].recv()).await.expect("frame");
            assert!(f.iter().all(|s| *s == want), "stream {i} got {:?}", &f[..4]);
        }
    }
    // the call itself still relays both ways
    assert_eq!(rig.c.drain().await.len(), 20);
    assert_eq!(rig.b.drain().await.len(), 20);
}

#[tokio::test]
async fn mono_mixes_caller_and_handler() {
    let rig = Rig::new().await;
    let inv = Invite::good().set_header("X-Fork-Streams", "mono");
    let out = inv.out.clone();
    let _leg = rig
        .door
        .handle_dialin(Box::new(inv))
        .await
        .expect("accepted");
    let mut got = std::mem::take(&mut *out.got.lock().unwrap());
    for _ in 0..10 {
        rig.b.send.send(vec![100; 160]).await.unwrap();
        rig.c.send.send(vec![20; 160]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let mut mixed = 0;
    for _ in 0..10 {
        let f = within(got[0].recv()).await.unwrap();
        if f.iter().all(|s| *s == 120) {
            mixed += 1;
        }
    }
    assert!(mixed >= 8, "mixed frames: {mixed}");
}

/// Review Focus 6: each forged or stale attach gets its code, is counted by reason, and the
/// call is unaffected.
#[tokio::test]
async fn attach_denied_codes() {
    let iat = now_s();
    let expired = token_with(
        json!({"anchor_id": ANCHOR_ID, "fork_id": "rec1", "scope": "recvonly",
        "tenant": "t1", "iat": iat - 120, "exp": iat - 60, "jti": "old"}),
    );
    let forged = fork_token::sign(
        &json!({"anchor_id": ANCHOR_ID, "fork_id": "rec1", "scope": "recvonly", "tenant": "t1",
                "iat": iat, "exp": iat + 60, "jti": "f"}),
        b"not-the-key",
    );
    let cases: Vec<(&str, Invite, u16, &str)> = vec![
        ("expired", Invite::with_token(&expired), 401, "bad_token"),
        ("forged", Invite::with_token(&forged), 401, "bad_token"),
        (
            "no token",
            Invite::good().set_header("X-Fork-Auth", ""),
            401,
            "bad_token",
        ),
        (
            "sendrecv offer",
            {
                let mut i = Invite::good();
                i.offer[1].direction = StreamDirection::SendRecv;
                i
            },
            488,
            "not_recvonly",
        ),
        (
            "token scope",
            Invite::with_token(&token_with(
                json!({"anchor_id": ANCHOR_ID, "fork_id": "rec1",
                "scope": "sendrecv", "tenant": "t1", "iat": iat, "exp": iat + 60, "jti": "s"}),
            )),
            488,
            "not_recvonly",
        ),
        (
            "dual with one m-line",
            {
                let mut i = Invite::good();
                i.offer.pop();
                i
            },
            488,
            "not_recvonly",
        ),
        (
            "token for another anchor id",
            Invite::with_token(&token("anchor-other", "rec1"))
                .set_header("X-Anchor-Id", "anchor-other"),
            404,
            "unknown_anchor",
        ),
        (
            "anchor id header differs from the claim",
            Invite::good().set_header("X-Anchor-Id", "anchor-other"),
            404,
            "unknown_anchor",
        ),
        (
            "fork not allowlisted",
            Invite::with_token(&token(ANCHOR_ID, "rec9")).set_header("X-Fork-Id", "rec9"),
            403,
            "fork_not_allowed",
        ),
        (
            "fork header differs from the claim",
            Invite::good().set_header("X-Fork-Id", "rec2"),
            403,
            "fork_not_allowed",
        ),
        (
            "wrong source",
            {
                let mut i = Invite::good();
                i.source = "192.0.2.7".parse().unwrap();
                i
            },
            403,
            "wrong_source",
        ),
    ];
    let rig = Rig::new().await;
    for (what, inv, code, reason) in cases {
        let out = inv.out.clone();
        let before = rig.counter(&format!("fork_denied_total{{reason=\"{reason}\"}}"));
        let r = rig.door.handle_dialin(Box::new(inv)).await;
        let rej = r.err().unwrap_or_else(|| panic!("{what}: accepted"));
        assert_eq!((rej.code, rej.reason), (code, reason), "{what}");
        assert_eq!(
            *out.rejected.lock().unwrap(),
            Some(code),
            "{what}: SIP status"
        );
        assert!(
            out.answers.lock().unwrap().is_none(),
            "{what}: not answered"
        );
        assert_eq!(
            rig.counter(&format!("fork_denied_total{{reason=\"{reason}\"}}")),
            before + 1,
            "{what}: counted"
        );
    }
    assert_eq!(rig.counter("fork_attached_total"), 0);

    // replayed jti: the first use attaches, the second gets 401
    let t = token(ANCHOR_ID, "rec1");
    rig.door
        .handle_dialin(Box::new(Invite::with_token(&t)))
        .await
        .expect("first use");
    let rej = rig
        .door
        .handle_dialin(Box::new(Invite::with_token(&t)))
        .await
        .err()
        .expect("replay refused");
    assert_eq!((rej.code, rej.reason), (401, "replayed"));

    // the call is unaffected: still live, audio both ways, nobody hung up
    feed(&rig.b, 7, 10, Duration::ZERO).await;
    wait_until("relayed", || {
        rig.counter("anchor_frames_b_to_c_total") >= 10
    })
    .await;
    assert!(rig.anchor.registry().get(ANCHOR_ID).unwrap().is_live());
    assert_eq!(rig.b.hangups.load(Ordering::SeqCst), 0);
    assert_eq!(rig.c.hangups.load(Ordering::SeqCst), 0);

    // rate: 5 per minute per anchored call (a fresh call: 5 attaches, then 429)
    let rig = Rig::build(false, 64, RateLimiter::new(5, Duration::from_secs(60))).await;
    for i in 0..5 {
        rig.door
            .handle_dialin(Box::new(Invite::good()))
            .await
            .unwrap_or_else(|r| panic!("attach {i}: {r:?}"));
    }
    let rej = rig
        .door
        .handle_dialin(Box::new(Invite::good()))
        .await
        .err()
        .expect("6th refused");
    assert_eq!((rej.code, rej.reason), (429, "rate_limited"));
    assert_eq!(rig.counter("fork_denied_total{reason=\"rate_limited\"}"), 1);
}

#[tokio::test]
async fn attach_waits_for_both_legs_and_needs_a_key() {
    // B not answered yet: the call is registered but not live -> 404
    let mut rig = Rig::build(true, 64, RateLimiter::default()).await;
    let rej = rig
        .door
        .handle_dialin(Box::new(Invite::good()))
        .await
        .err()
        .expect("not live yet");
    assert_eq!((rej.code, rej.reason), (404, "unknown_anchor"));
    rig.answer_b.take().unwrap().send(()).unwrap();
    let _call = within(rig.call.take().unwrap()).await.unwrap();
    rig.door
        .handle_dialin(Box::new(Invite::good()))
        .await
        .expect("live now");

    // no key configured: every dial-in refused 503
    use media_engine::forks::ForkDoor;
    let door = ForkDoor::new(
        std::sync::Arc::new(fork_token::Hs256Verifier::new(Vec::new())),
        rig.anchor.registry().clone(),
        rig.metrics.clone(),
        std::sync::Arc::new(media_engine::anchor_headers::HeaderNames::default()),
    );
    let rej = door
        .handle_dialin(Box::new(Invite::good()))
        .await
        .err()
        .expect("no key");
    assert_eq!((rej.code, rej.reason), (503, "not_configured"));
}

/// Review Focus 2: an fork that stops reading never stalls the call; its frames are
/// dropped and counted.
#[tokio::test]
async fn slow_fork_never_stalls_call() {
    let rig = Rig::build(false, 8, RateLimiter::default()).await;
    let mut inv = Invite::good();
    inv.sink_capacity = 4; // nobody reads: the sink fills after 4 frames
    let _leg = rig
        .door
        .handle_dialin(Box::new(inv))
        .await
        .expect("accepted");
    let t0 = Instant::now();
    feed(&rig.b, 5, 500, Duration::ZERO).await;
    feed(&rig.c, 6, 500, Duration::ZERO).await;
    wait_until("all relayed", || {
        rig.counter("anchor_frames_b_to_c_total") == 500
            && rig.counter("anchor_frames_c_to_b_total") == 500
    })
    .await;
    assert!(t0.elapsed() < Duration::from_secs(3), "relay stalled");
    assert_eq!(rig.c.drain().await.len(), 500);
    assert_eq!(rig.b.drain().await.len(), 500);
    wait_until("drops counted", || {
        rig.counter("fork_frames_dropped_total") >= 900
    })
    .await;
    assert_eq!(rig.counter("anchor_relay_dropped_total"), 0);
}

/// Review Focus 2: an fork that never sends BYE ends with the call (the engine BYEs it).
#[tokio::test]
async fn vanished_fork_ends_with_call() {
    let rig = Rig::new().await;
    let inv = Invite::good();
    let out = inv.out.clone();
    let leg = rig
        .door
        .handle_dialin(Box::new(inv))
        .await
        .expect("accepted");
    feed(&rig.b, 1, 10, Duration::ZERO).await;
    rig.b.bye(); // the caller hangs up
    assert_eq!(within(leg.finished()).await, DetachedBy::Call);
    wait_until("engine BYE to the fork", || {
        out.hangups.load(Ordering::SeqCst) == 1
    })
    .await;
    assert_eq!(rig.counter("fork_detached_total"), 1);
    assert_eq!(
        rig.c.hangups.load(Ordering::SeqCst),
        1,
        "C hung up by the anchor"
    );
    wait_until("unregistered", || rig.anchor.registry().is_empty()).await;
}

#[tokio::test]
async fn fork_bye_detaches_and_call_continues() {
    let rig = Rig::new().await;
    let inv = Invite::good();
    let out = inv.out.clone();
    let leg = rig
        .door
        .handle_dialin(Box::new(inv))
        .await
        .expect("accepted");
    let bye = out.bye.lock().unwrap().take().unwrap();
    bye.send(()).unwrap();
    assert_eq!(within(leg.finished()).await, DetachedBy::Fork);
    assert_eq!(out.hangups.load(Ordering::SeqCst), 0, "no BYE back");
    assert_eq!(rig.door.table().get(ANCHOR_ID)[0].state, "detached");
    feed(&rig.b, 3, 10, Duration::ZERO).await;
    wait_until("still relaying", || {
        rig.counter("anchor_frames_b_to_c_total") >= 10
    })
    .await;
    assert!(rig.anchor.registry().get(ANCHOR_ID).unwrap().is_live());
    assert_eq!(rig.b.hangups.load(Ordering::SeqCst), 0);
}

/// Review Focus 1 (fork side): a handover re-INVITE on C leaves the `caller` stream without
/// a gap > 200 ms.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fork_survives_c_reinvite() {
    let rig = Rig::new().await;
    let inv = Invite::good();
    let out = inv.out.clone();
    let _leg = rig
        .door
        .handle_dialin(Box::new(inv))
        .await
        .expect("accepted");
    let mut got = std::mem::take(&mut *out.got.lock().unwrap());
    let mut caller = got.remove(0);
    let reader = tokio::spawn(async move {
        let mut last = Instant::now();
        let mut max_gap = Duration::ZERO;
        let mut n = 0;
        while let Ok(Some(_)) =
            tokio::time::timeout(Duration::from_millis(1000), caller.recv()).await
        {
            let now = Instant::now();
            if n > 0 {
                max_gap = max_gap.max(now - last);
            }
            last = now;
            n += 1;
        }
        (n, max_gap)
    });
    let b = rig.b.clone();
    let feeder = tokio::spawn(async move { feed(&b, 9, 100, Duration::from_millis(20)).await });
    tokio::time::sleep(Duration::from_millis(800)).await;
    rig.c
        .reinvite
        .send(ReinviteSignal {
            headers: vec![("X-Handover-Seq".into(), "2".into())],
            remote_sdp: None,
        })
        .await
        .unwrap();
    feeder.await.unwrap();
    let (n, gap) = reader.await.unwrap();
    assert_eq!(n, 100, "every caller frame reached the fork");
    assert!(gap < Duration::from_millis(200), "gap {gap:?}");
    assert!(rig.anchor.registry().get(ANCHOR_ID).unwrap().is_live());
}

#[test]
fn labelled_counters_render_one_family() {
    let m = engine_common::health::Metrics::default();
    m.inc("fork_denied_total{reason=\"a\"}");
    m.inc("fork_denied_total{reason=\"b\"}");
    m.describe("fork_denied_total", "refused");
    let text = m.render();
    assert_eq!(text.matches("# TYPE fork_denied_total counter").count(), 1);
    assert_eq!(text.matches("# HELP fork_denied_total refused").count(), 1);
    assert!(text.contains("fork_denied_total{reason=\"a\"} 1"));
    assert!(text.contains("fork_denied_total{reason=\"b\"} 1"));
}

/// A vanished fork whose BYE never completes (retransmissions) delays neither the detach
/// (event, counter, Calls API state) nor anything waiting on the leg.
#[tokio::test]
async fn stuck_fork_bye_does_not_delay_detach() {
    let rig = Rig::new().await;
    let inv = Invite::good();
    let out = inv.out.clone();
    out.bye_hangs.store(true, Ordering::SeqCst);
    let leg = rig
        .door
        .handle_dialin(Box::new(inv))
        .await
        .expect("accepted");
    rig.b.bye();
    let t0 = Instant::now();
    let by = tokio::time::timeout(Duration::from_millis(500), leg.finished())
        .await
        .expect("the leg finishes without waiting for the fork's BYE response");
    assert_eq!(by, DetachedBy::Call);
    assert!(t0.elapsed() < Duration::from_millis(500));
    assert_eq!(rig.counter("fork_detached_total"), 1);
    assert_eq!(rig.door.table().get(ANCHOR_ID)[0].state, "detached");
    wait_until("BYE attempted", || out.hangups.load(Ordering::SeqCst) == 1).await;
}

/// The checks run in the specified order: with two failures, the earlier check's code wins.
#[tokio::test]
async fn attach_checks_run_in_order() {
    let iat = now_s();
    let expired = token_with(
        json!({"anchor_id": ANCHOR_ID, "fork_id": "rec1", "scope": "recvonly",
        "tenant": "t1", "iat": iat - 120, "exp": iat - 60, "jti": "old-2"}),
    );
    let sendrecv = |mut i: Invite| {
        i.offer[0].direction = StreamDirection::SendRecv;
        i
    };
    let from = |mut i: Invite, ip: &str| {
        i.source = ip.parse().unwrap();
        i
    };
    let rig = Rig::new().await;
    let cases: Vec<(&str, Invite, u16, &str)> = vec![
        (
            "expired token + sendrecv offer",
            sendrecv(Invite::with_token(&expired)),
            401,
            "bad_token",
        ),
        (
            "valid token + sendrecv offer + unknown anchor id",
            sendrecv(
                Invite::with_token(&token("anchor-nope", "rec1"))
                    .set_header("X-Anchor-Id", "anchor-nope"),
            ),
            488,
            "not_recvonly",
        ),
        (
            "unknown anchor id + wrong fork id",
            Invite::with_token(&token("anchor-nope", "rec9"))
                .set_header("X-Anchor-Id", "anchor-nope")
                .set_header("X-Fork-Id", "rec9"),
            404,
            "unknown_anchor",
        ),
        (
            "wrong fork id + wrong source",
            from(
                Invite::with_token(&token(ANCHOR_ID, "rec9")).set_header("X-Fork-Id", "rec9"),
                "192.0.2.7",
            ),
            403,
            "fork_not_allowed",
        ),
    ];
    for (what, inv, code, reason) in cases {
        let rej = rig
            .door
            .handle_dialin(Box::new(inv))
            .await
            .err()
            .expect(what);
        assert_eq!((rej.code, rej.reason), (code, reason), "{what}");
    }

    // wrong source + rate exceeded -> 403 wrong_source (rate limit 0: every attach exceeds it)
    let rig = Rig::build(false, 64, RateLimiter::new(0, Duration::from_secs(60))).await;
    let rej = rig
        .door
        .handle_dialin(Box::new(from(Invite::good(), "192.0.2.7")))
        .await
        .err()
        .unwrap();
    assert_eq!((rej.code, rej.reason), (403, "wrong_source"));
    let rej = rig
        .door
        .handle_dialin(Box::new(Invite::good()))
        .await
        .err()
        .unwrap();
    assert_eq!((rej.code, rej.reason), (429, "rate_limited"), "rate alone");

    // rate exceeded + replayed jti -> 429 (limit 1: the first use consumes it)
    let rig = Rig::build(false, 64, RateLimiter::new(1, Duration::from_secs(60))).await;
    let t = token(ANCHOR_ID, "rec1");
    rig.door
        .handle_dialin(Box::new(Invite::with_token(&t)))
        .await
        .expect("first use");
    let rej = rig
        .door
        .handle_dialin(Box::new(Invite::with_token(&t)))
        .await
        .err()
        .unwrap();
    assert_eq!((rej.code, rej.reason), (429, "rate_limited"));
}

/// I1: shutdown waits for the engine's BYE to each fork (the fork leg is not left
/// without a BYE when the process exits).
#[tokio::test]
async fn shutdown_waits_for_the_fork_bye() {
    let rig = Rig::new().await;
    let inv = Invite::good();
    let out = inv.out.clone();
    out.bye_delay_ms.store(300, Ordering::SeqCst);
    let _leg = rig
        .door
        .handle_dialin(Box::new(inv))
        .await
        .expect("accepted");
    within(async {
        tokio::join!(rig.anchor.shutdown(), rig.door.drain());
    })
    .await;
    assert_eq!(out.hangups.load(Ordering::SeqCst), 1);
    assert!(
        out.bye_done.load(Ordering::SeqCst),
        "drain returned before the BYE completed"
    );
}

/// M2: an ending call (its BYE still in flight) refuses new forks with 404.
#[tokio::test]
async fn ending_call_refuses_new_forks() {
    let rig = Rig::new().await;
    rig.c.hang_delay_ms.store(2_000, Ordering::SeqCst);
    rig.b.bye();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let inv = Invite::good();
    let out = inv.out.clone();
    let r = rig.door.handle_dialin(Box::new(inv)).await;
    assert_eq!(r.err().map(|e| e.code), Some(404));
    assert_eq!(*out.rejected.lock().unwrap(), Some(404));
}

/// M6: a short FORK_TOKEN_KEY is refused at startup (offline brute force from one captured
/// token); empty stays "not configured"; the error never contains the key.
#[test]
fn short_token_key_is_refused_at_startup() {
    use media_engine::fork_token::{ForkVerifier, Hs256Verifier, MIN_KEY_BYTES};
    assert_eq!(MIN_KEY_BYTES, 32);
    let short = "s3cr3t-but-only-31-bytes-long!!";
    assert_eq!(short.len(), 31);
    let e = Hs256Verifier::checked(short).unwrap_err();
    assert!(e.contains("FORK_TOKEN_KEY") && e.contains("32"), "{e}");
    assert!(!e.contains(short), "the error must not echo the key");
    assert!(
        Hs256Verifier::checked("k".repeat(32))
            .unwrap()
            .is_configured()
    );
    assert!(!Hs256Verifier::checked("").unwrap().is_configured());
}

// ---------------------------------------------------------------- neutral names

/// Claim names are configurable: an issuer that names them `iid` / `oid` is accepted when the
/// engine is told so.
#[test]
fn custom_claim_names_verify() {
    let t = fork_token::sign(
        &json!({"iid": "a", "oid": "f", "scope": "recvonly", "tenant": "t1",
                "iat": 1_000, "exp": 1_060, "jti": "j-c"}),
        KEY,
    );
    let names = ClaimNames {
        anchor: "iid".into(),
        fork: "oid".into(),
    };
    let c = fork_token::verify(&t, KEY, at(1_030), &names).expect("valid");
    assert_eq!(c.anchor_id, "a");
    assert_eq!(c.fork_id, "f");
}

/// With the default claim names (`anchor_id` / `fork_id`) the same token lacks its claims.
#[test]
fn default_claim_names_reject_custom_claim_token() {
    let t = fork_token::sign(
        &json!({"iid": "a", "oid": "f", "scope": "recvonly", "tenant": "t1",
                "iat": 1_000, "exp": 1_060, "jti": "j-c"}),
        KEY,
    );
    assert_eq!(
        fork_token::verify(&t, KEY, at(1_030), &ClaimNames::default()),
        Err(ForkTokenError::Malformed)
    );
    let d = ClaimNames::default();
    assert_eq!(
        (d.anchor.as_str(), d.fork.as_str()),
        ("anchor_id", "fork_id")
    );
}

#[tokio::test]
async fn deny_reasons_are_counted_by_label() {
    let rig = Rig::new().await;
    let rej = rig
        .door
        .handle_dialin(Box::new(
            Invite::with_token(&token("anchor-other", "rec1"))
                .set_header("X-Anchor-Id", "anchor-other"),
        ))
        .await
        .err()
        .expect("unknown anchor");
    assert_eq!((rej.code, rej.reason), (404, "unknown_anchor"));
    assert_eq!(
        rig.counter("fork_denied_total{reason=\"unknown_anchor\"}"),
        1
    );
    let rej = rig
        .door
        .handle_dialin(Box::new(
            Invite::with_token(&token(ANCHOR_ID, "rec9")).set_header("X-Fork-Id", "rec9"),
        ))
        .await
        .err()
        .expect("not allowed");
    assert_eq!((rej.code, rej.reason), (403, "fork_not_allowed"));
    assert_eq!(
        rig.counter("fork_denied_total{reason=\"fork_not_allowed\"}"),
        1
    );
}

#[tokio::test]
async fn fork_attach_and_detach_are_counted() {
    let rig = Rig::new().await;
    let inv = Invite::good();
    let out = inv.out.clone();
    let leg = rig
        .door
        .handle_dialin(Box::new(inv))
        .await
        .expect("accepted");
    out.bye.lock().unwrap().take().unwrap().send(()).unwrap();
    within(leg.finished()).await;
    assert_eq!(rig.counter("fork_attached_total"), 1);
    assert_eq!(rig.counter("fork_detached_total"), 1);
    let text = rig.metrics.render();
    assert!(!text.contains("unknown_anchor_x"));
}

/// `ForkTable::detach` BYEs the fork target once, the leg ends `Api`, the detach is counted once
/// and the anchored call continues.
#[tokio::test]
async fn detach_sends_bye_and_counts_once() {
    let rig = Rig::new().await;
    let inv = Invite::good();
    let out = inv.out.clone();
    let leg = rig
        .door
        .handle_dialin(Box::new(inv))
        .await
        .expect("accepted");
    let table = rig.door.table();
    let st = table.get(ANCHOR_ID);
    assert_eq!(st.len(), 1);
    assert_eq!(
        (
            st[0].id.as_str(),
            st[0].kind,
            st[0].state,
            st[0].target.clone()
        ),
        ("rec1", ForkKind::Sip, "attached", None)
    );
    assert!(!table.detach(ANCHOR_ID, "nope"), "unknown fork id");
    assert!(!table.detach("anchor-other", "rec1"), "unknown anchor id");
    assert!(table.detach(ANCHOR_ID, "rec1"));
    assert!(!table.detach(ANCHOR_ID, "rec1"), "already detaching");
    assert_eq!(within(leg.finished()).await, DetachedBy::Api);
    wait_until("BYE to the fork target", || {
        out.hangups.load(Ordering::SeqCst) == 1
    })
    .await;
    assert_eq!(rig.counter("fork_detached_total"), 1);
    assert_eq!(table.get(ANCHOR_ID)[0].state, "detached");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(out.hangups.load(Ordering::SeqCst), 1, "one BYE");
    assert_eq!(rig.counter("fork_detached_total"), 1, "counted once");
    feed(&rig.b, 3, 10, Duration::ZERO).await;
    wait_until("still relaying", || {
        rig.counter("anchor_frames_b_to_c_total") >= 10
    })
    .await;
    assert!(rig.anchor.registry().get(ANCHOR_ID).unwrap().is_live());
}

/// `FORK_TOKEN_CLAIM_ANCHOR` / `_FORK` configure the claim names; blank = default; equal names
/// are refused; the key rule is unchanged.
#[test]
fn claim_names_from_lookup() {
    use media_engine::fork_token::{ForkVerifier, Hs256Verifier};
    let env = |pairs: &'static [(&'static str, &'static str)]| {
        move |k: &str| {
            pairs
                .iter()
                .find(|(n, _)| *n == k)
                .map(|(_, v)| v.to_string())
        }
    };
    assert_eq!(
        ClaimNames::from_lookup(env(&[])).unwrap(),
        ClaimNames::default()
    );
    let c = ClaimNames::from_lookup(env(&[
        ("FORK_TOKEN_CLAIM_ANCHOR", "iid"),
        ("FORK_TOKEN_CLAIM_FORK", " "),
    ]))
    .unwrap();
    assert_eq!((c.anchor.as_str(), c.fork.as_str()), ("iid", "fork_id"));
    assert!(
        ClaimNames::from_lookup(env(&[
            ("FORK_TOKEN_CLAIM_ANCHOR", "x"),
            ("FORK_TOKEN_CLAIM_FORK", "x"),
        ]))
        .is_err()
    );
    // the verifier reads the token under the configured names
    let key = "k".repeat(32);
    let v = Hs256Verifier::checked(key.clone())
        .unwrap()
        .with_claims(ClaimNames {
            anchor: "iid".into(),
            fork: "oid".into(),
        });
    let now = now_s();
    let t = fork_token::sign(
        &json!({"iid": "a", "oid": "f", "scope": "recvonly", "tenant": "t1",
                "iat": now, "exp": now + 60, "jti": "j-l"}),
        key.as_bytes(),
    );
    assert!(v.is_configured());
    assert_eq!(v.verify(&t, SystemTime::now()).unwrap().fork_id, "f");
    let e = Hs256Verifier::from_lookup(env(&[("FORK_TOKEN_KEY", "short")])).unwrap_err();
    assert!(
        e.contains("FORK_TOKEN_KEY") && !e.contains("short is"),
        "{e}"
    );
}

/// Reserved claim names and control characters are refused, naming the variable.
#[test]
fn reserved_claim_names_rejected() {
    for (var, v) in [
        ("FORK_TOKEN_CLAIM_ANCHOR", "exp"),
        ("FORK_TOKEN_CLAIM_FORK", "iat"),
        ("FORK_TOKEN_CLAIM_ANCHOR", "jti"),
        ("FORK_TOKEN_CLAIM_FORK", "scope"),
        ("FORK_TOKEN_CLAIM_ANCHOR", "tenant"),
        ("FORK_TOKEN_CLAIM_FORK", "alg"),
        ("FORK_TOKEN_CLAIM_ANCHOR", "typ"),
        ("FORK_TOKEN_CLAIM_FORK", "fork\u{7}id"),
        ("FORK_TOKEN_CLAIM_ANCHOR", "a\tb"),
    ] {
        let e = ClaimNames::from_lookup(|k| (k == var).then(|| v.to_string())).expect_err(v);
        assert!(e.contains(var), "{v}: {e}");
    }
    let e = media_engine::fork_token::Hs256Verifier::from_lookup(|k| match k {
        "FORK_TOKEN_KEY" => Some("k".repeat(32)),
        "FORK_TOKEN_CLAIM_FORK" => Some("jti".into()),
        _ => None,
    })
    .unwrap_err();
    assert!(e.contains("FORK_TOKEN_CLAIM_FORK"), "{e}");
}
