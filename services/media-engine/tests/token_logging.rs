//! "Never log tokens": a real rvoip stack and engine with a fork door, every log target at
//! TRACE (`RUST_LOG=trace` through `telemetry::filter_from`), a dial-in INVITE whose
//! `X-Fork-Auth` carries a `Bearer` marker token, and the key comes from `FORK_TOKEN_KEY` (also a
//! marker): neither the token, the bearer value nor the key may reach the log. Guards against an
//! rvoip upgrade that starts dumping SIP messages (rvoip's sip-trace redactor drops application
//! header values by default).
//! Own test binary: it installs a global subscriber.

use media_engine::anchor::{Anchor, AnchorConfig};
use media_engine::anchor_headers::{self as ah, HeaderNames};
use media_engine::engine::Engine;
use media_engine::fork_token::Hs256Verifier;
use media_engine::forks::ForkDoor;
use media_engine::voip::{Voip, VoipConfig};
use engine_calls::service::Config;
use engine_common::health::Metrics;
use engine_common::telemetry;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const MARKER: &str = "TOKENMARKERq9Zx7.eyJzZWNyZXQiOjF9.c2lnbmF0dXJlTUFSSw";
/// The `FORK_TOKEN_KEY` value (>= 32 bytes, so `from_lookup` accepts it).
const KEY_MARKER: &str = "KEYMARKERz8Yw6-fork-token-key-not-a-secret";

#[derive(Clone, Default)]
struct Buf(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for Buf {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn invite(port: u16, local: u16, n: u32) -> String {
    let sdp = "v=0\r\no=rec1 1 1 IN IP4 127.0.0.1\r\ns=-\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\n\
               m=audio 30100 RTP/AVP 0\r\na=label:caller\r\na=recvonly\r\n\
               m=audio 30102 RTP/AVP 0\r\na=label:handler\r\na=recvonly\r\n";
    format!(
        "INVITE sip:oms@127.0.0.1:{port} SIP/2.0\r\n\
         Via: SIP/2.0/UDP 127.0.0.1:{local};branch=z9hG4bK-tok-{n}\r\n\
         From: <sip:rec1@127.0.0.1:{local}>;tag=t{n}\r\n\
         To: <sip:oms@127.0.0.1:{port}>\r\n\
         Call-ID: tok-{n}@127.0.0.1\r\n\
         CSeq: 1 INVITE\r\n\
         Contact: <sip:rec1@127.0.0.1:{local}>\r\n\
         Max-Forwards: 70\r\n\
         X-Anchor-Id: anchor-none\r\n\
         X-Fork-Id: rec1\r\n\
         X-Fork-Auth: Bearer {MARKER}\r\n\
         Content-Type: application/sdp\r\n\
         Content-Length: {}\r\n\r\n{sdp}",
        sdp.len()
    )
}

/// Send one dial-in INVITE and wait for its final response; returns the status code.
async fn dial_in(port: u16, n: u32) -> u16 {
    let s = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let local = s.local_addr().unwrap().port();
    s.send_to(invite(port, local, n).as_bytes(), ("127.0.0.1", port))
        .await
        .unwrap();
    let mut buf = vec![0u8; 4096];
    loop {
        let (len, _) = tokio::time::timeout(Duration::from_secs(5), s.recv_from(&mut buf))
            .await
            .expect("a response")
            .unwrap();
        let text = String::from_utf8_lossy(&buf[..len]);
        let code: u16 = text
            .split_whitespace()
            .nth(1)
            .and_then(|c| c.parse().ok())
            .unwrap_or(0);
        if code >= 200 {
            return code;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fork_token_never_reaches_the_log_even_at_trace() {
    // SAFETY of the global: this binary has one test.
    let buf = Buf::default();
    let w = buf.clone();
    // What an operator gets with RUST_LOG=trace: everything, rvoip included.
    let filter = telemetry::filter_from(Some("trace"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(move || w.clone())
        .with_ansi(false)
        .init();

    let port = 15099;
    let voip = Arc::new(
        Voip::start(VoipConfig::local(
            format!("127.0.0.1:{port}").parse().unwrap(),
            29000,
            29099,
        ))
        .await
        .expect("voip"),
    );
    let metrics = Arc::new(Metrics::default());
    let mut acfg = AnchorConfig::new(
        "sip:127.0.0.1:9",
        Arc::new(|id: &str| ah::c_headers(&HeaderNames::default(), id)),
    );
    acfg.media_watch = None;
    let anchor = Anchor::new(acfg, voip.clone(), metrics.clone());
    let door = Arc::new(ForkDoor::new(
        Arc::new(
            Hs256Verifier::from_lookup(|k| (k == "FORK_TOKEN_KEY").then(|| KEY_MARKER.to_string()))
                .expect("FORK_TOKEN_KEY accepted"),
        ),
        anchor.registry().clone(),
        metrics.clone(),
        Arc::new(HeaderNames::default()),
    ));
    let engine = Engine::new(Config::default(), metrics.clone())
        .with_anchor(anchor, ah::TrustedSources(vec!["127.0.0.1".into()]))
        .with_forks(door);
    let e = engine.clone();
    let v = voip.clone();
    tokio::spawn(async move { e.run(v).await });

    assert_eq!(dial_in(port, 1).await, 401, "bad token refused");
    tokio::time::sleep(Duration::from_millis(300)).await;
    let log = String::from_utf8_lossy(&buf.0.lock().unwrap()).to_string();
    assert!(
        log.contains("voice.fork.denied"),
        "the probe must see the engine's own log: {} bytes",
        log.len()
    );
    let rvoip_lines = log.lines().filter(|l| l.contains("rvoip_")).count();
    assert!(
        rvoip_lines > 50,
        "rvoip's trace output must be captured too: {rvoip_lines} lines"
    );
    eprintln!(
        "captured {} log lines, {rvoip_lines} from rvoip",
        log.lines().count()
    );
    let leaks: Vec<&str> = log
        .lines()
        .filter(|l| l.contains("TOKENMARKER") || l.contains("KEYMARKER") || l.contains("Bearer "))
        .collect();
    assert!(
        leaks.is_empty(),
        "{} log lines carry the token, bearer value or key, e.g.: {}",
        leaks.len(),
        leaks
            .iter()
            .take(5)
            .map(|l| &l[..l.len().min(300)])
            .collect::<Vec<_>>()
            .join("\n")
    );
}
