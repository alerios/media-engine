//! SIPp suites against the real media-engine (rvoip SIP + RTP, engine, call-app protocol, bridge) with
//! tools/echo-app as the application. Run:
//! `SIPP=1 cargo test -p media-engine --test sipp -- --ignored --nocapture`
//! SIPp runs as the `media-engine-sipp:dev` container (host network, CAP_NET_RAW for pcap playback).
//! Each test uses its own SIP / SIPp / RTP ports (base 15060, dev boxes often hold UDP 5060) and the
//! tests are serialised.

use echo_app::{Event, app_with_events};
use engine_calls::routes::Routes;
use engine_calls::service::Config;
use engine_common::health::Metrics;
use media_engine::anchor::{Anchor, AnchorConfig};
use media_engine::anchor_headers::{self as ah, HeaderNames};
use media_engine::engine::Engine;
use media_engine::fork_token::{self, Hs256Verifier};
use media_engine::forks::ForkDoor;
use media_engine::voip::{
    DEFAULT_MIN_SE, DEFAULT_RTP_TIMEOUT, DEFAULT_SESSION_EXPIRES, Voip, VoipConfig,
};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Per-run test token for the rig's Calls API (loopback only, never a real secret).
const OUTBOUND_API_TOKEN: &str = "sipp-outbound-test-token";

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn enabled() -> bool {
    if std::env::var("SIPP").is_err() {
        eprintln!("SIPP not set; skipping");
        return false;
    }
    true
}

struct Rig {
    sip_port: u16,
    idx: u16,
    engine: Engine,
    metrics: Arc<Metrics>,
    /// The anchor, when the rig runs with media anchoring.
    anchor: Option<Anchor>,
    events: mpsc::UnboundedReceiver<Event>,
    /// The Calls API address, when the rig runs with outbound calling (direct mode).
    api: Option<std::net::SocketAddr>,
    stop: CancellationToken,
    serve: tokio::task::JoinHandle<media_engine::engine::Served>,
}

impl Rig {
    async fn start(idx: u16, session_expires: u32) -> Rig {
        Self::start_with(idx, session_expires, false).await
    }

    /// `silent_app`: the application accepts the socket but never acks `session:new`, so the call
    /// stays unanswered until the app ack timeout (4 s). It still reports `call:status`.
    async fn start_with(idx: u16, session_expires: u32, silent_app: bool) -> Rig {
        Self::start_opts(idx, session_expires, silent_app, DEFAULT_RTP_TIMEOUT).await
    }

    async fn start_opts(
        idx: u16,
        session_expires: u32,
        silent_app: bool,
        rtp_timeout_secs: u64,
    ) -> Rig {
        Self::start_full(
            idx,
            session_expires,
            silent_app,
            rtp_timeout_secs,
            None,
            false,
        )
        .await
    }

    /// An engine with media anchoring on: leg C goes to `sip:127.0.0.1:{router_port}`.
    async fn start_anchor(idx: u16, router_port: u16) -> Rig {
        Self::start_full(
            idx,
            DEFAULT_SESSION_EXPIRES,
            false,
            DEFAULT_RTP_TIMEOUT,
            Some(router_port),
            false,
        )
        .await
    }

    /// An engine with outbound calling in direct mode (`OUTBOUND_TO_ALLOW=127.0.0.1`) and the
    /// Calls API (token [`OUTBOUND_API_TOKEN`]) on a free loopback port.
    async fn start_outbound(idx: u16) -> Rig {
        Self::start_full(
            idx,
            DEFAULT_SESSION_EXPIRES,
            false,
            DEFAULT_RTP_TIMEOUT,
            None,
            true,
        )
        .await
    }

    async fn start_full(
        idx: u16,
        session_expires: u32,
        silent_app: bool,
        rtp_timeout_secs: u64,
        router_port: Option<u16>,
        outbound: bool,
    ) -> Rig {
        let base: u16 = std::env::var("E2E_SIP_PORT")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(15060);
        let sip_port = base + idx;
        let (etx, events) = mpsc::unbounded_channel();
        let etx_silent = etx.clone();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let echo_port = l.local_addr().unwrap().port();
        let router = app_with_events(
            echo_app::Config {
                public_host: "127.0.0.1".into(),
                port: echo_port,
            },
            Some(etx),
        );
        if silent_app {
            let tx = etx_silent;
            tokio::spawn(silent_app_server(l, tx));
        } else {
            tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
        }

        let voip = Arc::new(
            Voip::start(VoipConfig {
                session_expires,
                min_se: DEFAULT_MIN_SE,
                rtp_timeout_secs,
                ..VoipConfig::local(
                    format!("127.0.0.1:{sip_port}").parse().unwrap(),
                    20000 + idx * 100,
                    20000 + idx * 100 + 99,
                )
            })
            .await
            .expect("voip start"),
        );
        let metrics = Arc::new(Metrics::default());
        let cfg = Config {
            routes: Routes::with_default(&format!("ws://127.0.0.1:{echo_port}/app")),
            ..Config::default()
        };
        let mut engine = Engine::new(cfg, metrics.clone()).with_media_watch(
            media_engine::engine::MediaWatch::from_secs(rtp_timeout_secs),
        );
        let mut anchor_ref = None;
        if let Some(p) = router_port {
            let acfg = AnchorConfig::new(
                &format!("sip:127.0.0.1:{p}"),
                Arc::new(|id: &str| ah::c_headers(&HeaderNames::default(), id)),
            );
            let anchor = Anchor::new(acfg, voip.clone(), metrics.clone());
            anchor_ref = Some(anchor.clone());
            let door = Arc::new(ForkDoor::new(
                Arc::new(Hs256Verifier::new(SIPP_FORK_KEY)),
                anchor.registry().clone(),
                metrics.clone(),
                Arc::new(HeaderNames::default()),
            ));
            engine = engine
                .with_anchor(anchor, ah::TrustedSources(vec!["127.0.0.1".to_string()]))
                .with_forks(door);
        }
        let mut api_addr = None;
        if outbound {
            let ocfg = media_engine::outbound::OutboundConfig::from_lookup(&|k| {
                (k == "OUTBOUND_TO_ALLOW").then(|| "127.0.0.1".to_string())
            })
            .expect("outbound config")
            .expect("outbound on");
            engine = engine.with_outbound(ocfg, voip.clone());
            let api = media_engine::calls_api::CallsApi::new(
                engine.directory(),
                media_engine::forks::ForkTable::default(),
                OUTBOUND_API_TOKEN,
            )
            .expect("token set")
            .with_outbound(Arc::new(engine.clone()), HeaderNames::default());
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            api_addr = Some(l.local_addr().unwrap());
            tokio::spawn(async move { axum::serve(l, api.router()).await.unwrap() });
        }
        let stop = CancellationToken::new();
        let (e, s) = (engine.clone(), stop.clone());
        let serve = tokio::spawn(async move {
            e.serve(
                voip,
                async move { s.cancelled().await },
                Duration::from_secs(3),
            )
            .await
        });
        Rig {
            sip_port,
            idx,
            engine,
            metrics,
            anchor: anchor_ref,
            events,
            api: api_addr,
            stop,
            serve,
        }
    }

    fn counter(&self, name: &str) -> u64 {
        self.metrics
            .counters
            .get(name)
            .map_or(0, |c| c.load(Ordering::Relaxed))
    }

    /// Run a scenario in the SIPp container; returns (exit ok, stdout incl. the SIP message log).
    fn sipp(&self, scenario: &str, extra: &[String]) -> tokio::task::JoinHandle<(bool, String)> {
        self.sipp_on(scenario, 15170 + self.idx, 16000 + self.idx * 10, extra)
    }

    /// [`Rig::sipp`] from SIP port `port`, SIPp media port `mp`.
    fn sipp_on(
        &self,
        scenario: &str,
        port: u16,
        mp: u16,
        extra: &[String],
    ) -> tokio::task::JoinHandle<(bool, String)> {
        let dir = format!("{}/../../tests/sipp", env!("CARGO_MANIFEST_DIR"));
        let mut args: Vec<String> = vec![
            "run".into(),
            "--rm".into(),
            "--network".into(),
            "host".into(),
            "--cap-add".into(),
            "NET_RAW".into(),
            "-w".into(),
            "/tmp".into(),
            "-v".into(),
            format!("{dir}:/work/tests/sipp:ro"),
            "--entrypoint".into(),
            "sh".into(),
            "media-engine-sipp:dev".into(),
            "-c".into(),
            "sipp \"$@\"; rc=$?; echo ===MSGLOG===; cat /tmp/*_messages.log 2>/dev/null; exit $rc"
                .into(),
            "sh".into(),
            format!("127.0.0.1:{}", self.sip_port),
            "-sf".into(),
            format!("/work/tests/sipp/{scenario}.xml"),
            "-i".into(),
            "127.0.0.1".into(),
            "-mi".into(),
            "127.0.0.1".into(),
            "-p".into(),
            port.to_string(),
            "-mp".into(),
            mp.to_string(),
            "-m".into(),
            "1".into(),
            "-timeout".into(),
            "40s".into(),
            "-nostdin".into(),
            "-trace_msg".into(),
        ];
        args.extend(extra.iter().cloned());
        tokio::spawn(async move {
            let out = tokio::process::Command::new("docker")
                .args(&args)
                .output()
                .await
                .expect("docker run sipp");
            let text = String::from_utf8_lossy(&out.stdout).to_string();
            if !out.status.success() {
                eprintln!("{text}\n{}", String::from_utf8_lossy(&out.stderr));
            }
            (out.status.success(), text)
        })
    }

    /// SIPp as a UAS (the router's side of leg C), listening on `port`.
    fn sipp_uas(
        &self,
        scenario: &str,
        port: u16,
        extra: &[String],
    ) -> tokio::task::JoinHandle<(bool, String)> {
        let dir = format!("{}/../../tests/sipp", env!("CARGO_MANIFEST_DIR"));
        let mut args: Vec<String> = vec![
            "run".into(),
            "--rm".into(),
            "--network".into(),
            "host".into(),
            "--cap-add".into(),
            "NET_RAW".into(),
            "-w".into(),
            "/tmp".into(),
            "-v".into(),
            format!("{dir}:/work/tests/sipp:ro"),
            "--entrypoint".into(),
            "sh".into(),
            "media-engine-sipp:dev".into(),
            "-c".into(),
            "sipp \"$@\"; rc=$?; echo ===MSGLOG===; cat /tmp/*_messages.log 2>/dev/null; exit $rc"
                .into(),
            "sh".into(),
            "-sf".into(),
            format!("/work/tests/sipp/{scenario}.xml"),
            "-i".into(),
            "127.0.0.1".into(),
            "-mi".into(),
            "127.0.0.1".into(),
            "-p".into(),
            port.to_string(),
            "-mp".into(),
            (16000 + self.idx * 10 + 4).to_string(),
            "-m".into(),
            "1".into(),
            "-timeout".into(),
            "40s".into(),
            "-nostdin".into(),
            "-trace_msg".into(),
        ];
        args.extend(extra.iter().cloned());
        tokio::spawn(async move {
            let out = tokio::process::Command::new("docker")
                .args(&args)
                .output()
                .await
                .expect("docker run sipp");
            let text = String::from_utf8_lossy(&out.stdout).to_string();
            if !out.status.success() {
                eprintln!("{text}\n{}", String::from_utf8_lossy(&out.stderr));
            }
            (out.status.success(), text)
        })
    }

    async fn wait_status(&mut self, what: &str) -> serde_json::Value {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match tokio::time::timeout(left, self.events.recv()).await {
                Ok(Some(Event::Status(d))) if d.to_string().contains("completed") => return d,
                Ok(Some(_)) => {}
                _ => panic!("no call:status completed ({what})"),
            }
        }
    }

    async fn finish(self) {
        self.stop.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(8), self.serve).await;
    }
}

async fn silent_app_server(l: tokio::net::TcpListener, tx: mpsc::UnboundedSender<Event>) {
    use futures_util::StreamExt;
    loop {
        let Ok((s, _)) = l.accept().await else { return };
        let tx = tx.clone();
        tokio::spawn(async move {
            #[allow(clippy::result_large_err)]
            let cb = |req: &tokio_tungstenite::tungstenite::handshake::server::Request,
                      mut resp: tokio_tungstenite::tungstenite::handshake::server::Response| {
                if let Some(v) = req.headers().get("Sec-WebSocket-Protocol") {
                    resp.headers_mut().insert("Sec-WebSocket-Protocol", v.clone());
                }
                Ok(resp)
            };
            let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(s, cb).await else {
                return;
            };
            while let Some(Ok(m)) = ws.next().await {
                if let tokio_tungstenite::tungstenite::Message::Text(t) = m
                    && let Ok(v) = serde_json::from_str::<serde_json::Value>(t.as_str())
                    && v.get("type").and_then(|t| t.as_str()) == Some("call:status")
                {
                    let _ = tx.send(Event::Status(v["data"].clone()));
                }
            }
        });
    }
}

async fn wait_for(what: &str, secs: u64, mut f: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(secs);
    while Instant::now() < end {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timeout waiting for {what}");
}

/// `m=audio` ports of every 200 OK in the SIPp message log, in order.
fn ports_in_200s(log: &str) -> Vec<u16> {
    let log = log.split("===MSGLOG===").nth(1).unwrap_or("");
    log.split("SIP/2.0 200 OK")
        .skip(1)
        .filter_map(|part| {
            let part = part.split("\n----------").next().unwrap_or(part);
            let rest = part.split("m=audio ").nth(1)?;
            rest.split_whitespace().next()?.parse().ok()
        })
        .collect()
}

fn header_of(log: &str, name: &str) -> Vec<String> {
    let log = log.split("===MSGLOG===").nth(1).unwrap_or("");
    log.split("SIP/2.0 200 OK")
        .skip(1)
        .flat_map(|part| {
            let head = part.split("\r\n\r\n").next().unwrap_or(part);
            let head = head.split("\n\n").next().unwrap_or(head);
            head.lines()
                .filter(|l| {
                    l.to_ascii_lowercase()
                        .starts_with(&name.to_ascii_lowercase())
                })
                .map(|l| l.trim().to_string())
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn sipp_options() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    let rig = Rig::start(0, DEFAULT_SESSION_EXPIRES).await;
    let (ok, out) = rig
        .sipp("options", &["-s".into(), "svc".into()])
        .await
        .unwrap();
    assert!(ok, "{out}");
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn sipp_cancel() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    let mut rig = Rig::start_with(1, DEFAULT_SESSION_EXPIRES, true).await;
    let (ok, out) = rig
        .sipp("uac_cancel", &["-s".into(), "svc".into()])
        .await
        .unwrap();
    assert!(ok, "{out}");
    rig.wait_status("cancel").await;
    assert_eq!(rig.counter("sip_answered_total"), 0);
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn sipp_basic_call() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    let mut rig = Rig::start(2, DEFAULT_SESSION_EXPIRES).await;
    let (ok, out) = rig
        .sipp("uac_basic", &["-s".into(), "svc".into()])
        .await
        .unwrap();
    assert!(ok, "{out}");
    rig.wait_status("basic").await;
    assert_eq!(rig.counter("sip_answered_total"), 1);
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn sipp_basic_call_tcp() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    let mut rig = Rig::start(3, DEFAULT_SESSION_EXPIRES).await;
    let (ok, out) = rig
        .sipp(
            "uac_basic",
            &["-s".into(), "svc".into(), "-t".into(), "t1".into()],
        )
        .await
        .unwrap();
    assert!(ok, "{out}");
    assert!(
        out.contains("TCP message"),
        "scenario did not run over TCP: {out}"
    );
    rig.wait_status("basic tcp").await;
    assert_eq!(rig.counter("sip_answered_total"), 1);
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn sipp_dtmf() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    let mut rig = Rig::start(4, DEFAULT_SESSION_EXPIRES).await;
    // The '#' makes the app close the listen; the app then hangs up and the engine sends BYE.
    let (ok, out) = rig
        .sipp("uac_dtmf", &["-s".into(), "svc".into()])
        .await
        .unwrap();
    assert!(ok, "{out}");
    let mut digits = Vec::new();
    let mut completed = false;
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_secs(5), rig.events.recv()).await {
        match ev {
            Event::Dtmf(d) => digits.push(d),
            Event::Status(d) if d.to_string().contains("completed") => {
                completed = true;
                break;
            }
            _ => {}
        }
    }
    assert_eq!(digits, vec!["#".to_string()]);
    assert!(completed, "no call:status completed");
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn sipp_wait_bye() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    let mut rig = Rig::start(5, DEFAULT_SESSION_EXPIRES).await;
    // echo-app only hangs up after a '#', which this scenario never sends, so the hangup is
    // triggered engine-side (the same path as an app `hangup` verb): the engine must send BYE.
    let sipp = rig.sipp("uac_wait_bye", &["-s".into(), "svc".into()]);
    wait_for("call answered", 15, || {
        rig.counter("sip_answered_total") == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    rig.engine.shutdown(Duration::from_secs(5)).await;
    let (ok, out) = sipp.await.unwrap();
    assert!(ok, "SIPp did not get the engine's BYE: {out}");
    rig.wait_status("wait_bye").await;
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn sipp_session_timer() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    let mut rig = Rig::start(6, DEFAULT_SESSION_EXPIRES).await;
    let (ok, out) = rig
        .sipp("uac_session_timer", &["-s".into(), "svc".into()])
        .await
        .unwrap();
    assert!(ok, "{out}");
    let se = header_of(&out, "session-expires");
    eprintln!("Session-Expires headers: {se:?}");
    let in_200 = se
        .iter()
        .any(|h| h.contains("90") && h.contains("refresher="));
    assert!(in_200, "200 lacks Session-Expires: 90;refresher=: {se:?}");
    rig.wait_status("session timer").await;
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn sipp_hold_resume() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    let mut rig = Rig::start(7, DEFAULT_SESSION_EXPIRES).await;

    // The SDP port is ours: the engine's RTP arrives there, and we send the engine a 20 ms PCMU
    // stream from it for the whole call (the app echoes it back). The engine's first RTP port is
    // the bottom of its range.
    let sock = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let rtp_port = sock.local_addr().unwrap().port();
    let engine_rtp: std::net::SocketAddr = format!("127.0.0.1:{}", 20000 + rig.idx * 100)
        .parse()
        .unwrap();
    let seen: Arc<Mutex<Vec<(Instant, u16)>>> = Arc::default();
    let (s2, s3) = (seen.clone(), sock.clone());
    let reader = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        loop {
            if let Ok((n, from)) = s3.recv_from(&mut buf).await
                && n > 12
            {
                s2.lock().unwrap().push((Instant::now(), from.port()));
            }
        }
    });
    let s4 = sock.clone();
    let sender = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        let mut seq = 0u16;
        loop {
            tick.tick().await;
            let mut p = vec![0x55u8; 172];
            p[0] = 0x80;
            p[1] = 0;
            p[2..4].copy_from_slice(&seq.to_be_bytes());
            p[4..8].copy_from_slice(&(u32::from(seq) * 160).to_be_bytes());
            p[8..12].copy_from_slice(&0x1234_5678u32.to_be_bytes());
            seq = seq.wrapping_add(1);
            let _ = s4.send_to(&p, engine_rtp).await;
        }
    });

    let (ok, out) = rig
        .sipp(
            "uac_hold",
            &[
                "-s".into(),
                "svc".into(),
                "-set".into(),
                "rtpport".into(),
                rtp_port.to_string(),
            ],
        )
        .await
        .unwrap();
    let t_end = Instant::now();
    reader.abort();
    sender.abort();
    if let Ok(path) = std::env::var("SIPP_DUMP") {
        let _ = std::fs::write(path, &out);
    }
    assert!(ok, "{out}");

    let ports = ports_in_200s(&out);
    eprintln!("m=audio ports in 200s (initial, hold, unhold): {ports:?}");
    assert!(ports.len() >= 3, "expected 3 SDP answers: {out}");
    assert!(
        ports[0] > 1024 && ports[0] != 9,
        "initial 200 port {}",
        ports[0]
    );
    assert!(
        ports.iter().all(|p| *p == ports[0]),
        "hold/unhold 200 must keep the call's real port (not 9): {ports:?}"
    );

    let seen = seen.lock().unwrap().clone();
    assert!(
        seen.iter().all(|(_, p)| *p == ports[0]),
        "RTP came from a port other than the SDP's {}: {:?}",
        ports[0],
        seen.iter()
            .map(|(_, p)| *p)
            .collect::<std::collections::BTreeSet<_>>()
    );
    // Timeline: ACK, 3 s media, hold, 1.5 s, unhold, 5.5 s media, BYE at t_end.
    let in_window = |from: f64, to: f64| {
        seen.iter()
            .filter(|(t, _)| {
                let ago = t_end.duration_since(*t).as_secs_f64();
                ago <= from && ago >= to
            })
            .count()
    };
    let before_hold = in_window(10.5, 7.5);
    let after_unhold = in_window(5.0, 0.5);
    eprintln!(
        "RTP packets from engine: total {}, before hold {before_hold}, after unhold {after_unhold}",
        seen.len()
    );
    assert!(
        before_hold >= 50,
        "no echoed audio before hold: {before_hold}"
    );
    assert!(
        after_unhold >= 100,
        "audio did not resume after unhold: {after_unhold}"
    );
    rig.wait_status("hold").await;
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn sipp_rtp_timeout_engine_sends_bye() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    // RTP_TIMEOUT_SECS=3; uac_wait_bye never sends RTP, so the engine's watchdog fires, sends
    // BYE, and the end reaches the service as a timeout.
    let mut rig = Rig::start_opts(8, DEFAULT_SESSION_EXPIRES, false, 3).await;
    let sipp = rig.sipp("uac_wait_bye", &["-s".into(), "svc".into()]);
    wait_for("call answered", 15, || {
        rig.counter("sip_answered_total") == 1
    })
    .await;
    let t_answer = Instant::now();
    let (ok, out) = sipp.await.unwrap();
    let after = t_answer.elapsed();
    assert!(ok, "SIPp did not get the engine's BYE: {out}");
    eprintln!(
        "engine BYE {:.1} s after answer (RTP_TIMEOUT_SECS=3)",
        after.as_secs_f64()
    );
    assert!(
        after >= Duration::from_millis(2500) && after < Duration::from_secs(10),
        "BYE after {after:?}"
    );
    rig.wait_status("rtp timeout").await;
    assert_eq!(rig.counter("rtp_timeouts_total"), 1);
    assert_eq!(rig.counter("rtp_timeouts_engine_total"), 1);
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn sipp_late_offer() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    let mut rig = Rig::start(9, DEFAULT_SESSION_EXPIRES).await;
    let (ok, out) = rig
        .sipp("uac_late_offer", &["-s".into(), "svc".into()])
        .await
        .unwrap();
    if let Ok(path) = std::env::var("SIPP_DUMP") {
        let _ = std::fs::write(path, &out);
    }
    assert!(ok, "{out}");
    let ports = ports_in_200s(&out);
    eprintln!("late offer: m=audio port in the 200 (offer): {ports:?}");
    assert!(
        ports.first().is_some_and(|p| *p > 1024),
        "200 carries an offer with a real port: {ports:?}"
    );
    rig.wait_status("late offer").await;
    assert_eq!(rig.counter("sip_answered_total"), 1);
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn sipp_update_session_refresh() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    let mut rig = Rig::start(10, DEFAULT_SESSION_EXPIRES).await;
    let (ok, out) = rig
        .sipp("uac_update_refresh", &["-s".into(), "svc".into()])
        .await
        .unwrap();
    assert!(
        ok,
        "UPDATE refresh not answered 200 with Session-Expires: {out}"
    );
    let se = header_of(&out, "session-expires");
    eprintln!("Session-Expires in 200s (INVITE, UPDATE): {se:?}");
    assert!(se.len() >= 2, "both 200s carry Session-Expires: {se:?}");
    rig.wait_status("update refresh").await;
    assert_eq!(rig.counter("sip_answered_total"), 1);
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn sipp_session_expires_below_min_se_gets_422() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    let rig = Rig::start(11, DEFAULT_SESSION_EXPIRES).await;
    let (ok, out) = rig
        .sipp("uac_session_too_small", &["-s".into(), "svc".into()])
        .await
        .unwrap();
    assert!(ok, "no 422 with Min-SE: {out}");
    let log = out.split("===MSGLOG===").nth(1).unwrap_or("");
    for l in log
        .lines()
        .filter(|l| l.starts_with("SIP/2.0 4") || l.starts_with("Min-SE"))
    {
        eprintln!("422 evidence: {l}");
    }
    assert!(
        out.contains(&format!("Min-SE: {DEFAULT_MIN_SE}")),
        "422 carries Min-SE {DEFAULT_MIN_SE}: {out}"
    );
    assert_eq!(rig.counter("sip_answered_total"), 0);
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn sipp_rtp_stops_after_update_refresh_engine_sends_bye() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    // RTP_TIMEOUT_SECS=3. The test sends RTP for 2.5 s, SIPp refreshes the session with UPDATE
    // at 1 s (an UPDATE would disarm rvoip's media watchdog, which the engine keeps off), then
    // RTP stops: the engine's watchdog must send BYE.
    let mut rig = Rig::start_opts(12, DEFAULT_SESSION_EXPIRES, false, 3).await;
    let sock = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let rtp_port = sock.local_addr().unwrap().port();
    let engine_rtp: std::net::SocketAddr = format!("127.0.0.1:{}", 20000 + rig.idx * 100)
        .parse()
        .unwrap();
    let sipp = rig.sipp(
        "uac_update_then_rtp_stops",
        &[
            "-s".into(),
            "svc".into(),
            "-set".into(),
            "rtpport".into(),
            rtp_port.to_string(),
        ],
    );
    wait_for("call answered", 15, || {
        rig.counter("sip_answered_total") == 1
    })
    .await;
    let t_answer = Instant::now();
    let s2 = sock.clone();
    let sender = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        for seq in 0u16..125 {
            tick.tick().await;
            let mut p = vec![0x55u8; 172];
            p[0] = 0x80;
            p[2..4].copy_from_slice(&seq.to_be_bytes());
            p[4..8].copy_from_slice(&(u32::from(seq) * 160).to_be_bytes());
            p[8..12].copy_from_slice(&0x1234_5678u32.to_be_bytes());
            let _ = s2.send_to(&p, engine_rtp).await;
        }
    });
    let (ok, out) = sipp.await.unwrap();
    let after = t_answer.elapsed();
    sender.abort();
    assert!(ok, "SIPp did not get the engine's BYE: {out}");
    eprintln!(
        "engine BYE {:.1} s after answer (RTP for 2.5 s, UPDATE at 1 s, RTP_TIMEOUT_SECS=3); \
         rtp_timeouts_total={} rtp_timeouts_engine_total={}",
        after.as_secs_f64(),
        rig.counter("rtp_timeouts_total"),
        rig.counter("rtp_timeouts_engine_total")
    );
    assert!(
        after >= Duration::from_millis(5000) && after < Duration::from_secs(9),
        "BYE after {after:?}"
    );
    rig.wait_status("rtp stops after update").await;
    assert_eq!(rig.counter("rtp_timeouts_total"), 1);
    assert_eq!(
        rig.counter("rtp_timeouts_engine_total"),
        1,
        "the engine's watchdog ended the call"
    );
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn sipp_peer_hold_longer_than_rtp_timeout_survives_then_resume_without_rtp_times_out() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    // RTP_TIMEOUT_SECS=3. The peer holds (a=inactive) 1.5 s after ACK for 5 s and sends no RTP:
    // the engine must not hang up during the hold (a BYE there fails the SIPp scenario). After
    // the resume (a=sendrecv) still no RTP arrives: the engine must send BYE.
    if std::env::var("SIPP_LOG").is_ok() {
        engine_common::telemetry::init("sipp-test");
    }
    let mut rig = Rig::start_opts(13, DEFAULT_SESSION_EXPIRES, false, 3).await;
    let sock = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let rtp_port = sock.local_addr().unwrap().port();
    let sipp = rig.sipp(
        "uac_hold_inactive_long",
        &[
            "-s".into(),
            "svc".into(),
            "-set".into(),
            "rtpport".into(),
            rtp_port.to_string(),
        ],
    );
    wait_for("call answered", 15, || {
        rig.counter("sip_answered_total") == 1
    })
    .await;
    let t_answer = Instant::now();
    let (ok, out) = sipp.await.unwrap();
    let after = t_answer.elapsed();
    drop(sock);
    assert!(ok, "BYE during the hold, or none after the resume: {out}");
    eprintln!(
        "peer hold 5 s (> RTP_TIMEOUT_SECS=3) survived; engine BYE {:.1} s after answer \
         (resume at ~6.5 s); rtp_timeouts_engine_total={}",
        after.as_secs_f64(),
        rig.counter("rtp_timeouts_engine_total")
    );
    assert!(
        after >= Duration::from_millis(9000) && after < Duration::from_secs(14),
        "BYE after {after:?}"
    );
    rig.wait_status("hold then no rtp").await;
    assert_eq!(rig.counter("rtp_timeouts_total"), 1);
    rig.finish().await;
}

// ---------------------------------------------------------------- media anchor (legs B and C)

const FORK_ALLOW: &str =
    r#"[{"id":"rec1","type":"recorder","streams":"dual","expected_source":"127.0.0.1"}]"#;

/// SIPp plays the router: B (UAC) into the engine, C (UAS) answered by SIPp. Returns the B and C
/// SIPp outputs. `c_scenario` is the UAS scenario; `extra_c` its extra SIPp arguments.
async fn anchor_run(
    rig: &Rig,
    c_scenario: &str,
    extra_c: &[String],
) -> ((bool, String), (bool, String)) {
    let c_port = 15190 + rig.idx;
    let c = rig.sipp_uas(c_scenario, c_port, extra_c);
    tokio::time::sleep(Duration::from_millis(2500)).await; // let SIPp start listening
    let b = rig.sipp(
        "uac_anchor_leg_b",
        &[
            "-s".into(),
            "svc".into(),
            "-set".into(),
            "obs".into(),
            FORK_ALLOW.into(),
        ],
    );
    (b.await.unwrap(), c.await.unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn sipp_anchor_b_c() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    let rig = Rig::start_anchor(14, 15190 + 14).await;
    let ((b_ok, b_out), (c_ok, c_out)) = anchor_run(&rig, "uas_anchor_leg_c", &[]).await;
    assert!(b_ok, "B leg (100 within 1 s, 200 after C, BYE): {b_out}");
    assert!(
        c_ok,
        "C leg (INVITE with headers, answered, BYE from the engine): {c_out}"
    );
    // C carried the anchor id and the anchor-return header, B's 200 came after C's answer.
    // rvoip canonicalises header names (`X-Anchor-Id`); SIP header names are case-insensitive.
    let c_log = c_out
        .split("===MSGLOG===")
        .nth(1)
        .unwrap_or("")
        .to_ascii_lowercase();
    assert!(c_log.contains("x-anchor-id: aid-sipp-1"), "{c_log}");
    assert!(c_log.contains("x-anchor-return: aid-sipp-1"), "{c_log}");
    assert_eq!(rig.counter("anchor_calls_total"), 1);
    assert_eq!(rig.counter("anchor_failures_total"), 0);
    // audio flowed both ways through the relay (tone from both SIPp legs for ~5 s)
    assert!(rig.counter("anchor_frames_b_to_c_total") >= 100, "B to C");
    assert!(rig.counter("anchor_frames_c_to_b_total") >= 100, "C to B");
    rig.finish().await;
}

/// Cross-repo contract: C refused (403 from the router) fails B with 502 within 1 s of B's 100, never
/// after the engine's C timeout or a 30 s router setup timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn sipp_anchor_c_refused_fails_b_fast() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    let rig = Rig::start_anchor(17, 15190 + 17).await;
    let c = rig.sipp_uas("uas_anchor_leg_c_refused", 15190 + 17, &[]);
    tokio::time::sleep(Duration::from_millis(2500)).await; // let SIPp start listening
    let b = rig.sipp(
        "uac_anchor_leg_b_refused",
        &[
            "-s".into(),
            "svc".into(),
            "-set".into(),
            "obs".into(),
            FORK_ALLOW.into(),
        ],
    );
    let ((b_ok, b_out), (c_ok, c_out)) = (b.await.unwrap(), c.await.unwrap());
    assert!(b_ok, "B leg (100 within 1 s, then 502 within 1 s): {b_out}");
    assert!(c_ok, "C leg (INVITE refused 403, ACK): {c_out}");
    assert_eq!(rig.counter("anchor_failures_total"), 1);
    assert_eq!(rig.counter("anchor_calls_total"), 0);
    rig.finish().await;
}

type RtpLog = Arc<Mutex<Vec<(Instant, u8)>>>;

/// Timestamps and first payload byte of the RTP packets arriving on `sock`.
fn log_rtp_payload(sock: Arc<tokio::net::UdpSocket>) -> (RtpLog, tokio::task::JoinHandle<()>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s2 = seen.clone();
    let h = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        while let Ok((n, _)) = sock.recv_from(&mut buf).await {
            if n > 12 && buf[0] >> 6 == 2 {
                s2.lock().unwrap().push((Instant::now(), buf[12]));
            }
        }
    });
    (seen, h)
}

/// Payload markers of the two test handlers: valid, distinct, non-silence PCMU bytes (0xFF/0x7F
/// are silence, which the engine may generate itself), so a packet carrying one is unambiguous.
const H1_MARK: u8 = 0x2A;
const H2_MARK: u8 = 0x55;

/// A handler's media: PCMU, 20 ms packets with a constant `payload` byte, from `sock` to `to`
/// until `done(now)`.
async fn play_handler(
    sock: Arc<tokio::net::UdpSocket>,
    to: std::net::SocketAddr,
    payload: u8,
    ssrc: u32,
    done: impl Fn(Instant) -> bool,
) {
    // A handler is its own RTP session: own SSRC, own sequence and timestamp origin.
    let (mut seq, mut ts) = ((ssrc >> 8) as u16, ssrc.wrapping_mul(4_001));
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    while !done(Instant::now()) {
        tick.tick().await;
        let mut p = vec![0x80, 0x00];
        p.extend_from_slice(&seq.to_be_bytes());
        p.extend_from_slice(&ts.to_be_bytes());
        p.extend_from_slice(&ssrc.to_be_bytes());
        p.extend_from_slice(&[payload; 160]);
        let _ = sock.send_to(&p, to).await;
        seq = seq.wrapping_add(1);
        ts = ts.wrapping_add(160);
    }
}

/// Largest gap between consecutive packets within `[from, to]`.
fn max_gap(pkts: &[Instant], from: Instant, to: Instant) -> Duration {
    let w: Vec<Instant> = pkts
        .iter()
        .copied()
        .filter(|t| *t >= from && *t <= to)
        .collect();
    w.windows(2)
        .map(|p| p[1].duration_since(p[0]))
        .max()
        .unwrap_or(Duration::MAX)
}

/// The handover re-INVITE on C (Review Focus 1): LATE offer (no SDP in the re-INVITE, the new
/// handler's SDP naming a NEW port in the ACK) with `X-Handover-*` headers, 3 s into the call,
/// while a fork target is attached. The test plays both handlers: handler 1 (old port) keeps
/// sending through the re-INVITE and the ACK and stops 300 ms after the ACK is observed (so its
/// packets arrive after the re-point), handler 2 (the port named in the ACK) starts as soon as
/// the ACK is observed (the engine's first RTP on the new port).
///
/// Proven here: the engine's C-bound RTP leaves the old port and arrives on the new one within
/// 1 s; the engine received seq/id/node from the re-INVITE's `X-Handover-*` headers (read from
/// the registry); the engine's C-leg RTP port is the one in its own SDP; the caller side keeps
/// receiving relayed audio across the switch (`anchor_frames_c_to_b_total` grows, handler-2 audio
/// reaches the fork target's `handler` stream within 1 s, which also shows the engine accepts RTP
/// from the new source); no handler-1 audio reaches the fork target and no C-bound RTP goes to the
/// old port after the re-point (the engine ignores the old peer); the fork target's `caller` and
/// `handler` streams show no gap > 100 ms around the switch. A and B are never re-INVITEd. Not proven: B-side RTP content (SIPp counts
/// nothing); the fork target's `handler` stream stands in for it, it is fed by the same C-to-B frames.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn sipp_anchor_c_late_offer_reinvite() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    let rig = Rig::start_anchor(15, 15190 + 15).await;
    let anchor = rig.anchor.clone().expect("anchor rig");
    let old_sock = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let old_port = old_sock.local_addr().unwrap().port();
    let (old_pkts, h_old) = log_rtp_payload(old_sock.clone());
    let new_sock = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let new_port = new_sock.local_addr().unwrap().port();
    let (new_pkts, h_new) = log_rtp_payload(new_sock.clone());
    let (obs_caller, h1) = log_rtp_payload(Arc::new(
        tokio::net::UdpSocket::bind("127.0.0.1:30000")
            .await
            .unwrap(),
    ));
    let (obs_handler, h2) = log_rtp_payload(Arc::new(
        tokio::net::UdpSocket::bind("127.0.0.1:30002")
            .await
            .unwrap(),
    ));
    let c = rig.sipp_uas(
        "uas_anchor_leg_c_reinvite",
        15190 + rig.idx,
        &[
            "-set".into(),
            "oldport".into(),
            old_port.to_string(),
            "-set".into(),
            "newport".into(),
            new_port.to_string(),
        ],
    );
    tokio::time::sleep(Duration::from_millis(2500)).await; // let SIPp start listening
    let b = rig.sipp(
        "uac_anchor_leg_b",
        &[
            "-s".into(),
            "svc".into(),
            "-set".into(),
            "obs".into(),
            FORK_ALLOW.into(),
        ],
    );
    let t0 = Instant::now();
    while rig.counter("anchor_calls_total") == 0 && t0.elapsed() < Duration::from_secs(40) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let t_anchor = Instant::now();
    if rig.counter("anchor_calls_total") == 0 {
        let (b_out, c_out) = (b.await.unwrap().1, c.await.unwrap().1);
        panic!("not anchored; B: {b_out}\nC: {c_out}");
    }
    // The handlers' media (rvoip sends to where the peer's RTP comes from, so each handler sends
    // from the port its SDP names). Handler 1 sends H1_MARK (0x2A) payloads and keeps sending THROUGH the
    // re-INVITE and its ACK: it stops only 300 ms after the ACK is observed, so its packets keep
    // arriving after the engine re-pointed C (they must be ignored). The ACK is observed when the
    // engine's first C-bound RTP arrives on the new port (the engine re-points on the ACK's SDP).
    // Handler 2 (H2_MARK (0x55) payloads, own SSRC) starts as soon as that happens. The engine's C-leg RTP
    // port is the second one of this rig's range (B first); checked against the engine's own SDP
    // below.
    let engine_c_rtp: std::net::SocketAddr = format!("127.0.0.1:{}", 20000 + rig.idx * 100 + 1)
        .parse()
        .unwrap();
    let switch = t_anchor + Duration::from_millis(3000); // nominal time of the handover ACK
    let ack_seen = {
        let new_pkts = new_pkts.clone();
        move || new_pkts.lock().unwrap().first().map(|p| p.0)
    };
    let handler1 = {
        let ack_seen = ack_seen.clone();
        tokio::spawn(play_handler(
            old_sock.clone(),
            engine_c_rtp,
            H1_MARK,
            0x4841_4e31,
            move |now| ack_seen().is_some_and(|a| now >= a + Duration::from_millis(300)),
        ))
    };
    let handover_target = {
        let ack_seen = ack_seen.clone();
        tokio::spawn(async move {
            while ack_seen().is_none() {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            let end = Instant::now() + Duration::from_millis(4000);
            play_handler(
                new_sock.clone(),
                engine_c_rtp,
                H2_MARK,
                0x4841_4e32,
                move |now| now >= end,
            )
            .await;
        })
    };
    // The caller-side frame counter just after the switch and 1.5 s later.
    let m = rig.metrics.clone();
    let c2b = tokio::spawn(async move {
        let read = |m: &Metrics| {
            m.counters
                .get("anchor_frames_c_to_b_total")
                .map_or(0, |c| c.load(Ordering::Relaxed))
        };
        tokio::time::sleep_until((switch + Duration::from_millis(200)).into()).await;
        let a = read(&m);
        tokio::time::sleep_until((switch + Duration::from_millis(1700)).into()).await;
        (a, read(&m))
    });
    // The re-INVITE's headers as the engine saw them (registry, while the call is up).
    let seen = {
        let anchor = anchor.clone();
        tokio::spawn(async move {
            for _ in 0..600 {
                if let Some(s) = anchor
                    .registry()
                    .get("aid-sipp-1")
                    .and_then(|r| r.last_reinvite())
                {
                    return Some(s);
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            None
        })
    };
    let iat = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let tok = fork_token::sign(
        &serde_json::json!({"anchor_id": "aid-sipp-1", "fork_id": "rec1", "scope": "recvonly",
            "tenant": "t1", "iat": iat, "exp": iat + 60, "jti": "sipp-jti-reinvite"}),
        SIPP_FORK_KEY,
    );
    let o = rig.sipp_on(
        "uac_fork_dialin",
        5074,
        16000 + rig.idx * 10 + 6,
        &[
            "-set".into(),
            "tok".into(),
            tok,
            "-set".into(),
            "aid".into(),
            "aid-sipp-1".into(),
            "-set".into(),
            "p1".into(),
            "30000".into(),
            "-set".into(),
            "p2".into(),
            "30002".into(),
        ],
    );
    let ((b_ok, b_out), (c_ok, c_out), (o_ok, o_out)) =
        (b.await.unwrap(), c.await.unwrap(), o.await.unwrap());
    let (c2b_after, c2b_later) = c2b.await.unwrap();
    let signal = seen.await.unwrap();
    handler1.abort();
    handover_target.abort();
    for h in [&h_old, &h_new, &h1, &h2] {
        h.abort();
    }
    assert!(b_ok, "B leg: {b_out}");
    assert!(c_ok, "C leg with late-offer re-INVITE: {c_out}");
    assert!(o_ok, "fork target: {o_out}");
    assert_eq!(rig.counter("anchor_failures_total"), 0);

    // 1. The headers of the handover re-INVITE reached the engine, and it counted the change.
    assert_eq!(rig.counter("anchor_handler_changes_total"), 1);
    let signal = signal.expect("the engine never saw the C re-INVITE");
    assert!(
        signal.remote_sdp.is_none(),
        "late offer: no SDP in the re-INVITE"
    );
    assert_eq!(
        ah::HandlerChange::from_headers(&signal.headers, &HeaderNames::default()),
        ah::HandlerChange {
            seq: Some(2),
            id: Some("handler-2".into()),
            node: Some("node-sipp".into())
        },
        "headers: {:?}",
        signal.headers
    );

    // 2. The C-leg RTP port used above is the one in the engine's own SDP.
    let sdp_port: u16 = c_out
        .lines()
        .find_map(|l| l.strip_prefix("m=audio "))
        .and_then(|r| r.split_whitespace().next())
        .and_then(|p| p.parse().ok())
        .expect("no m=audio line in the engine's INVITE");
    assert_eq!(sdp_port, engine_c_rtp.port(), "engine's C-leg RTP port");

    // 3. The engine's C-bound RTP: old port, then the new one, within 1 s.
    let old = old_pkts.lock().unwrap().clone();
    let new = new_pkts.lock().unwrap().clone();
    let first_new = new
        .first()
        .expect("no RTP ever reached the new handler media port")
        .0;
    let last_old = old
        .last()
        .expect("RTP reached the old handler port first")
        .0;
    eprintln!(
        "old port: {} pkts (last {:?} after the anchor), new port: {} pkts (first {:?}); gap {:?}",
        old.len(),
        last_old.duration_since(t_anchor),
        new.len(),
        first_new.duration_since(t_anchor),
        first_new.saturating_duration_since(last_old)
    );
    assert!(
        last_old <= first_new + Duration::from_millis(100),
        "RTP still went to the old port after the new one started"
    );
    assert!(
        first_new.saturating_duration_since(last_old) < Duration::from_secs(1),
        "audio did not resume on the new port within 1 s"
    );
    assert!(
        first_new < switch + Duration::from_millis(500),
        "engine did not re-point at the ACK ({:?} after the switch)",
        first_new.saturating_duration_since(switch)
    );
    // B's tone lasts 5 s, so the new port gets ~2 s (~100 packets) of relayed caller audio.
    assert!(
        new.len() >= 50,
        "only {} packets on the new port",
        new.len()
    );

    // 4. The caller side keeps getting relayed audio across the handover, from handler 2.
    eprintln!("c_to_b frames: {c2b_after} just after the switch, {c2b_later} 1.5 s later");
    assert!(
        c2b_later - c2b_after >= 50,
        "C to B frames stalled after the handover: {c2b_after} -> {c2b_later}"
    );
    let oh = obs_handler.lock().unwrap().clone();
    let first_h2 = oh
        .iter()
        .find(|(t, b)| *t >= switch && *b == H2_MARK)
        .map(|(t, _)| *t)
        .expect("handler-2 audio never reached the fork target's handler stream");
    eprintln!(
        "fork target saw handler-2 audio {:?} after the switch",
        first_h2.duration_since(switch)
    );
    assert!(
        first_h2 < switch + Duration::from_secs(1),
        "handler-2 audio took {:?} to reach the caller side",
        first_h2.duration_since(switch)
    );
    let h2_count = oh
        .iter()
        .filter(|(t, b)| *t >= switch && *b == H2_MARK)
        .count();
    assert!(
        h2_count >= 50,
        "only {h2_count} handler-2 packets on the fork target stream"
    );
    assert!(
        oh.iter().filter(|(t, _)| *t < switch).count() >= 20,
        "fork target saw too little handler audio before the handover"
    );

    // 5. No handler-1 audio reaches the caller side after the re-point (handler 1 kept sending
    // for 300 ms after the ACK; the engine must ignore it and keep C on the new port). 100 ms of
    // slack for frames already in the pipeline.
    let stale = oh
        .iter()
        .filter(|(t, b)| *t > first_new + Duration::from_millis(100) && *b == H1_MARK)
        .count();
    assert_eq!(
        stale, 0,
        "handler-1 audio reached the fork target after the re-point"
    );
    let last_h1 = old.last().map(|p| p.0).unwrap();
    assert!(
        last_h1 <= first_new + Duration::from_millis(100),
        "C-bound RTP still went to the old port after the re-point"
    );

    // 6. Continuity across the handover: handler 1 is relayed until the re-point and handler 2
    // from right after it, with no silence of our own in between. Measured ~20-45 ms (one or two
    // 20 ms frames: the engine re-points on the ACK and handler 2 starts when it sees that);
    // the limit is 100 ms, the caller stream is untouched.
    let (from, to) = (
        first_new - Duration::from_millis(500),
        first_new + Duration::from_millis(1000),
    );
    let ts = |v: &[(Instant, u8)]| v.iter().map(|(t, _)| *t).collect::<Vec<_>>();
    let (cg, hg) = (
        max_gap(&ts(&obs_caller.lock().unwrap()), from, to),
        max_gap(&ts(&oh), from, to),
    );
    eprintln!("fork target max gap around the re-INVITE: caller={cg:?} handler={hg:?}");
    assert!(cg <= Duration::from_millis(100), "caller stream gap {cg:?}");
    assert!(
        hg <= Duration::from_millis(100),
        "handler stream gap {hg:?}"
    );
    rig.finish().await;
}

// ---------------------------------------------------------------- fork dial-in

/// Test-only key shared by the rig's door and the token this test signs.
const SIPP_FORK_KEY: &[u8] = b"sipp-fork-key-not-a-secret";

/// Count RTP packets arriving on `sock`.
fn count_rtp(
    sock: tokio::net::UdpSocket,
) -> (
    Arc<std::sync::atomic::AtomicU64>,
    tokio::task::JoinHandle<()>,
) {
    let seen = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let s2 = seen.clone();
    let h = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        while let Ok((n, _)) = sock.recv_from(&mut buf).await {
            if n >= 12 && buf[0] >> 6 == 2 {
                s2.fetch_add(1, Ordering::Relaxed);
            }
        }
    });
    (seen, h)
}

/// An anchored call from the anchor SIPp pair (B in, C out) plus a SIPp fork target (SIP 5074) that
/// tags in with a token and two `recvonly` m-lines on ports 30000/30002 (this test listens there).
/// The engine answers two `sendonly` streams, RTP arrives on both ports, and the engine BYEs the
/// fork target when the call ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn sipp_fork_dialin() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    let rig = Rig::start_anchor(16, 15190 + 16).await;
    let (caller_rtp, h1) = count_rtp(
        tokio::net::UdpSocket::bind("127.0.0.1:30000")
            .await
            .unwrap(),
    );
    let (handler_rtp, h2) = count_rtp(
        tokio::net::UdpSocket::bind("127.0.0.1:30002")
            .await
            .unwrap(),
    );
    let c = rig.sipp_uas("uas_anchor_leg_c", 15190 + rig.idx, &[]);
    tokio::time::sleep(Duration::from_millis(2500)).await; // let SIPp start listening
    let b = rig.sipp(
        "uac_anchor_leg_b",
        &[
            "-s".into(),
            "svc".into(),
            "-set".into(),
            "obs".into(),
            FORK_ALLOW.into(),
        ],
    );
    let t0 = Instant::now();
    while rig.counter("anchor_calls_total") == 0 && t0.elapsed() < Duration::from_secs(12) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if rig.counter("anchor_calls_total") == 0 {
        let (b_out, c_out) = (b.await.unwrap().1, c.await.unwrap().1);
        panic!("not anchored; B: {b_out}\nC: {c_out}");
    }
    let iat = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let tok = fork_token::sign(
        &serde_json::json!({"anchor_id": "aid-sipp-1", "fork_id": "rec1", "scope": "recvonly",
            "tenant": "t1", "iat": iat, "exp": iat + 60, "jti": "sipp-jti-1"}),
        SIPP_FORK_KEY,
    );
    let o = rig.sipp_on(
        "uac_fork_dialin",
        5074,
        16000 + rig.idx * 10 + 6,
        &[
            "-set".into(),
            "tok".into(),
            tok,
            "-set".into(),
            "aid".into(),
            "aid-sipp-1".into(),
            "-set".into(),
            "p1".into(),
            "30000".into(),
            "-set".into(),
            "p2".into(),
            "30002".into(),
        ],
    );
    let ((b_ok, b_out), (c_ok, c_out), (o_ok, o_out)) =
        (b.await.unwrap(), c.await.unwrap(), o.await.unwrap());
    h1.abort();
    h2.abort();
    assert!(b_ok, "B leg: {b_out}");
    assert!(c_ok, "C leg: {c_out}");
    assert!(o_ok, "fork target (200, then the engine's BYE): {o_out}");
    let o_log = o_out.split("===MSGLOG===").nth(1).unwrap_or("").to_string();
    let answer = o_log
        .split("SIP/2.0 200")
        .nth(1)
        .unwrap_or("")
        .to_ascii_lowercase();
    assert_eq!(answer.matches("m=audio").count(), 2, "two streams: {o_log}");
    assert!(
        answer.matches("a=sendonly").count() >= 2,
        "sendonly: {o_log}"
    );
    assert!(
        answer.contains("a=label:caller") && answer.contains("a=label:handler"),
        "{o_log}"
    );
    assert_eq!(rig.counter("fork_attached_total"), 1);
    wait_for("detached", 5, || rig.counter("fork_detached_total") == 1).await;
    let (n1, n2) = (
        caller_rtp.load(Ordering::Relaxed),
        handler_rtp.load(Ordering::Relaxed),
    );
    eprintln!("fork target RTP packets: caller={n1} handler={n2}");
    assert!(n1 >= 100, "caller stream RTP packets: {n1}");
    assert!(n2 >= 100, "handler stream RTP packets: {n2}");
    rig.finish().await;
}

// ---------------------------------------------------------------- outbound calls

/// A scenario with `@PCAP@` replaced by `pcap`, written next to the originals (inside the mounted
/// `tests/sipp` tree, so the container reads it). Removed on drop.
struct TempScenario {
    name: String,
    path: std::path::PathBuf,
}

impl TempScenario {
    fn new(template: &str, pcap: &str) -> TempScenario {
        let dir =
            std::path::PathBuf::from(format!("{}/../../tests/sipp", env!("CARGO_MANIFEST_DIR")));
        let text = std::fs::read_to_string(dir.join(format!("{template}.xml")))
            .unwrap_or_else(|e| panic!("scenario {template}.xml: {e}"));
        let name = format!("tmp_{}_{template}", std::process::id());
        let path = dir.join(format!("{name}.xml"));
        std::fs::write(&path, text.replace("@PCAP@", pcap)).unwrap();
        TempScenario { name, path }
    }
}

impl Drop for TempScenario {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// `METHOD path` on the Calls API with the test bearer token (and an optional JSON body):
/// (status, body).
async fn api_call(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> (u16, String) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let body = body.unwrap_or("");
    s.write_all(
        format!(
            "{method} {path} HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer {OUTBOUND_API_TOKEN}\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    let mut buf = String::new();
    tokio::time::timeout(Duration::from_secs(10), s.read_to_string(&mut buf))
        .await
        .expect("api response in time")
        .unwrap();
    let status = buf
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let body = buf.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
    (status, body)
}

/// The engine dials a SIPp callee (180, 200 after 1 s, a tone), hosts the call on the in-test app
/// (`session:new` with direction `outbound`), plays the app's audio and ends it on request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn outbound_call_to_sipp_uas() {
    if !enabled() {
        return;
    }
    let _g = SERIAL.lock().await;
    let mut rig = Rig::start_outbound(18).await;
    let api = rig.api.expect("calls api");
    let scenario = TempScenario::new("uas_play", "pcap/tone_1khz_pcmu.pcap");
    let callee = rig.sipp_uas(&scenario.name, 15195, &[]);
    tokio::time::sleep(Duration::from_millis(2500)).await; // let SIPp start listening
    let (st, body) = api_call(
        api,
        "POST",
        "/v1/calls",
        Some(r#"{"to":"sip:callee@127.0.0.1:15195","app":"*"}"#),
    )
    .await;
    assert_eq!(st, 201, "{body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["state"], "dialing");
    let call_id = v["callId"].as_str().expect("callId").to_string();

    // the app is told about the call, as outbound
    let deadline = Instant::now() + Duration::from_secs(10);
    let session = loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(left, rig.events.recv()).await {
            Ok(Some(Event::SessionNew(d))) => break d,
            Ok(Some(_)) => {}
            _ => panic!("no session:new for the outbound call"),
        }
    };
    assert_eq!(session["direction"], "outbound", "{session}");

    // let audio flow for a moment, then check state and end the call from the API
    tokio::time::sleep(Duration::from_secs(2)).await;
    let (st, body) = api_call(api, "GET", &format!("/v1/calls/{call_id}"), None).await;
    assert_eq!(st, 200, "{body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["direction"], "outbound", "{body}");
    assert!(
        rig.counter("rtp_packets_out_total") > 0,
        "audio to the callee"
    );
    assert_eq!(rig.counter("outbound_calls_total{outcome=\"answered\"}"), 1);
    let (st, body) = api_call(api, "DELETE", &format!("/v1/calls/{call_id}"), None).await;
    assert!(st == 200 || st == 204, "hangup: {st} {body}");

    let (ok, out) = callee.await.unwrap();
    assert!(
        ok,
        "SIPp callee (INVITE, answered, BYE from the engine): {out}"
    );
    rig.finish().await;
}
