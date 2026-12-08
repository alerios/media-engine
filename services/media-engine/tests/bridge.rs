//! Bridge tests driven through fake `CallMediaIo` implementations (no rvoip, no SIPp).

use media_engine::bridge::{
    AudioIn, AudioOut, BoxFuture, BridgeConfig, BridgeEvent, BridgeHandle, CallMediaIo, spawn,
};
use engine_common::health::Metrics;
use engine_stream::listen::ListenConfig;
use futures_util::{SinkExt, StreamExt};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

// ---------- fakes ----------

struct FakeIn(mpsc::Receiver<Vec<i16>>);
impl AudioIn for FakeIn {
    fn recv(&mut self) -> BoxFuture<'_, Option<Vec<i16>>> {
        Box::pin(self.0.recv())
    }
}

struct FakeOut(mpsc::UnboundedSender<(Instant, Vec<i16>)>);
impl AudioOut for FakeOut {
    fn try_send(&mut self, pcm: Vec<i16>) -> bool {
        self.0.send((Instant::now(), pcm)).is_ok()
    }
}

struct Call {
    bridge: BridgeHandle,
    metrics: Arc<Metrics>,
    pcm_in: mpsc::Sender<Vec<i16>>,
    dtmf_in: mpsc::Sender<(char, u32)>,
    out: mpsc::UnboundedReceiver<(Instant, Vec<i16>)>,
    events: mpsc::Receiver<BridgeEvent>,
}

fn call_with(cfg: BridgeConfig) -> Call {
    let (pcm_in, rx) = mpsc::channel(64);
    let (dtmf_in, dtmf) = mpsc::channel(8);
    let (out_tx, out) = mpsc::unbounded_channel();
    let metrics = Arc::new(Metrics::default());
    let bridge = spawn(
        CallMediaIo {
            audio_in: Box::new(FakeIn(rx)),
            audio_out: Box::new(FakeOut(out_tx)),
            dtmf,
        },
        cfg,
        metrics.clone(),
    );
    let events = bridge.events();
    Call {
        bridge,
        metrics,
        pcm_in,
        dtmf_in,
        out,
        events,
    }
}

fn call() -> Call {
    call_with(BridgeConfig::default())
}

fn counter(m: &Metrics, name: &'static str) -> u64 {
    m.counters
        .get(name)
        .map_or(0, |c| c.load(Ordering::Relaxed))
}

async fn wait_counter(m: &Metrics, name: &'static str, min: u64) {
    for _ in 0..200 {
        if counter(m, name) >= min {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("{name} never reached {min} (is {})", counter(m, name));
}

// ---------- websocket server ----------

struct Srv {
    url: String,
    /// Messages the bridge sent us.
    got: mpsc::UnboundedReceiver<Message>,
    /// Messages to push to the bridge.
    push: mpsc::UnboundedSender<Message>,
}

/// `echo` sends every received binary frame straight back.
async fn server(echo: bool) -> Srv {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/x?token=SECRET", l.local_addr().unwrap());
    let (got_tx, got) = mpsc::unbounded_channel();
    let (push, mut push_rx) = mpsc::unbounded_channel::<Message>();
    tokio::spawn(async move {
        let Ok((s, _)) = l.accept().await else { return };
        let Ok(ws) = tokio_tungstenite::accept_async(s).await else {
            return;
        };
        let (mut sink, mut st) = ws.split();
        loop {
            tokio::select! {
                m = st.next() => match m {
                    Some(Ok(m)) => {
                        if echo && let Message::Binary(b) = &m {
                            let _ = sink.send(Message::Binary(b.clone())).await;
                        }
                        let _ = got_tx.send(m);
                    }
                    _ => return,
                },
                p = push_rx.recv() => match p {
                    Some(m) => { let _ = sink.send(m).await; }
                    None => return,
                },
            }
        }
    });
    Srv { url, got, push }
}

/// Accepts the handshake, then never reads or writes again.
async fn stalled_server() -> String {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/x", l.local_addr().unwrap());
    tokio::spawn(async move {
        let Ok((s, _)) = l.accept().await else { return };
        let _ws = tokio_tungstenite::accept_async(s).await;
        std::future::pending::<()>().await;
    });
    url
}

fn lcfg(url: &str, rate: u32) -> ListenConfig {
    ListenConfig {
        url: url.parse().unwrap(),
        sample_rate: rate,
        bidirectional: true,
        metadata: serde_json::json!({}),
        max_buffer_ms: 2000,
        capabilities: None,
        vad_params: None,
    }
}

async fn next_msg(s: &mut Srv) -> Message {
    tokio::time::timeout(Duration::from_secs(5), s.got.recv())
        .await
        .expect("server message timeout")
        .unwrap()
}

async fn next_event(c: &mut Call) -> BridgeEvent {
    tokio::time::timeout(Duration::from_secs(5), c.events.recv())
        .await
        .expect("event timeout")
        .unwrap()
}

fn tone(i: usize, hz: f64, rate: f64, len: usize) -> Vec<i16> {
    (0..len)
        .map(|k| {
            let n = i * len + k;
            (8000.0 * (2.0 * std::f64::consts::PI * hz * n as f64 / rate).sin()) as i16
        })
        .collect()
}

fn goertzel_power(samples: &[i16], hz: f64, rate: f64) -> f64 {
    let w = 2.0 * std::f64::consts::PI * hz / rate;
    let c = 2.0 * w.cos();
    let (mut s1, mut s2) = (0.0f64, 0.0f64);
    for &x in samples {
        let s0 = f64::from(x) + c * s1 - s2;
        s2 = s1;
        s1 = s0;
    }
    s1 * s1 + s2 * s2 - c * s1 * s2
}

fn pcm_of(b: &[u8]) -> Vec<i16> {
    b.as_chunks::<2>()
        .0
        .iter()
        .map(|c| i16::from_le_bytes(*c))
        .collect()
}

// ---------- tests ----------

#[tokio::test]
async fn call_audio_8k_reaches_the_stream_as_16k_frames() {
    let mut srv = server(false).await;
    let c = call();
    c.bridge.start_stream(lcfg(&srv.url, 16000)).await.unwrap();
    assert!(matches!(next_msg(&mut srv).await, Message::Text(t) if t.contains("16000")));
    let mut recv = Vec::new();
    let mut t = tokio::time::interval(Duration::from_millis(20));
    for i in 0..60 {
        t.tick().await;
        c.pcm_in.send(tone(i, 1000.0, 8000.0, 160)).await.unwrap();
    }
    while let Ok(Some(Message::Binary(b))) =
        tokio::time::timeout(Duration::from_millis(300), srv.got.recv()).await
    {
        assert_eq!(b.len(), 640, "20 ms of 16 kHz L16");
        recv.extend(pcm_of(&b));
    }
    assert!(recv.len() >= 16000 * 2 / 2, "only {} samples", recv.len());
    assert!(
        goertzel_power(&recv, 1000.0, 16000.0) > 100.0 * goertzel_power(&recv, 3000.0, 16000.0)
    );
    assert!(counter(&c.metrics, "stream_frames_out_total") >= 50);
    assert!(counter(&c.metrics, "rtp_packets_in_total") >= 60);
}

#[tokio::test]
async fn stream_playout_16k_reaches_the_call_at_8k() {
    let srv = server(false).await;
    let mut c = call();
    c.bridge.start_stream(lcfg(&srv.url, 16000)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        counter(&c.metrics, "rtp_packets_out_total"),
        0,
        "silence must not count as audio"
    );
    for i in 0..50 {
        let pcm = tone(i, 1000.0, 16000.0, 320);
        let b: Vec<u8> = pcm.iter().flat_map(|s| s.to_le_bytes()).collect();
        srv.push.send(Message::Binary(b.into())).unwrap();
    }
    // At most one playout frame per 20 ms tick: in 500 ms there are 25 ticks.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let early = counter(&c.metrics, "rtp_packets_out_total");
    assert!(early <= 26, "{early} audio frames in 25 ticks");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let mut all = Vec::new();
    while let Ok((_, f)) = c.out.try_recv() {
        assert_eq!(f.len(), 160);
        all.extend(f);
    }
    assert!(
        goertzel_power(&all, 1000.0, 8000.0) > 1.0e9,
        "no 1 kHz energy at the call"
    );
    assert!(counter(&c.metrics, "stream_frames_in_total") >= 40);
    let audio = counter(&c.metrics, "rtp_packets_out_total");
    assert!(
        (40..=51).contains(&audio),
        "{audio} audio frames for 50 pushed"
    );
    assert!(counter(&c.metrics, "rtp_silence_frames_out_total") > 0);
}

#[tokio::test]
async fn echo_roundtrip_keeps_the_tone() {
    let mut srv = server(true).await;
    let mut c = call();
    c.bridge.start_stream(lcfg(&srv.url, 16000)).await.unwrap();
    let _ = next_msg(&mut srv).await;
    let mut t = tokio::time::interval(Duration::from_millis(20));
    for i in 0..100 {
        t.tick().await;
        c.pcm_in.send(tone(i, 1000.0, 8000.0, 160)).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut all = Vec::new();
    while let Ok((_, f)) = c.out.try_recv() {
        all.extend(f);
    }
    let sent: Vec<i16> = (0..100)
        .flat_map(|i| tone(i, 1000.0, 8000.0, 160))
        .collect();
    let ratio = goertzel_power(&all, 1000.0, 8000.0) / goertzel_power(&sent, 1000.0, 8000.0);
    assert!(ratio >= 0.5, "1 kHz energy ratio {ratio}");
}

#[tokio::test]
async fn dtmf_reaches_stream_and_events() {
    let mut srv = server(false).await;
    let mut c = call();
    c.bridge.start_stream(lcfg(&srv.url, 8000)).await.unwrap();
    let _ = next_msg(&mut srv).await;
    c.dtmf_in.send(('7', 160)).await.unwrap();
    assert_eq!(
        next_event(&mut c).await,
        BridgeEvent::Dtmf {
            digit: '7',
            duration_ms: 160
        }
    );
    let Message::Text(t) = next_msg(&mut srv).await else {
        panic!("expected text")
    };
    let v: serde_json::Value = serde_json::from_str(&t).unwrap();
    assert_eq!(v["event"], "dtmf");
    assert_eq!(v["dtmf"], "7");
    assert_eq!(v["duration"], 160);
}

#[tokio::test]
async fn suppress_dtmf_keeps_events_but_not_the_app_stream() {
    let mut srv = server(false).await;
    let mut c = call_with(BridgeConfig {
        suppress_dtmf: true,
        ..BridgeConfig::default()
    });
    c.bridge.start_stream(lcfg(&srv.url, 8000)).await.unwrap();
    let _ = next_msg(&mut srv).await;
    c.dtmf_in.send(('5', 100)).await.unwrap();
    assert!(matches!(
        next_event(&mut c).await,
        BridgeEvent::Dtmf { digit: '5', .. }
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(500), srv.got.recv())
            .await
            .is_err(),
        "DTMF must not reach the app when suppressed"
    );
}

#[tokio::test]
async fn kill_audio_flushes_playout_and_is_counted() {
    let mut srv = server(false).await;
    let mut c = call();
    c.bridge.start_stream(lcfg(&srv.url, 8000)).await.unwrap();
    let _ = next_msg(&mut srv).await;
    // 1.6 s of audio queued, then killAudio.
    for i in 0..80 {
        let b: Vec<u8> = tone(i, 1000.0, 8000.0, 160)
            .iter()
            .flat_map(|s| s.to_le_bytes())
            .collect();
        srv.push.send(Message::Binary(b.into())).unwrap();
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    srv.push
        .send(Message::text(r#"{"type":"killAudio"}"#))
        .unwrap();
    wait_counter(&c.metrics, "stream_kill_audio_total", 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    while c.out.try_recv().is_ok() {}
    tokio::time::sleep(Duration::from_millis(400)).await;
    let mut n = 0;
    while let Ok((_, f)) = c.out.try_recv() {
        n += 1;
        assert!(f.iter().all(|s| *s == 0), "audio survived killAudio");
    }
    assert!(n >= 10, "call must keep receiving frames, got {n}");
    assert_eq!(counter(&c.metrics, "stream_kill_audio_total"), 1);
}

#[tokio::test]
async fn peer_close_emits_stream_closed_and_call_keeps_flowing() {
    let mut srv = server(false).await;
    let mut c = call();
    c.bridge.start_stream(lcfg(&srv.url, 8000)).await.unwrap();
    let _ = next_msg(&mut srv).await;
    srv.push.send(Message::Close(None)).unwrap();
    assert!(matches!(
        next_event(&mut c).await,
        BridgeEvent::StreamClosed { .. }
    ));
    while c.out.try_recv().is_ok() {}
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(c.out.try_recv().is_ok(), "call must keep receiving silence");
}

#[tokio::test]
async fn connect_failure_is_a_stream_closed_event_without_the_token() {
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let mut c = call();
    c.bridge
        .start_stream(lcfg(
            &format!("ws://127.0.0.1:{port}/x?token=SECRET"),
            16000,
        ))
        .await
        .unwrap();
    match next_event(&mut c).await {
        BridgeEvent::StreamClosed { reason, .. } => {
            assert!(reason.contains("connect"), "{reason}");
            assert!(!reason.contains("SECRET"));
        }
        e => panic!("unexpected {e:?}"),
    }
}

#[tokio::test]
async fn close_ends_the_bridge_task() {
    let c = call();
    tokio::time::timeout(Duration::from_secs(2), c.bridge.close())
        .await
        .expect("close hung");
}

/// Review Focus 3: the application connects but never reads for 5 s.
#[tokio::test]
async fn stalled_listen_consumer_drops_and_call_keeps_flowing() {
    let url = stalled_server().await;
    // Long write timeout: the stream must stay open and be the thing that drops.
    let mut c = call_with(BridgeConfig {
        write_timeout: Duration::from_secs(60),
        ..BridgeConfig::default()
    });
    c.bridge.start_stream(lcfg(&url, 48000)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    while c.out.try_recv().is_ok() {}

    // Flood the call -> app direction (about 20x real time) for 5 s. The bridge
    // must keep draining the (bounded, 64-deep) input queue the whole time.
    let start = Instant::now();
    let mut max_queued = 0usize;
    let mut i = 0usize;
    while start.elapsed() < Duration::from_secs(5) {
        c.pcm_in.send(tone(i, 1000.0, 8000.0, 320)).await.unwrap();
        i += 1;
        max_queued = max_queued.max(64 - c.pcm_in.capacity());
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    tokio::time::sleep(Duration::from_millis(600)).await; // housekeeping sync

    let sent = counter(&c.metrics, "stream_frames_out_total");
    let dropped = counter(&c.metrics, "stream_send_dropped_frames_total");
    assert!(dropped > 0, "no drops counted (sent {sent})");
    assert!(sent > dropped);
    assert!(
        max_queued < 64,
        "bridge input queue saturated: {max_queued}"
    );

    // The call kept receiving exactly one frame per 20 ms tick, all along.
    let mut stamps = Vec::new();
    while let Ok((t, f)) = c.out.try_recv() {
        assert_eq!(f.len(), 160);
        stamps.push(t);
    }
    let span = stamps.last().unwrap().duration_since(stamps[0]);
    let expected = span.as_millis() / 20;
    let got = stamps.len() as u128 - 1;
    assert!(
        got * 100 >= expected * 95 && got * 100 <= expected * 105 && got >= 230,
        "{got} frame intervals over {span:?} (expected about {expected})"
    );
    let worst = stamps
        .windows(2)
        .map(|w| w[1] - w[0])
        .max()
        .unwrap_or_default();
    assert!(worst < Duration::from_millis(100), "gap {worst:?}");
    assert!(counter(&c.metrics, "rtp_silence_frames_out_total") >= 230);
    assert_eq!(counter(&c.metrics, "rtp_packets_out_total"), 0);
    c.bridge.close().await;
}
