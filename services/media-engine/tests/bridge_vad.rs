//! Engine VAD and paced playout through the bridge, with a fake Silero model (no model file).

use engine_common::health::Metrics;
use engine_stream::listen::ListenConfig;
use engine_vad::{Model, VadParams, VadPool, VadRate};
use futures_util::{SinkExt, StreamExt};
use media_engine::bridge::{
    AudioIn, AudioOut, BoxFuture, BridgeConfig, BridgeHandle, CallMediaIo, spawn,
};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

struct FakeIn(mpsc::Receiver<Vec<i16>>);
impl AudioIn for FakeIn {
    fn recv(&mut self) -> BoxFuture<'_, Option<Vec<i16>>> {
        Box::pin(self.0.recv())
    }
}

struct FakeOut;
impl AudioOut for FakeOut {
    fn try_send(&mut self, _pcm: Vec<i16>) -> bool {
        true
    }
}

/// Probability 0.9 when the 32 ms chunk's RMS is above 1000, else 0.1 (either rate).
struct FakeModel;
impl Model for FakeModel {
    fn run(
        &mut self,
        rate: VadRate,
        input: &[f32],
        _state: &mut [f32],
        batch: usize,
    ) -> anyhow::Result<Vec<f32>> {
        let (w, ctx) = (rate.row_input(), rate.context());
        assert_eq!(input.len(), batch * w);
        Ok((0..batch)
            .map(|r| {
                let row = &input[r * w + ctx..(r + 1) * w];
                let ms: f32 =
                    row.iter().map(|x| (x * 32768.0).powi(2)).sum::<f32>() / row.len() as f32;
                if ms.sqrt() > 1000.0 { 0.9 } else { 0.1 }
            })
            .collect())
    }
}

fn pool() -> Arc<VadPool> {
    VadPool::start(Box::new(|| Ok(Box::new(FakeModel))), 1).unwrap()
}

struct Call {
    bridge: BridgeHandle,
    metrics: Arc<Metrics>,
    pcm_in: mpsc::Sender<Vec<i16>>,
}

fn call(pool: Option<Arc<VadPool>>) -> Call {
    let (pcm_in, rx) = mpsc::channel(64);
    let (_dtmf_tx, dtmf) = mpsc::channel(8);
    let metrics = Arc::new(Metrics::default());
    let bridge = spawn(
        CallMediaIo {
            audio_in: Box::new(FakeIn(rx)),
            audio_out: Box::new(FakeOut),
            dtmf,
        },
        BridgeConfig {
            vad_pool: pool,
            ..Default::default()
        },
        metrics.clone(),
    );
    // Keep the dtmf sender alive for the call's life.
    std::mem::forget(_dtmf_tx);
    Call {
        bridge,
        metrics,
        pcm_in,
    }
}

fn counter(m: &Metrics, name: &'static str) -> u64 {
    m.counters
        .get(name)
        .map_or(0, |c| c.load(Ordering::Relaxed))
}

struct Srv {
    url: String,
    got: mpsc::UnboundedReceiver<Message>,
    push: mpsc::UnboundedSender<Message>,
}

async fn server() -> Srv {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/x", l.local_addr().unwrap());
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
                    Some(Ok(m)) => { let _ = got_tx.send(m); }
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

fn lcfg(url: &str, vad: bool, caps: Option<Value>) -> ListenConfig {
    lcfg_at(url, vad, caps, 16000)
}

fn lcfg_at(url: &str, vad: bool, caps: Option<Value>, sample_rate: u32) -> ListenConfig {
    ListenConfig {
        url: url.parse().unwrap(),
        sample_rate,
        bidirectional: true,
        metadata: json!({}),
        max_buffer_ms: 2000,
        capabilities: caps,
        vad_params: vad.then(VadParams::default),
    }
}

/// 8 kHz audio paced at real time (20 ms per frame).
async fn feed(c: &Call, samples: Vec<i16>) {
    for f in samples.chunks(160) {
        c.pcm_in.send(f.to_vec()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn silence(ms: usize) -> Vec<i16> {
    vec![0; 8 * ms]
}

fn tone(ms: usize) -> Vec<i16> {
    (0..8 * ms)
        .map(|n| (8000.0 * (2.0 * std::f64::consts::PI * 440.0 * n as f64 / 8000.0).sin()) as i16)
        .collect()
}

/// Everything the server received until it has been quiet for `quiet`.
async fn drain(s: &mut Srv, quiet: Duration) -> Vec<Message> {
    let mut v = Vec::new();
    while let Ok(Some(m)) = tokio::time::timeout(quiet, s.got.recv()).await {
        v.push(m);
    }
    v
}

fn texts(msgs: &[Message]) -> Vec<Value> {
    msgs.iter()
        .filter_map(|m| match m {
            Message::Text(t) => serde_json::from_str(t.as_str()).ok(),
            _ => None,
        })
        .collect()
}

fn vad_events<'a>(t: &'a [Value], ty: &str) -> Vec<&'a Value> {
    t.iter()
        .filter(|v| v["event"] == "vad" && v["type"] == ty)
        .collect()
}

#[tokio::test]
async fn vad_stream_sends_events_and_one_utterance() {
    let mut srv = server().await;
    let c = call(Some(pool()));
    let caps = json!({"vad": true, "marks": true, "maxBufferMs": 2000});
    c.bridge
        .start_stream(lcfg(&srv.url, true, Some(caps)))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    feed(&c, silence(1000)).await;
    feed(&c, tone(1000)).await;
    feed(&c, silence(1000)).await;
    let msgs = drain(&mut srv, Duration::from_millis(700)).await;
    let t = texts(&msgs);
    assert_eq!(t[0]["capabilities"]["vad"], true);
    assert_eq!(vad_events(&t, "speechStart").len(), 1);
    assert!(!vad_events(&t, "speaking").is_empty());
    let ends = vad_events(&t, "speechEnd");
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0]["reason"], "silence");
    let binaries: Vec<usize> = msgs
        .iter()
        .filter_map(|m| match m {
            Message::Binary(b) => Some(b.len()),
            _ => None,
        })
        .collect();
    assert_eq!(
        binaries.len(),
        1,
        "only the utterance is binary: {binaries:?}"
    );
    assert_eq!(binaries[0] as u64, ends[0]["bytes"].as_u64().unwrap());
    assert!(!binaries.contains(&640));
    assert_eq!(counter(&c.metrics, "vad_utterances_total"), 1);
    assert_eq!(c.metrics.gauge_get("vad_streams_active"), 1);
    assert_eq!(counter(&c.metrics, "stream_frames_out_total"), 0);
}

/// At 8 kHz the detector takes the call's own frames: one clip at 16 bytes per ms.
#[tokio::test]
async fn vad_at_8khz_sends_one_8khz_utterance() {
    let mut srv = server().await;
    let c = call(Some(pool()));
    let caps = json!({"vad": true, "marks": true, "maxBufferMs": 2000});
    c.bridge
        .start_stream(lcfg_at(&srv.url, true, Some(caps), 8000))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    feed(&c, silence(1000)).await;
    feed(&c, tone(1000)).await;
    feed(&c, silence(1000)).await;
    let msgs = drain(&mut srv, Duration::from_millis(700)).await;
    let t = texts(&msgs);
    assert_eq!(t[0]["sampleRate"], 8000);
    assert_eq!(vad_events(&t, "speechStart").len(), 1);
    let ends = vad_events(&t, "speechEnd");
    assert_eq!(ends.len(), 1, "{t:?}");
    let bytes = ends[0]["bytes"].as_u64().unwrap();
    let dur = ends[0]["durationMs"].as_u64().unwrap();
    assert_eq!(bytes, dur * 16, "8000 Hz L16 is 16 bytes per ms");
    let binaries: Vec<usize> = msgs
        .iter()
        .filter_map(|m| match m {
            Message::Binary(b) => Some(b.len()),
            _ => None,
        })
        .collect();
    assert_eq!(binaries, vec![bytes as usize]);
    assert_eq!(counter(&c.metrics, "stream_frames_out_total"), 0);
}

#[tokio::test]
async fn vad_requested_without_pool_streams_continuously() {
    let mut srv = server().await;
    let c = call(None);
    let caps = json!({"vad": false, "marks": true, "maxBufferMs": 2000});
    c.bridge
        .start_stream(lcfg(&srv.url, false, Some(caps)))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    feed(&c, tone(400)).await;
    let msgs = drain(&mut srv, Duration::from_millis(400)).await;
    let t = texts(&msgs);
    assert_eq!(t[0]["capabilities"]["vad"], false);
    let n640 = msgs
        .iter()
        .filter(|m| matches!(m, Message::Binary(b) if b.len() == 640))
        .count();
    assert!(n640 >= 10, "continuous frames expected, got {n640}");
    assert_eq!(c.metrics.gauge_get("vad_streams_active"), 0);
}

#[tokio::test]
async fn no_vad_no_capabilities() {
    let mut srv = server().await;
    let c = call(Some(pool()));
    c.bridge
        .start_stream(lcfg(&srv.url, false, None))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    feed(&c, tone(200)).await;
    let msgs = drain(&mut srv, Duration::from_millis(300)).await;
    let t = texts(&msgs);
    assert!(t[0].get("capabilities").is_none());
    assert!(
        msgs.iter()
            .any(|m| matches!(m, Message::Binary(b) if b.len() == 640))
    );
}

#[tokio::test]
async fn vad_reset_and_disarm_from_app() {
    let mut srv = server().await;
    let c = call(Some(pool()));
    let caps = json!({"vad": true, "marks": true, "maxBufferMs": 2000});
    c.bridge
        .start_stream(lcfg(&srv.url, true, Some(caps)))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    feed(&c, silence(300)).await;
    srv.push
        .send(Message::text(r#"{"type":"vad","armed":false}"#))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    feed(&c, tone(1000)).await;
    feed(&c, silence(1000)).await;
    let t1 = texts(&drain(&mut srv, Duration::from_millis(500)).await);
    assert!(vad_events(&t1, "speechStart").is_empty(), "{t1:?}");
    assert!(vad_events(&t1, "speechEnd").is_empty());

    srv.push
        .send(Message::text(r#"{"type":"vad","armed":true,"reset":true}"#))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    feed(&c, silence(300)).await;
    feed(&c, tone(1000)).await;
    feed(&c, silence(1000)).await;
    let t2 = texts(&drain(&mut srv, Duration::from_millis(700)).await);
    assert_eq!(vad_events(&t2, "speechEnd").len(), 1, "{t2:?}");
}

#[tokio::test]
async fn max_buffer_ms_playout_holds_whole_prompt() {
    let mut srv = server().await;
    let c = call(None);
    let mut cfg = lcfg(
        &srv.url,
        false,
        Some(json!({"vad": false, "marks": true, "maxBufferMs": 60000})),
    );
    cfg.max_buffer_ms = 60000;
    c.bridge.start_stream(cfg).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    // 5 s of 16 kHz audio, pushed at once.
    let pcm: Vec<u8> = (0..80000usize)
        .flat_map(|n| {
            let s =
                (8000.0 * (2.0 * std::f64::consts::PI * 440.0 * n as f64 / 16000.0).sin()) as i16;
            s.to_le_bytes()
        })
        .collect();
    let t0 = Instant::now();
    for part in pcm.chunks(40000) {
        srv.push.send(Message::binary(part.to_vec())).unwrap();
    }
    srv.push
        .send(Message::text(r#"{"type":"mark","name":"p1"}"#))
        .unwrap();
    let played = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match srv.got.recv().await {
                Some(Message::Text(t)) => {
                    let v: Value = serde_json::from_str(t.as_str()).unwrap();
                    if v["event"] == "mark" {
                        return v;
                    }
                }
                Some(_) => {}
                None => panic!("closed"),
            }
        }
    })
    .await
    .expect("mark never came back");
    assert_eq!(played["name"], "p1");
    assert_eq!(played["state"], "played");
    assert!(
        t0.elapsed() >= Duration::from_millis(4700),
        "{:?}",
        t0.elapsed()
    );
    assert!(counter(&c.metrics, "rtp_packets_out_total") >= 245);
    assert_eq!(counter(&c.metrics, "playout_dropped_frames_total"), 0);
    assert_eq!(counter(&c.metrics, "stream_marks_total"), 1);
}

#[tokio::test]
async fn vad_stream_restart_with_chunk_in_flight() {
    let srv1 = server().await;
    let mut srv2 = server().await;
    let c = call(Some(pool()));
    let caps = json!({"vad": true, "marks": true, "maxBufferMs": 2000});
    c.bridge
        .start_stream(lcfg(&srv1.url, true, Some(caps.clone())))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    feed(&c, silence(300)).await;
    // Tone is under way (chunks in flight) when the stream is stopped and restarted.
    feed(&c, tone(400)).await;
    c.bridge.stop_stream().await;
    c.bridge
        .start_stream(lcfg(&srv2.url, true, Some(caps)))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(c.metrics.gauge_get("vad_streams_active"), 1);
    feed(&c, silence(300)).await;
    feed(&c, tone(1000)).await;
    feed(&c, silence(1000)).await;
    let t = texts(&drain(&mut srv2, Duration::from_millis(700)).await);
    assert_eq!(vad_events(&t, "speechStart").len(), 1, "{t:?}");
    assert_eq!(vad_events(&t, "speechEnd").len(), 1, "{t:?}");
    assert_eq!(c.metrics.gauge_get("vad_streams_active"), 1);
}
