use engine_stream::listen::{ListenConfig, ListenStream, connect, connect_with_write_timeout};
use engine_vad::VadParams;
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

enum Cmd {
    Send(Message),
    Drop,
    Stall(std::sync::Arc<tokio::sync::Notify>),
}

struct Srv {
    url: url::Url,
    rx: mpsc::UnboundedReceiver<Message>,
    cmd: mpsc::UnboundedSender<Cmd>,
}

async fn server() -> Srv {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = url::Url::parse(&format!("ws://{}/tok?secret=abc", l.local_addr().unwrap())).unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    let (cmd, mut crx) = mpsc::unbounded_channel::<Cmd>();
    tokio::spawn(async move {
        let (s, _) = l.accept().await.unwrap();
        let ws = tokio_tungstenite::accept_async(s).await.unwrap();
        let (mut sink, mut st) = ws.split();
        loop {
            tokio::select! {
                m = st.next() => match m { Some(Ok(m)) => { let _ = tx.send(m); } _ => break },
                c = crx.recv() => match c {
                    Some(Cmd::Send(m)) => { if sink.send(m).await.is_err() { break; } }
                    Some(Cmd::Stall(g)) => g.notified().await,
                    Some(Cmd::Drop) | None => break, // drops the socket abruptly
                }
            }
        }
    });
    Srv { url, rx, cmd }
}

async fn client(s: &Srv) -> ListenStream {
    connect(ListenConfig {
        url: s.url.clone(),
        sample_rate: 16000,
        bidirectional: true,
        metadata: json!({"callSid":"CS1","from":"+1","to":"+2","callId":"c1","metadata":{"k":"v"}}),
        max_buffer_ms: 2000,
        capabilities: None,
        vad_params: None,
    })
    .await
    .unwrap()
}

async fn client_with(
    s: &Srv,
    bidirectional: bool,
    capabilities: Option<serde_json::Value>,
    vad_params: Option<VadParams>,
    max_buffer_ms: u32,
) -> ListenStream {
    connect(ListenConfig {
        url: s.url.clone(),
        sample_rate: 16000,
        bidirectional,
        metadata: json!({}),
        max_buffer_ms,
        capabilities,
        vad_params,
    })
    .await
    .unwrap()
}

async fn recv(s: &mut Srv) -> Message {
    tokio::time::timeout(Duration::from_secs(2), s.rx.recv())
        .await
        .unwrap()
        .unwrap()
}

fn bin(samples: &[i16]) -> Message {
    Message::Binary(
        samples
            .iter()
            .flat_map(|s| s.to_le_bytes())
            .collect::<Vec<u8>>()
            .into(),
    )
}

async fn wait_for(mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed() < Duration::from_secs(3), "timeout");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn first_frame_is_metadata_json() {
    let mut s = server().await;
    let _c = client(&s).await;
    let Message::Text(t) = recv(&mut s).await else {
        panic!("not text")
    };
    let v: serde_json::Value = serde_json::from_str(t.as_str()).unwrap();
    for k in ["callSid", "from", "to", "callId"] {
        assert!(v.get(k).is_some(), "{k}");
    }
    assert_eq!(v["sampleRate"], 16000);
    assert_eq!(v["metadata"]["k"], "v");
}

#[tokio::test]
async fn audio_frames_are_20ms_l16() {
    let mut s = server().await;
    let c = client(&s).await;
    recv(&mut s).await;
    c.send_audio(&[1i16; 320]);
    let Message::Binary(b) = recv(&mut s).await else {
        panic!("not binary")
    };
    assert_eq!(b.len(), 640);
    assert_eq!(&b[..2], &1i16.to_le_bytes());
}

#[tokio::test]
async fn dtmf_is_json_event() {
    let mut s = server().await;
    let c = client(&s).await;
    recv(&mut s).await;
    c.send_dtmf('5', 100);
    let Message::Text(t) = recv(&mut s).await else {
        panic!("not text")
    };
    let v: serde_json::Value = serde_json::from_str(t.as_str()).unwrap();
    assert_eq!(v, json!({"event":"dtmf","dtmf":"5","duration":100}));
}

#[tokio::test]
async fn playout_is_bounded_when_app_bursts() {
    let s = server().await;
    let c = client(&s).await;
    // 5 s at 16 kHz = 250 frames of 320 samples
    s.cmd.send(Cmd::Send(bin(&vec![7i16; 16000 * 5]))).unwrap();
    wait_for(|| c.dropped_frames() == 150).await;
    let mut n = 0;
    while c.next_playout().is_some() {
        n += 1;
    }
    assert_eq!(n, 100);
    assert_eq!(c.dropped_frames(), 150);
}

/// Lets the reader task process everything the server already sent.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(200)).await;
}

#[tokio::test]
async fn kill_audio_flushes_before_next_frame() {
    let s = server().await;
    let c = client(&s).await;
    s.cmd.send(Cmd::Send(bin(&vec![7i16; 16000]))).unwrap(); // 1 s = 50 frames of 7
    s.cmd
        .send(Cmd::Send(Message::text(r#"{"type":"killAudio"}"#)))
        .unwrap();
    settle().await;
    // Nothing was popped before the kill: without a flush this would return a 7 frame.
    assert_eq!(c.next_playout(), None);
    assert_eq!(c.kill_audio_frames(), 1, "the kill is counted once");
}

#[tokio::test]
async fn frames_after_kill_audio_survive() {
    let s = server().await;
    let c = client(&s).await;
    s.cmd.send(Cmd::Send(bin(&vec![7i16; 16000]))).unwrap();
    s.cmd
        .send(Cmd::Send(Message::text(r#"{"type":"killAudio"}"#)))
        .unwrap();
    s.cmd.send(Cmd::Send(bin(&vec![9i16; 640]))).unwrap(); // 2 frames of 9
    settle().await;
    let mut got = vec![];
    while let Some(f) = c.next_playout() {
        got.push(f);
    }
    assert_eq!(got.len(), 2, "only the post-kill frames may remain");
    assert!(
        got.iter()
            .all(|f| f.len() == 320 && f.iter().all(|&x| x == 9)),
        "a 7 frame survived the kill"
    );
}

#[tokio::test]
async fn dtmf_survives_a_stalled_app_and_audio_drops_are_counted_separately() {
    let mut s = server().await;
    let c = client(&s).await;
    recv(&mut s).await;
    let gate = std::sync::Arc::new(tokio::sync::Notify::new());
    s.cmd.send(Cmd::Stall(gate.clone())).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut n = 0;
    while c.send_dropped_frames() == 0 {
        c.send_audio(&[1i16; 320]);
        n += 1;
        assert!(n < 200_000, "audio queue never filled");
        if n % 64 == 0 {
            tokio::task::yield_now().await;
        }
    }
    assert!(c.send_dtmf('5', 100));
    gate.notify_one();
    let mut dtmf = 0;
    let end = Instant::now() + Duration::from_secs(3);
    let mut quiet_since = Instant::now();
    while Instant::now() < end && quiet_since.elapsed() < Duration::from_millis(300) {
        if let Ok(Some(m)) = tokio::time::timeout(Duration::from_millis(50), s.rx.recv()).await {
            quiet_since = Instant::now();
            if let Message::Text(t) = m {
                let v: serde_json::Value = serde_json::from_str(t.as_str()).unwrap();
                assert_eq!(v, json!({"event":"dtmf","dtmf":"5","duration":100}));
                dtmf += 1;
            }
        }
    }
    assert_eq!(dtmf, 1, "DTMF must arrive exactly once");
    assert!(c.send_dropped_frames() > 0);
}

#[tokio::test]
async fn dtmf_queue_is_bounded_drop_oldest() {
    let s = server().await;
    let c = client(&s).await;
    let gate = std::sync::Arc::new(tokio::sync::Notify::new());
    s.cmd.send(Cmd::Stall(gate)).unwrap();
    // Without yielding the writer cannot run, so the queue only fills.
    let results: Vec<bool> = (0..33).map(|_| c.send_dtmf('1', 50)).collect();
    assert!(results[..32].iter().all(|&b| b));
    assert!(!results[32]);
}

#[tokio::test]
async fn invalid_sample_rate_is_err_not_panic() {
    for rate in [0u32, 49, 8001] {
        let r = connect(ListenConfig {
            url: url::Url::parse("ws://127.0.0.1:1/x").unwrap(),
            sample_rate: rate,
            bidirectional: true,
            metadata: json!({}),
            max_buffer_ms: 2000,
            capabilities: None,
            vad_params: None,
        })
        .await;
        assert!(
            r.err().unwrap().to_string().contains("sample_rate"),
            "{rate}"
        );
    }
}

#[tokio::test]
async fn drop_sends_close_1000() {
    let mut s = server().await;
    let c = client(&s).await;
    recv(&mut s).await;
    drop(c);
    let Message::Close(Some(f)) = recv(&mut s).await else {
        panic!("expected close")
    };
    assert_eq!(u16::from(f.code), 1000);
}

#[tokio::test]
async fn app_audio_is_rechunked_into_exact_frames() {
    let s = server().await;
    let c = client(&s).await;
    s.cmd.send(Cmd::Send(bin(&[1i16; 100]))).unwrap();
    s.cmd.send(Cmd::Send(bin(&[2i16; 220]))).unwrap();
    wait_for(|| {
        c.next_playout()
            .is_some_and(|f| f.len() == 320 && f[99] == 1 && f[100] == 2)
    })
    .await;
    assert!(c.next_playout().is_none());
    // remainder carries: 100 more completes nothing, 220 more completes one frame
    s.cmd.send(Cmd::Send(bin(&[3i16; 100]))).unwrap();
    s.cmd.send(Cmd::Send(bin(&[3i16; 220]))).unwrap();
    wait_for(|| c.next_playout().is_some()).await;
}

#[tokio::test]
async fn odd_byte_binary_message_does_not_panic() {
    let s = server().await;
    let c = client(&s).await;
    let mut raw: Vec<u8> = (0..320).flat_map(|_| 5i16.to_le_bytes()).collect();
    raw.push(0xff);
    s.cmd.send(Cmd::Send(Message::Binary(raw.into()))).unwrap();
    wait_for(|| c.next_playout().is_some_and(|f| f.len() == 320)).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(100), c.closed())
            .await
            .is_err(),
        "reader must survive"
    );
}

#[tokio::test]
async fn close_reports_reason() {
    let s = server().await;
    let c = client(&s).await;
    s.cmd
        .send(Cmd::Send(Message::Close(Some(CloseFrame {
            code: CloseCode::Normal,
            reason: "bye".into(),
        }))))
        .unwrap();
    let info = tokio::time::timeout(Duration::from_secs(2), c.closed())
        .await
        .unwrap();
    assert_eq!(info.code, Some(1000));
    assert_eq!(info.reason, "bye");
    assert_eq!(c.closed().await, info);
}

#[tokio::test]
async fn abrupt_drop_closes_with_no_code() {
    let s = server().await;
    let c = client(&s).await;
    s.cmd.send(Cmd::Drop).unwrap();
    let info = tokio::time::timeout(Duration::from_secs(2), c.closed())
        .await
        .unwrap();
    assert_eq!(info.code, None);
    assert!(!info.reason.is_empty());
}

#[tokio::test]
async fn wss_is_rejected_clearly() {
    let r = connect(ListenConfig {
        url: url::Url::parse("wss://127.0.0.1:1/x").unwrap(),
        sample_rate: 16000,
        bidirectional: true,
        metadata: json!({}),
        max_buffer_ms: 2000,
        capabilities: None,
        vad_params: None,
    })
    .await;
    assert!(r.err().unwrap().to_string().contains("only ws://"));
}

#[tokio::test]
async fn connect_failure_is_err_without_leaking_url() {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    drop(l);
    let r = connect(ListenConfig {
        url: url::Url::parse(&format!("ws://127.0.0.1:{port}/p?token=SECRET")).unwrap(),
        sample_rate: 16000,
        bidirectional: true,
        metadata: json!({}),
        max_buffer_ms: 2000,
        capabilities: None,
        vad_params: None,
    })
    .await;
    let e = format!("{:#}", r.err().unwrap());
    assert!(!e.contains("SECRET"), "{e}");
}

#[tokio::test]
async fn peer_that_stops_reading_closes_the_stream_within_the_write_timeout() {
    let s = server().await;
    let c = connect_with_write_timeout(
        ListenConfig {
            url: s.url.clone(),
            sample_rate: 16000,
            bidirectional: true,
            metadata: json!({}),
            max_buffer_ms: 2000,
            capabilities: None,
            vad_params: None,
        },
        Duration::from_millis(300),
    )
    .await
    .unwrap();
    // The server stays connected but never reads again.
    s.cmd
        .send(Cmd::Stall(std::sync::Arc::new(tokio::sync::Notify::new())))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let big = vec![1i16; 512 * 1024]; // 1 MiB frames fill the socket buffers quickly
    let t = Instant::now();
    let closed = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            c.send_audio(&big);
            tokio::select! {
                info = c.closed() => return info,
                _ = tokio::time::sleep(Duration::from_millis(5)) => {}
            }
        }
    })
    .await
    .expect("stream never closed: the writer is pinned by a peer that stopped reading");
    assert!(closed.reason.contains("write timed out"), "{closed:?}");
    assert!(t.elapsed() < Duration::from_secs(10));
}

#[tokio::test]
async fn oversize_frame_from_the_app_closes_with_a_reason() {
    let s = server().await;
    let c = client(&s).await;
    s.cmd
        .send(Cmd::Send(bin(&vec![1i16; 700_000]))) // 1.4 MB > 1 MiB
        .unwrap();
    let info = tokio::time::timeout(Duration::from_secs(3), c.closed())
        .await
        .expect("oversize frame did not close the stream");
    assert!(info.reason.contains("connection error"), "{info:?}");
    assert_eq!(c.next_playout(), None, "nothing from the oversize frame");
}

fn text_json(m: &Message) -> serde_json::Value {
    let Message::Text(t) = m else {
        panic!("not text: {m:?}")
    };
    serde_json::from_str(t.as_str()).unwrap()
}

#[tokio::test]
async fn first_frame_has_capabilities_only_when_set() {
    let mut s = server().await;
    let _c = client(&s).await;
    let v = text_json(&recv(&mut s).await);
    assert!(v.get("capabilities").is_none());
    let mut s2 = server().await;
    let caps = json!({"vad": true, "marks": true, "maxBufferMs": 60000});
    let _c2 = client_with(&s2, true, Some(caps.clone()), None, 60000).await;
    let v = text_json(&recv(&mut s2).await);
    assert_eq!(v["capabilities"], caps);
}

fn send_text(s: &Srv, v: serde_json::Value) {
    s.cmd.send(Cmd::Send(Message::text(v.to_string()))).unwrap();
}

#[tokio::test]
async fn mark_round_trip_played() {
    let mut s = server().await;
    let c = client(&s).await;
    recv(&mut s).await;
    s.cmd.send(Cmd::Send(bin(&[1i16; 320]))).unwrap();
    send_text(&s, json!({"type":"mark","name":"p1"}));
    wait_for(|| c.marks_sent() == 1).await;
    assert!(c.next_playout().is_some());
    // The mark is reached on the following tick.
    assert!(c.next_playout().is_none());
    let v = text_json(&recv(&mut s).await);
    assert_eq!(v, json!({"event":"mark","name":"p1","state":"played"}));
    assert_eq!(c.control_invalid(), 0);
}

#[tokio::test]
async fn kill_clears_marks_then_new_mark_plays() {
    let mut s = server().await;
    let c = client(&s).await;
    recv(&mut s).await;
    s.cmd.send(Cmd::Send(bin(&[1i16; 1000]))).unwrap();
    send_text(&s, json!({"type":"mark","name":"a"}));
    send_text(&s, json!({"type":"mark","name":"b"}));
    send_text(&s, json!({"type":"killAudio"}));
    wait_for(|| c.kill_audio_frames() == 1).await;
    assert_eq!(
        text_json(&recv(&mut s).await),
        json!({"event":"mark","name":"a","state":"cleared"})
    );
    assert_eq!(
        text_json(&recv(&mut s).await),
        json!({"event":"mark","name":"b","state":"cleared"})
    );
    send_text(&s, json!({"type":"mark","name":"c"}));
    wait_for(|| c.marks_sent() == 3).await;
    assert!(c.next_playout().is_none());
    assert_eq!(
        text_json(&recv(&mut s).await),
        json!({"event":"mark","name":"c","state":"played"})
    );
}

#[tokio::test]
async fn vad_control_parsed_and_forwarded() {
    let s = server().await;
    let mut c = client_with(&s, true, None, Some(VadParams::default()), 2000).await;
    send_text(
        &s,
        json!({"type":"vad","armed":false,"reset":true,"endSilenceMs":300,"trailingMs":300,"maxUtteranceMs":5000}),
    );
    let u = tokio::time::timeout(Duration::from_secs(2), c.vad_updates().recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(u.armed, Some(false));
    assert!(u.reset);
    assert_eq!(
        (u.end_silence_ms, u.trailing_ms, u.max_utterance_ms),
        (Some(300), Some(300), Some(5000))
    );
    // Validated against the merged state: trailing 300 is in force, so endSilenceMs 100 alone is invalid.
    send_text(&s, json!({"type":"vad","endSilenceMs":100}));
    send_text(&s, json!({"type":"vad","endSilenceMs":600}));
    let u = tokio::time::timeout(Duration::from_secs(2), c.vad_updates().recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(u.end_silence_ms, Some(600), "the invalid one was dropped");
    assert_eq!(c.control_invalid(), 1);
}

#[tokio::test]
async fn vad_control_ignored_when_vad_off() {
    let s = server().await;
    let mut c = client(&s).await;
    send_text(&s, json!({"type":"vad","armed":false}));
    settle().await;
    assert!(c.vad_updates().try_recv().is_err());
}

#[tokio::test]
async fn invalid_control_counted() {
    let s = server().await;
    let mut c = client_with(&s, true, None, Some(VadParams::default()), 2000).await;
    send_text(&s, json!({"type":"mark"}));
    send_text(&s, json!({"type":"mark","name":""}));
    send_text(&s, json!({"type":"mark","name":"x".repeat(65)}));
    send_text(&s, json!({"type":"mark","name":7}));
    send_text(&s, json!({"type":"vad","endSilenceMs":"soon"}));
    send_text(&s, json!({"type":"vad","maxUtteranceMs":1}));
    send_text(&s, json!({"type":"nope"}));
    s.cmd.send(Cmd::Send(Message::text("not json"))).unwrap();
    wait_for(|| c.control_invalid() == 8).await;
    assert_eq!(c.marks_sent(), 0);
    assert!(c.vad_updates().try_recv().is_err());
    // A 64 char name is fine.
    send_text(&s, json!({"type":"mark","name":"x".repeat(64)}));
    wait_for(|| c.marks_sent() == 1).await;
    // Marks need bidirectional audio.
    let s2 = server().await;
    let c2 = client_with(&s2, false, None, None, 2000).await;
    send_text(&s2, json!({"type":"mark","name":"m"}));
    wait_for(|| c2.control_invalid() == 1).await;
    assert_eq!(c2.marks_sent(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn utterance_event_then_binary_adjacent() {
    let mut s = server().await;
    let c = client(&s).await;
    recv(&mut s).await;
    let pcm: Vec<i16> = (0..4000).map(|i| (i % 100) as i16 + 1000).collect();
    c.send_dtmf('1', 10);
    c.send_audio(&[1i16; 320]);
    c.send_event(json!({"event":"vad","type":"speechStart","ms":5}));
    c.send_audio(&[2i16; 320]);
    c.send_utterance(
        json!({"event":"vad","type":"speechEnd","reason":"silence","ms":9,"durationMs":250,"bytes":8000}),
        &pcm,
    );
    for i in 0..50 {
        c.send_audio(&[3i16; 320]);
        if i == 10 {
            c.send_dtmf('2', 10);
        }
    }
    let mut msgs = vec![];
    while msgs.len() < 56 {
        msgs.push(recv(&mut s).await);
    }
    let idx = msgs
        .iter()
        .position(|m| matches!(m, Message::Text(t) if t.contains("speechEnd")))
        .expect("speechEnd");
    let Message::Binary(b) = &msgs[idx + 1] else {
        panic!("not binary after speechEnd")
    };
    assert_eq!(b.len(), 8000);
    assert_eq!(&b[..2], &1000i16.to_le_bytes());
    // Events keep their order and run ahead of audio.
    // The first DTMF was queued before the first audio frame and wins on priority.
    let dtmf1 = msgs
        .iter()
        .position(|m| matches!(m, Message::Text(t) if t.contains("\"dtmf\":\"1\"")))
        .expect("dtmf 1");
    let first_audio = msgs
        .iter()
        .position(|m| matches!(m, Message::Binary(b) if b.len() == 640))
        .expect("audio");
    assert!(dtmf1 < first_audio);
    let start = msgs
        .iter()
        .position(|m| matches!(m, Message::Text(t) if t.contains("speechStart")))
        .unwrap();
    assert!(start < idx);
}

#[tokio::test]
async fn event_queue_full_closes_stream() {
    let s = server().await;
    let c = client(&s).await;
    // current_thread runtime: the writer cannot run during this loop, so the queue fills.
    for i in 0..65 {
        c.send_event(json!({"event":"vad","type":"speaking","ms":i}));
    }
    let info = tokio::time::timeout(Duration::from_secs(3), c.closed())
        .await
        .unwrap();
    assert_eq!(
        info.reason,
        "event queue overflow: the application stopped reading"
    );
    assert_eq!(c.event_overflows(), 1);
}

#[tokio::test]
async fn mark_cap_rejects_33rd_outstanding() {
    let s = server().await;
    let c = client(&s).await;
    for i in 0..33 {
        send_text(&s, json!({"type":"mark","name":format!("m{i}")}));
    }
    wait_for(|| c.marks_sent() == 32 && c.control_invalid() == 1).await;
    assert!(c.next_playout().is_none()); // all 32 reached
    send_text(&s, json!({"type":"mark","name":"again"}));
    wait_for(|| c.marks_sent() == 33).await;
    assert_eq!(c.control_invalid(), 1);
}

#[tokio::test]
async fn kill_with_32_marks_keeps_stream_open() {
    let mut s = server().await;
    let c = client(&s).await;
    recv(&mut s).await;
    for i in 0..32 {
        send_text(&s, json!({"type":"mark","name":format!("m{i}")}));
    }
    send_text(&s, json!({"type":"killAudio"}));
    wait_for(|| c.kill_audio_frames() == 1).await;
    for i in 0..32 {
        let v = text_json(&recv(&mut s).await);
        assert_eq!(
            v,
            json!({"event":"mark","name":format!("m{i}"),"state":"cleared"})
        );
    }
    assert_eq!(c.event_overflows(), 0);
}

#[tokio::test]
async fn dropped_stream_stops_draining_queued_events() {
    let mut s = server().await;
    let c = client(&s).await;
    recv(&mut s).await;
    // current_thread runtime: the writer cannot run during this loop, so 60 events queue up.
    for i in 0..60 {
        c.send_event(json!({"event":"vad","type":"speaking","ms":i}));
    }
    drop(c);
    let mut events = 0;
    loop {
        match recv(&mut s).await {
            Message::Text(_) => events += 1,
            Message::Close(Some(f)) => {
                assert_eq!(u16::from(f.code), 1000);
                break;
            }
            m => panic!("unexpected {m:?}"),
        }
    }
    assert_eq!(events, 0, "events sent after the stream was dropped");
}
