use std::time::Duration;

use echo_app::{Config, app};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

async fn start() -> std::net::SocketAddr {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let cfg = Config {
        public_host: "echo.test".into(),
        port: 8091,
    };
    tokio::spawn(async move { axum::serve(l, app(cfg)).await.unwrap() });
    addr
}

async fn connect(
    addr: std::net::SocketAddr,
    path: &str,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let (ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}{path}"))
        .await
        .unwrap();
    ws
}

async fn next_text(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) -> Value {
    loop {
        let m = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("timeout")
            .expect("closed")
            .unwrap();
        if let Message::Text(t) = m {
            return serde_json::from_str(t.as_str()).unwrap();
        }
    }
}

#[tokio::test]
async fn acks_listen_on_session_new() {
    let addr = start().await;
    let mut ws = connect(addr, "/app").await;
    ws.send(Message::text(
        json!({"type":"session:new","msgid":"m-1","call_sid":"c1","data":{}}).to_string(),
    ))
    .await
    .unwrap();
    let ack = next_text(&mut ws).await;
    assert_eq!(ack["type"], "ack");
    assert_eq!(ack["msgid"], "m-1");
    let data = ack["data"].as_array().unwrap();
    assert_eq!(data.len(), 1);
    let l = &data[0];
    assert_eq!(l["verb"], "listen");
    assert_eq!(l["url"], "ws://echo.test:8091/echo");
    assert_eq!(l["sampleRate"], 16000);
    assert_eq!(l["mixType"], "mono");
    assert_eq!(l["bidirectionalAudio"]["enabled"], true);
    assert_eq!(l["bidirectionalAudio"]["streaming"], true);
    assert_eq!(l["bidirectionalAudio"]["sampleRate"], 16000);
    assert_eq!(l["passDtmf"], true);
    assert_eq!(l["actionHook"], "echo");
}

#[tokio::test]
async fn verb_hook_acks_hangup() {
    let addr = start().await;
    let mut ws = connect(addr, "/app").await;
    ws.send(Message::text(
        json!({"type":"verb:hook","msgid":"m-2","hook":"echo","data":{}}).to_string(),
    ))
    .await
    .unwrap();
    let ack = next_text(&mut ws).await;
    assert_eq!(ack["type"], "ack");
    assert_eq!(ack["msgid"], "m-2");
    assert_eq!(ack["data"], json!([{"verb":"hangup"}]));
}

#[tokio::test]
async fn malformed_and_unknown_messages_ignored() {
    let addr = start().await;
    let mut ws = connect(addr, "/app").await;
    ws.send(Message::text("{not json")).await.unwrap();
    ws.send(Message::text(
        json!({"type":"call:status","call_sid":"c1"}).to_string(),
    ))
    .await
    .unwrap();
    ws.send(Message::text(
        json!({"type":"weird","msgid":"x"}).to_string(),
    ))
    .await
    .unwrap();
    ws.send(Message::text(
        json!({"type":"verb:hook","msgid":"m-3","data":{}}).to_string(),
    ))
    .await
    .unwrap();
    let ack = next_text(&mut ws).await;
    assert_eq!(ack["msgid"], "m-3");
}

#[tokio::test]
async fn subprotocol_is_echoed() {
    let addr = start().await;
    let mut req = format!("ws://{addr}/app").into_client_request().unwrap();
    req.headers_mut()
        .insert("Sec-WebSocket-Protocol", "ws.jambonz.org".parse().unwrap());
    let (_ws, resp) = tokio_tungstenite::connect_async(req).await.unwrap();
    assert_eq!(
        resp.headers().get("Sec-WebSocket-Protocol").unwrap(),
        "ws.jambonz.org"
    );
}

#[tokio::test]
async fn healthz_ok() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let addr = start().await;
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    s.write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut buf = String::new();
    s.read_to_string(&mut buf).await.unwrap();
    assert!(buf.starts_with("HTTP/1.1 200"), "{buf}");
}

#[tokio::test]
async fn echoes_binary_frames() {
    let addr = start().await;
    let mut ws = connect(addr, "/echo").await;
    ws.send(Message::text(json!({"callSid":"c1"}).to_string()))
        .await
        .unwrap();
    let frames: Vec<Vec<u8>> = (0..50u8).map(|i| vec![i; 640]).collect();
    for f in &frames {
        ws.send(Message::binary(f.clone())).await.unwrap();
    }
    for f in &frames {
        let m = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("timeout")
            .expect("closed")
            .unwrap();
        match m {
            Message::Binary(b) => assert_eq!(b.as_ref(), f.as_slice()),
            other => panic!("unexpected {other:?}"),
        }
    }
}

#[tokio::test]
async fn hash_digit_closes_1000() {
    let addr = start().await;
    let mut ws = connect(addr, "/echo").await;
    ws.send(Message::text("{}")).await.unwrap();
    ws.send(Message::binary(vec![7u8; 640])).await.unwrap();
    ws.send(Message::text(
        json!({"event":"dtmf","dtmf":"#","duration":100}).to_string(),
    ))
    .await
    .unwrap();
    let mut got_binary = false;
    loop {
        let m = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("timeout")
            .expect("stream ended without close frame")
            .unwrap();
        match m {
            Message::Binary(b) => {
                assert_eq!(b.len(), 640);
                got_binary = true;
            }
            Message::Close(Some(cf)) => {
                assert_eq!(cf.code, CloseCode::Normal);
                break;
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    assert!(got_binary, "echoed frame must be flushed before close");
}

#[tokio::test]
async fn other_digit_does_not_close() {
    let addr = start().await;
    let mut ws = connect(addr, "/echo").await;
    ws.send(Message::text(
        json!({"event":"dtmf","dtmf":"5","duration":100}).to_string(),
    ))
    .await
    .unwrap();
    ws.send(Message::binary(vec![1u8; 640])).await.unwrap();
    let m = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(m, Message::Binary(_)), "{m:?}");
}
