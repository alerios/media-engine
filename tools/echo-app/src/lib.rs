//! echo-app: a tiny jambonz-style application plus a media-socket echo, used by CI to
//! exercise the engine without voice-jev. Payloads are never logged.

use std::time::Duration;

use axum::Router;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::response::Response;
use axum::routing::get;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};

/// Largest websocket message accepted on either socket.
pub const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
const SUBPROTOCOL: &str = "ws.jambonz.org";

#[derive(Debug, Clone)]
pub struct Config {
    /// Host the engine should use to reach `/echo` (goes into the listen url).
    pub public_host: String,
    /// Port advertised in the listen url.
    pub port: u16,
}

impl Config {
    /// `ECHO_PUBLIC_HOST` (default 127.0.0.1) and `ECHO_PORT` (default 8091).
    pub fn from_env() -> Self {
        Self {
            public_host: std::env::var("ECHO_PUBLIC_HOST").unwrap_or_else(|_| "127.0.0.1".into()),
            port: std::env::var("ECHO_PORT")
                .ok()
                .and_then(|p| p.parse().ok())
                .unwrap_or(8091),
        }
    }
}

/// What the app and echo sockets observed; lets a test assert on them. Payloads (audio) are not
/// forwarded.
#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    /// `data` of a `call:status` message.
    Status(Value),
    /// `data` of a `session:new` message (the call's direction, SIP info, ...).
    SessionNew(Value),
    /// A DTMF text frame on the media socket (the digit).
    Dtmf(String),
}

pub type Events = tokio::sync::mpsc::UnboundedSender<Event>;

pub fn app(config: Config) -> Router {
    app_with_events(config, None)
}

pub fn app_with_events(config: Config, events: Option<Events>) -> Router {
    let ev_app = events.clone();
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route(
            "/app",
            get(move |ws: WebSocketUpgrade| {
                let cfg = config.clone();
                let ev = ev_app.clone();
                async move { upgrade(ws, move |s| app_socket(s, cfg, ev)) }
            }),
        )
        .route(
            "/echo",
            get(move |ws: WebSocketUpgrade| {
                let ev = events.clone();
                async move { upgrade(ws, move |s| echo_socket(s, ev)) }
            }),
        )
}

fn upgrade<F, Fut>(ws: WebSocketUpgrade, f: F) -> Response
where
    F: FnOnce(WebSocket) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    ws.protocols([SUBPROTOCOL])
        .max_message_size(MAX_MESSAGE_BYTES)
        .max_frame_size(MAX_MESSAGE_BYTES)
        .on_upgrade(f)
}

fn listen_action(cfg: &Config) -> Value {
    json!({
        "verb": "listen",
        "url": format!("ws://{}:{}/echo", cfg.public_host, cfg.port),
        "sampleRate": 16000,
        "mixType": "mono",
        "bidirectionalAudio": {"enabled": true, "streaming": true, "sampleRate": 16000},
        "passDtmf": true,
        "actionHook": "echo",
    })
}

async fn app_socket(mut socket: WebSocket, cfg: Config, events: Option<Events>) {
    while let Some(Ok(msg)) = socket.recv().await {
        let Message::Text(text) = msg else { continue };
        let Ok(v) = serde_json::from_str::<Value>(text.as_str()) else {
            tracing::debug!("ignoring malformed app message");
            continue;
        };
        let msgid = v.get("msgid").cloned().unwrap_or(Value::Null);
        let data = match v.get("type").and_then(Value::as_str) {
            Some("session:new") => {
                // Header NAMES only (never values): lets the e2e check which headers the engine
                // passes to a hosted app.
                let names: Vec<&str> = v["data"]["sip"]["headers"]
                    .as_object()
                    .map(|h| h.keys().map(String::as_str).collect())
                    .unwrap_or_default();
                tracing::info!(header_names = %names.join(","), "session:new");
                if let Some(ev) = &events {
                    let _ = ev.send(Event::SessionNew(
                        v.get("data").cloned().unwrap_or(Value::Null),
                    ));
                }
                json!([listen_action(&cfg)])
            }
            Some("verb:hook") => json!([{"verb": "hangup"}]),
            Some("call:status") => {
                let call_sid = v.get("call_sid").and_then(Value::as_str).unwrap_or("");
                tracing::info!(call_sid, "call:status");
                if let Some(ev) = &events {
                    let _ = ev.send(Event::Status(v.get("data").cloned().unwrap_or(Value::Null)));
                }
                continue;
            }
            _ => continue,
        };
        let ack = json!({"type": "ack", "msgid": msgid, "data": data});
        if socket.send(Message::text(ack.to_string())).await.is_err() {
            break;
        }
    }
}

fn dtmf_digit(text: &str) -> Option<String> {
    let v = serde_json::from_str::<Value>(text).ok()?;
    if v.get("event").and_then(Value::as_str) != Some("dtmf") {
        return None;
    }
    v.get("dtmf").and_then(Value::as_str).map(str::to_owned)
}

async fn echo_socket(socket: WebSocket, events: Option<Events>) {
    let (mut tx, mut rx) = socket.split();
    while let Some(Ok(msg)) = rx.next().await {
        match msg {
            Message::Binary(b) => {
                if tx.send(Message::Binary(b)).await.is_err() {
                    return;
                }
            }
            Message::Text(t) => {
                let Some(digit) = dtmf_digit(t.as_str()) else {
                    continue;
                };
                if let Some(ev) = &events {
                    let _ = ev.send(Event::Dtmf(digit.clone()));
                }
                if digit == "#" {
                    tracing::info!("dtmf # received, closing");
                    let close = Message::Close(Some(CloseFrame {
                        code: 1000,
                        reason: "".into(),
                    }));
                    if tx.send(close).await.is_ok() {
                        // let the peer's close reply arrive so the handshake completes cleanly
                        let _ = tokio::time::timeout(Duration::from_secs(2), async {
                            while let Some(Ok(m)) = rx.next().await {
                                if matches!(m, Message::Close(_)) {
                                    break;
                                }
                            }
                        })
                        .await;
                    }
                    return;
                }
            }
            _ => {}
        }
    }
}
