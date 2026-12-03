//! The call-app WebSocket (jambonz-compatible): envelope `{type, msgid, call_sid, hook?, data}`.
//!
//! One task owns the socket. `request` waits for the `ack` with the same `msgid`;
//! `command: redirect` messages arrive on [`AppSocket::commands`]; malformed or
//! oversized-by-protocol messages are logged and ignored.

use crate::actions::{Action, parse_actions};
use crate::routes::redact;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_util::sync::CancellationToken;

/// Subprotocol jambonz-compatible call apps accept; we offer it but never require it.
pub const SUBPROTOCOL: &str = "ws.jambonz.org";
/// Messages larger than this end the connection (tungstenite enforces it).
pub const MAX_MESSAGE_BYTES: usize = 1 << 20;
/// Default wait for an `ack`.
pub const ACK_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("application did not acknowledge in time")]
    Timeout,
    #[error("application socket closed")]
    Closed,
    #[error("cannot connect to the application: {0}")]
    Connect(String),
}

type Pending = Arc<Mutex<HashMap<String, oneshot::Sender<Value>>>>;

pub struct AppSocket {
    call_sid: String,
    out: mpsc::UnboundedSender<String>,
    pending: Pending,
    cmds: Mutex<Option<mpsc::Receiver<Vec<Action>>>>,
    closed: CancellationToken,
    shutdown: CancellationToken,
    task: Mutex<Option<JoinHandle<()>>>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect(
    url: &str,
    with_protocol: bool,
) -> Result<Ws, tokio_tungstenite::tungstenite::Error> {
    let mut req = url.into_client_request()?;
    if with_protocol {
        req.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            tokio_tungstenite::tungstenite::http::HeaderValue::from_static(SUBPROTOCOL),
        );
    }
    let cfg = WebSocketConfig::default().max_message_size(Some(MAX_MESSAGE_BYTES));
    let (ws, _) = tokio_tungstenite::connect_async_with_config(req, Some(cfg), false).await?;
    Ok(ws)
}

struct PendingGuard {
    pending: Pending,
    id: String,
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        lock(&self.pending).remove(&self.id);
    }
}

impl AppSocket {
    /// Connect to `url` (ws:// only). Offers the `ws.jambonz.org` subprotocol and falls
    /// back to none if the server's reply does not satisfy the handshake with it.
    pub async fn open(url: &str, call_sid: &str) -> Result<AppSocket, AppError> {
        if !url.starts_with("ws://") {
            return Err(AppError::Connect(
                "only ws:// application urls are supported".into(),
            ));
        }
        let ws = match connect(url, true).await {
            Ok(ws) => ws,
            Err(tokio_tungstenite::tungstenite::Error::Protocol(_)) => connect(url, false)
                .await
                .map_err(|e| AppError::Connect(e.to_string()))?,
            Err(e) => {
                tracing::warn!(app = %redact(url), error = %e, "application connect failed");
                return Err(AppError::Connect(e.to_string()));
            }
        };
        let (out, out_rx) = mpsc::unbounded_channel();
        let (cmd_tx, cmd_rx) = mpsc::channel(8);
        let pending: Pending = Arc::default();
        let closed = CancellationToken::new();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(io_task(
            ws,
            out_rx,
            pending.clone(),
            cmd_tx,
            out.clone(),
            call_sid.to_string(),
            closed.clone(),
            shutdown.clone(),
        ));
        Ok(AppSocket {
            call_sid: call_sid.to_string(),
            out,
            pending,
            cmds: Mutex::new(Some(cmd_rx)),
            closed,
            shutdown,
            task: Mutex::new(Some(task)),
        })
    }

    fn envelope(&self, type_: &str, msgid: &str, hook: Option<&str>, data: Value) -> String {
        let mut m = json!({"type": type_, "msgid": msgid, "call_sid": self.call_sid, "data": data});
        if let Some(h) = hook {
            m["hook"] = json!(h);
        }
        m.to_string()
    }

    /// Send `type_` and wait up to [`ACK_TIMEOUT`] for the matching `ack`.
    pub async fn request(
        &self,
        type_: &str,
        hook: Option<&str>,
        data: Value,
    ) -> Result<Vec<Action>, AppError> {
        self.request_with(type_, hook, data, ACK_TIMEOUT).await
    }

    pub async fn request_with(
        &self,
        type_: &str,
        hook: Option<&str>,
        data: Value,
        timeout: Duration,
    ) -> Result<Vec<Action>, AppError> {
        if self.closed.is_cancelled() {
            return Err(AppError::Closed);
        }
        let msgid = uuid::Uuid::new_v4().to_string();
        let (tx, rx) = oneshot::channel();
        lock(&self.pending).insert(msgid.clone(), tx);
        // Removes the entry on every exit, including when this future is dropped.
        let _guard = PendingGuard {
            pending: self.pending.clone(),
            id: msgid.clone(),
        };
        // io_task cancels `closed` before clearing `pending`: checking after the insert
        // means either we see it closed here or the clear drops our sender.
        if self.closed.is_cancelled() {
            return Err(AppError::Closed);
        }
        if self
            .out
            .send(self.envelope(type_, &msgid, hook, data))
            .is_err()
        {
            return Err(AppError::Closed);
        }
        let res = tokio::time::timeout(timeout, rx).await;
        match res {
            Err(_) => Err(AppError::Timeout),
            Ok(Err(_)) => Err(AppError::Closed),
            Ok(Ok(ack)) => Ok(ack.get("data").map(parse_actions).unwrap_or_default()),
        }
    }

    /// Fire-and-forget message (`call:status`, and the wire message `jambonz:error`). Errors are ignored.
    pub fn notify(&self, type_: &str, data: Value) {
        let msgid = uuid::Uuid::new_v4().to_string();
        let _ = self.out.send(self.envelope(type_, &msgid, None, data));
    }

    /// Redirect commands. Can be taken once; later calls return a closed receiver.
    pub fn commands(&self) -> mpsc::Receiver<Vec<Action>> {
        lock(&self.cmds)
            .take()
            .unwrap_or_else(|| mpsc::channel(1).1)
    }

    /// Resolves when the connection is gone (peer closed, error, or [`close`](Self::close)).
    pub async fn closed(&self) {
        self.closed.cancelled().await
    }

    pub fn is_closed(&self) -> bool {
        self.closed.is_cancelled()
    }

    /// Flush queued messages, send a close frame and wait for the socket task to end.
    pub async fn close(&self) {
        self.shutdown.cancel();
        let task = lock(&self.task).take();
        if let Some(mut t) = task
            && tokio::time::timeout(Duration::from_secs(2), &mut t)
                .await
                .is_err()
        {
            t.abort();
        }
        self.closed.cancel();
    }
}

impl Drop for AppSocket {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

#[allow(clippy::too_many_arguments)]
async fn io_task(
    mut ws: Ws,
    mut out_rx: mpsc::UnboundedReceiver<String>,
    pending: Pending,
    cmd_tx: mpsc::Sender<Vec<Action>>,
    out: mpsc::UnboundedSender<String>,
    call_sid: String,
    closed: CancellationToken,
    shutdown: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                while let Ok(m) = out_rx.try_recv() {
                    if ws.send(Message::text(m)).await.is_err() { break; }
                }
                let _ = ws.close(None).await;
                break;
            }
            Some(m) = out_rx.recv() => {
                if ws.send(Message::text(m)).await.is_err() { break; }
            }
            msg = ws.next() => match msg {
                Some(Ok(Message::Text(t))) => handle_text(t.as_str(), &pending, &cmd_tx, &out, &call_sid),
                Some(Ok(Message::Close(_))) | None => break,
                Some(Ok(_)) => {}
                Some(Err(e)) => {
                    tracing::debug!(error = %e, "application socket error");
                    break;
                }
            }
        }
    }
    closed.cancel();
    lock(&pending).clear(); // wakes any request() with Closed
}

fn handle_text(
    text: &str,
    pending: &Pending,
    cmd_tx: &mpsc::Sender<Vec<Action>>,
    out: &mpsc::UnboundedSender<String>,
    call_sid: &str,
) {
    let msg: Value = match serde_json::from_str(text) {
        Ok(v @ Value::Object(_)) => v,
        _ => {
            tracing::warn!("application message ignored: not a JSON object");
            return;
        }
    };
    let error = |what: &str| {
        let m = json!({"type":"jambonz:error","msgid":uuid::Uuid::new_v4().to_string(),
            "call_sid":call_sid,"data":{"message":what}});
        let _ = out.send(m.to_string());
    };
    match msg.get("type").and_then(Value::as_str) {
        Some("ack") => {
            let id = msg.get("msgid").and_then(Value::as_str).unwrap_or("");
            if let Some(tx) = lock(pending).remove(id) {
                let _ = tx.send(msg);
            } else {
                tracing::debug!("ack without a waiting request ignored");
            }
        }
        Some("command") => {
            let cmd = msg.get("command").and_then(Value::as_str);
            match (cmd, msg.get("data")) {
                (Some("redirect"), Some(d @ Value::Array(_))) => {
                    if cmd_tx.try_send(parse_actions(d)).is_err() {
                        tracing::warn!("redirect command dropped: queue full or call ended");
                    }
                }
                _ => error("unsupported command or data (only redirect with an actions array)"),
            }
        }
        Some(other) => {
            tracing::debug!(r#type = %other.chars().take(40).collect::<String>(), "application message type ignored")
        }
        None => tracing::warn!("application message ignored: no type"),
    }
}
