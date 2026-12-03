//! Production adapter: wraps rvoip's [`CallMedia`] as the bridge's [`CallMediaIo`].

use crate::anchor::ReinviteSignal;
use crate::bridge::{AudioIn, AudioOut, BoxFuture, CallMediaIo};
use crate::voip::{CallMedia, MediaEvent};
use engine_calls::service::EndReason;
use rvoip_sip::{AudioFrame, AudioReceiver, AudioSender, SessionHandle};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use tokio::sync::{mpsc, oneshot};

struct RvoipIn(AudioReceiver);

impl AudioIn for RvoipIn {
    fn recv(&mut self) -> BoxFuture<'_, Option<Vec<i16>>> {
        Box::pin(async move { self.0.recv().await.map(|f| f.samples) })
    }
}

struct RvoipOut {
    tx: AudioSender,
    ts: u32,
}

impl AudioOut for RvoipOut {
    fn try_send(&mut self, pcm: Vec<i16>) -> bool {
        let n = pcm.len() as u32;
        let frame = AudioFrame::new(pcm, 8000, 1, self.ts);
        self.ts = self.ts.wrapping_add(n);
        self.tx
            .try_send_generation(self.tx.current_generation(), frame)
            .is_ok()
    }
}

/// A send-only sink over an rvoip `AudioSender` (8 kHz mono 20 ms frames; full queue = dropped).
pub fn audio_out(tx: AudioSender) -> Box<dyn AudioOut> {
    Box::new(RvoipOut { tx, ts: 0 })
}

/// What remains of a call once its audio and DTMF are handed to the bridge.
pub struct CallParts {
    pub io: CallMediaIo,
    pub handle: SessionHandle,
    /// Fires when the call ended: `Timeout` when rvoip released it because RTP stopped,
    /// `RemoteBye` otherwise (BYE, failure, event stream closed).
    pub ended: oneshot::Receiver<EndReason>,
    /// True while the peer holds the call (see [`CallMedia::remote_hold`]).
    pub remote_hold: Arc<AtomicBool>,
    /// Re-INVITEs the peer sent (see `Router::reinvite` in `voip.rs`).
    pub reinvites: mpsc::Receiver<ReinviteSignal>,
}

/// Split an accepted call. rvoip reports no DTMF duration, so digits carry 0 ms.
pub fn into_parts(mut call: CallMedia) -> CallParts {
    let remote_hold = call.remote_hold();
    let reinvites = std::mem::replace(&mut call.reinvites, mpsc::channel(1).1);
    let mut events = call.events();
    let (dtmf_tx, dtmf_rx) = mpsc::channel(32);
    let (end_tx, end_rx) = oneshot::channel();
    tokio::spawn(async move {
        let mut why = EndReason::RemoteBye;
        while let Some(e) = events.recv().await {
            match e {
                MediaEvent::Dtmf(d) => {
                    if dtmf_tx.try_send((d, 0)).is_err() {
                        tracing::warn!("dtmf queue full, digit dropped");
                    }
                }
                MediaEvent::Ended { rtp_timeout } => {
                    if rtp_timeout {
                        why = EndReason::Timeout;
                    }
                    break;
                }
            }
        }
        let _ = end_tx.send(why);
    });
    CallParts {
        io: CallMediaIo {
            audio_in: Box::new(RvoipIn(call.audio_rx)),
            audio_out: Box::new(RvoipOut {
                tx: call.audio_tx,
                ts: 0,
            }),
            dtmf: dtmf_rx,
        },
        handle: call.handle,
        ended: end_rx,
        remote_hold,
        reinvites,
    }
}
