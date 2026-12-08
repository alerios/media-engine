//! The engine's active calls, hosted and anchored, as the Calls API sees them.
//!
//! [`CallDirectory`] lists calls, finds one by call id and hangs one up. The engine's own
//! directory ([`crate::engine::Engine::directory`]) covers both kinds; [`AnchoredDirectory`] covers
//! the anchored calls of one [`Registry`].
//!
//! Call ids: a hosted call is addressed by the engine's call id (the INVITE's SIP Call-ID, sent
//! to the call app as `call_id`); an anchored call by leg B's SIP Call-ID, else its anchor id.

use crate::anchor::{AnchoredCallRef, Registry};
use crate::bridge::BoxFuture;
use std::time::SystemTime;

/// Hosted (answered by the engine for a call app) or anchored (B relayed to C).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallKind {
    Hosted,
    Anchored,
}

impl CallKind {
    pub fn as_str(self) -> &'static str {
        match self {
            CallKind::Hosted => "hosted",
            CallKind::Anchored => "anchored",
        }
    }
}

/// One leg of a call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegInfo {
    /// `A` (hosted), `B` or `C` (anchored).
    pub leg: &'static str,
    /// `caller` or `handler`.
    pub role: &'static str,
    /// Hosted: `setup` (being answered or dialed), `active` or `ended` (finished outbound call).
    /// Anchored: `setup`, `up` or `ended`.
    pub state: &'static str,
}

/// One active call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallInfo {
    pub call_id: String,
    pub kind: CallKind,
    /// Anchored calls only.
    pub anchor_id: Option<String>,
    pub since: SystemTime,
    pub legs: Vec<LegInfo>,
    /// `inbound` or `outbound`.
    pub direction: &'static str,
    /// Hosted calls: `dialing`, `answered`, `completed` or `failed` (the last two only for
    /// finished outbound calls, kept for a while). Anchored calls: `answered`.
    pub state: &'static str,
}

/// The engine's active calls.
pub trait CallDirectory: Send + Sync {
    fn list(&self) -> Vec<CallInfo>;
    fn get(&self, call_id: &str) -> Option<CallInfo>;
    /// End the call: BYE on every leg (sent in the background), forks closed with it. False
    /// when the call is unknown or already being ended.
    fn hang_up(&self, call_id: &str) -> BoxFuture<'_, bool>;
    /// The anchored call `call_id` (media forks attach to it); `None` for hosted or unknown
    /// calls and for calls being ended.
    fn anchored(&self, call_id: &str) -> Option<AnchoredCallRef> {
        let _ = call_id;
        None
    }
}

/// The call id of an anchored call: leg B's SIP Call-ID, else the anchor id.
pub fn anchored_call_id(c: &AnchoredCallRef) -> String {
    c.b_call_id.clone().unwrap_or_else(|| c.anchor_id.clone())
}

/// An anchored call as the directory shows it.
pub fn anchored_info(c: &AnchoredCallRef) -> CallInfo {
    let state = if c.is_ended() {
        "ended"
    } else if c.is_live() {
        "up"
    } else {
        "setup"
    };
    CallInfo {
        call_id: anchored_call_id(c),
        kind: CallKind::Anchored,
        anchor_id: Some(c.anchor_id.clone()),
        since: c.started_at(),
        legs: vec![
            LegInfo {
                leg: "B",
                role: "caller",
                state,
            },
            LegInfo {
                leg: "C",
                role: "handler",
                state,
            },
        ],
        direction: "inbound",
        state: "answered",
    }
}

/// The anchored calls of one registry.
#[derive(Clone)]
pub struct AnchoredDirectory(Registry);

impl AnchoredDirectory {
    pub fn new(registry: Registry) -> AnchoredDirectory {
        AnchoredDirectory(registry)
    }

    /// A call being ended (or over) is no longer shown, as for hosted calls.
    fn find(&self, call_id: &str) -> Option<AnchoredCallRef> {
        self.0
            .all()
            .into_iter()
            .find(|c| !c.is_ending() && anchored_call_id(c) == call_id)
    }
}

impl CallDirectory for AnchoredDirectory {
    fn list(&self) -> Vec<CallInfo> {
        let mut v: Vec<CallInfo> = self
            .0
            .all()
            .iter()
            .filter(|c| !c.is_ending())
            .map(anchored_info)
            .collect();
        v.sort_by(|a, b| a.since.cmp(&b.since).then(a.call_id.cmp(&b.call_id)));
        v
    }
    fn get(&self, call_id: &str) -> Option<CallInfo> {
        self.find(call_id).map(|c| anchored_info(&c))
    }
    fn anchored(&self, call_id: &str) -> Option<AnchoredCallRef> {
        self.find(call_id)
    }
    fn hang_up(&self, call_id: &str) -> BoxFuture<'_, bool> {
        let call_id = call_id.to_string();
        Box::pin(async move {
            // `end_once` only cancels a token: the relay tears both legs (and their forks)
            // down. Of concurrent hangups exactly one gets true.
            self.find(&call_id).is_some_and(|c| c.end_once())
        })
    }
}
