//! media-engine: one process owns SIP + RTP per call (rvoip) and talks to the call app (jambonz-compatible protocol).

pub mod anchor;
pub mod anchor_headers;
pub mod bridge;
pub mod calls_api;
pub mod directory;
pub mod engine;
pub mod fork_token;
pub mod forks;
pub mod media_io;
pub mod outbound;
pub mod vad;
pub mod voip;
pub mod ws_fork;
