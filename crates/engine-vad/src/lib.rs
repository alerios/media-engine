//! Speech detection for the listen stream: a pure state machine over Silero probabilities
//! (port of voice-jev's `TurnDetector`). No I/O and no model here.

mod detector;
mod params;
mod pool;
mod rate;
mod tract_model;

pub use detector::{Detector, EndReason, MAX_IN_FLIGHT, VadEvent, VadParams, VadUpdate};
pub use params::{merge_update, validate_params, validate_update};
pub use pool::{Model, ModelFactory, VadPool, VadSlot, VadStats};
pub use rate::VadRate;
pub use tract_model::load_tract;

/// Milliseconds per Silero step, at either rate (256 samples at 8 kHz, 512 at 16 kHz).
pub const CHUNK_MS: u32 = 32;
