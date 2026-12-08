//! Speech detection for the listen stream: a pure state machine over Silero probabilities
//! (port of voice-jev's `TurnDetector`). No I/O and no model here.

mod detector;
mod params;
mod pool;
mod tract_model;

pub use detector::{Detector, EndReason, MAX_IN_FLIGHT, VadEvent, VadParams, VadUpdate};
pub use params::{merge_update, validate_params, validate_update};
pub use pool::{Model, ModelFactory, VadPool, VadSlot, VadStats};
pub use tract_model::load_tract;

/// Sample rate the detector works at.
pub const SAMPLE_RATE: u32 = 16000;
/// Samples per Silero step.
pub const CHUNK: usize = 512;
/// Milliseconds per chunk.
pub const CHUNK_MS: u32 = 32;
