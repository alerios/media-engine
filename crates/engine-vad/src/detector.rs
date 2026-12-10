use std::collections::VecDeque;

use crate::{CHUNK_MS, VadRate};

/// Chunks waiting (not in flight) beyond this many get probability 0 in `skip_backlog` (about 1 s).
const BACKLOG_KEEP: usize = 31;
/// Chunks of one call handed to the model at once. More than one lets a call pay back lost
/// ticks (an RTP burst after a gap, a late resubmit): the pool runs them in order within a tick.
pub const MAX_IN_FLIGHT: usize = 8;

#[derive(Clone, Debug, PartialEq)]
pub struct VadParams {
    pub threshold: f32,
    pub start_ms: u32,
    pub end_silence_ms: u32,
    pub pre_roll_ms: u32,
    pub max_utterance_ms: u32,
    pub trailing_ms: u32,
    pub progress_ms: u32,
}

impl Default for VadParams {
    fn default() -> Self {
        Self {
            threshold: 0.5,
            start_ms: 200,
            end_silence_ms: 600,
            pre_roll_ms: 300,
            max_utterance_ms: 12000,
            trailing_ms: 600,
            progress_ms: 96,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct VadUpdate {
    pub armed: Option<bool>,
    pub reset: bool,
    pub end_silence_ms: Option<u32>,
    pub max_utterance_ms: Option<u32>,
    pub trailing_ms: Option<u32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndReason {
    Silence,
    Max,
}

impl EndReason {
    pub fn as_str(self) -> &'static str {
        match self {
            EndReason::Silence => "silence",
            EndReason::Max => "max",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum VadEvent {
    SpeechStart {
        ms: u64,
    },
    Speaking {
        ms: u64,
    },
    SpeechEnd {
        reason: EndReason,
        ms: u64,
        duration_ms: u64,
        audio: Vec<i16>,
    },
}

#[derive(Clone, Copy, PartialEq)]
enum Stage {
    Waiting,
    InFlight,
    Done(f32),
}

struct Chunk {
    samples: Vec<i16>,
    stage: Stage,
}

pub struct Detector {
    params: VadParams,
    rate: VadRate,
    armed: bool,
    generation: u64,
    leftover: Vec<i16>,
    /// FIFO; chunks go in flight oldest first, so results (which come back in submission order)
    /// always belong to the oldest in-flight chunk.
    queue: VecDeque<Chunk>,
    in_flight: usize,
    /// Pre-roll: the last `ring_len()` samples, always full (zeros at the start).
    ring: VecDeque<i16>,
    t_ms: u64,
    in_speech: bool,
    voiced_run: u64,
    silence_run: u64,
    speech_ms: u64,
    last_speaking: u64,
    utterance: Vec<i16>,
}

impl Detector {
    pub fn new(params: VadParams, rate: VadRate) -> Self {
        let mut d = Self {
            params,
            rate,
            armed: true,
            generation: 0,
            leftover: Vec::new(),
            queue: VecDeque::new(),
            in_flight: 0,
            ring: VecDeque::new(),
            t_ms: 0,
            in_speech: false,
            voiced_run: 0,
            silence_run: 0,
            speech_ms: 0,
            last_speaking: 0,
            utterance: Vec::new(),
        };
        d.clear_state();
        d
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn armed(&self) -> bool {
        self.armed
    }

    pub fn params(&self) -> &VadParams {
        &self.params
    }

    pub fn rate(&self) -> VadRate {
        self.rate
    }

    fn ring_len(&self) -> usize {
        self.params.pre_roll_ms as usize * self.rate.samples_per_ms()
    }

    /// Chunks queued (waiting, in flight, or answered but behind an unanswered one).
    pub fn backlog(&self) -> usize {
        self.queue.len()
    }

    fn clear_state(&mut self) {
        self.leftover.clear();
        self.queue.clear();
        self.in_flight = 0;
        let n = self.ring_len();
        self.ring.clear();
        self.ring.reserve(n + self.rate.chunk());
        self.ring.resize(n, 0);
        self.t_ms = 0;
        self.drop_utterance();
    }

    fn drop_utterance(&mut self) {
        self.in_speech = false;
        self.voiced_run = 0;
        self.silence_run = 0;
        self.speech_ms = 0;
        self.last_speaking = 0;
        self.utterance.clear();
    }

    /// Feed audio at the detector's rate, of any length; whole 32 ms chunks are queued (or, while
    /// disarmed with nothing pending, applied to the pre-roll ring at once).
    pub fn push(&mut self, pcm: &[i16]) {
        let chunk = self.rate.chunk();
        self.leftover.extend_from_slice(pcm);
        let whole = self.leftover.len() / chunk * chunk;
        if whole == 0 {
            return;
        }
        let rest = self.leftover.split_off(whole);
        let ready = std::mem::replace(&mut self.leftover, rest);
        for c in ready.chunks_exact(chunk) {
            if !self.armed && self.queue.is_empty() {
                self.apply_chunk(c, None, &mut Vec::new());
            } else {
                self.queue.push_back(Chunk {
                    samples: c.to_vec(),
                    stage: Stage::Waiting,
                });
            }
        }
    }

    /// The oldest waiting chunk, while fewer than [`MAX_IN_FLIGHT`] are in flight. Call until
    /// `None` to hand out everything that may go.
    pub fn next_for_inference(&mut self) -> Option<(u64, Vec<f32>)> {
        if !self.armed || self.in_flight >= MAX_IN_FLIGHT {
            return None;
        }
        // In-flight and answered chunks sit ahead of the waiting ones, except chunks preset by
        // `skip_backlog`, which sit behind them.
        let c = self
            .queue
            .iter_mut()
            .skip(self.in_flight)
            .find(|c| c.stage == Stage::Waiting)?;
        c.stage = Stage::InFlight;
        self.in_flight += 1;
        Some((
            self.generation,
            c.samples.iter().map(|&s| f32::from(s) / 32768.0).collect(),
        ))
    }

    /// The result for the oldest in-flight chunk. Answered chunks at the front are applied in
    /// order; a stale generation (or nothing in flight) is ignored.
    pub fn on_prob(&mut self, generation: u64, prob: f32) -> Vec<VadEvent> {
        let mut events = Vec::new();
        if generation != self.generation || self.in_flight == 0 {
            return events;
        }
        self.in_flight -= 1;
        if let Some(c) = self.queue.iter_mut().find(|c| c.stage == Stage::InFlight) {
            c.stage = Stage::Done(prob);
        }
        if !self.armed {
            // Disarmed while chunks were in flight: drain once the last result is in.
            if self.in_flight == 0 {
                self.drain_to_ring();
            }
            return events;
        }
        while let Some(Stage::Done(p)) = self.queue.front().map(|c| c.stage) {
            let Some(c) = self.queue.pop_front() else {
                break;
            };
            self.apply_chunk(&c.samples, Some(p), &mut events);
        }
        events
    }

    /// Give waiting chunks beyond about 1 s probability 0 so a slow model cannot fall behind.
    pub fn skip_backlog(&mut self) -> usize {
        let mut skipped = 0;
        for c in self
            .queue
            .iter_mut()
            .filter(|c| c.stage == Stage::Waiting)
            .skip(BACKLOG_KEEP)
        {
            c.stage = Stage::Done(0.0);
            skipped += 1;
        }
        skipped
    }

    pub fn apply(&mut self, u: &VadUpdate) -> Vec<VadEvent> {
        if u.reset {
            self.generation += 1;
            // Keeps the armed flag; params stay.
            self.clear_state();
        }
        if let Some(v) = u.end_silence_ms {
            self.params.end_silence_ms = v;
        }
        if let Some(v) = u.max_utterance_ms {
            self.params.max_utterance_ms = v;
        }
        if let Some(v) = u.trailing_ms {
            self.params.trailing_ms = v;
        }
        if let Some(armed) = u.armed
            && armed != self.armed
        {
            self.armed = armed;
            self.drop_utterance();
            if !armed && self.in_flight == 0 {
                self.drain_to_ring();
            }
        }
        Vec::new()
    }

    /// Disarmed: queued audio goes to the ring without inference.
    fn drain_to_ring(&mut self) {
        while let Some(c) = self.queue.pop_front() {
            self.apply_chunk(&c.samples, None, &mut Vec::new());
        }
    }

    /// O(chunk): the deque drops from the front without moving the rest.
    fn push_ring(&mut self, chunk: &[i16]) {
        let n = self.ring_len();
        self.ring.extend(chunk.iter().copied());
        let excess = self.ring.len().saturating_sub(n);
        self.ring.drain(..excess);
    }

    /// Apply one chunk: audio always goes to the ring; `prob` None means no detection.
    fn apply_chunk(&mut self, chunk: &[i16], prob: Option<f32>, events: &mut Vec<VadEvent>) {
        self.t_ms += u64::from(CHUNK_MS);
        self.push_ring(chunk);
        let Some(prob) = prob else { return };
        let voiced = prob >= self.params.threshold;
        let chunk_ms = u64::from(CHUNK_MS);
        if !self.in_speech {
            self.voiced_run = if voiced {
                self.voiced_run + chunk_ms
            } else {
                0
            };
            if self.voiced_run >= u64::from(self.params.start_ms) {
                self.in_speech = true;
                self.silence_run = 0;
                self.speech_ms = self.voiced_run;
                self.last_speaking = self.voiced_run;
                let (a, b) = self.ring.as_slices();
                self.utterance.clear();
                self.utterance.extend_from_slice(a);
                self.utterance.extend_from_slice(b);
                events.push(VadEvent::SpeechStart {
                    ms: self.t_ms - self.voiced_run,
                });
            }
        } else {
            self.utterance.extend_from_slice(chunk);
            if voiced {
                self.silence_run = 0;
                self.speech_ms += chunk_ms;
                if self.speech_ms >= self.last_speaking + u64::from(self.params.progress_ms) {
                    self.last_speaking = self.speech_ms;
                    events.push(VadEvent::Speaking { ms: self.speech_ms });
                }
            } else {
                self.silence_run += chunk_ms;
                let end = u64::from(self.params.end_silence_ms);
                if end > 0 && self.silence_run >= end {
                    // Whole chunks only, never more than the silent chunks.
                    let silent_chunks = self.silence_run / u64::from(CHUNK_MS);
                    let drop_chunks = (self
                        .silence_run
                        .saturating_sub(u64::from(self.params.trailing_ms))
                        / u64::from(CHUNK_MS))
                    .min(silent_chunks) as usize;
                    let drop = (drop_chunks * self.rate.chunk()).min(self.utterance.len());
                    let keep = self.utterance.len() - drop;
                    self.finish(EndReason::Silence, keep, events);
                    return;
                }
            }
        }
        if self.in_speech {
            let max = self.params.max_utterance_ms as usize * self.rate.samples_per_ms();
            if self.utterance.len() >= max {
                self.finish(EndReason::Max, max, events);
            }
        }
    }

    fn finish(&mut self, reason: EndReason, keep: usize, events: &mut Vec<VadEvent>) {
        let mut audio = std::mem::take(&mut self.utterance);
        audio.truncate(keep);
        let duration_ms = (audio.len() / self.rate.samples_per_ms()) as u64;
        self.drop_utterance();
        events.push(VadEvent::SpeechEnd {
            reason,
            ms: self.t_ms,
            duration_ms,
            audio,
        });
    }
}
