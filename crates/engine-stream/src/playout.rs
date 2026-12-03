//! Bounded playout buffer: re-chunks arbitrary-size application audio into exact
//! frames, holds at most `max_ms` worth and drops the OLDEST whole frames when full.
//!
//! A `std::sync::Mutex` guards the state; it is only ever held for a few memory
//! operations and never across an `.await`.

use std::collections::VecDeque;
use std::sync::Mutex;

#[derive(Default)]
struct Inner {
    frames: VecDeque<Vec<i16>>,
    /// Partial frame carried across pushes.
    remainder: Vec<i16>,
    dropped: u64,
}

pub struct Playout {
    frame_samples: usize,
    max_frames: usize,
    inner: Mutex<Inner>,
}

impl Playout {
    /// `max_ms` of capacity, in 20 ms frames of `frame_samples` samples each.
    pub fn new(max_ms: u32, frame_samples: usize) -> Self {
        assert!(frame_samples > 0);
        Self {
            frame_samples,
            max_frames: ((max_ms / 20) as usize).max(1),
            inner: Mutex::new(Inner::default()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Append audio of any length; whole frames are queued, the tail is carried over.
    pub fn push(&self, samples: &[i16]) {
        let mut g = self.lock();
        let mut rest = samples;
        while !rest.is_empty() {
            let need = self.frame_samples - g.remainder.len();
            let take = need.min(rest.len());
            g.remainder.extend_from_slice(&rest[..take]);
            rest = &rest[take..];
            if g.remainder.len() == self.frame_samples {
                let frame =
                    std::mem::replace(&mut g.remainder, Vec::with_capacity(self.frame_samples));
                if g.frames.len() >= self.max_frames {
                    g.frames.pop_front();
                    g.dropped += 1;
                }
                g.frames.push_back(frame);
            }
        }
    }

    /// Next whole frame, oldest first.
    pub fn pop(&self) -> Option<Vec<i16>> {
        self.lock().frames.pop_front()
    }

    /// Discard everything buffered, including a partial frame.
    pub fn flush(&self) {
        let mut g = self.lock();
        g.frames.clear();
        g.remainder.clear();
    }

    /// Frames dropped because the buffer was full (flushed frames are not counted).
    pub fn dropped(&self) -> u64 {
        self.lock().dropped
    }
}
