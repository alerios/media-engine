//! Bounded playout buffer: re-chunks arbitrary-size application audio into exact
//! frames, holds at most `max_ms` worth and drops the OLDEST whole audio frames when full.
//! Named marks sit in the queue between frames; they are never dropped and not counted.
//!
//! A `std::sync::Mutex` guards the state; it is only ever held for a few memory
//! operations and never across an `.await`.

use std::collections::VecDeque;
use std::sync::Mutex;

enum Item {
    Frame(Vec<i16>),
    Mark(String),
}

#[derive(Default)]
struct Inner {
    items: VecDeque<Item>,
    /// Number of `Item::Frame` entries in `items`.
    audio: usize,
    /// Marks reached by `pop`, waiting for `take_played`.
    played: Vec<String>,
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

    fn push_frame(&self, g: &mut Inner, frame: Vec<i16>) {
        if g.audio >= self.max_frames
            && let Some(i) = g.items.iter().position(|it| matches!(it, Item::Frame(_)))
        {
            g.items.remove(i);
            g.audio -= 1;
            g.dropped += 1;
        }
        g.items.push_back(Item::Frame(frame));
        g.audio += 1;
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
                self.push_frame(&mut g, frame);
            }
        }
    }

    /// Queue a named mark after the audio pushed so far. A partial frame is padded with zeros
    /// to a whole frame first, so the mark follows all of that audio.
    pub fn mark(&self, name: String) {
        let mut g = self.lock();
        if !g.remainder.is_empty() {
            let mut frame =
                std::mem::replace(&mut g.remainder, Vec::with_capacity(self.frame_samples));
            frame.resize(self.frame_samples, 0);
            self.push_frame(&mut g, frame);
        }
        g.items.push_back(Item::Mark(name));
    }

    /// Next whole frame, oldest first. Marks at the front (nothing audible left before them)
    /// are moved to the played list first, see [`Self::take_played`].
    pub fn pop(&self) -> Option<Vec<i16>> {
        let mut g = self.lock();
        while matches!(g.items.front(), Some(Item::Mark(_))) {
            if let Some(Item::Mark(n)) = g.items.pop_front() {
                g.played.push(n);
            }
        }
        match g.items.pop_front() {
            Some(Item::Frame(f)) => {
                g.audio -= 1;
                Some(f)
            }
            _ => None,
        }
    }

    /// Names of the marks reached since the last call, in order.
    pub fn take_played(&self) -> Vec<String> {
        std::mem::take(&mut self.lock().played)
    }

    /// Discard everything buffered, including a partial frame. Returns the names of the
    /// marks that were still queued (cleared), in order.
    pub fn flush(&self) -> Vec<String> {
        let mut g = self.lock();
        g.remainder.clear();
        g.audio = 0;
        g.items
            .drain(..)
            .filter_map(|it| match it {
                Item::Mark(n) => Some(n),
                Item::Frame(_) => None,
            })
            .collect()
    }

    /// Audio frames dropped because the buffer was full (flushed frames are not counted).
    pub fn dropped(&self) -> u64 {
        self.lock().dropped
    }
}
