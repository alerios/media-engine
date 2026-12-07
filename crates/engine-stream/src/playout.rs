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
    /// Number of `Item::Mark` entries in `items` (outstanding marks).
    marks: usize,
    /// Marks reached by `pop`, waiting for `take_played`.
    played: Vec<String>,
    /// Partial frame carried across pushes.
    remainder: Vec<i16>,
    dropped: u64,
}

/// Most marks that may be queued (not yet played or cleared) at once.
pub const MAX_OUTSTANDING_MARKS: usize = 32;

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
    /// to a whole frame first, so the mark follows all of that audio. Returns false (nothing
    /// queued) when [`MAX_OUTSTANDING_MARKS`] marks are already outstanding.
    pub fn mark(&self, name: String) -> bool {
        let mut g = self.lock();
        if g.marks >= MAX_OUTSTANDING_MARKS {
            return false;
        }
        if !g.remainder.is_empty() {
            let mut frame =
                std::mem::replace(&mut g.remainder, Vec::with_capacity(self.frame_samples));
            frame.resize(self.frame_samples, 0);
            self.push_frame(&mut g, frame);
        }
        g.items.push_back(Item::Mark(name));
        g.marks += 1;
        true
    }

    /// Next whole frame, oldest first. Marks at the front (nothing audible left before them)
    /// are moved to the played list first, see [`Self::take_played`].
    pub fn pop(&self) -> Option<Vec<i16>> {
        self.pop_inner(None::<fn(&[String])>)
    }

    /// Like [`Self::pop`], and `on_played` receives the names of the marks reached by this pop
    /// (and any left in the played list) while the playout lock is still held, so the caller can
    /// order its notification against a concurrent [`Self::flush_notify`]. It must not block.
    pub fn pop_notify(&self, on_played: impl FnOnce(&[String])) -> Option<Vec<i16>> {
        self.pop_inner(Some(on_played))
    }

    fn pop_inner(&self, on_played: Option<impl FnOnce(&[String])>) -> Option<Vec<i16>> {
        let mut g = self.lock();
        while matches!(g.items.front(), Some(Item::Mark(_))) {
            if let Some(Item::Mark(n)) = g.items.pop_front() {
                g.marks -= 1;
                g.played.push(n);
            }
        }
        let f = match g.items.pop_front() {
            Some(Item::Frame(f)) => {
                g.audio -= 1;
                Some(f)
            }
            _ => None,
        };
        if let Some(on_played) = on_played
            && !g.played.is_empty()
        {
            let played = std::mem::take(&mut g.played);
            on_played(&played);
        }
        f
    }

    /// Names of the marks reached since the last call, in order.
    pub fn take_played(&self) -> Vec<String> {
        std::mem::take(&mut self.lock().played)
    }

    /// Discard everything buffered, including a partial frame. Returns the names of the
    /// marks that were still queued (cleared), in order.
    pub fn flush(&self) -> Vec<String> {
        self.flush_notify(|_| {})
    }

    /// Like [`Self::flush`], and `on_cleared` runs with the cleared names while the lock is held
    /// (see [`Self::pop_notify`]).
    pub fn flush_notify(&self, on_cleared: impl FnOnce(&[String])) -> Vec<String> {
        let mut g = self.lock();
        g.remainder.clear();
        g.audio = 0;
        g.marks = 0;
        let cleared: Vec<String> = g
            .items
            .drain(..)
            .filter_map(|it| match it {
                Item::Mark(n) => Some(n),
                Item::Frame(_) => None,
            })
            .collect();
        if !cleared.is_empty() {
            on_cleared(&cleared);
        }
        cleared
    }

    /// Audio frames dropped because the buffer was full (flushed frames are not counted).
    pub fn dropped(&self) -> u64 {
        self.lock().dropped
    }
}
