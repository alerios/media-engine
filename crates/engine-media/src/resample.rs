//! Fixed-ratio mono i16 resampler (rubato FFT, fixed chunk on both sides).

use rubato::audioadapter_buffers::direct::InterleavedSlice;
use rubato::{Fft, FixedSync, Resampler as _};

/// Streaming resampler for one direction of one leg. Buffers are preallocated
/// in `new`; `process` does not allocate once the caller's output Vec has
/// capacity.
pub struct Resampler {
    inner: Fft<f32>,
    pending: Vec<f32>,
    out_f32: Vec<f32>,
    in_chunk: usize,
}

impl Resampler {
    /// `frame_ms` sizes the processing chunk (e.g. 20 ms -> 160 input frames at 8 kHz).
    pub fn new(from_hz: u32, to_hz: u32, frame_ms: u32) -> Self {
        let chunk = (from_hz as usize * frame_ms as usize / 1000).max(1);
        let inner = Fft::<f32>::new(from_hz as usize, to_hz as usize, chunk, 1, FixedSync::Both)
            .expect("valid resampler parameters");
        let in_chunk = inner.input_frames_next();
        let out_max = inner.output_frames_max();
        Self {
            inner,
            pending: Vec::with_capacity(in_chunk * 4),
            out_f32: vec![0.0; out_max],
            in_chunk,
        }
    }

    /// Append resampled audio to `out`. Input of any length is accepted;
    /// partial chunks are held until completed. Algorithmic delay is
    /// `Fft::output_delay` frames.
    pub fn process(&mut self, input: &[i16], out: &mut Vec<i16>) {
        self.pending
            .extend(input.iter().map(|&s| f32::from(s) / 32768.0));
        while self.pending.len() >= self.in_chunk {
            let n = self.in_chunk;
            let src = InterleavedSlice::new(&self.pending[..n], 1, n).expect("input sizing");
            let max = self.out_f32.len();
            let mut dst =
                InterleavedSlice::new_mut(&mut self.out_f32[..], 1, max).expect("output sizing");
            let (_, produced) = self
                .inner
                .process_into_buffer(&src, &mut dst, None)
                .expect("resample");
            out.extend(
                self.out_f32[..produced]
                    .iter()
                    .map(|&v| (v * 32768.0).round().clamp(-32768.0, 32767.0) as i16),
            );
            self.pending.drain(..n);
        }
    }
}
