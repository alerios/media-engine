/// The two rates Silero v5 runs at natively. Phone audio is 8 kHz, so 8 kHz needs no resampling;
/// 16 kHz is kept for apps that ask for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum VadRate {
    Hz8000,
    Hz16000,
}

impl VadRate {
    /// `None` for any rate the model does not support.
    pub fn from_hz(hz: u32) -> Option<Self> {
        match hz {
            8000 => Some(Self::Hz8000),
            16000 => Some(Self::Hz16000),
            _ => None,
        }
    }

    pub fn hz(self) -> u32 {
        match self {
            Self::Hz8000 => 8000,
            Self::Hz16000 => 16000,
        }
    }

    /// Samples per 32 ms step: 256 or 512.
    pub fn chunk(self) -> usize {
        self.samples_per_ms() * crate::CHUNK_MS as usize
    }

    /// Samples of the previous step Silero v5 wants in front of each chunk: 32 or 64.
    pub fn context(self) -> usize {
        self.chunk() / 8
    }

    /// Model input per row: context + chunk (288 or 576).
    pub fn row_input(self) -> usize {
        self.context() + self.chunk()
    }

    pub fn samples_per_ms(self) -> usize {
        self.hz() as usize / 1000
    }

    /// Index into per-rate tables.
    pub(crate) fn index(self) -> usize {
        match self {
            Self::Hz8000 => 0,
            Self::Hz16000 => 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::VadRate;

    #[test]
    fn sizes_match_silero_v5() {
        assert_eq!(VadRate::from_hz(8000), Some(VadRate::Hz8000));
        assert_eq!(VadRate::from_hz(16000), Some(VadRate::Hz16000));
        assert_eq!(VadRate::from_hz(44100), None);
        assert_eq!(
            (
                VadRate::Hz8000.chunk(),
                VadRate::Hz8000.context(),
                VadRate::Hz8000.row_input()
            ),
            (256, 32, 288)
        );
        assert_eq!(
            (
                VadRate::Hz16000.chunk(),
                VadRate::Hz16000.context(),
                VadRate::Hz16000.row_input()
            ),
            (512, 64, 576)
        );
    }
}
