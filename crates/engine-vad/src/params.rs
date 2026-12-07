//! Range checks for the `listen.vad` block (`VadParams`). The listen parser and any later
//! per-turn update both use `validate_params`, so the limits live in one place.

use crate::{VadParams, VadUpdate};

/// Checks every field against its allowed range (bounds inclusive). Values need not be
/// multiples of the 32 ms chunk. `trailing_ms` may not exceed `end_silence_ms`, and
/// `max_utterance_ms` must be greater than `pre_roll_ms` (an utterance starts as the pre-roll).
pub fn validate_params(p: &VadParams) -> Result<(), String> {
    if !(p.threshold > 0.0 && p.threshold < 1.0) {
        return Err("vad.threshold must be greater than 0 and less than 1".into());
    }
    check_range("startMs", p.start_ms, 32, 2000)?;
    if p.end_silence_ms != 0 {
        check_range("endSilenceMs", p.end_silence_ms, 32, 10000)?;
    }
    check_range("preRollMs", p.pre_roll_ms, 0, 1000)?;
    check_range("maxUtteranceMs", p.max_utterance_ms, 500, 30000)?;
    check_range("progressMs", p.progress_ms, 32, 1000)?;
    if p.max_utterance_ms <= p.pre_roll_ms {
        return Err(format!(
            "vad.maxUtteranceMs ({}) must be greater than vad.preRollMs ({})",
            p.max_utterance_ms, p.pre_roll_ms
        ));
    }
    if p.trailing_ms > p.end_silence_ms {
        return Err(format!(
            "vad.trailingMs ({}) must not exceed vad.endSilenceMs ({})",
            p.trailing_ms, p.end_silence_ms
        ));
    }
    Ok(())
}

/// `current` with the numbers of `u` replacing the per-call values (`armed` and `reset` carry no numbers).
pub fn merge_update(current: &VadParams, u: &VadUpdate) -> VadParams {
    let mut p = current.clone();
    if let Some(v) = u.end_silence_ms {
        p.end_silence_ms = v;
    }
    if let Some(v) = u.max_utterance_ms {
        p.max_utterance_ms = v;
    }
    if let Some(v) = u.trailing_ms {
        p.trailing_ms = v;
    }
    p
}

/// Validates a partial per-turn update against the params in force: the numbers are merged into a
/// copy of `current` and the result must pass [`validate_params`].
pub fn validate_update(u: &VadUpdate, current: &VadParams) -> Result<(), String> {
    validate_params(&merge_update(current, u))
}

fn check_range(name: &str, value: u32, lo: u32, hi: u32) -> Result<(), String> {
    if (lo..=hi).contains(&value) {
        Ok(())
    } else {
        Err(format!("vad.{name} must be {lo}..={hi}, got {value}"))
    }
}

#[cfg(test)]
mod tests {
    use super::{merge_update, validate_params, validate_update};
    use crate::{VadParams, VadUpdate};

    #[test]
    fn update_is_validated_against_the_merged_params() {
        let cur = VadParams::default(); // endSilence 600, trailing 600
        let ok = |u: VadUpdate| validate_update(&u, &cur).is_ok();
        assert!(ok(VadUpdate::default()));
        assert!(ok(VadUpdate {
            armed: Some(false),
            reset: true,
            ..Default::default()
        }));
        assert!(ok(VadUpdate {
            end_silence_ms: Some(0),
            trailing_ms: Some(0),
            ..Default::default()
        }));
        // Lowering endSilence alone leaves trailing 600 above it.
        assert!(!ok(VadUpdate {
            end_silence_ms: Some(300),
            ..Default::default()
        }));
        assert!(!ok(VadUpdate {
            max_utterance_ms: Some(499),
            ..Default::default()
        }));
        assert!(!ok(VadUpdate {
            end_silence_ms: Some(16),
            trailing_ms: Some(0),
            ..Default::default()
        }));
        let m = merge_update(
            &cur,
            &VadUpdate {
                max_utterance_ms: Some(1000),
                ..Default::default()
            },
        );
        assert_eq!((m.max_utterance_ms, m.end_silence_ms), (1000, 600));
    }

    fn with(f: impl FnOnce(&mut VadParams)) -> VadParams {
        let mut p = VadParams::default();
        f(&mut p);
        p
    }

    #[test]
    fn defaults_are_valid() {
        assert!(validate_params(&VadParams::default()).is_ok());
    }

    #[test]
    fn range_edges_are_accepted() {
        let ok = |p: VadParams| validate_params(&p).is_ok();
        assert!(ok(with(|p| p.threshold = 0.0001)));
        assert!(ok(with(|p| p.threshold = 0.9999)));
        assert!(ok(with(|p| p.start_ms = 32)));
        assert!(ok(with(|p| p.start_ms = 2000)));
        assert!(ok(with(|p| {
            p.end_silence_ms = 0;
            p.trailing_ms = 0;
        })));
        assert!(ok(with(|p| {
            p.end_silence_ms = 32;
            p.trailing_ms = 32;
        })));
        assert!(ok(with(|p| {
            p.end_silence_ms = 10000;
            p.trailing_ms = 10000;
        })));
        assert!(ok(with(|p| p.pre_roll_ms = 0)));
        assert!(ok(with(|p| p.pre_roll_ms = 1000)));
        assert!(ok(with(|p| p.max_utterance_ms = 500)));
        assert!(ok(with(|p| p.max_utterance_ms = 30000)));
        assert!(ok(with(|p| p.progress_ms = 32)));
        assert!(ok(with(|p| p.progress_ms = 1000)));
        // Not a multiple of the 32 ms chunk: accepted, the detector counts whole chunks.
        assert!(ok(with(|p| p.start_ms = 250)));
    }

    #[test]
    fn values_just_outside_ranges_are_rejected() {
        let bad = |p: VadParams| validate_params(&p).is_err();
        assert!(bad(with(|p| p.threshold = 0.0)));
        assert!(bad(with(|p| p.threshold = 1.0)));
        assert!(bad(with(|p| p.threshold = f32::NAN)));
        assert!(bad(with(|p| p.start_ms = 31)));
        assert!(bad(with(|p| p.start_ms = 2001)));
        assert!(bad(with(|p| {
            p.end_silence_ms = 16;
            p.trailing_ms = 0;
        })));
        assert!(bad(with(|p| {
            p.end_silence_ms = 10001;
            p.trailing_ms = 10001;
        })));
        assert!(bad(with(|p| p.pre_roll_ms = 1001)));
        assert!(bad(with(|p| p.max_utterance_ms = 499)));
        assert!(bad(with(|p| p.max_utterance_ms = 30001)));
        assert!(bad(with(|p| p.progress_ms = 31)));
        assert!(bad(with(|p| p.progress_ms = 1001)));
    }

    #[test]
    fn max_utterance_must_exceed_pre_roll() {
        // An utterance starts as the pre-roll ring: it must not already be at the cap.
        let v = |pre, max| {
            validate_params(&with(|p| {
                p.pre_roll_ms = pre;
                p.max_utterance_ms = max;
            }))
        };
        assert!(v(500, 501).is_ok());
        assert!(v(1000, 30000).is_ok());
        let e = v(500, 500).unwrap_err();
        assert_eq!(
            e,
            "vad.maxUtteranceMs (500) must be greater than vad.preRollMs (500)"
        );
        assert!(v(1000, 800).is_err());
        // A per-turn update that lowers the cap is checked against the pre-roll in force.
        let cur = with(|p| p.pre_roll_ms = 1000);
        assert!(
            validate_update(
                &VadUpdate {
                    max_utterance_ms: Some(900),
                    ..Default::default()
                },
                &cur
            )
            .is_err()
        );
    }

    #[test]
    fn trailing_must_not_exceed_end_silence() {
        assert!(
            validate_params(&with(|p| {
                p.end_silence_ms = 600;
                p.trailing_ms = 600;
            }))
            .is_ok()
        );
        assert!(
            validate_params(&with(|p| {
                p.end_silence_ms = 600;
                p.trailing_ms = 601;
            }))
            .is_err()
        );
        assert!(
            validate_params(&with(|p| {
                p.end_silence_ms = 0;
                p.trailing_ms = 32;
            }))
            .is_err()
        );
    }
}
