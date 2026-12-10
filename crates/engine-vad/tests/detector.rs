use engine_vad::{Detector, EndReason, VadEvent, VadParams, VadRate, VadUpdate};

fn chunk(v: i16) -> Vec<i16> {
    vec![v; 512]
}

/// Pushes one chunk (value = index) per probability and answers each inference request.
fn run(det: &mut Detector, probs: &[f32]) -> Vec<VadEvent> {
    run_from(det, 0, probs)
}

fn run_from(det: &mut Detector, first: usize, probs: &[f32]) -> Vec<VadEvent> {
    let mut ev = Vec::new();
    for (i, &p) in probs.iter().enumerate() {
        det.push(&chunk((first + i) as i16));
        let (g, samples) = det.next_for_inference().expect("chunk waiting");
        assert_eq!(samples.len(), 512);
        ev.extend(det.on_prob(g, p));
    }
    ev
}

fn rep(p: f32, n: usize) -> Vec<f32> {
    vec![p; n]
}

fn cat(parts: &[Vec<f32>]) -> Vec<f32> {
    parts.concat()
}

fn ends(ev: &[VadEvent]) -> Vec<&VadEvent> {
    ev.iter()
        .filter(|e| matches!(e, VadEvent::SpeechEnd { .. }))
        .collect()
}

#[test]
fn silence_never_starts() {
    let mut d = Detector::new(VadParams::default(), VadRate::Hz16000);
    assert!(run(&mut d, &rep(0.0, 40)).is_empty());
}

#[test]
fn short_blip_below_start_is_ignored() {
    let mut d = Detector::new(VadParams::default(), VadRate::Hz16000);
    assert!(run(&mut d, &cat(&[rep(0.9, 6), rep(0.0, 10)])).is_empty());
    let mut d = Detector::new(VadParams::default(), VadRate::Hz16000);
    let ev = run(&mut d, &rep(0.9, 7));
    assert!(matches!(ev[..], [VadEvent::SpeechStart { .. }]));
}

#[test]
fn speech_start_ms_is_first_voiced_chunk() {
    let mut d = Detector::new(VadParams::default(), VadRate::Hz16000);
    let ev = run(&mut d, &cat(&[rep(0.0, 10), rep(0.9, 7)]));
    assert_eq!(ev, vec![VadEvent::SpeechStart { ms: 320 }]);
}

#[test]
fn pre_roll_is_300ms_of_audio() {
    let mut d = Detector::new(VadParams::default(), VadRate::Hz16000);
    let ev = run(&mut d, &cat(&[rep(0.0, 10), rep(0.9, 7), rep(0.0, 19)]));
    let global: Vec<i16> = (0..36).flat_map(|i| chunk(i as i16)).collect();
    let VadEvent::SpeechEnd {
        audio, duration_ms, ..
    } = ends(&ev)[0]
    else {
        unreachable!()
    };
    let confirm_end = 17 * 512;
    assert_eq!(audio[..4800], global[confirm_end - 4800..confirm_end]);
    // 4800 pre-roll + all 19 silent chunks (trailing 600, run 608: nothing dropped)
    assert_eq!(audio.len(), 4800 + 19 * 512);
    assert_eq!(*duration_ms, 908);
}

#[test]
fn speech_end_after_end_silence_keeps_trailing() {
    let mut d = Detector::new(VadParams::default(), VadRate::Hz16000);
    let ev = run(&mut d, &cat(&[rep(0.9, 7), rep(0.0, 19)]));
    let e = ends(&ev);
    assert_eq!(e.len(), 1);
    let VadEvent::SpeechEnd {
        reason, ms, audio, ..
    } = e[0]
    else {
        unreachable!()
    };
    assert_eq!(*reason, EndReason::Silence);
    assert_eq!(*ms, 26 * 32);
    assert_eq!(audio.len(), 4800 + 19 * 512);

    let mut d = Detector::new(
        VadParams {
            trailing_ms: 0,
            ..VadParams::default()
        },
        VadRate::Hz16000,
    );
    let ev = run(&mut d, &cat(&[rep(0.9, 7), rep(0.0, 19)]));
    let VadEvent::SpeechEnd { audio, .. } = ends(&ev)[0] else {
        unreachable!()
    };
    assert_eq!(audio.len(), 4800);
    // last sample is the last voiced chunk (index 6)
    assert_eq!(*audio.last().unwrap(), 6);

    // middle case: floor((608 - 300) / 32) = 9 chunks dropped
    let mut d = Detector::new(
        VadParams {
            trailing_ms: 300,
            ..VadParams::default()
        },
        VadRate::Hz16000,
    );
    let ev = run(&mut d, &cat(&[rep(0.9, 7), rep(0.0, 19)]));
    let VadEvent::SpeechEnd { audio, .. } = ends(&ev)[0] else {
        unreachable!()
    };
    assert_eq!(audio.len(), 4800 + 10 * 512);
}

#[test]
fn speaking_events_every_progress_ms() {
    let mut d = Detector::new(VadParams::default(), VadRate::Hz16000);
    let ev = run(&mut d, &rep(0.9, 20));
    let ms: Vec<u64> = ev
        .iter()
        .filter_map(|e| match e {
            VadEvent::Speaking { ms } => Some(*ms),
            _ => None,
        })
        .collect();
    assert_eq!(ms, vec![320, 416, 512, 608]);
}

#[test]
fn max_utterance_truncates_and_reports_max() {
    let mut d = Detector::new(
        VadParams {
            max_utterance_ms: 1000,
            ..VadParams::default()
        },
        VadRate::Hz16000,
    );
    let ev = run(&mut d, &rep(0.9, 40));
    let VadEvent::SpeechEnd {
        reason,
        audio,
        duration_ms,
        ..
    } = ends(&ev)[0]
    else {
        unreachable!()
    };
    assert_eq!(*reason, EndReason::Max);
    assert_eq!(audio.len(), 16000);
    assert_eq!(*duration_ms, 1000);
}

#[test]
fn end_silence_zero_never_ends_on_silence() {
    let mut d = Detector::new(
        VadParams {
            end_silence_ms: 0,
            ..VadParams::default()
        },
        VadRate::Hz16000,
    );
    let ev = run(&mut d, &cat(&[rep(0.9, 7), rep(0.0, 100)]));
    assert!(ends(&ev).is_empty());
    d.apply(&VadUpdate {
        max_utterance_ms: Some(2000),
        ..VadUpdate::default()
    });
    let ev = run_from(&mut d, 107, &rep(0.0, 100));
    let VadEvent::SpeechEnd { reason, .. } = ends(&ev)[0] else {
        unreachable!()
    };
    assert_eq!(*reason, EndReason::Max);
}

#[test]
fn stale_generation_result_is_ignored() {
    let mut d = Detector::new(VadParams::default(), VadRate::Hz16000);
    d.push(&chunk(1));
    let (g, _) = d.next_for_inference().unwrap();
    assert_eq!(g, 0);
    d.apply(&VadUpdate {
        reset: true,
        ..VadUpdate::default()
    });
    assert_eq!(d.generation(), 1);
    assert!(d.on_prob(g, 0.9).is_empty());
    assert!(d.next_for_inference().is_none());
    d.push(&chunk(2));
    let (g2, _) = d.next_for_inference().unwrap();
    assert_eq!(g2, 1);
}

#[test]
fn disarmed_feeds_ring_without_inference() {
    let mut d = Detector::new(VadParams::default(), VadRate::Hz16000);
    d.apply(&VadUpdate {
        armed: Some(false),
        ..VadUpdate::default()
    });
    assert!(!d.armed());
    for _ in 0..4 {
        d.push(&chunk(1000));
    }
    assert!(d.next_for_inference().is_none());
    d.apply(&VadUpdate {
        armed: Some(true),
        ..VadUpdate::default()
    });
    let ev = run_from(&mut d, 0, &cat(&[rep(0.9, 7), rep(0.0, 19)]));
    let VadEvent::SpeechEnd { audio, .. } = ends(&ev)[0] else {
        unreachable!()
    };
    // ring at confirm: samples 832..5632 of 11 chunks; chunks 0..4 are the disarmed ones
    assert_eq!(audio[0], 1000);
    assert_eq!(audio[1215], 1000);
    assert_ne!(audio[1216], 1000);
}

#[test]
fn skip_backlog_presets_zero_and_keeps_audio() {
    let mut d = Detector::new(
        VadParams {
            end_silence_ms: 128,
            trailing_ms: 0,
            ..VadParams::default()
        },
        VadRate::Hz16000,
    );
    for i in 0..40 {
        d.push(&chunk(i));
    }
    let (g, _) = d.next_for_inference().unwrap();
    assert_eq!(d.skip_backlog(), 8);
    assert_eq!(d.skip_backlog(), 0);
    let mut ev = d.on_prob(g, 0.9);
    for _ in 0..31 {
        let (g, _) = d.next_for_inference().unwrap();
        ev.extend(d.on_prob(g, 0.9));
    }
    assert!(d.next_for_inference().is_none());
    // the 8 skipped chunks were applied as silence: end after 4 of them (t = 36 * 32)
    let VadEvent::SpeechEnd { reason, ms, .. } = ends(&ev)[0] else {
        unreachable!()
    };
    assert_eq!(*reason, EndReason::Silence);
    assert_eq!(*ms, 1152);
}

#[test]
fn disarm_drops_open_utterance() {
    let mut d = Detector::new(VadParams::default(), VadRate::Hz16000);
    let ev = run(&mut d, &rep(0.9, 7));
    assert!(matches!(ev[..], [VadEvent::SpeechStart { .. }]));
    d.apply(&VadUpdate {
        armed: Some(false),
        ..VadUpdate::default()
    });
    d.apply(&VadUpdate {
        armed: Some(true),
        ..VadUpdate::default()
    });
    let ev = run_from(&mut d, 7, &rep(0.0, 30));
    assert!(ev.is_empty());
}

#[test]
fn several_in_flight_applied_in_order() {
    let mut d = Detector::new(VadParams::default(), VadRate::Hz16000);
    for i in 0..10 {
        d.push(&chunk(i));
    }
    // Up to 8 chunks go out at once, oldest first.
    let mut out = Vec::new();
    while let Some((g, s)) = d.next_for_inference() {
        out.push((g, s[0]));
    }
    assert_eq!(out.len(), 8);
    for (i, (g, s0)) in out.iter().enumerate() {
        assert_eq!(*g, 0);
        assert_eq!(*s0, i as f32 / 32768.0);
    }
    assert_eq!(d.backlog(), 10);
    // Seven voiced results (224 ms >= startMs 200): speechStart at the first voiced chunk.
    let mut ev = Vec::new();
    for _ in 0..7 {
        ev.extend(d.on_prob(0, 0.9));
    }
    assert_eq!(ev, vec![VadEvent::SpeechStart { ms: 0 }]);
    assert_eq!(d.backlog(), 3);
    // One slot freed per result: chunks 8 and 9 go out now, in order.
    let (_, s) = d.next_for_inference().unwrap();
    assert_eq!(s[0], 8.0 / 32768.0);
    let (_, s) = d.next_for_inference().unwrap();
    assert_eq!(s[0], 9.0 / 32768.0);
    assert!(d.next_for_inference().is_none());
    let mut ev = Vec::new();
    for _ in 0..3 {
        ev.extend(d.on_prob(0, 0.9));
    }
    // Speech went on in order: 10 voiced chunks, speaking at 320 ms.
    assert_eq!(ev, vec![VadEvent::Speaking { ms: 320 }]);
    assert_eq!(d.backlog(), 0);
    // A result with nothing in flight is ignored.
    assert!(d.on_prob(0, 0.9).is_empty());
}

#[test]
fn reset_with_several_in_flight_ignores_all_stale() {
    let mut d = Detector::new(VadParams::default(), VadRate::Hz16000);
    for i in 0..6 {
        d.push(&chunk(i));
    }
    let mut n = 0;
    while d.next_for_inference().is_some() {
        n += 1;
    }
    assert_eq!(n, 6);
    d.apply(&VadUpdate {
        reset: true,
        ..VadUpdate::default()
    });
    assert_eq!(d.backlog(), 0);
    for _ in 0..6 {
        assert!(d.on_prob(0, 0.9).is_empty());
    }
    // The new generation starts clean: 7 voiced chunks start speech at ms 0.
    let ev = run(&mut d, &rep(0.9, 7));
    assert_eq!(ev, vec![VadEvent::SpeechStart { ms: 0 }]);
}

#[test]
fn disarm_with_several_in_flight_waits_for_all_results() {
    let mut d = Detector::new(VadParams::default(), VadRate::Hz16000);
    for i in 0..3 {
        d.push(&chunk(i));
    }
    while d.next_for_inference().is_some() {}
    d.apply(&VadUpdate {
        armed: Some(false),
        ..VadUpdate::default()
    });
    assert!(d.on_prob(0, 0.9).is_empty());
    assert!(d.on_prob(0, 0.9).is_empty());
    assert_eq!(d.backlog(), 3);
    assert!(d.on_prob(0, 0.9).is_empty());
    // Last result in: the queue drained to the ring.
    assert_eq!(d.backlog(), 0);
}

/// 8 kHz: 256-sample chunks, the same 32 ms timing, and a clip at 8 samples per ms.
#[test]
fn eight_khz_uses_256_sample_chunks_and_same_timing() {
    let mut d = Detector::new(VadParams::default(), VadRate::Hz8000);
    let mut ev = Vec::new();
    let probs = cat(&[rep(0.0, 20), rep(0.9, 20), rep(0.0, 25)]);
    // 20 ms frames of 160 samples, as the 8 kHz call leg delivers them: 8 frames make 5 chunks.
    let pcm: Vec<i16> = (0..probs.len() * 256).map(|i| (i / 256) as i16).collect();
    let mut answered = 0;
    for frame in pcm.chunks(160) {
        d.push(frame);
        while let Some((g, samples)) = d.next_for_inference() {
            assert_eq!(samples.len(), 256);
            ev.extend(d.on_prob(g, probs[answered]));
            answered += 1;
        }
    }
    assert_eq!(answered, probs.len());
    assert!(matches!(ev[0], VadEvent::SpeechStart { ms: 640 }), "{ev:?}");
    let e = ends(&ev);
    assert_eq!(e.len(), 1);
    let VadEvent::SpeechEnd {
        reason,
        duration_ms,
        audio,
        ..
    } = e[0]
    else {
        unreachable!()
    };
    assert_eq!(*reason, EndReason::Silence);
    assert_eq!(audio.len() as u64, duration_ms * 8, "8 samples per ms");
    // 300 ms pre-roll + 20 voiced chunks + 600 ms trailing silence (19 chunks rounded down)
    assert!(
        *duration_ms >= 300 + 640 && *duration_ms <= 300 + 640 + 640,
        "{duration_ms}"
    );
}
