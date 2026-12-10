//! The Rust detector + tract model must find the same utterances as voice-app's TurnDetector
//! (fixture made by tests/vad/make_parity_fixture.py). Skipped when the model is not downloaded.

use std::path::PathBuf;
use std::process::Command;

use engine_vad::{Detector, VadEvent, VadParams, VadRate, load_tract};

const CHUNK: usize = 512;

fn model_path() -> Option<PathBuf> {
    let p = std::env::var_os("VAD_MODEL_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../models/silero_vad.onnx")
        });
    p.exists().then_some(p)
}

fn sox_available() -> bool {
    Command::new("sox").arg("--version").output().is_ok()
}

fn caller_pcm(clip: &str) -> Vec<i16> {
    caller_pcm_at(clip, 16000)
}

/// The caller channel of a demo clip at `hz`, mono 16-bit (sox).
fn caller_pcm_at(clip: &str, hz: u32) -> Vec<i16> {
    let wav = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join(format!("../../docs/demo/media/{clip}_stereo.wav"));
    let out =
        std::env::temp_dir().join(format!("vad-parity-{clip}-{hz}-{}.raw", std::process::id()));
    let st = Command::new("sox")
        .arg(&wav)
        .args([
            "-r",
            &hz.to_string(),
            "-b",
            "16",
            "-c",
            "1",
            "-t",
            "raw",
            "-e",
            "signed-integer",
        ])
        .arg(&out)
        .args(["remix", "1"])
        .status()
        .expect("sox installed");
    assert!(st.success());
    let raw = std::fs::read(&out).unwrap();
    let _ = std::fs::remove_file(&out);
    raw.as_chunks::<2>()
        .0
        .iter()
        .map(|b| i16::from_le_bytes(*b))
        .collect()
}

#[test]
fn matches_voice_app_turn_detector() {
    let Some(path) = model_path() else {
        eprintln!(
            "skipping parity: no model (run scripts/fetch_vad_model.sh or set VAD_MODEL_PATH)"
        );
        return;
    };
    let t0 = std::time::Instant::now();
    let factory = load_tract(&path).unwrap();
    eprintln!("load_tract (all buckets): {:?}", t0.elapsed());
    let mut model = factory().unwrap();
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/parity.json")).unwrap();
    for (clip, want) in fixture.as_object().unwrap() {
        let pcm = caller_pcm(clip);
        let mut det = Detector::new(VadParams::default(), VadRate::Hz16000);
        let mut state = vec![0.0f32; 2 * 128];
        let mut ctx = vec![0.0f32; 64];
        let mut spans: Vec<(u64, Option<u64>)> = Vec::new();
        for frame in pcm.chunks(320) {
            det.push(frame);
            while let Some((generation, chunk)) = det.next_for_inference() {
                let mut input = ctx.clone();
                input.extend_from_slice(&chunk);
                let p = model.run(VadRate::Hz16000, &input, &mut state, 1).unwrap()[0];
                ctx.copy_from_slice(&chunk[CHUNK - 64..]);
                for ev in det.on_prob(generation, p) {
                    match ev {
                        VadEvent::SpeechStart { ms } => spans.push((ms / 32, None)),
                        VadEvent::SpeechEnd { ms, .. } => {
                            spans.last_mut().unwrap().1 = Some(ms / 32)
                        }
                        VadEvent::Speaking { .. } => {}
                    }
                }
            }
        }
        let want = want.as_array().unwrap();
        assert_eq!(
            spans.len(),
            want.len(),
            "{clip}: utterance count {spans:?} vs {want:?}"
        );
        for (got, w) in spans.iter().zip(want) {
            let ws = w["start_chunk"].as_i64().unwrap();
            assert!(
                (got.0 as i64 - ws).abs() <= 1,
                "{clip}: start {} vs {ws}",
                got.0
            );
            match (got.1, w["end_chunk"].as_i64()) {
                (Some(g), Some(we)) => {
                    assert!((g as i64 - we).abs() <= 1, "{clip}: end {g} vs {we}")
                }
                (None, None) => {}
                other => panic!("{clip}: end mismatch {other:?}"),
            }
        }
    }
}

/// One clip as a single row, and again as row 2 of a 3-row batch (noise in rows 1 and 3): the
/// 4-bucket padding and the state slicing must not change the probabilities.
#[test]
fn batched_row_matches_single_row() {
    let Some(path) = model_path() else {
        eprintln!(
            "skipping batch parity: no model (run scripts/fetch_vad_model.sh or set VAD_MODEL_PATH)"
        );
        return;
    };
    if !sox_available() {
        eprintln!("skipping batch parity: sox not installed");
        return;
    }
    let factory = load_tract(&path).unwrap();
    let mut single = factory().unwrap();
    let mut batched = factory().unwrap();
    let pcm = caller_pcm("yes-book-it");
    let mut seed = 12345u32;
    let mut noise = move || {
        seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
        ((seed >> 16) as f32 / 32768.0 - 1.0) * 0.3
    };
    let mut s1 = vec![0.0f32; 2 * 128];
    let mut s3 = vec![0.0f32; 2 * 3 * 128];
    let mut ctx = vec![0.0f32; 64];
    let mut checked = 0;
    for ch in pcm.as_chunks::<CHUNK>().0.iter().take(250) {
        let chunk: Vec<f32> = ch.iter().map(|&x| f32::from(x) / 32768.0).collect();
        let mut row = ctx.clone();
        row.extend_from_slice(&chunk);
        let p1 = single.run(VadRate::Hz16000, &row, &mut s1, 1).unwrap()[0];
        let mut input: Vec<f32> = (0..576).map(|_| noise()).collect();
        input.extend_from_slice(&row);
        input.extend((0..576).map(|_| noise()));
        let p3 = batched.run(VadRate::Hz16000, &input, &mut s3, 3).unwrap();
        assert!(
            (p1 - p3[1]).abs() < 1e-5,
            "chunk {checked}: {p1} vs {}",
            p3[1]
        );
        ctx.copy_from_slice(&chunk[CHUNK - 64..]);
        checked += 1;
    }
    assert_eq!(checked, 250);
}

/// Utterance spans (start, end) in 32 ms chunks, single row, at `rate`.
fn spans_at(
    model: &mut Box<dyn engine_vad::Model>,
    rate: VadRate,
    pcm: &[i16],
) -> Vec<(u64, Option<u64>)> {
    let mut det = Detector::new(VadParams::default(), rate);
    let mut state = vec![0.0f32; 2 * 128];
    let mut ctx = vec![0.0f32; rate.context()];
    let mut spans: Vec<(u64, Option<u64>)> = Vec::new();
    for frame in pcm.chunks(rate.samples_per_ms() * 20) {
        det.push(frame);
        while let Some((generation, chunk)) = det.next_for_inference() {
            let mut input = ctx.clone();
            input.extend_from_slice(&chunk);
            let p = model.run(rate, &input, &mut state, 1).unwrap()[0];
            ctx.copy_from_slice(&chunk[rate.chunk() - rate.context()..]);
            for ev in det.on_prob(generation, p) {
                match ev {
                    VadEvent::SpeechStart { ms } => spans.push((ms / 32, None)),
                    VadEvent::SpeechEnd { ms, .. } => spans.last_mut().unwrap().1 = Some(ms / 32),
                    VadEvent::Speaking { .. } => {}
                }
            }
        }
    }
    spans
}

/// Phone audio is 8 kHz: running Silero at 8 kHz on the 8 kHz caller audio must find the same
/// utterances as the 16 kHz reference (voice-app's fixture), within 1 chunk (32 ms) at each edge, as the 16 kHz parity test.
#[test]
fn eight_khz_finds_the_same_utterances() {
    let Some(path) = model_path() else {
        eprintln!("skipping 8 kHz parity: no model");
        return;
    };
    if !sox_available() {
        eprintln!("skipping 8 kHz parity: sox not installed");
        return;
    }
    let mut model = load_tract(&path).unwrap()().unwrap();
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/parity.json")).unwrap();
    for (clip, want) in fixture.as_object().unwrap() {
        let got = spans_at(&mut model, VadRate::Hz8000, &caller_pcm_at(clip, 8000));
        let want = want.as_array().unwrap();
        eprintln!("{clip}: 8 kHz {got:?} vs 16 kHz {want:?}");
        assert_eq!(
            got.len(),
            want.len(),
            "{clip}: utterance count {got:?} vs {want:?}"
        );
        for (g, w) in got.iter().zip(want) {
            let ws = w["start_chunk"].as_i64().unwrap();
            assert!(
                (g.0 as i64 - ws).abs() <= 1,
                "{clip}: start {} vs {ws}",
                g.0
            );
            match (g.1, w["end_chunk"].as_i64()) {
                (Some(ge), Some(we)) => {
                    assert!((ge as i64 - we).abs() <= 1, "{clip}: end {ge} vs {we}")
                }
                (None, None) => {}
                other => panic!("{clip}: end mismatch {other:?}"),
            }
        }
    }
}
