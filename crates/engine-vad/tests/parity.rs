//! The Rust detector + tract model must find the same utterances as voice-app's TurnDetector
//! (fixture made by tests/vad/make_parity_fixture.py). Skipped when the model is not downloaded.

use std::path::PathBuf;
use std::process::Command;

use engine_vad::{CHUNK, Detector, VadEvent, VadParams, load_tract};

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
    let wav = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join(format!("../../docs/demo/media/{clip}_stereo.wav"));
    let out = std::env::temp_dir().join(format!("vad-parity-{clip}-{}.raw", std::process::id()));
    let st = Command::new("sox")
        .arg(&wav)
        .args([
            "-r",
            "16000",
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
    let mut factory = load_tract(&path).unwrap();
    eprintln!("load_tract (all buckets): {:?}", t0.elapsed());
    let mut model = factory().unwrap();
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/parity.json")).unwrap();
    for (clip, want) in fixture.as_object().unwrap() {
        let pcm = caller_pcm(clip);
        let mut det = Detector::new(VadParams::default());
        let mut state = vec![0.0f32; 2 * 128];
        let mut ctx = vec![0.0f32; 64];
        let mut spans: Vec<(u64, Option<u64>)> = Vec::new();
        for frame in pcm.chunks(320) {
            det.push(frame);
            while let Some((generation, chunk)) = det.next_for_inference() {
                let mut input = ctx.clone();
                input.extend_from_slice(&chunk);
                let p = model.run(&input, &mut state, 1).unwrap()[0];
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
    let mut factory = load_tract(&path).unwrap();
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
        let p1 = single.run(&row, &mut s1, 1).unwrap()[0];
        let mut input: Vec<f32> = (0..576).map(|_| noise()).collect();
        input.extend_from_slice(&row);
        input.extend((0..576).map(|_| noise()));
        let p3 = batched.run(&input, &mut s3, 3).unwrap();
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
