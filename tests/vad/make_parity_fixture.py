"""Writes crates/engine-vad/tests/fixtures/parity.json from voice-app's TurnDetector.

Run once (needs voice-app's venv and sox):
  cd /home/arios/Tech/voice-jev/voice-app && uv run python -I <this file>
Chunk indices are ms / 32 (one Silero step). An utterance still open at the end of the clip has end_chunk null.
"""
import json
import subprocess
import tempfile
from pathlib import Path

from voice_app.audio import FRAME_BYTES, frames
from voice_app.vad import CHUNK_MS, SileroVad, SpeechEnd, SpeechStart, TurnDetector

ROOT = Path(__file__).resolve().parents[2]
MEDIA = ROOT / "docs/demo/media"
OUT = ROOT / "crates/engine-vad/tests/fixtures/parity.json"
MODEL = Path("models/silero_vad.onnx")
CLIPS = ["yes-book-it", "angry-wants-human", "different-day"]


def caller_pcm(clip: str) -> bytes:
    with tempfile.TemporaryDirectory() as d:
        raw = Path(d) / "c.raw"
        subprocess.run(
            ["sox", str(MEDIA / f"{clip}_stereo.wav"), "-r", "16000", "-b", "16", "-c", "1",
             "-t", "raw", "-e", "signed-integer", str(raw), "remix", "1"],
            check=True,
        )
        return raw.read_bytes()


def main() -> None:
    model = MODEL if MODEL.exists() else ROOT / "models/silero_vad.onnx"
    out = {}
    for clip in CLIPS:
        det = TurnDetector(SileroVad(model_path=model))
        spans = []
        for f in frames(caller_pcm(clip)):
            for ev in det.feed(bytes(f)):
                if isinstance(ev, SpeechStart):
                    spans.append({"start_chunk": round(ev.at_ms / CHUNK_MS), "end_chunk": None})
                elif isinstance(ev, SpeechEnd):
                    spans[-1]["end_chunk"] = round(ev.at_ms / CHUNK_MS)
        out[clip] = spans
    OUT.write_text(json.dumps(out, indent=1) + "\n")
    print(json.dumps(out))


if __name__ == "__main__":
    main()
