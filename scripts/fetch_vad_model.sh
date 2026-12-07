#!/usr/bin/env bash
# Download the Silero VAD v5 ONNX model (MIT licence) and verify its SHA-256.
# Usage: scripts/fetch_vad_model.sh [dest]   (default models/silero_vad.onnx, gitignored)
# No-op when dest already exists and matches the pinned hash; exits non-zero on mismatch.
set -euo pipefail
cd "$(dirname "$0")/.."
URL="https://github.com/snakers4/silero-vad/raw/master/src/silero_vad/data/silero_vad.onnx"
SHA256="f6f4407b41e05e277e7f5cfd9b9ae957b1dfe763c6076a934734c0b448e09b31"
OUT="${1:-models/silero_vad.onnx}"

if [ -f "$OUT" ] && [ "$(sha256sum "$OUT" | cut -d' ' -f1)" = "$SHA256" ]; then
  echo "$OUT present, sha256 ok"
  exit 0
fi
mkdir -p "$(dirname "$OUT")"
curl -fsSL "$URL" -o "$OUT.tmp"
GOT=$(sha256sum "$OUT.tmp" | cut -d' ' -f1)
if [ "$GOT" != "$SHA256" ]; then
  rm -f "$OUT.tmp"
  echo "SHA-256 mismatch: expected $SHA256 got $GOT" >&2
  exit 1
fi
mv "$OUT.tmp" "$OUT"
echo "$OUT downloaded, sha256 ok"
