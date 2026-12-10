#!/usr/bin/env bash
# Local repeatable run: Decision Engine + voice-app (from VOICE_JEV_DIR) + the engine compose stack,
# then both clips through tests/e2e/voicejev_call.sh, then teardown (trap). Needs no secrets of its own:
# voice-jev loads its own .env (e.g. for DECISION_PROFILE=gemini-default); nothing is passed via compose.
#   [DECISION_PROFILE=mock-default] [TTS_PROVIDER=mock] [E2E_SIP_PORT=15060] bash tests/e2e/run_voicejev_local.sh
set -uo pipefail
cd "$(dirname "$0")/../.."
ROOT="$PWD"
VOICE_JEV_DIR="$(cd "${VOICE_JEV_DIR:-../voice-jev}" && pwd)" || { echo "VOICE_JEV_DIR not found" >&2; exit 1; }
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export E2E_SIP_PORT="${E2E_SIP_PORT:-5060}"
export SIP_BIND="127.0.0.1:${E2E_SIP_PORT}" SIP_ADVERTISE_IP=127.0.0.1
export MEDIA_ENGINE_HEALTH=127.0.0.1:9001
export RTP_PORT_MIN="${RTP_PORT_MIN:-20000}" RTP_PORT_MAX="${RTP_PORT_MAX:-20999}"
export APP_ROUTES='{"*":"ws://127.0.0.1:8100/app","outbound":"ws://127.0.0.1:8100/app"}'
DECISION_PROFILE="${DECISION_PROFILE:-mock-default}"
TTS_PROVIDER="${TTS_PROVIDER:-mock}"
WORK="${E2E_WORK_DIR:-$(mktemp -d)}"; mkdir -p "$WORK"
export VOICEAPP_CALLS_DIR="$WORK/calls"; mkdir -p "$VOICEAPP_CALLS_DIR"
CLIPS="${CLIPS:-yes-book-it angry-wants-human}"
# OUTBOUND_CLIPS (default empty): e.g. "person_yes voicemail voicemail-after-ringtone screener" also runs each outbound clip
# (tests/e2e/voicejev_outbound_call.sh) after the inbound ones. Outbound pins its own engine settings and a per-run token.
OUTBOUND_CLIPS="${OUTBOUND_CLIPS:-}"
if [ -n "$OUTBOUND_CLIPS" ]; then
  export OUTBOUND_TO_ALLOW=127.0.0.1 OUTBOUND_PROXY_URI="" OUTBOUND_MAX_CONCURRENT=100 OUTBOUND_CPS=10 CALLS_API_BIND=127.0.0.1:9080
  { set +x; } 2>/dev/null
  CALLS_API_TOKEN="$(python3 -I -c 'import secrets;print(secrets.token_hex(24))')"; export CALLS_API_TOKEN
fi
COMPOSE=(docker compose -p media-engine-e2e -f deploy/compose/docker-compose.yml --profile e2e)
STATUS=0; PIDS=()

cleanup() {
  if [ "$STATUS" -ne 0 ]; then
    echo "---- FAILURE: logs ($WORK) ----" >&2
    for f in decision-engine voice-app; do echo "== $f"; tail -n 80 "$WORK/$f.log" 2>/dev/null; done
    "${COMPOSE[@]}" logs --no-color --tail=150 2>&1 || true
  fi
  "${COMPOSE[@]}" down --remove-orphans -t 5 >/dev/null 2>&1 || true
  for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null; done
  for p in "${PIDS[@]}"; do wait "$p" 2>/dev/null; done
  exit "$STATUS"
}
trap cleanup EXIT INT TERM

if [ -n "$OUTBOUND_CLIPS" ]; then for t in jq bc; do command -v "$t" >/dev/null || { echo "FAIL: $t is required for OUTBOUND_CLIPS" >&2; STATUS=1; exit 1; }; done; fi

PORTS=(9001 8088 8100 "$E2E_SIP_PORT"); [ -n "$OUTBOUND_CLIPS" ] && PORTS+=(9080)
for p in "${PORTS[@]}"; do
  if ss -H -tln "sport = :$p" | grep -q .; then echo "FAIL: TCP port $p is in use" >&2; STATUS=1; exit 1; fi
done
if ss -H -uln "sport = :${E2E_SIP_PORT}" | grep -q .; then echo "FAIL: UDP ${E2E_SIP_PORT} in use; set E2E_SIP_PORT" >&2; STATUS=1; exit 1; fi
if ss -H -uln "sport >= :${RTP_PORT_MIN} and sport <= :${RTP_PORT_MAX}" | grep -q .; then
  echo "FAIL: a UDP port in ${RTP_PORT_MIN}-${RTP_PORT_MAX} is in use" >&2; STATUS=1; exit 1; fi

waitfor() { # url name secs
  local deadline=$((SECONDS + $3))
  until [ "$(curl -s -o /dev/null -w '%{http_code}' "$1")" = "200" ]; do
    [ "$SECONDS" -ge "$deadline" ] && { echo "FAIL: $2 not healthy within $3 s" >&2; STATUS=1; exit 1; }
    sleep 1
  done
}

echo "decision profile=$DECISION_PROFILE tts=$TTS_PROVIDER work=$WORK"
( cd "$VOICE_JEV_DIR/engine" && exec uv run uvicorn --factory decision_engine.api:app --host 127.0.0.1 --port 8088 ) \
  >"$WORK/decision-engine.log" 2>&1 & PIDS+=($!)
waitfor http://127.0.0.1:8088/healthz decision-engine 90
( cd "$VOICE_JEV_DIR/voice-app" && TTS_PROVIDER="$TTS_PROVIDER" DECISION_PROFILE="$DECISION_PROFILE" DIALOGUE=confirm_only \
  PUBLIC_WS_BASE=ws://127.0.0.1:8100 CALLS_DIR="$VOICEAPP_CALLS_DIR" \
  exec uv run uvicorn --factory voice_app.app:create_app --host 127.0.0.1 --port 8100 ) >"$WORK/voice-app.log" 2>&1 & PIDS+=($!)
waitfor http://127.0.0.1:8100/healthz voice-app 90

# NO_BUILD=1: use the existing media-engine:dev / media-engine-sipp:dev images (e.g. built with `docker build --network host`
# where the buildkit default network has no DNS).
if [ "${NO_BUILD:-0}" = 1 ]; then BUILD_FLAG=--no-build; else BUILD_FLAG=--build; timeout "${E2E_TIMEOUT_SECS:-1500}" "${COMPOSE[@]}" build sipp || { STATUS=1; exit 1; }; fi
timeout "${E2E_TIMEOUT_SECS:-1500}" "${COMPOSE[@]}" up -d $BUILD_FLAG media-engine || { STATUS=1; exit 1; }
waitfor http://127.0.0.1:9001/healthz "media-engine :9001" 60
source tests/e2e/wait_sip.sh
wait_sip_bound "$E2E_SIP_PORT" 30 || { STATUS=1; exit 1; }

for clip in $CLIPS; do
  echo "=== clip $clip ==="
  bash tests/e2e/voicejev_call.sh "$clip" || STATUS=1
done
for clip in $OUTBOUND_CLIPS; do
  echo "=== outbound clip $clip ==="
  bash tests/e2e/voicejev_outbound_call.sh "$clip" || STATUS=1
done
[ "$STATUS" -eq 0 ] && echo "ALL VOICEJEV CLIPS PASS"
