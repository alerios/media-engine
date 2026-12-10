#!/usr/bin/env bash
# End-to-end check of the example call apps in examples/ (the code docs/quickstart.md walks through):
#   1. inbound  -> examples/node-ivr         SIPp caller sends a tone, then DTMF '#'; the IVR beeps and hangs up
#   2. inbound  -> examples/python-listener  SIPp caller plays a speech clip; the listener records it and hangs up
#   3. outbound -> examples/node-ivr         POST /v1/calls dials a SIPp callee that sends '#'; the IVR hangs up
# The engine routes by the dialled user: "ivr" and "rec" (APP_ROUTES). Needs docker (engine + SIPp images),
# node >= 18 with npm, python3 >= 3.10 with venv, curl and jq.
#   [NO_BUILD=1] [E2E_SIP_PORT=15060] bash tests/e2e/examples_call.sh
set -uo pipefail
cd "$(dirname "$0")/../.."
ROOT="$PWD"

export E2E_SIP_PORT="${E2E_SIP_PORT:-5060}"
export SIP_BIND="127.0.0.1:${E2E_SIP_PORT}" SIP_ADVERTISE_IP=127.0.0.1 MEDIA_ENGINE_HEALTH=127.0.0.1:9001
export RTP_PORT_MIN="${RTP_PORT_MIN:-20000}" RTP_PORT_MAX="${RTP_PORT_MAX:-20999}"
export APP_ROUTES='{"ivr":"ws://127.0.0.1:8080/app","rec":"ws://127.0.0.1:8090/app","*":"ws://127.0.0.1:8080/app"}'
export OUTBOUND_TO_ALLOW=127.0.0.1 CALLS_API_BIND=127.0.0.1:9080
{ set +x; } 2>/dev/null
CALLS_API_TOKEN="$(python3 -I -c 'import secrets;print(secrets.token_hex(24))')"; export CALLS_API_TOKEN
UAS_PORT="${UAS_PORT:-15199}"
COMPOSE=(docker compose -p media-engine-e2e -f deploy/compose/docker-compose.yml --profile e2e)
WORK="$(mktemp -d)"; GEN=tests/sipp/.gen; mkdir -p "$GEN"
STATUS=0; PIDS=()
fail() { echo "EXAMPLES FAIL: $*" >&2; STATUS=1; }

cleanup() {
  if [ "$STATUS" -ne 0 ]; then
    for f in ivr listener; do echo "== $f log"; tail -n 60 "$WORK/$f.log" 2>/dev/null; done
    "${COMPOSE[@]}" logs --no-color --tail=120 media-engine 2>&1 || true
  fi
  "${COMPOSE[@]}" down --remove-orphans -t 5 >/dev/null 2>&1 || true
  for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null; done
  for p in "${PIDS[@]}"; do wait "$p" 2>/dev/null; done
  rm -rf "$WORK" "$GEN"/examples_*.xml
  exit "$STATUS"
}
trap cleanup EXIT INT TERM

for t in node npm python3 curl jq docker; do command -v "$t" >/dev/null || { fail "$t is required"; exit 1; }; done
for p in 9001 9080 8080 8090 "$E2E_SIP_PORT"; do
  if ss -H -tln "sport = :$p" | grep -q .; then fail "TCP port $p is in use"; exit 1; fi
done
for p in "$E2E_SIP_PORT" "$UAS_PORT"; do
  if ss -H -uln "sport = :$p" | grep -q .; then fail "UDP port $p is in use (set E2E_SIP_PORT / UAS_PORT)"; exit 1; fi
done

waitfor() { # url name secs
  local deadline=$((SECONDS + $3))
  until [ "$(curl -s -o /dev/null -w '%{http_code}' "$1")" = "200" ]; do
    [ "$SECONDS" -ge "$deadline" ] && { fail "$2 not ready within $3 s"; exit 1; }
    sleep 1
  done
}
api() { # METHOD PATH [JSON]; the token goes through curl's stdin config, never the command line
  printf 'header = "Authorization: Bearer %s"\n' "$CALLS_API_TOKEN" |
    curl -sS -K - -X "$1" -H 'Content-Type: application/json' ${3:+--data "$3"} -w '\n%{http_code}' "http://127.0.0.1:9080$2"
}

# --- the two example apps, exactly as the quickstart runs them ---
( cd examples/node-ivr && { [ -d node_modules ] || npm ci --no-audit --no-fund >/dev/null; } && exec node ivr.js ) >"$WORK/ivr.log" 2>&1 &
PIDS+=($!)
( cd examples/python-listener && { [ -x .venv/bin/python ] || { python3 -m venv .venv && .venv/bin/pip install -q -r requirements.txt; }; } &&
  MAX_SECONDS=8 exec .venv/bin/python -u listener.py ) >"$WORK/listener.log" 2>&1 &
PIDS+=($!)
for _ in $(seq 1 120); do
  grep -q 'node-ivr on' "$WORK/ivr.log" && grep -q 'python-listener on' "$WORK/listener.log" && break; sleep 1
done
grep -q 'node-ivr on' "$WORK/ivr.log" || { fail "node-ivr did not start"; exit 1; }
grep -q 'python-listener on' "$WORK/listener.log" || { fail "python-listener did not start"; exit 1; }
rm -rf examples/python-listener/recordings

# --- the engine ---
if [ "${NO_BUILD:-0}" = 1 ]; then BUILD_FLAG=--no-build; else BUILD_FLAG=--build; timeout 1500 "${COMPOSE[@]}" build sipp || { fail "build sipp"; exit 1; }; fi
# /healthz answers before SIP binds, so wait for the SIP port itself. CI runs this right after other e2e scripts on the
# same port; a socket that is still closing makes the bind fail and the engine exit, so wait for the port and retry once.
sip_free() { ! ss -H -uan "sport = :$E2E_SIP_PORT" | grep -q . && ! ss -H -tan "sport = :$E2E_SIP_PORT" | grep -q .; }
sip_bound() { ss -H -uln "sport = :$E2E_SIP_PORT" | grep -q .; }
start_engine() {
  for _ in $(seq 1 15); do sip_free && break; sleep 1; done
  timeout 1500 "${COMPOSE[@]}" up -d $BUILD_FLAG media-engine || return 1
  waitfor http://127.0.0.1:9001/healthz "media-engine :9001" 60
  for _ in $(seq 1 20); do
    sip_bound && return 0
    [ -n "$("${COMPOSE[@]}" ps -q --status running media-engine)" ] || break
    sleep 1
  done
  echo "media-engine did not bind SIP port $E2E_SIP_PORT; sockets on it:" >&2
  ss -H -uanp "sport = :$E2E_SIP_PORT" >&2; ss -H -tanp "sport = :$E2E_SIP_PORT" >&2
  "${COMPOSE[@]}" logs --no-color --tail=20 media-engine >&2
  return 1
}
start_engine || { echo "retrying the engine start once" >&2; "${COMPOSE[@]}" rm -sf media-engine >/dev/null 2>&1; sleep 3; start_engine; } ||
  { fail "media-engine did not start (SIP port $E2E_SIP_PORT)"; exit 1; }

sipp() { timeout 120 "${COMPOSE[@]}" run --rm -T sipp "$@" -i 127.0.0.1 -mi 127.0.0.1 -m 1 -nostdin >"$WORK/sipp.log" 2>&1; }

# 1. inbound to the IVR: 5 s of tone, then '#'; the IVR beeps once and hangs up (SIPp requires the engine's BYE)
echo "=== 1. inbound call -> node-ivr"
sipp "127.0.0.1:${E2E_SIP_PORT}" -sf /work/tests/sipp/uac_dtmf.xml -s ivr -cid_str "ex-ivr-%u@%s" -timeout 40s ||
  { cat "$WORK/sipp.log"; fail "inbound IVR call: sipp did not get the engine's BYE"; }
sleep 1
for want in 'session:new inbound' 'dtmf #' 'collected digits ""' 'mark bye played' 'verb:hook ivr-done' 'call:status completed'; do
  grep -qF "$want" "$WORK/ivr.log" || fail "inbound IVR: '$want' not in the app log"
done

# 2. inbound to the listener: the caller plays a speech clip; the listener records 8 s, then hangs up
echo "=== 2. inbound call -> python-listener"
sed -e "s/@CLIP@/yes-book-it/g" -e "s/@RUN@/ex$$/g" tests/sipp/uac_voicejev.xml > "$GEN/examples_uac_clip.xml"
sipp "127.0.0.1:${E2E_SIP_PORT}" -sf /work/tests/sipp/.gen/examples_uac_clip.xml -s rec -cid_str "ex-rec-%u@%s" -timeout 60s ||
  { cat "$WORK/sipp.log"; fail "listener call: sipp did not get the engine's BYE"; }
sleep 1
for want in 'session:new inbound' 'media open' 'verb:hook listener-done' 'call:status completed'; do
  grep -qF "$want" "$WORK/listener.log" || fail "listener: '$want' not in the app log"
done
wavf="$(ls examples/python-listener/recordings/*.wav 2>/dev/null | head -1)"
if [ -z "$wavf" ]; then fail "listener: no recording"; else
  python3 -I - "$wavf" <<'EOF' || fail "listener: recording too short or silent"
import sys, wave, array, math
w = wave.open(sys.argv[1]); n = w.getnframes(); r = w.getframerate(); a = array.array("h", w.readframes(n))
rms = math.sqrt(sum(x * x for x in a) / max(1, len(a)))
print(f"recording {sys.argv[1]}: {n / r:.2f} s at {r} Hz, rms {rms:.0f}")
sys.exit(0 if n / r >= 3 and r == 16000 and rms > 100 else 1)
EOF
fi

# 3. outbound to the IVR: POST /v1/calls; the SIPp callee answers, sends a tone and '#'; the IVR hangs up
echo "=== 3. outbound call (POST /v1/calls) -> node-ivr"
python3 -I - tests/sipp/uas_play.xml "$GEN/examples_uas_dtmf.xml" <<'EOF'
import sys
s = open(sys.argv[1]).read()
play = '<exec play_pcap_audio="@PCAP@"/>\n    </action>\n  </nop>'
assert play in s
s = s.replace(play, '<exec play_pcap_audio="/work/tests/sipp/pcap/tone_1khz_pcmu.pcap"/>\n    </action>\n  </nop>\n'
              '  <pause milliseconds="5500"/>\n  <nop>\n    <action>\n'
              '      <exec play_pcap_audio="/work/tests/sipp/pcap/dtmf_hash_2833.pcap"/>\n    </action>\n  </nop>')
open(sys.argv[2], "w").write(s)
EOF
before=$(wc -l < "$WORK/ivr.log")
timeout 120 "${COMPOSE[@]}" run --rm -T sipp -sf /work/tests/sipp/.gen/examples_uas_dtmf.xml -p "$UAS_PORT" \
  -i 127.0.0.1 -mi 127.0.0.1 -m 1 -timeout 60s -nostdin >"$WORK/uas.log" 2>&1 &
UAS=$!
for _ in $(seq 1 60); do ss -H -uln "sport = :${UAS_PORT}" | grep -q . && break; sleep 1; done
resp="$(api POST /v1/calls "{\"to\":\"sip:ivr@127.0.0.1:${UAS_PORT}\",\"app\":\"ivr\",\"timeoutSecs\":20}")"
code="$(printf '%s\n' "$resp" | tail -n1)"; body="$(printf '%s\n' "$resp" | sed '$d')"
[ "$code" = 201 ] || fail "POST /v1/calls -> $code $body"
callid="$(printf '%s' "$body" | jq -r '.callId // empty')"
echo "placed callId=$callid"
wait "$UAS" || { cat "$WORK/uas.log"; fail "outbound: the SIPp callee did not get the engine's BYE"; }
sleep 1
tail -n +"$((before + 1))" "$WORK/ivr.log" > "$WORK/ivr.outbound.log"
for want in "session:new outbound call_id=${callid}" 'dtmf #' 'verb:hook ivr-done' 'call:status completed'; do
  grep -qF "$want" "$WORK/ivr.outbound.log" || fail "outbound IVR: '$want' not in the app log"
done
state="$(api GET "/v1/calls/${callid}" | sed '$d' | jq -r '.state // empty')"
echo "GET /v1/calls/${callid} state=${state:-<gone>}"

[ "$STATUS" -eq 0 ] && echo "EXAMPLES PASS 3/3"
