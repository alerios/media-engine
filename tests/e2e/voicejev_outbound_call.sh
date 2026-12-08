#!/usr/bin/env bash
# Scripted OUTBOUND voice-jev call: POST /v1/calls dials a SIPp callee (UAS) that plays an answer clip; voice-app
# (outbound_amd dialogue) classifies the answer, hangs up, and its call log (engineCallId == the 201 callId) gives the
# final reason.
#   usage: VOICEAPP_CALLS_DIR=<dir> [E2E_SIP_PORT=15060] bash tests/e2e/voicejev_outbound_call.sh \
#            <person_yes|voicemail|voicemail-after-ringtone|screener>
# Assumes the engine stack (media-engine with APP_ROUTES containing "outbound", OUTBOUND_TO_ALLOW=127.0.0.1 and
# CALLS_API_TOKEN in the environment) and voice-app are ALREADY running; run_voicejev_local.sh starts and tears down all of it.
set -uo pipefail
cd "$(dirname "$0")/../.."

clip="${1:?usage: voicejev_outbound_call.sh <person_yes|voicemail|voicemail-after-ringtone|screener>}"
case "$clip" in
  person_yes) want=booked ;;
  voicemail) want=voicemail_left ;;
  voicemail-after-ringtone) want=voicemail_left ;;
  screener) want=screened ;;
  *) echo "unknown clip: $clip" >&2; exit 2 ;;
esac
: "${VOICEAPP_CALLS_DIR:?set VOICEAPP_CALLS_DIR to the CALLS_DIR of voice-app}"
for t in jq bc; do command -v "$t" >/dev/null || { echo "VOICEJEV OUTBOUND FAIL: $t is required" >&2; exit 1; }; done
{ set +x; } 2>/dev/null
: "${CALLS_API_TOKEN:?set CALLS_API_TOKEN (the Calls API token of the engine)}"
UAS_PORT="${UAS_PORT:-15197}"
API="http://127.0.0.1:9080"
COMPOSE=(docker compose -p media-engine-e2e -f deploy/compose/docker-compose.yml --profile e2e)
pcap="/work/tests/sipp/pcap/amd_${clip}_pcmu.pcap"
[ -f "tests/sipp/pcap/amd_${clip}_pcmu.pcap" ] || { echo "VOICEJEV OUTBOUND FAIL ($clip): pcap missing" >&2; exit 1; }
mkdir -p "$VOICEAPP_CALLS_DIR"
WORK="$(mktemp -d)"; marker="$WORK/marker"
UAS_PID=""
trap '[ -n "$UAS_PID" ] && kill "$UAS_PID" 2>/dev/null; rm -rf "$WORK"' EXIT

api() { # api METHOD PATH [JSON] -> "<body>\n<status>"; the token goes through curl's stdin config only
  { set +x; } 2>/dev/null
  local m=$1 p=$2 d=${3:-}
  { printf 'header = "Authorization: Bearer %s"\n' "$CALLS_API_TOKEN"; } |
    curl -sS -K - -X "$m" -H 'Content-Type: application/json' ${d:+--data "$d"} -w '\n%{http_code}' "$API$p"
}

if ss -H -uln "sport = :${UAS_PORT}" | grep -q .; then echo "VOICEJEV OUTBOUND FAIL ($clip): UDP ${UAS_PORT} in use; set UAS_PORT" >&2; exit 1; fi
sed "s#@PCAP@#${pcap}#" tests/sipp/uas_play.xml > "$WORK/uas_play.xml"
chmod -R a+rX "$WORK"
sleep 1; touch "$marker"; sleep 1   # only call logs newer than this belong to this call

"${COMPOSE[@]}" run --rm -T -v "$WORK:/work/tmp:ro" sipp -sf /work/tmp/uas_play.xml \
  -i 127.0.0.1 -mi 127.0.0.1 -p "$UAS_PORT" -m 1 -timeout 90s -nostdin >"$WORK/sipp.log" 2>&1 &
UAS_PID=$!
deadline=$((SECONDS + 60))
until ss -H -uln "sport = :${UAS_PORT}" | grep -q .; do
  if ! kill -0 "$UAS_PID" 2>/dev/null; then cat "$WORK/sipp.log" >&2; echo "VOICEJEV OUTBOUND FAIL ($clip): SIPp callee exited early" >&2; exit 1; fi
  [ "$SECONDS" -ge "$deadline" ] && { echo "VOICEJEV OUTBOUND FAIL ($clip): SIPp callee not listening" >&2; exit 1; }
  sleep 1
done

t0=$(date +%s.%N)
resp="$(api POST /v1/calls "{\"to\":\"sip:callee@127.0.0.1:${UAS_PORT}\",\"app\":\"outbound\",\"timeoutSecs\":20}")"
code="$(printf '%s\n' "$resp" | tail -n1)"
if [ "$code" != 201 ]; then echo "VOICEJEV OUTBOUND FAIL ($clip): POST /v1/calls -> $code: $(printf '%s\n' "$resp" | sed '$d')" >&2; exit 1; fi
callid="$(printf '%s\n' "$resp" | sed '$d' | jq -r '.callId // empty')"
[ -n "$callid" ] || { echo "VOICEJEV OUTBOUND FAIL ($clip): no callId in the 201 response" >&2; exit 1; }
echo "placed outbound call callId=$callid"

# the callee ends when the engine BYEs it (voice-app hangs up at the end of the dialogue)
if ! timeout 100 tail --pid="$UAS_PID" -f /dev/null; then echo "VOICEJEV OUTBOUND FAIL ($clip): call did not end within 100 s" >&2; exit 1; fi
wait "$UAS_PID"; rc=$?; UAS_PID=""
t1=$(date +%s.%N)
if [ "$rc" -ne 0 ]; then cat "$WORK/sipp.log" >&2; echo "VOICEJEV OUTBOUND FAIL ($clip): sipp callee exited with $rc" >&2; exit 1; fi
printf 'call duration (POST to BYE): %.1f s\n' "$(echo "$t1 - $t0" | bc -l)"

# The engine's callId is not voice-app's call_sid (session:new carries a fresh call_sid), but it IS the app's
# data.call_id, which voice-app writes into its call log as top-level `engineCallId`: the log is matched on
# engineCallId == callId. An older voice-app writes no engineCallId; then the log is tied to this call by "newest
# after the marker" and by being the ONLY new one (with a note).
by_id() { # the new call log whose engineCallId is $callid (empty if none)
  find "$VOICEAPP_CALLS_DIR" -name '*.json' -newer "$marker" -print0 |
    xargs -0 -r jq -r --arg id "$callid" 'select(.engineCallId == $id) | input_filename' 2>/dev/null | head -n1
}
have_ids() { # any new call log carries engineCallId (a voice-app that writes it)
  find "$VOICEAPP_CALLS_DIR" -name '*.json' -newer "$marker" -print0 |
    xargs -0 -r jq -r 'select(has("engineCallId")) | input_filename' 2>/dev/null | grep -q .
}
log=""; match=""
for _ in $(seq 1 20); do
  log="$(by_id)"
  if [ -n "$log" ]; then match=id
  elif ! have_ids; then
    log="$(find "$VOICEAPP_CALLS_DIR" -name '*.json' -newer "$marker" -printf '%T@ %p\n' | sort -n | tail -1 | cut -d' ' -f2-)"
    match=marker
  fi
  [ -n "$log" ] && [ "$(jq -r '.reason // empty' "$log" 2>/dev/null)" != "" ] && break
  sleep 0.5
done
if [ "$match" = marker ]; then
  echo "note: no call log carries engineCallId (older voice-app); matching the newest log after the marker"
  nlogs="$(find "$VOICEAPP_CALLS_DIR" -name '*.json' -newer "$marker" | wc -l)"
  [ "$nlogs" -le 1 ] || { echo "VOICEJEV OUTBOUND FAIL ($clip): $nlogs call logs appeared during this call (expected 1)" >&2; exit 1; }
fi
[ -n "$log" ] || { echo "VOICEJEV OUTBOUND FAIL ($clip): no call log for callId $callid in $VOICEAPP_CALLS_DIR" >&2; exit 1; }
echo "call log: $log (matched by ${match})"
jq -c '{call_sid, engineCallId, reason, first_prompt_ms}' "$log"
jq -r '.turns[] | select(.answers != null) | "  \(.turnId) source=\(.source) answers=\(.answers | tojson) outcome=\(.outcome)"' "$log" 2>/dev/null
got="$(jq -r '.reason' "$log")"
echo "reason=${got} expected=${want}"
if [ "$got" != "$want" ]; then echo "FAIL ${clip} ${got} (expected ${want})" >&2; exit 1; fi
echo "PASS ${clip} ${got}"
