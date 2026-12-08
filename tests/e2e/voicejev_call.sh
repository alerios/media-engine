#!/usr/bin/env bash
# Scripted voice-jev call through the engine: SIPp plays a clip, voice-app (DIALOGUE=confirm_only)
# decides, the engine sends BYE, and voice-app's newest call log gives the final reason.
#   usage: VOICEAPP_CALLS_DIR=<dir> [E2E_SIP_PORT=15060] bash tests/e2e/voicejev_call.sh <yes-book-it|angry-wants-human|different-day>
# Assumes the engine stack (media-engine; APP_ROUTES pointing at
# voice-app) and voice-app are ALREADY running; tests/e2e/run_voicejev_local.sh starts and tears down all of it.
set -uo pipefail
cd "$(dirname "$0")/../.."

clip="${1:?usage: voicejev_call.sh <yes-book-it|angry-wants-human|different-day>}"
case "$clip" in
  yes-book-it) want=booked ;;
  different-day) want=transfer ;;
  angry-wants-human) want=transfer ;;
  *) echo "unknown clip: $clip" >&2; exit 2 ;;
esac
: "${VOICEAPP_CALLS_DIR:?set VOICEAPP_CALLS_DIR to the CALLS_DIR of voice-app}"
E2E_SIP_PORT="${E2E_SIP_PORT:-5060}"
default_routes='{"*":"ws://127.0.0.1:8100/app"}'
COMPOSE=(docker compose -p media-engine-e2e -f deploy/compose/docker-compose.yml --profile e2e)
APP_ROUTES="${APP_ROUTES:-$default_routes}"
export SIP_BIND="127.0.0.1:${E2E_SIP_PORT}" SIP_ADVERTISE_IP=127.0.0.1 APP_ROUTES
mkdir -p "$VOICEAPP_CALLS_DIR"
marker="$(mktemp)"; trap 'rm -f "$marker"' EXIT
sleep 1; touch "$marker"; sleep 1   # mtime granularity: only logs newer than this belong to this call

gen=tests/sipp/.gen; mkdir -p "$gen"
run="$(date +%s%N)"
sed -e "s/@CLIP@/${clip}/g" -e "s/@RUN@/${run}/g" tests/sipp/uac_voicejev.xml > "$gen/uac_voicejev_${clip}.xml"

t0=$(date +%s.%N)
timeout 150 "${COMPOSE[@]}" run --rm -T sipp "127.0.0.1:${E2E_SIP_PORT}" -sf /work/tests/sipp/.gen/uac_voicejev_${clip}.xml \
  -cid_str "${run}-%u@%s" -i 127.0.0.1 -mi 127.0.0.1 -m 1 -timeout 90s -nostdin
rc=$?
t1=$(date +%s.%N)
if [ "$rc" -ne 0 ]; then echo "VOICEJEV FAIL ($clip): sipp exited with $rc (no BYE within 30 s, or scenario error)" >&2; exit 1; fi
printf 'call duration (INVITE to BYE answered, incl. container start): %.1f s\n' "$(echo "$t1 - $t0" | bc -l)"

# voice-app writes the log on close; give it a moment.
log=""
for _ in $(seq 1 20); do
  log="$(find "$VOICEAPP_CALLS_DIR" -name '*.json' -newer "$marker" -printf '%T@ %p\n' | sort -n | tail -1 | cut -d' ' -f2-)"
  [ -n "$log" ] && [ "$(jq -r '.reason // empty' "$log" 2>/dev/null)" != "" ] && break
  sleep 0.5
done
[ -n "$log" ] || { echo "VOICEJEV FAIL ($clip): no new call log in $VOICEAPP_CALLS_DIR" >&2; exit 1; }

echo "call log: $log"
jq -c '{call_sid, reason, first_prompt_ms}' "$log"
echo "turns (decision per voice turn; speech end -> decision in ms, engine part in ms):"
jq -r '.turns[] | select(.answers != null) | (.answers.confirm // {}) as $c
  | "  \(.turnId) source=\(.source) confirm=\($c.choice // "-") p=\(($c.probabilities // {})[$c.choice // ""] // "-") wants_human_noul=\(.answers.wants_human.noul // "-") speechEndToDecisionMs=\(.timing.speechEndToDecisionMs // "-") engineMs=\(.timing.engineMs // "-") outcome=\(.outcome)"' "$log"
echo "first_prompt_ms (media connect -> first prompt frame) = $(jq -r '.first_prompt_ms // "-"' "$log")"
got="$(jq -r '.reason' "$log")"
echo "reason=${got} expected=${want}"
if [ "$got" != "$want" ]; then echo "VOICEJEV FAIL ($clip): reason '${got}' != '${want}'" >&2; exit 1; fi
echo "VOICEJEV PASS ($clip)"
