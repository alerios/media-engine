#!/usr/bin/env bash
# End-to-end outbound call: POST /v1/calls dials a SIPp callee (UAS, plays a 1 kHz tone) in direct mode,
# echo-app answers the session, then DELETE /v1/calls/{id} ends the call. Ports are overridable:
#   NO_BUILD=1 E2E_SIP_PORT=15060 bash tests/e2e/outbound_call.sh
# -e is omitted on purpose: every step records STATUS and the EXIT trap prints logs and tears down.
set -uo pipefail
cd "$(dirname "$0")/../.."

export E2E_SIP_PORT="${E2E_SIP_PORT:-5060}"
UAS_PORT="${UAS_PORT:-15196}"
export SIP_BIND="127.0.0.1:${E2E_SIP_PORT}"
export SIP_ADVERTISE_IP="127.0.0.1"
export RTP_PORT_MIN="${RTP_PORT_MIN:-20000}"
export RTP_PORT_MAX="${RTP_PORT_MAX:-20999}"
export MEDIA_ENGINE_HEALTH="127.0.0.1:9001"
export APP_ROUTES='{"*":"ws://127.0.0.1:8091/app","outbound":"ws://127.0.0.1:8091/app"}'
export ECHO_PUBLIC_HOST="127.0.0.1"
export OUTBOUND_TO_ALLOW="127.0.0.1"
# Pin every setting that changes mode or limits so a developer's shell cannot alter the test.
export OUTBOUND_PROXY_URI=""
export OUTBOUND_MAX_CONCURRENT=100
export OUTBOUND_CPS=10
export CALLS_API_BIND="127.0.0.1:9080"
# Per-run secret, never printed, never written to a file. Tracing is switched off around its handling.
{ set +x; } 2>/dev/null
CALLS_API_TOKEN="$(python3 -I -c 'import secrets;print(secrets.token_hex(24))')"
export CALLS_API_TOKEN
E2E_TIMEOUT_SECS="${E2E_TIMEOUT_SECS:-1500}"
API="http://127.0.0.1:9080"
COMPOSE=(docker compose -p media-engine-e2e -f deploy/compose/docker-compose.yml --profile echo --profile e2e)

STATUS=0
STARTED=0   # set right before `compose up`: only then does cleanup tear the project down
WORK="$(mktemp -d)"
fail() { echo "E2E FAIL: $*" >&2; STATUS=1; }
logs() { "${COMPOSE[@]}" logs --no-color --tail=200 || true; }
cleanup() {
  if [ "$STARTED" = 1 ]; then
    [ "$STATUS" -ne 0 ] && logs
    "${COMPOSE[@]}" down --remove-orphans -t 5 || true
  fi
  rm -rf "$WORK"
  exit "$STATUS"
}
trap cleanup EXIT

# Calls API: the bearer token goes through curl's stdin config, never the command line.
api() { # api METHOD PATH [JSON] -> prints "<body>\n<status>"
  { set +x; } 2>/dev/null
  local m=$1 p=$2 d=${3:-}
  { printf 'header = "Authorization: Bearer %s"\n' "$CALLS_API_TOKEN"; } |
    curl -sS -K - -X "$m" -H 'Content-Type: application/json' ${d:+--data "$d"} -w '\n%{http_code}' "$API$p"
}
metric() { curl -s http://127.0.0.1:9001/metrics | awk -v n="$1" '$1==n{print $2; exit}'; }

# Pre-flight: fixed ports must be free (we never stop other software).
for p in 9001 8091 9080; do
  if ss -H -tln "sport = :$p" | grep -q .; then
    echo "E2E FAIL: TCP port $p is already in use; free it before running" >&2; STATUS=1; exit 1
  fi
done
for proto in t u; do
  if ss -H -${proto}ln "sport = :${E2E_SIP_PORT}" | grep -q .; then
    echo "E2E FAIL: port ${E2E_SIP_PORT} is in use; set E2E_SIP_PORT to a free port" >&2; STATUS=1; exit 1
  fi
done
if ss -H -uln "sport = :${UAS_PORT}" | grep -q .; then
  echo "E2E FAIL: UDP port ${UAS_PORT} (SIPp callee) is in use; set UAS_PORT" >&2; STATUS=1; exit 1
fi
if ss -H -uln "sport >= :${RTP_PORT_MIN} and sport <= :${RTP_PORT_MAX}" | grep -q .; then
  echo "E2E FAIL: a UDP port in ${RTP_PORT_MIN}-${RTP_PORT_MAX} (RTP) is in use; set RTP_PORT_MIN/RTP_PORT_MAX" >&2; STATUS=1; exit 1
fi

# 1. stack up
if [ "${NO_BUILD:-0}" = 1 ]; then BUILD_FLAG=--no-build; else BUILD_FLAG=--build; timeout "$E2E_TIMEOUT_SECS" "${COMPOSE[@]}" build sipp || { fail "build sipp image"; exit 1; }; fi
STARTED=1
timeout "$E2E_TIMEOUT_SECS" "${COMPOSE[@]}" up -d $BUILD_FLAG echo-app media-engine || { fail "compose up"; exit 1; }

# 2. wait for health
deadline=$((SECONDS + 60))
for url in http://127.0.0.1:9001/healthz http://127.0.0.1:8091/healthz; do
  until [ "$(curl -s -o /dev/null -w '%{http_code}' "$url")" = "200" ]; do
    if [ "$SECONDS" -ge "$deadline" ]; then fail "$url not 200 within 60s"; exit 1; fi
    sleep 1
  done
done
echo "media-engine health and echo-app are 200"
source tests/e2e/wait_sip.sh
wait_sip_bound "$E2E_SIP_PORT" 30 || { fail "media-engine did not bind SIP"; exit 1; }

# 3. the callee: SIPp UAS answering after 1 s and playing the tone; the pcap path is substituted into a temp copy.
sed 's#@PCAP@#/work/tests/sipp/pcap/tone_1khz_pcmu.pcap#' tests/sipp/uas_play.xml > "$WORK/uas_play.xml"
chmod -R a+rX "$WORK"
"${COMPOSE[@]}" run --rm -T -v "$WORK:/work/tmp:ro" sipp -sf /work/tmp/uas_play.xml \
  -i 127.0.0.1 -mi 127.0.0.1 -p "$UAS_PORT" -m 1 -timeout 60s -nostdin >"$WORK/sipp.log" 2>&1 &
UAS_PID=$!
deadline=$((SECONDS + 60))
until ss -H -uln "sport = :${UAS_PORT}" | grep -q .; do
  if ! kill -0 "$UAS_PID" 2>/dev/null; then cat "$WORK/sipp.log" >&2; fail "SIPp callee exited before listening"; exit 1; fi
  if [ "$SECONDS" -ge "$deadline" ]; then fail "SIPp callee not listening on UDP ${UAS_PORT} within 60s"; exit 1; fi
  sleep 1
done

# 4. place the call
resp="$(api POST /v1/calls "{\"to\":\"sip:callee@127.0.0.1:${UAS_PORT}\",\"app\":\"outbound\",\"timeoutSecs\":20}")"
code="$(printf '%s\n' "$resp" | tail -n1)"
body="$(printf '%s\n' "$resp" | sed '$d')"
if [ "$code" != 201 ]; then fail "POST /v1/calls -> $code: $body"; exit 1; fi
call_id="$(printf '%s' "$body" | python3 -I -c 'import json,sys;print(json.load(sys.stdin)["callId"])')"
state="$(printf '%s' "$body" | python3 -I -c 'import json,sys;print(json.load(sys.stdin)["state"])')"
[ "$state" = dialing ] || { fail "initial state is '$state', not dialing"; exit 1; }
echo "placed outbound call (state=$state)"

# 5. wait until answered, with the app session up
enc="$(python3 -I -c 'import sys,urllib.parse;print(urllib.parse.quote(sys.argv[1],safe=""))' "$call_id")"
deadline=$((SECONDS + 30)); answered=0
while [ "$SECONDS" -lt "$deadline" ]; do
  g="$(api GET "/v1/calls/$enc")"
  if [ "$(printf '%s\n' "$g" | tail -n1)" = 200 ]; then
    j="$(printf '%s\n' "$g" | sed '$d')"
    s="$(printf '%s' "$j" | python3 -I -c 'import json,sys;d=json.load(sys.stdin);print(d.get("direction",""),d.get("state",""))')"
    [ "$s" = "outbound answered" ] && { answered=1; break; }
  fi
  sleep 1
done
[ "$answered" = 1 ] || { fail "call never reached direction=outbound state=answered (last: ${s:-none})"; exit 1; }
echo "call answered, direction=outbound"

# 6. media: the tone is echoed back by echo-app
deadline=$((SECONDS + 15)); out=0
while [ "$SECONDS" -lt "$deadline" ]; do
  out="$(metric rtp_packets_out_total)"
  awk -v v="${out:-0}" 'BEGIN{exit !(v>=100)}' && break
  sleep 1
done
echo "rtp_packets_out_total=${out:-<missing>}"
awk -v v="${out:-0}" 'BEGIN{exit !(v>=100)}' || { fail "rtp_packets_out_total=${out:-<missing>} < 100"; exit 1; }

# 7. end the call from the API (deterministic; echo-app never hangs up)
r="$(api DELETE "/v1/calls/$enc")"
dcode="$(printf '%s\n' "$r" | tail -n1)"
[ "$dcode" = 204 ] || { fail "DELETE /v1/calls -> $dcode (expected 204)"; exit 1; }
if ! timeout 30 tail --pid="$UAS_PID" -f /dev/null; then fail "SIPp callee still running"; exit 1; fi
wait "$UAS_PID"; rc=$?
if [ "$rc" -ne 0 ]; then cat "$WORK/sipp.log" >&2; fail "sipp callee exited with $rc"; exit 1; fi

# 8. outcome counter
ans="$(curl -s http://127.0.0.1:9001/metrics | awk '$1=="outbound_calls_total{outcome=\"answered\"}"{print $2; exit}')"
echo "outbound_calls_total{outcome=\"answered\"}=${ans:-<missing>}"
awk -v v="${ans:-0}" 'BEGIN{exit !(v==1)}' || { fail "outbound_calls_total{outcome=\"answered\"} != 1"; exit 1; }
echo "E2E PASS"
