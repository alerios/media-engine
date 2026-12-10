#!/usr/bin/env bash
# End-to-end media anchoring + forks: SIPp plays the router (leg B in, leg C out), a SIP dial-in fork
# with a token signed here, a REST WebSocket fork into a local sink, a re-INVITE handover on C, REST
# hangup, and a hosted call from an untrusted source (its X-Anchor-* must not reach the call app).
# Prints "PASS n/7" and exits 0 only when all seven assertions hold.
#   E2E_SIP_PORT=15060 bash tests/e2e/anchor_fork_e2e.sh      (NO_BUILD=1 reuses the images)
# Secrets: the fork token key and Calls API token are generated per run, never printed. The signed fork
# token goes to SIPp through a 0600 temp file (-inf), not argv; the file is removed on exit.
# -e is omitted on purpose: every assertion records its result and the EXIT trap tears down.
set -uo pipefail
cd "$(dirname "$0")/../.."

export E2E_SIP_PORT="${E2E_SIP_PORT:-5060}"
ROUTER_PORT="${ROUTER_PORT:-15291}"   # SIPp as the router: leg C's UAS
B_PORT=$((ROUTER_PORT + 1)); FORK_PORT=$((ROUTER_PORT + 2)); UNTRUSTED_PORT=$((ROUTER_PORT + 3))
SINK_PORT="${SINK_PORT:-18765}"
RTP_PORT_MIN="${RTP_PORT_MIN:-20000}"; RTP_PORT_MAX="${RTP_PORT_MAX:-20999}"
E2E_TIMEOUT_SECS="${E2E_TIMEOUT_SECS:-1500}"
API=http://127.0.0.1:9080
FORK_ALLOW='[{"id":"rec1","type":"recorder","streams":"dual","expected_source":"127.0.0.1"}]'

export SIP_BIND="127.0.0.1:${E2E_SIP_PORT}" SIP_ADVERTISE_IP=127.0.0.1 RTP_PORT_MIN RTP_PORT_MAX
export MEDIA_ENGINE_HEALTH=127.0.0.1:9001 CALLS_API_BIND=127.0.0.1:9080
export APP_ROUTES='{"*":"ws://127.0.0.1:8091/app"}' ECHO_PUBLIC_HOST=127.0.0.1
export ANCHOR_NEXT_HOP_URI="sip:127.0.0.1:${ROUTER_PORT}" ANCHOR_TRUSTED_SOURCES=127.0.0.1
export FORK_URL_ALLOWLIST=127.0.0.1
FORK_TOKEN_KEY="$(python3 -I -c 'import secrets;print(secrets.token_hex(32))')"
CALLS_API_TOKEN="$(python3 -I -c 'import secrets;print(secrets.token_hex(16))')"
export FORK_TOKEN_KEY CALLS_API_TOKEN

COMPOSE=(docker compose -p media-engine-e2e-anchor -f deploy/compose/docker-compose.yml --profile echo --profile e2e)
WORK="$(mktemp -d)"; mkdir "$WORK/inf"
PASS=0; STATUS=1; PIDS=()   # failing until all seven assertions pass
ok()   { PASS=$((PASS + 1)); echo "ok $1: $2"; }
fail() { echo "FAIL $1: $2" >&2; STATUS=1; }
cleanup() {
  for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null; done
  docker ps -q --filter "label=media-engine-e2e-anchor" | xargs -r docker rm -f >/dev/null 2>&1
  if [ "$STATUS" -ne 0 ]; then
    for f in "$WORK"/*.out; do [ -f "$f" ] && { echo "--- $f"; tail -60 "$f" | sed -E 's/^[[:space:]]*(X-Fork-Auth:).*/\1 <redacted>/I'; }; done
    "${COMPOSE[@]}" logs --no-color --tail=120 2>&1 | sed -E 's/(token=)[^ &"]*/\1<redacted>/g' || true
  fi
  "${COMPOSE[@]}" down --remove-orphans -t 5 >/dev/null 2>&1 || true
  rm -rf "$WORK"
  [ "$STATUS" -eq 0 ] && echo "PASS ${PASS}/7" || echo "FAILED (${PASS}/7 passed)" >&2
  exit "$STATUS"
}
trap cleanup EXIT

# Pre-flight: fixed ports must be free (we never stop other software).
for p in 9001 9080 8091 "$SINK_PORT" "$E2E_SIP_PORT"; do
  if ss -H -tln "sport = :$p" | grep -q .; then echo "E2E FAIL: TCP port $p is in use" >&2; STATUS=1; exit 1; fi
done
for p in "$E2E_SIP_PORT" "$ROUTER_PORT" "$B_PORT" "$FORK_PORT" "$UNTRUSTED_PORT"; do
  if ss -H -uln "sport = :$p" | grep -q .; then echo "E2E FAIL: UDP port $p is in use; set E2E_SIP_PORT/ROUTER_PORT" >&2; STATUS=1; exit 1; fi
done
if ss -H -uln "sport >= :${RTP_PORT_MIN} and sport <= :${RTP_PORT_MAX}" | grep -q .; then
  echo "E2E FAIL: a UDP port in ${RTP_PORT_MIN}-${RTP_PORT_MAX} (RTP) is in use" >&2; STATUS=1; exit 1
fi

# Calls API: the bearer token goes through curl's stdin config, never the command line.
api() { # api METHOD PATH [JSON] -> prints "<body>\n<status>"
  local m=$1 p=$2 d=${3:-}
  { printf 'header = "Authorization: Bearer %s"\n' "$CALLS_API_TOKEN"; } |
    curl -sS -K - -X "$m" -H 'Content-Type: application/json' ${d:+--data "$d"} -w '\n%{http_code}' "$API$p"
}
status_of() { tail -n1; }
body_of()   { sed '$d'; }
metric() { curl -s http://127.0.0.1:9001/metrics | awk -v n="$1" '$1==n{print $2; exit}'; }
wait_for() { # wait_for SECS DESC CMD...
  local end=$((SECONDS + $1)); local desc=$2; shift 2
  until "$@"; do [ "$SECONDS" -ge "$end" ] && { echo "timeout: $desc" >&2; return 1; }; sleep 0.3; done
}
# SIPp container (host network); the message log (-trace_msg) is appended to the output.
sipp_bg() { # sipp_bg NAME TIMEOUT SCENARIO PORT MEDIA_PORT LOCAL_IP TARGET [extra sipp args...]
  local name=$1 to=$2 sc=$3 port=$4 mp=$5 ip=$6 target=$7; shift 7
  local tgt=(); [ -n "$target" ] && tgt=("$target")
  docker run --rm --label media-engine-e2e-anchor --network host --cap-add NET_RAW -w /tmp \
    -v "$PWD/tests/sipp:/work/tests/sipp:ro" -v "$WORK/inf:/inf:ro" --entrypoint sh media-engine-sipp:dev -c \
    'sipp "$@"; rc=$?; echo ===MSGLOG===; cat /tmp/*_messages.log 2>/dev/null; exit $rc' sh \
    "${tgt[@]}" -sf "/work/tests/sipp/$sc.xml" -i "$ip" -mi "$ip" -p "$port" -mp "$mp" -m 1 \
    -timeout "$to" -timeout_error -nostdin -trace_msg "$@" >"$WORK/$name.out" 2>&1 &
  PIDS+=($!); eval "PID_$name=$!"
}

# 1. stack
if [ "${NO_BUILD:-0}" = 1 ]; then BUILD_FLAG=--no-build
else BUILD_FLAG=--build; timeout "$E2E_TIMEOUT_SECS" "${COMPOSE[@]}" build sipp >/dev/null || { fail 0 "build sipp image"; exit 1; }; fi
timeout "$E2E_TIMEOUT_SECS" "${COMPOSE[@]}" up -d $BUILD_FLAG echo-app media-engine >/dev/null || { fail 0 "compose up"; exit 1; }
wait_for 60 "engine health" curl -sf http://127.0.0.1:9001/healthz -o /dev/null || { fail 0 "media-engine not healthy"; exit 1; }
wait_for 60 "echo-app" curl -sf http://127.0.0.1:8091/healthz -o /dev/null || { fail 0 "echo-app not ready"; exit 1; }
source tests/e2e/wait_sip.sh
wait_sip_bound "$E2E_SIP_PORT" 30 || { fail 0 "media-engine did not bind SIP"; exit 1; }
echo "media-engine and echo-app are healthy"

# 2. the sink, the router's leg C (with the handover), then leg B
python3 -I tests/e2e/anchor_fork/ws_sink.py "$SINK_PORT" "$WORK/sink.json" >"$WORK/sink.log" 2>&1 &
PIDS+=($!)
wait_for 10 "sink" bash -c "ss -H -tln 'sport = :$SINK_PORT' | grep -q ." || { fail 0 "sink did not start"; exit 1; }
sipp_bg C 90s uas_anchor_leg_c_reinvite "$ROUTER_PORT" 16110 127.0.0.1 "" -set oldport 30000 -set newport 30002
router_up() { ss -H -uln "sport = :$ROUTER_PORT" | grep -q .; }
wait_for 20 "SIPp router listening" router_up || { fail 0 "router UAS did not start"; exit 1; }
sipp_bg B 90s uac_anchor_leg_b_hold "$B_PORT" 16120 127.0.0.1 "127.0.0.1:${E2E_SIP_PORT}" -s svc -set obs "$FORK_ALLOW"

callid=""
find_call() { callid="$(api GET /v1/calls | body_of | python3 -I -c 'import sys,json
l=json.load(sys.stdin)
print(l[0]["callId"] if l else "")' 2>/dev/null)"; [ -n "$callid" ]; }
wait_for 15 "anchored call listed" find_call || { fail 1 "no anchored call in GET /v1/calls"; exit 1; }
enc="$(python3 -I -c 'import sys,urllib.parse as u;print(u.quote(sys.argv[1],safe=""))' "$callid")"

# 3. REST WebSocket fork into the sink (retry: the call may still be setting up)
resp=""
for _ in $(seq 1 20); do
  resp="$(api POST "/v1/calls/$enc/forks" "{\"url\":\"ws://127.0.0.1:${SINK_PORT}/x?token=t\",\"sampleRate\":8000,\"streams\":\"dual\"}")"
  [ "$(printf '%s\n' "$resp" | status_of)" = 201 ] && break; sleep 0.5
done
ws_status="$(printf '%s\n' "$resp" | status_of)"

# SIP dial-in fork, token signed here (HS256, 30 s)
tok="$(python3 -I - <<'PY'
import base64, hashlib, hmac, json, os, secrets, time
b = lambda x: base64.urlsafe_b64encode(x).rstrip(b"=")
iat = int(time.time())
h = b(json.dumps({"alg": "HS256", "typ": "JWT"}).encode())
p = b(json.dumps({"anchor_id": "aid-sipp-1", "fork_id": "rec1", "scope": "recvonly", "tenant": "t1",
                  "jti": secrets.token_hex(8), "iat": iat, "exp": iat + 30}).encode())
sig = b(hmac.new(os.environ["FORK_TOKEN_KEY"].encode(), h + b"." + p, hashlib.sha256).digest())
print((h + b"." + p + b"." + sig).decode())
PY
)"
( umask 077; printf 'SEQUENTIAL\n%s;\n' "$tok" >"$WORK/inf/tok.csv" )
unset tok
sipp_bg F 90s uac_fork_dialin_hold "$FORK_PORT" 16130 127.0.0.1 "127.0.0.1:${E2E_SIP_PORT}" -inf /inf/tok.csv -set aid aid-sipp-1 -set p1 30010 -set p2 30012
both_forks() { [ "$(metric fork_attached_total)" = 1 ]; }   # counts SIP dial-ins (the REST fork was 201 above)
wait_for 15 "SIP fork attached" both_forks || true

# assertion 3 (first half): REST fork 201, the first message is the metadata text frame, then >= 100
# binary frames. The engine-log half runs after teardown (below).
sink_state() { python3 -I -c 'import json,sys;s=json.load(open(sys.argv[1]));print(s["binary"],len(s["text"]),s["close_code"],s["path"],s["first"])' "$WORK/sink.json"; }
frames_ok() { [ "$(sink_state | cut -d' ' -f1)" -ge 100 ]; }
wait_for 20 "100 sink frames" frames_ok || true
read -r nbin ntext _ path first < <(sink_state)
meta_ok="$(python3 -I -c 'import json,sys;s=json.load(open(sys.argv[1]));m=json.loads(s["text"][0]) if s["text"] else {};print(int(all(k in m for k in ("callId","forkId","encoding"))))' "$WORK/sink.json")"
A3=0; [ "$ws_status" = 201 ] && [ "$nbin" -ge 100 ] && [ "$meta_ok" = 1 ] && [ "$first" = text ] && [ "$path" = "/x?token=t" ] && A3=1

# the handover (re-INVITE 3 s after C's ACK) must be done before the call is ended
changed() { [ "$(metric anchor_handler_changes_total)" = 1 ]; }
wait_for 20 "handler change" changed || true

# assertion 5: GET /v1/calls lists the call with 2 forks
list="$(api GET /v1/calls | body_of)"
nforks="$(printf '%s' "$list" | python3 -I -c 'import sys,json;l=json.load(sys.stdin);print(len(l[0]["forks"]) if len(l)==1 else -1)' 2>/dev/null)"
if [ "$nforks" = 2 ]; then ok 5 "call listed with 2 forks"; else fail 5 "forks=$nforks"; fi

# assertion 6: DELETE -> 204, BYE on both SIPp legs, sink close 1000, list empty
del="$(api DELETE "/v1/calls/$enc" | status_of)"
for n in B C F; do eval "p=\$PID_$n"; wait "$p"; eval "rc_$n=$?"; done
closed() { [ "$(sink_state | cut -d' ' -f3)" != None ]; }
wait_for 10 "sink close" closed || true
read -r _ _ ccode _ < <(sink_state)
empty="$(api GET /v1/calls | body_of | tr -d ' \n')"
if [ "$del" = 204 ] && [ "$rc_B" = 0 ] && [ "$rc_C" = 0 ] && [ "$rc_F" = 0 ] && [ "$ccode" = 1000 ] && [ "$empty" = "[]" ]; then
  ok 6 "DELETE 204, BYE reached B, C and the SIP fork, sink closed 1000, calls []"
else fail 6 "delete=$del rc B/C/F=$rc_B/$rc_C/$rc_F sink_close=$ccode calls=$empty"; fi

# assertion 3 (second half): the token never reached the engine logs. Full log after teardown of the
# call, with a positive control so an empty or failed `logs` cannot pass.
"${COMPOSE[@]}" logs --no-color media-engine >"$WORK/engine.log" 2>&1
ctl="$(grep -c 'media anchoring enabled' "$WORK/engine.log")"
logs_tok="$(grep -c 'token=t' "$WORK/engine.log")"
if [ "$A3" = 1 ] && [ "$ctl" -ge 1 ] && [ "$logs_tok" = 0 ]; then
  ok 3 "WS fork 201, metadata first then $nbin binary frames, token absent from the engine log (control line present)"
else fail 3 "ws_ok=$A3 frames=$nbin first=$first path_seen=$path log_control=$ctl token_in_logs=$logs_tok"; fi

# assertion 2 (needs the SIPp message log, complete only after the BYE): dial-in fork got 200 OK with two sendonly m-lines
f200="$(awk '/SIP\/2.0 200 OK/{f=1} f' "$WORK/F.out" | sed 's/\r//')"
nsend="$(printf '%s\n' "$f200" | grep -c '^a=sendonly')"
nm="$(printf '%s\n' "$f200" | grep -c '^m=audio')"
if [ "$nm" -ge 2 ] && [ "$nsend" -ge 2 ]; then ok 2 "SIP fork 200 OK with $nm m-lines, $nsend sendonly"; else fail 2 "fork 200: m-lines=$nm sendonly=$nsend"; fi

# assertion 4: the handover re-INVITE on C was answered 200 (the C scenario receives it, so its exit
# code 0 proves it) and the engine counted one handler change
hc="$(metric anchor_handler_changes_total)"
if [ "$hc" = 1 ] && [ "$rc_C" = 0 ]; then ok 4 "re-INVITE handover answered 200, anchor_handler_changes_total=1"
else fail 4 "anchor_handler_changes_total=${hc:-<missing>} rc_C=$rc_C"; fi

# assertion 1 (needs C's message log, complete only now): C carried both headers
# the first INVITE the engine sent to C (the first RECEIVED one in C's message log), not the re-INVITE or any echo
cinv="$(sed -n '/===MSGLOG===/,$p' "$WORK/C.out" | python3 -I -c 'import sys,re
t=sys.stdin.read().replace("\r","")
for blk in re.split(r"\n-{20,}[^\n]*\n", t):
    if "message received" in blk and re.search(r"^INVITE ", blk, re.M):
        print(blk.lower()); break')"
if printf '%s' "$cinv" | grep -q '^x-anchor-id: aid-sipp-1' && printf '%s' "$cinv" | grep -q '^x-anchor-return: aid-sipp-1' \
   && [ "$(metric anchor_calls_total)" = 1 ]; then ok 1 "leg B anchored, leg C sent to the SIPp UAS with X-Anchor-Id and X-Anchor-Return"
else fail 1 "headers on C's first INVITE missing or anchor_calls_total=$(metric anchor_calls_total)"; fi

# assertion 7: untrusted source (127.0.0.2) with X-Anchor-Id is hosted; the app sees no X-Anchor-*
sipp_bg U 40s uac_untrusted_anchor_header "$UNTRUSTED_PORT" 16140 127.0.0.2 "127.0.0.1:${E2E_SIP_PORT}" -s svc
wait "$PID_U"; rc_U=$?
hdrs="$("${COMPOSE[@]}" logs --no-color echo-app 2>&1 | grep 'session:new' | tail -1 | sed 's/\x1b\[[0-9;]*m//g')"
if [ "$rc_U" = 0 ] && printf '%s' "$hdrs" | grep -qi 'x-marker' && ! printf '%s' "$hdrs" | grep -qi 'x-anchor'; then
  ok 7 "untrusted anchor header hosted; session:new headers had X-Marker and no X-Anchor-*"
else fail 7 "rc=$rc_U session:new line: ${hdrs:-<none>}"; fi

[ "$PASS" -eq 7 ] && STATUS=0
