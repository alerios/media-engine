#!/usr/bin/env bash
# Load ladder: SIPp calls (voicejev scenario, yes-book-it clip) through the engine into voice-app, one step per
# concurrency N. For every step: SIPp `-l N -r max(N/10,1) -m 3N`, metrics scraped before/after, `docker stats`
# and `pidstat -h -u -r` sampled while it runs, voice-app call logs copied, then tests/load/collect.py judges it.
#
#   bash tests/load/load_ladder.sh [options] <provider> [steps...]      steps default: 10 25 50 100 200
#   e.g. TTS_PROVIDER=mock E2E_SIP_PORT=15060 bash tests/load/load_ladder.sh mock-confirm-yes 5 10 25
#
# Options:  --no-stack                 the engine, voice-app and Decision Engine are already running (EC2 rig);
#                                      nothing is started or stopped
#           --stop-at-first-fail       stop at the first failing step (default)
#           --no-stop-at-first-fail    run every step
#           --pass 1|2                 criteria set for collect.py (Pass 2 allows 1.5 s speech end -> decision p95)
#           --profile local|aws        collect.py limits (default local = today's values; aws = decision p95 1.5 s, first
#                                      prompt p95 1 s, app box CPU p95 <= 80% of APP_CORES)
# Environment (defaults are the local single-host values):
#   SIPP_TARGET=127.0.0.1:${E2E_SIP_PORT:-5060}   where SIPp sends INVITEs (media-engine host:port)
#   SIPP_LOCAL_IP=127.0.0.1                       -i / -mi of SIPp (the load generator's private IP on the rig)
#   SIPP_SSH=                                     user@loadgen: run sipp natively there over ssh instead of the
#                                                 local compose container (repo checkout at SIPP_REMOTE_DIR, needs
#                                                 sipp with pcap support and CAP_NET_RAW; untested, see docs)
#   SIPP_HOSTS=                                   several load generators: space separated hosts (`local` allowed). N, the rate
#                                                 and 3N are split across them (remainder to the first hosts, at least 1 call/s
#                                                 each), one sipp per host in parallel; the host list is run through
#                                                 LOAD_REMOTE_CMD (`<cmd> <host> '<command>'`, default ssh, see sipp_ssh.sh).
#                                                 Needs SIPP_REMOTE_DIR (repo checkout on every generator; the XML is sent inline).
#                                                 Output: step-N/sipp.<i>.log per host, concatenated into sipp.log.
#   SIPP_LOCAL_IPS=                               space separated, one per SIPP_HOSTS entry: that generator's -i/-mi (default
#                                                 SIPP_LOCAL_IP for all)
#   APP_CORES=                                    cores of the voice-app box, written to meta.json (app box CPU rule, aws profile;
#                                                 --profile aws refuses to start without it or --app-cores in COLLECT_ARGS)
#   STEP_HOOK_BG=                                 shell command started at the start of every step and waited for at its end,
#                                                 with STEP_DIR and STEP_N exported (for the mixed run: run outbound_driver.py
#                                                 there with --out "$STEP_DIR/outbound.jsonl" and --duration for the step)
#   STEP_START_HOOK=                              shell command run (and waited for) before the step's load starts, and
#   STEP_END_HOOK=                                one run after the step's load and scrapes (before the call logs are copied
#                                                 from CALLS_DIR, and before the step is judged); same
#                                                 exports. For a remote app box: start pidstat there, then fetch its files into
#                                                 "$STEP_DIR/hosts/<name>/" (tests/load/remote_pidstat.sh start|stop does both).
#                                                 A non-zero exit of any hook fails the step (meta.json hook_rc).
#   COLLECT_ARGS=                                 extra collect.py options (--engine-cores, --app-cores, --first-prompt-p95-ms ...)
#   ENGINE_METRICS_HOST=127.0.0.1                 media-engine health/metrics (port 9001) is scraped on it
#   VOICEAPP_WORKERS=1                            voice-app worker processes. 1 = a single uvicorn on :8100 (the "before"
#                                                 mode, works with a voice-jev checkout that has no launcher). W > 1 starts
#                                                 `uv run python -m voice_app.serve` (WORKERS=W PORT=8100 MEDIA_PORT_BASE=8200)
#                                                 and scrapes worker k on :820k; their metrics are summed, their CPU too.
#                                                 In stack mode the ladder aborts when it finds a different number of voice-app
#                                                 listener pids than workers (CPU would be undercounted); with --no-stack
#                                                 (remote/rig voice-app) that check is skipped and missing pids are only a n/a CPU.
#   VOICEAPP_METRICS_URL=http://127.0.0.1:8100/metrics     single-process voice-app scrape URL
#   VOICEAPP_METRICS_URLS=                        space-separated scrape URLs, one per worker; overrides both of the above
#                                                 (use with --no-stack and a remote voice-app: workers = number of URLs)
#   CALLS_DIR                                     voice-app's call logs (a local dir; local default: <work>/calls)
#   LOAD_RESULTS_DIR                              default tests/load/results/<timestamp> (gitignored)
#   VOICE_JEV_DIR=../voice-jev   TTS_PROVIDER=mock   DECISION_PROFILE (defaults to <provider>)   DECIDE_MAX_INFLIGHT
#   STEP_PIDSTAT_SECS=1                           pidstat interval
#   ENGINE_CORES=$(nproc)                         cores of the media-engine box, written to meta.json (the CPU limit is 70% of
#                                                 this many cores); set it when the engine runs on another box (--no-stack).
#                                                 --profile aws has no default: it refuses to start without ENGINE_CORES or
#                                                 --engine-cores in COLLECT_ARGS
#   NO_BUILD=1                                    stack mode: no image build (up --no-build for media-engine; the sipp image
#                                                 must already exist, or the sipp run builds it on first use)
# Safety: only starts and kills its own processes; compose project media-engine-e2e only; never touches other containers.
set -uo pipefail
cd "$(dirname "$0")/../.."
ROOT="$PWD"
source "$ROOT/tests/load/sipp_ssh.sh"

STACK=1; STOP_FIRST=1; PASS_NO=1; PROFILE=local
while [ $# -gt 0 ]; do
  case "$1" in
    --no-stack) STACK=0 ;;
    --stop-at-first-fail) STOP_FIRST=1 ;;
    --no-stop-at-first-fail) STOP_FIRST=0 ;;
    --pass) PASS_NO="${2:?--pass needs 1 or 2}"; shift ;;
    --profile) PROFILE="${2:?--profile needs local or aws}"; shift ;;
    -h|--help) sed -n "2,/^set -uo/{/^set -uo/d;p}" "$0"; exit 0 ;;
    --*) echo "unknown option $1" >&2; exit 2 ;;
    *) break ;;
  esac
  shift
done
case "$PROFILE" in local|aws) ;; *) echo "bad --profile '$PROFILE'" >&2; exit 2 ;; esac
if [ "$PROFILE" = aws ]; then   # the box sizes must be explicit: this machine's nproc is not the engine's or the app's box
  [ -n "${ENGINE_CORES:-}" ] || [[ " ${COLLECT_ARGS:-} " == *" --engine-cores "* ]] || { echo "--profile aws needs ENGINE_CORES (or --engine-cores in COLLECT_ARGS)" >&2; exit 2; }
  [ -n "${APP_CORES:-}" ] || [[ " ${COLLECT_ARGS:-} " == *" --app-cores "* ]] || { echo "--profile aws needs APP_CORES (or --app-cores in COLLECT_ARGS)" >&2; exit 2; }
fi
for v in ENGINE_CORES APP_CORES; do case "${!v:-1}" in *[!0-9]*|0) echo "bad $v '${!v}'" >&2; exit 2 ;; esac; done
if [ -z "${ENGINE_CORES:-}" ]; then
  if [ "$PROFILE" = aws ]; then ENGINE_CORES=null; else ENGINE_CORES="$(nproc)"; fi
fi
PROVIDER="${1:?usage: load_ladder.sh [options] <provider> [steps...]}"; shift
STEPS="${*:-10 25 50 100 200}"
for s in $STEPS; do case "$s" in ''|*[!0-9]*|0) echo "bad step '$s'" >&2; exit 2 ;; esac; done

export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
E2E_SIP_PORT="${E2E_SIP_PORT:-5060}"
SIPP_TARGET="${SIPP_TARGET:-127.0.0.1:${E2E_SIP_PORT}}"
SIPP_LOCAL_IP="${SIPP_LOCAL_IP:-127.0.0.1}"
ENGINE_METRICS_HOST="${ENGINE_METRICS_HOST:-127.0.0.1}"
VOICEAPP_METRICS_URL="${VOICEAPP_METRICS_URL:-http://127.0.0.1:8100/metrics}"
VOICEAPP_WORKERS="${VOICEAPP_WORKERS:-1}"
case "$VOICEAPP_WORKERS" in ''|*[!0-9]*|0) echo "bad VOICEAPP_WORKERS '$VOICEAPP_WORKERS'" >&2; exit 2 ;; esac
VA_PORT_LISTEN=1       # discover voice-app pids from the listeners on the scrape ports
if [ -n "${VOICEAPP_METRICS_URLS:-}" ]; then
  VA_URLS="$VOICEAPP_METRICS_URLS"; VOICEAPP_WORKERS="$(wc -w <<<"$VA_URLS")"
elif [ "$VOICEAPP_WORKERS" -gt 1 ]; then
  VA_URLS=""; for k in $(seq 0 $((VOICEAPP_WORKERS - 1))); do VA_URLS="$VA_URLS http://127.0.0.1:$((8200 + k))/metrics"; done
else VA_URLS="$VOICEAPP_METRICS_URL"; fi
read -r -a VA_URL_LIST <<<"$VA_URLS"
STEP_PIDSTAT_SECS="${STEP_PIDSTAT_SECS:-1}"
CLIP=yes-book-it
TS="$(date +%Y%m%d-%H%M%S)"
RESULTS="${LOAD_RESULTS_DIR:-$ROOT/tests/load/results/$TS}"
mkdir -p "$RESULTS"
WORK="${E2E_WORK_DIR:-$(mktemp -d)}"; mkdir -p "$WORK"
CALLS_DIR="${CALLS_DIR:-$WORK/calls}"; mkdir -p "$CALLS_DIR"
COMPOSE=(docker compose -p media-engine-e2e -f deploy/compose/docker-compose.yml --profile e2e)
ENGINE_SVCS="media-engine:9001"
STATUS=0; PIDS=(); BG=()

if [ "$STACK" = 1 ]; then
  VOICE_JEV_DIR="$(cd "${VOICE_JEV_DIR:-../voice-jev}" && pwd)" || { echo "VOICE_JEV_DIR not found" >&2; exit 1; }
  export SIP_BIND="127.0.0.1:${E2E_SIP_PORT}" SIP_ADVERTISE_IP=127.0.0.1
  export MEDIA_ENGINE_HEALTH=127.0.0.1:9001
  export RTP_PORT_MIN="${RTP_PORT_MIN:-20000}" RTP_PORT_MAX="${RTP_PORT_MAX:-20999}"
  export APP_ROUTES='{"*":"ws://127.0.0.1:8100/app"}'
fi

kill_tree() { local c; for c in $(pgrep -P "$1" 2>/dev/null); do kill_tree "$c"; done; kill -KILL "$1" 2>/dev/null; }
cleanup() {
  for p in "${BG[@]}"; do kill -- "$p" 2>/dev/null; done
  if [ "$STACK" = 1 ]; then
    if [ "$STATUS" -ne 0 ]; then
      echo "---- logs ($WORK) ----" >&2
      for f in decision-engine voice-app; do echo "== $f"; tail -n 40 "$WORK/$f.log" 2>/dev/null; done
    fi
    "${COMPOSE[@]}" down --remove-orphans -t 5 >/dev/null 2>&1 || true
    # Clean stop: SIGTERM to each launcher (uv forwards it to voice_app.serve, which forwards it to every worker), wait up to
    # 15 s, then SIGKILL the whole process tree (workers have PR_SET_PDEATHSIG too).
    for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null; done
    for _ in $(seq 1 150); do
      alive=0; for p in "${PIDS[@]}"; do kill -0 "$p" 2>/dev/null && alive=1; done
      [ "$alive" = 0 ] && break; sleep 0.1
    done
    for p in "${PIDS[@]}"; do kill -0 "$p" 2>/dev/null && { echo "stack process $p did not stop in 15 s: SIGKILL" >&2; kill_tree "$p"; }; done
    for p in "${PIDS[@]}"; do wait "$p" 2>/dev/null; done
  fi
  echo "results: $RESULTS"
  exit "$STATUS"
}
trap cleanup EXIT INT TERM

waitfor() { # url name secs
  local deadline=$((SECONDS + $3))
  until [ "$(curl -s -o /dev/null -w '%{http_code}' "$1")" = "200" ]; do
    [ "$SECONDS" -ge "$deadline" ] && { echo "FAIL: $2 not healthy within $3 s" >&2; STATUS=1; exit 1; }
    sleep 1
  done
}

if [ "$STACK" = 1 ]; then
  VA_PORTS=""; [ "$VOICEAPP_WORKERS" -gt 1 ] && for k in $(seq 0 $((VOICEAPP_WORKERS - 1))); do VA_PORTS="$VA_PORTS $((8200 + k))"; done
  for p in 9001 8088 8100 $VA_PORTS "$E2E_SIP_PORT"; do
    if ss -H -tln "sport = :$p" | grep -q .; then echo "FAIL: TCP port $p is in use" >&2; STATUS=1; exit 1; fi
  done
  if ss -H -uln "sport = :${E2E_SIP_PORT}" | grep -q .; then echo "FAIL: UDP ${E2E_SIP_PORT} in use; set E2E_SIP_PORT" >&2; STATUS=1; exit 1; fi
  if ss -H -uln "sport >= :${RTP_PORT_MIN} and sport <= :${RTP_PORT_MAX}" | grep -q .; then
    echo "FAIL: a UDP port in ${RTP_PORT_MIN}-${RTP_PORT_MAX} is in use" >&2; STATUS=1; exit 1; fi

  DECISION_PROFILE="${DECISION_PROFILE:-$PROVIDER}"; TTS_PROVIDER="${TTS_PROVIDER:-mock}"
  echo "stack: decision profile=$DECISION_PROFILE tts=$TTS_PROVIDER work=$WORK"
  ( cd "$VOICE_JEV_DIR/engine" && exec uv run uvicorn --factory decision_engine.api:app --host 127.0.0.1 --port 8088 ) \
    >"$WORK/decision-engine.log" 2>&1 & PIDS+=($!)
  waitfor http://127.0.0.1:8088/healthz decision-engine 90
  if [ "$VOICEAPP_WORKERS" -gt 1 ]; then
    echo "voice-app: $VOICEAPP_WORKERS workers (voice_app.serve, metrics :8200..:$((8199 + VOICEAPP_WORKERS)))"
    ( cd "$VOICE_JEV_DIR/voice-app" && TTS_PROVIDER="$TTS_PROVIDER" DECISION_PROFILE="$DECISION_PROFILE" DIALOGUE=confirm_only \
      PUBLIC_WS_BASE=ws://127.0.0.1:8100 CALLS_DIR="$CALLS_DIR" WORKERS="$VOICEAPP_WORKERS" PORT=8100 MEDIA_PORT_BASE=8200 \
      exec uv run python -m voice_app.serve ) >"$WORK/voice-app.log" 2>&1 & PIDS+=($!)
    for u in "${VA_URL_LIST[@]}"; do waitfor "$u" "voice-app $u" 90; done
  else
    ( cd "$VOICE_JEV_DIR/voice-app" && TTS_PROVIDER="$TTS_PROVIDER" DECISION_PROFILE="$DECISION_PROFILE" DIALOGUE=confirm_only \
      PUBLIC_WS_BASE=ws://127.0.0.1:8100 CALLS_DIR="$CALLS_DIR" \
      exec uv run uvicorn --factory voice_app.app:create_app --host 127.0.0.1 --port 8100 ) >"$WORK/voice-app.log" 2>&1 & PIDS+=($!)
    waitfor http://127.0.0.1:8100/healthz voice-app 90
  fi
  if [ "${NO_BUILD:-0}" = 1 ]; then
    timeout "${E2E_TIMEOUT_SECS:-1500}" "${COMPOSE[@]}" up -d --no-build media-engine || { STATUS=1; exit 1; }
  else
    timeout "${E2E_TIMEOUT_SECS:-1500}" "${COMPOSE[@]}" build sipp || { STATUS=1; exit 1; }
    timeout "${E2E_TIMEOUT_SECS:-1500}" "${COMPOSE[@]}" up -d --build media-engine || { STATUS=1; exit 1; }
  fi
fi
for s in $ENGINE_SVCS; do waitfor "http://${ENGINE_METRICS_HOST}:${s#*:}/healthz" "engine ${s%%:*}" 60; done
if [ "$STACK" = 1 ]; then source tests/e2e/wait_sip.sh; wait_sip_bound "$E2E_SIP_PORT" 30 || exit 1; fi
if [ "$VOICEAPP_WORKERS" -gt 1 ] || [ -n "${VOICEAPP_METRICS_URLS:-}" ]; then
  for u in "${VA_URL_LIST[@]}"; do waitfor "$u" "voice-app $u" 30; done
else waitfor "${VOICEAPP_METRICS_URL%/metrics}/healthz" voice-app 30; fi

# Wait for TTS warm-up (voice-app gauge, every worker) so the TTS provider sees no load during the steps.
for _ in $(seq 1 120); do
  warm=1
  for u in "${VA_URL_LIST[@]}"; do curl -fsS "$u" 2>/dev/null | grep -q '^voiceapp_tts_warm_done 1' || warm=0; done
  [ "$warm" = 1 ] && break; sleep 1
done

# ---- process discovery (this host only): name -> pid, written once per ladder ---------------------------------
listener_pid() {
  if command -v ss >/dev/null; then ss -H -ltnp "sport = :$1" 2>/dev/null | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2
  elif command -v lsof >/dev/null; then lsof -nP -iTCP:"$1" -sTCP:LISTEN -t 2>/dev/null | head -1; fi
}
if [ "$STACK" = 1 ] && ! command -v ss >/dev/null && ! command -v lsof >/dev/null; then
  echo "FAIL: neither ss nor lsof is available: cannot find the voice-app worker pids (CPU would be undercounted)" >&2; STATUS=1; exit 1
fi
container_pid() { local id; id="$("${COMPOSE[@]}" ps -q "$1" 2>/dev/null | head -1)"; [ -n "$id" ] && docker inspect -f '{{.State.Pid}}' "$id" 2>/dev/null; }
PROCS="$RESULTS/procs.tsv"; : >"$PROCS"
for svc in media-engine; do
  pid="$(container_pid "$svc")"; [ -n "$pid" ] && [ "$pid" != 0 ] && printf '%s\t%s\n' "$svc" "$pid" >>"$PROCS"
done
# voice-app: one line per worker. The pid is the process LISTENING on the worker's metrics port. Matching by command line
# does not work: workers are multiprocessing "spawn" children, whose command line is `python -c from multiprocessing.spawn
# import spawn_main; spawn_main(...)` (nothing of voice_app), and the launcher process itself listens on nothing.
# collect.py sums the CPU/RSS of all `voice-app` pids per pidstat sample.
if [ "$VOICEAPP_WORKERS" = 1 ] && [ -z "${VOICEAPP_METRICS_URLS:-}" ]; then VA_LISTEN_PORTS=8100
else VA_LISTEN_PORTS="$(for u in "${VA_URL_LIST[@]}"; do h="${u#*://}"; h="${h%%/*}"; echo "${h##*:}"; done)"; fi
for port in $VA_LISTEN_PORTS; do
  pid="$(listener_pid "$port")"; [ -n "$pid" ] && printf 'voice-app\t%s\n' "$pid" >>"$PROCS"
done
if [ "$STACK" = 1 ]; then
  got="$(grep -c '^voice-app	' "$PROCS")"
  if [ "$got" != "$VOICEAPP_WORKERS" ]; then
    echo "FAIL: found $got voice-app pid(s) listening on ports [$(echo $VA_LISTEN_PORTS)], expected $VOICEAPP_WORKERS workers: CPU would be undercounted" >&2
    STATUS=1; exit 1
  fi
fi
pid="$(listener_pid 8088)"; [ -n "$pid" ] && printf 'decision-engine\t%s\n' "$pid" >>"$PROCS"
echo "processes sampled: $(tr '\t\n' '= ' <"$PROCS")"
{ date -u +%FT%TZ; lscpu | grep -E 'Model name|^CPU\(s\)|Thread|Core|Socket'; free -m | sed -n 1,2p; uname -r; } >"$RESULTS/host.txt" 2>&1

scrape_all() { # dir suffix
  mkdir -p "$1/metrics"
  for s in $ENGINE_SVCS; do scrape_one "http://${ENGINE_METRICS_HOST}:${s#*:}/metrics" "$1/metrics/${s%%:*}.$2.prom"; done
  if [ "${#VA_URL_LIST[@]}" = 1 ]; then scrape_one "${VA_URL_LIST[0]}" "$1/metrics/voice-app.$2.prom"
  else for k in "${!VA_URL_LIST[@]}"; do scrape_one "${VA_URL_LIST[$k]}" "$1/metrics/voice-app.$k.$2.prom"; done; fi
}
# Scrape into a temp file and move it into place only on success: a failed scrape must leave NO .prom file
# (an empty file would look like a good scrape). Failures are recorded in scrape_failures.txt.
scrape_one() { # url dest
  if curl -fsS --max-time 5 "$1" >"$2.tmp" 2>/dev/null; then mv "$2.tmp" "$2"
  else rm -f "$2.tmp" "$2"; echo "SCRAPE FAILED: $1" | tee -a "$(dirname "$2")/../scrape_failures.txt" >&2; fi
}
active_calls() { # sum over the workers; empty when no worker answered
  for u in "${VA_URL_LIST[@]}"; do curl -fsS --max-time 5 "$u" 2>/dev/null; done | awk '/^voiceapp_active_calls /{s+=$2; n++} END{if (n) print s}'
}

run_sipp() { # N rate total timeout_s xml_basename run_id -> stdout/stderr to caller
  local n="$1" rate="$2" total="$3" tmo="$4" xml="$5" run="$6"
  local args=(-sf "tests/sipp/.gen/$xml" -cid_str "${run}-%u@%s" -i "$SIPP_LOCAL_IP" -mi "$SIPP_LOCAL_IP" -l "$n" -r "$rate" -m "$total" -timeout "${tmo}s" -nostdin)
  if [ -n "${SIPP_HOSTS:-}" ]; then
    local rd="${SIPP_REMOTE_DIR:?set SIPP_REMOTE_DIR (repo checkout on the load generators)}"
    run_sipp_hosts "$SIPP_HOSTS" "${SIPP_LOCAL_IPS:-}" "$SIPP_LOCAL_IP" "$tmo" "tests/sipp/.gen/$xml" "$rd" "$SIPP_TARGET" "$run" "$n" "$rate" "$total" "$D/sipp"
    local rc=$?
    for f in "$D"/sipp.[0-9]*.log; do [ -f "$f" ] && { echo "== $(basename "$f")"; cat "$f"; }; done
    return "$rc"
  elif [ -n "${SIPP_SSH:-}" ]; then
    local rd="${SIPP_REMOTE_DIR:?set SIPP_REMOTE_DIR (repo checkout on the load generator)}"
    run_remote_sipp "$SIPP_SSH" "$tmo" "tests/sipp/.gen/$xml" "$rd" "$SIPP_TARGET" "$SIPP_LOCAL_IP" "$run" "$n" "$rate" "$total"
  else
    timeout $((tmo + 60)) "${COMPOSE[@]}" run --rm -T sipp "$SIPP_TARGET" "${args[@]:0:1}" "/work/tests/sipp/.gen/$xml" "${args[@]:2}"
  fi
}

mkdir -p tests/sipp/.gen
FIRST_FAIL=""
for N in $STEPS; do
  D="$RESULTS/step-$N"; mkdir -p "$D/calls"
  RATE=$((N / 10)); [ "$RATE" -lt 1 ] && RATE=1
  TOTAL=$((3 * N))
  EST=$(( TOTAL / RATE + 60 ))                 # arrival time + a call's length (~12 s) + margin
  TMO=$(( EST + 120 ))
  RUN="$(date +%s%N)"; XML="uac_voicejev_${CLIP}_${N}.xml"
  sed -e "s/@CLIP@/${CLIP}/g" -e "s/@RUN@/${RUN}/g" tests/sipp/uac_voicejev.xml >"tests/sipp/.gen/$XML"
  ls "$CALLS_DIR" 2>/dev/null | sort >"$D/.calls_before"
  echo "=== step N=$N rate=$RATE/s total=$TOTAL (timeout ${TMO}s) ==="
  scrape_all "$D" before
  cp "$PROCS" "$D/procs.tsv"
  PIDLIST="$(cut -f2 "$PROCS" | paste -sd, -)"
  PS_START=$(date +%s)   # pidstat's first report (Time column) comes one interval after this
  if [ -n "$PIDLIST" ] && command -v pidstat >/dev/null; then
    LC_ALL=C pidstat -h -u -r -p "$PIDLIST" "$STEP_PIDSTAT_SECS" >"$D/pidstat.txt" 2>&1 & PSPID=$!; BG+=($PSPID)
  else PSPID=""; echo "(pidstat unavailable or no pids: CPU/RSS will be n/a)"; fi
  set -m
  ( while :; do { date +%T; docker stats --no-stream --format '{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' $("${COMPOSE[@]}" ps -q 2>/dev/null | grep -v '^$' | grep -v sipp); } >>"$D/docker_stats.txt" 2>&1; sleep 5; done ) & DSPID=$!; BG+=(-$DSPID); set +m

  HOOK_RC=""
  run_hook() { # name command: run it now with STEP_DIR / STEP_N, output to hook-<name>.log, rc into HOOK_RC
    local rc; STEP_DIR="$D" STEP_N="$N" bash -c "$2" >"$D/hook-$1.log" 2>&1; rc=$?
    [ "$rc" -ne 0 ] && echo "step hook $1 exited with $rc (see $D/hook-$1.log)"
    HOOK_RC="$HOOK_RC${HOOK_RC:+,}\"$1\":$rc"
  }
  [ -n "${STEP_START_HOOK:-}" ] && run_hook start "$STEP_START_HOOK"
  HOOKPID=""
  if [ -n "${STEP_HOOK_BG:-}" ]; then STEP_DIR="$D" STEP_N="$N" bash -c "$STEP_HOOK_BG" >"$D/hook.log" 2>&1 & HOOKPID=$!; BG+=($HOOKPID); fi
  T0=$(date +%s)
  run_sipp "$N" "$RATE" "$TOTAL" "$TMO" "$XML" "$RUN" >"$D/sipp.log" 2>&1; SIPP_RC=$?
  T1=$(date +%s)
  if [ -n "$HOOKPID" ]; then
    wait "$HOOKPID"; rc=$?; [ "$rc" -ne 0 ] && echo "step hook exited with $rc (see $D/hook.log)"
    HOOK_RC="$HOOK_RC${HOOK_RC:+,}\"bg\":$rc"
  fi
  # let in-flight calls finish and logs flush
  for _ in $(seq 1 60); do [ "$(active_calls)" = "0" ] && break; sleep 1; done
  sleep 2
  [ -n "$PSPID" ] && kill "$PSPID" 2>/dev/null; kill -- -"$DSPID" 2>/dev/null
  wait "$PSPID" "$DSPID" 2>/dev/null
  scrape_all "$D" after
  [ -n "${STEP_END_HOOK:-}" ] && run_hook end "$STEP_END_HOOK"   # before the call logs are copied: it may sync them into CALLS_DIR
  ls "$CALLS_DIR" 2>/dev/null | sort | comm -13 "$D/.calls_before" - | while read -r f; do cp "$CALLS_DIR/$f" "$D/calls/"; done
  rm -f "$D/.calls_before"
  # Totals over the generator logs (sipp_ssh.sh). With several generators, one that never reported (ssh failed, host down)
  # makes the totals empty, so CREATED falls back to 3N and the step fails instead of passing at reduced load.
  if [ -n "${SIPP_HOSTS:-}" ]; then
    LOGS=("$D"/sipp.[0-9]*.log); GEN_WANT="$(sipp_generators "$N" "$SIPP_HOSTS")"; GEN_GOT="$(sipp_reporting "${LOGS[@]}")"
  else LOGS=("$D/sipp.log"); GEN_WANT=1; GEN_GOT=null; fi
  CREATED="$(sipp_total 'Total Calls created' "$GEN_WANT" "${LOGS[@]}")"
  SUCC="$(sipp_total 'Successful call +\|' "$GEN_WANT" "${LOGS[@]}")"; FAILD="$(sipp_total 'Failed call +\|' "$GEN_WANT" "${LOGS[@]}")"
  [ "$GEN_GOT" = null ] && GEN_WANT=null
  # Held phase (for calls per voice-app core), in seconds after pidstat started (collect.py reads each sample's Time column): from when N calls are up
  # (arrivals at RATE/s reach N after ceil(N/RATE) s, plus the lag SIPp took to start) to the last arrival (TOTAL/RATE s).
  HELD_LAG=$((T0 - PS_START)); HELD_START=$(( (N + RATE - 1) / RATE + HELD_LAG )); HELD_END=$(( TOTAL / RATE + HELD_LAG ))
  printf '{"concurrency":%s,"rate":%s,"calls_expected":%s,"sipp_calls_created":%s,"sipp_successful":%s,"sipp_failed":%s,"sipp_rc":%s,"duration_s":%s,"provider":"%s","pass":%s,"voiceapp_workers":%s,"held_start_s":%s,"held_end_s":%s,"pidstat_interval_s":%s,"pidstat_start_epoch":%s,"cores":%s,"app_cores":%s,"sipp_generators_expected":%s,"sipp_generators_reporting":%s,"hook_rc":{%s}}\n' \
    "$N" "$RATE" "$TOTAL" "${CREATED:-$TOTAL}" "${SUCC:-null}" "${FAILD:-null}" "$SIPP_RC" "$((T1 - T0))" "$PROVIDER" "$PASS_NO" \
    "$VOICEAPP_WORKERS" "$HELD_START" "$HELD_END" "$STEP_PIDSTAT_SECS" "$PS_START" "$ENGINE_CORES" "${APP_CORES:-null}" "$GEN_WANT" "$GEN_GOT" "$HOOK_RC" >"$D/meta.json"
  echo "sipp rc=$SIPP_RC duration=$((T1 - T0))s; call logs: $(ls "$D/calls" | wc -l)"

  # judge this step alone (collect.py reads step-* dirs of a results dir: use a one-step view)
  VIEW="$(mktemp -d)"; ln -s "$D" "$VIEW/step-$N"
  python3 -I tests/load/collect.py --pass "$PASS_NO" --profile "$PROFILE" ${COLLECT_ARGS:-} --no-write "$VIEW" | tee "$D/row.md" | sed -n 3p | cut -c1-400
  RC=${PIPESTATUS[0]}; rm -rf "$VIEW"
  if [ "$RC" -ne 0 ]; then
    echo "STEP $N FAILED: $(sed -n 3p "$D/row.md" | awk -F'|' '{print $(NF-1)}')"
    [ -z "$FIRST_FAIL" ] && FIRST_FAIL="$N"; STATUS=1
    [ "$STOP_FIRST" = 1 ] && break
  fi
done

python3 -I tests/load/collect.py --pass "$PASS_NO" --profile "$PROFILE" ${COLLECT_ARGS:-} "$RESULTS" >"$RESULTS/summary.stdout" 2>&1
echo; cat "$RESULTS/summary.md" 2>/dev/null
[ -n "$FIRST_FAIL" ] && echo "first failing step: $FIRST_FAIL (see tests/load results; docker_stats.txt and pidstat.txt show which service saturated)"
exit "$STATUS"
