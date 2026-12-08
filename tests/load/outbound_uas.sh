#!/usr/bin/env bash
# Called parties for the outbound load tests: one SIPp UAS process per clip on every UAS host, each playing its clip to the
# engine after answering (scenario tests/sipp/uas_callee.xml). Writes the targets file that outbound_driver.py reads.
#
#   bash tests/load/outbound_uas.sh start   [--targets-file F]      start the UAS processes, write F (default: stdout)
#   bash tests/load/outbound_uas.sh targets [--targets-file F]      only print/write the targets file
#   bash tests/load/outbound_uas.sh stop                            stop the UAS processes started by `start`
#   bash tests/load/outbound_uas.sh start --echo                    print the remote commands instead of running them
#
# Clips and ports (UAS_BASE_PORT + index): person (+0), voicemail (+1), voicemail-after-ringtone (+2), screener (+3).
# Targets file lines: `<clip> sip:callee@<address>:<port>`, host-major (all clips of host 1, then host 2, ...): the driver
# rotates through them, so the mix is even over clips and over hosts. Repeat or drop lines to change the mix.
#
# Environment:
#   UAS_HOSTS="local"           space separated; each entry is `<remote host>` or `<remote host>,<sip address>`. The remote
#                               host is what LOAD_REMOTE_CMD connects to (see sipp_ssh.sh; default ssh); the sip address is
#                               where the engine sends the INVITE and what sipp binds (-i/-mi), default the remote host
#                               without `user@`. The host `local` runs on this machine with address 127.0.0.1.
#   LOAD_REMOTE_CMD             `$LOAD_REMOTE_CMD <host> '<command>'` runs a command on a host (default ssh); pluggable
#   UAS_REMOTE_DIR=$PWD         checkout of this repo on the UAS host (pcaps are read from it; the XML is sent inline)
#   UAS_BASE_PORT=15200         SIP port of the first clip; UAS_MEDIA_BASE=30000 RTP port base (5000 ports per clip)
#   UAS_ANSWER_MS=1000          ring time before the 200 OK;  UAS_BYE_WAIT_MS=60000  wait for the engine's BYE, then we hang up
#                               ourselves. It must exceed the longest call (pad + clip + margin) or the callee ends it first.
#   UAS_PAD_SECS=0              whole seconds of PCMU silence sent after each clip (0 = the clip once, then no RTP). Use it for
#                               tests that hold a call longer than the engine's RTP_TIMEOUT_SECS (default 30 s), which hangs up a
#                               call that receives no RTP. Padded copies of the pcaps (tests/sipp/pcap/pad_pcap.py) are made on
#                               each UAS host in tests/sipp/pcap/.padded/ of the checkout (gitignored) and played instead.
#                               With UAS_PAD_SECS > 0 and no explicit UAS_BYE_WAIT_MS the wait defaults to (pad + 60) * 1000.
#   UAS_STATE_DIR=/tmp/media-engine-uas   pid and log files on the UAS host
#   SIPP_BIN=sipp               native sipp (needs pcap support and CAP_NET_RAW)
#   UAS_USE_COMPOSE=1           local host only: run sipp as the media-engine-sipp:dev container (docker compose, as the e2e does)
#                               instead of the native binary
# Called parties answer from any source; keep the UAS ports reachable from the engine host only.
set -uo pipefail
cd "$(dirname "$0")/../.."
ROOT="$PWD"
source "$ROOT/tests/load/sipp_ssh.sh"

CLIPS=(person voicemail voicemail-after-ringtone screener)
pcap_of() { case "$1" in person) echo amd_person_yes_pcmu.pcap ;; *) echo "amd_$1_pcmu.pcap" ;; esac; }
# pcap path relative to tests/sipp/pcap: the clip itself, or its padded copy when UAS_PAD_SECS > 0
play_of() { if [ "$PAD_SECS" -gt 0 ]; then echo ".padded/$(pcap_of "$1" | sed "s/\.pcap\$/_pad$PAD_SECS.pcap/")"; else pcap_of "$1"; fi; }
pad_cmd() { # clip root-dir -> shell command (run in root-dir on the UAS host) writing the padded copy
  printf 'cd -- %q && mkdir -p -- tests/sipp/pcap/.padded && python3 -I tests/sipp/pcap/pad_pcap.py tests/sipp/pcap/%q tests/sipp/pcap/%q %q' \
    "$2" "$(pcap_of "$1")" "$(play_of "$1")" "$PAD_SECS"
}

CMD="${1:-}"; shift || true
TARGETS_FILE=""
while [ $# -gt 0 ]; do
  case "$1" in
    --targets-file) TARGETS_FILE="${2:?--targets-file needs a path}"; shift ;;
    --echo) LOAD_REMOTE_ECHO=1 ;;
    -h|--help) sed -n '2,/^set -uo/{/^set -uo/d;p}' "$0"; exit 0 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
  shift
done
case "$CMD" in start|stop|targets) ;; -h|--help|"") sed -n '2,/^set -uo/{/^set -uo/d;p}' "$0"; exit 2 ;; *) echo "unknown command $CMD" >&2; exit 2 ;; esac

UAS_HOSTS="${UAS_HOSTS:-local}"
BASE="${UAS_BASE_PORT:-15200}"; MEDIA="${UAS_MEDIA_BASE:-30000}"
ANSWER_MS="${UAS_ANSWER_MS:-1000}"; PAD_SECS="${UAS_PAD_SECS:-0}"
case "$PAD_SECS" in ''|*[!0-9]*) echo "bad PAD_SECS '$PAD_SECS' (UAS_PAD_SECS: whole seconds)" >&2; exit 2 ;; esac
if [ -n "${UAS_BYE_WAIT_MS:-}" ]; then BYE_WAIT_MS="$UAS_BYE_WAIT_MS"
elif [ "$PAD_SECS" -gt 0 ]; then BYE_WAIT_MS=$(((10#$PAD_SECS + 60) * 1000))
else BYE_WAIT_MS=60000; fi
RD="${UAS_REMOTE_DIR:-$ROOT}"; STATE="${UAS_STATE_DIR:-/tmp/media-engine-uas}"; SIPP_BIN="${SIPP_BIN:-sipp}"
for v in BASE MEDIA ANSWER_MS BYE_WAIT_MS; do case "${!v}" in ''|*[!0-9]*) echo "bad $v '${!v}'" >&2; exit 2 ;; esac; done
export LOAD_REMOTE_ECHO="${LOAD_REMOTE_ECHO:-0}"
COMPOSE=(docker compose -p media-engine-e2e -f deploy/compose/docker-compose.yml --profile e2e)

host_of() { echo "${1%%,*}"; }
addr_of() { local h="${1%%,*}" a="${1#*,}"; if [ "$a" != "$1" ]; then echo "$a"; elif [ "$h" = local ] || [ "$h" = localhost ]; then echo 127.0.0.1; else echo "${h#*@}"; fi; }

print_targets() {
  local e a k
  for e in $UAS_HOSTS; do a="$(addr_of "$e")"
    for k in "${!CLIPS[@]}"; do echo "${CLIPS[$k]} sip:callee@$a:$((BASE + k))"; done
  done
}

xml_for() { # clip -> generated xml text with the pcap path for a remote checkout, or the container when $1 = compose
  local clip="$1" root="$2" er
  er="$(printf '%s' "$root" | sed 's/[#&\\]/\\&/g')"   # escape the sed replacement (#, & and \ in the path)
  sed -e "s#@PCAP@#$er/tests/sipp/pcap/$(play_of "$clip")#" -e "s/@ANSWER_MS@/$ANSWER_MS/g" -e "s/@BYE_WAIT_MS@/$BYE_WAIT_MS/g" tests/sipp/uas_callee.xml
}

start_one() { # entry clip index
  local e="$1" clip="$2" k="$3" host addr port mport xml gen
  host="$(host_of "$e")"; addr="$(addr_of "$e")"; port=$((BASE + k)); mport=$((MEDIA + 5000 * k))
  gen="uas_callee_${clip}.xml"
  if [ "${UAS_USE_COMPOSE:-0}" = 1 ] && { [ "$host" = local ] || [ "$host" = localhost ]; }; then
    if [ "$PAD_SECS" -gt 0 ]; then
      if [ "$LOAD_REMOTE_ECHO" = 1 ]; then echo "LOCAL :: $(pad_cmd "$clip" "$ROOT")"
      else bash -c "$(pad_cmd "$clip" "$ROOT")" || return 1; fi
    fi
    mkdir -p tests/sipp/.gen; xml_for "$clip" /work >"tests/sipp/.gen/$gen"; chmod a+r "tests/sipp/.gen/$gen"
    [ "$LOAD_REMOTE_ECHO" = 1 ] && { echo "COMPOSE run -d sipp $gen $addr:$port"; return 0; }
    docker rm -f "media-engine-uas-$port" >/dev/null 2>&1
    "${COMPOSE[@]}" run -d --rm -T --name "media-engine-uas-$port" sipp -sf "/work/tests/sipp/.gen/$gen" \
      -i "$addr" -mi "$addr" -p "$port" -mp "$mport" -nostdin >/dev/null
    return $?
  fi
  local tmp; tmp="$(mktemp)"; xml_for "$clip" "$RD" >"$tmp"
  if [ "$PAD_SECS" -gt 0 ]; then remote_exec "$host" "$(pad_cmd "$clip" "$RD")" || return 1; fi
  local b64; b64="$(base64 -w0 <"$tmp")"; rm -f "$tmp"
  remote_exec "$host" "$(remote_install_xml_cmd "$RD" "$gen" "$b64") && mkdir -p -- $(printf %q "$STATE") && \
cd -- $(printf %q "$RD/tests/sipp") && { nohup $(printf %q "$SIPP_BIN") -sf $(printf %q ".gen/$gen") -i $(printf %q "$addr") -mi $(printf %q "$addr") \
-p $port -mp $mport -nostdin >$(printf %q "$STATE/uas-$port.log") 2>&1 </dev/null & echo \$! >$(printf %q "$STATE/uas-$port.pid"); }"
}

stop_one() { # entry index
  local e="$1" k="$2" host port; host="$(host_of "$e")"; port=$((BASE + k))
  if [ "${UAS_USE_COMPOSE:-0}" = 1 ] && { [ "$host" = local ] || [ "$host" = localhost ]; }; then
    [ "$LOAD_REMOTE_ECHO" = 1 ] && { echo "COMPOSE rm -f media-engine-uas-$port"; return 0; }
    docker rm -f "media-engine-uas-$port" >/dev/null 2>&1; return 0
  fi
  remote_exec "$host" "[ -f $(printf %q "$STATE/uas-$port.pid") ] && kill \$(cat $(printf %q "$STATE/uas-$port.pid")) 2>/dev/null; rm -f $(printf %q "$STATE/uas-$port.pid"); true"
}

case "$CMD" in
  start)
    rc=0
    for e in $UAS_HOSTS; do for k in "${!CLIPS[@]}"; do start_one "$e" "${CLIPS[$k]}" "$k" || { echo "FAIL: start ${CLIPS[$k]} on $e" >&2; rc=1; }; done; done
    [ "$rc" = 0 ] || exit "$rc"
    ;;
  stop)
    for e in $UAS_HOSTS; do for k in "${!CLIPS[@]}"; do stop_one "$e" "$k"; done; done
    exit 0
    ;;
esac
if [ -n "$TARGETS_FILE" ]; then print_targets >"$TARGETS_FILE"; echo "targets: $TARGETS_FILE ($(wc -l <"$TARGETS_FILE") lines)" >&2; else print_targets; fi
