#!/usr/bin/env bash
# End-to-end echo call: compose stack + echo-app + SIPp (1 kHz PCMU, then RFC 4733 '#').
# Ports are overridable to coexist with other software on a dev box, e.g.:
#   E2E_SIP_PORT=15060 bash tests/e2e/echo_call.sh
# -e is omitted on purpose: every step records STATUS and the EXIT trap prints logs and tears down.
set -uo pipefail
cd "$(dirname "$0")/../.."

export E2E_SIP_PORT="${E2E_SIP_PORT:-5060}"
export SIP_BIND="127.0.0.1:${E2E_SIP_PORT}"
export SIP_ADVERTISE_IP="127.0.0.1"
export RTP_PORT_MIN="${RTP_PORT_MIN:-20000}"
export RTP_PORT_MAX="${RTP_PORT_MAX:-20999}"
export MEDIA_ENGINE_HEALTH="127.0.0.1:9001"
export APP_ROUTES='{"*":"ws://127.0.0.1:8091/app"}'
export ECHO_PUBLIC_HOST="127.0.0.1"
E2E_TIMEOUT_SECS="${E2E_TIMEOUT_SECS:-1500}"
COMPOSE=(docker compose -p media-engine-e2e -f deploy/compose/docker-compose.yml --profile echo --profile e2e)

fail() { echo "E2E FAIL: $*" >&2; STATUS=1; }
STATUS=0

logs() { "${COMPOSE[@]}" logs --no-color --tail=200 || true; }
cleanup() {
  [ "$STATUS" -ne 0 ] && logs
  "${COMPOSE[@]}" down --remove-orphans -t 5 || true
  exit "$STATUS"
}
trap cleanup EXIT

# Pre-flight: fixed ports must be free (we never stop other software).
for p in 9001 8091; do
  if ss -H -tln "sport = :$p" | grep -q .; then
    echo "E2E FAIL: TCP port $p is already in use; free it before running" >&2; STATUS=1; exit 1
  fi
done
if ss -H -tln "sport = :${E2E_SIP_PORT}" | grep -q .; then
  echo "E2E FAIL: TCP port ${E2E_SIP_PORT} (SIP over TCP) is in use; set E2E_SIP_PORT to a free port" >&2; STATUS=1; exit 1
fi
if ss -H -uln "sport = :${E2E_SIP_PORT}" | grep -q .; then
  echo "E2E FAIL: UDP port ${E2E_SIP_PORT} (SIP) is in use; set E2E_SIP_PORT to a free port" >&2; STATUS=1; exit 1
fi
if ss -H -uln "sport >= :${RTP_PORT_MIN} and sport <= :${RTP_PORT_MAX}" | grep -q .; then
  echo "E2E FAIL: a UDP port in ${RTP_PORT_MIN}-${RTP_PORT_MAX} (RTP) is in use; set RTP_PORT_MIN/RTP_PORT_MAX" >&2; STATUS=1; exit 1
fi

# 1. stack up
# NO_BUILD=1: use the existing media-engine:dev / media-engine-sipp:dev images (built with `docker build --network host`
# where the buildkit default network has no DNS).
if [ "${NO_BUILD:-0}" = 1 ]; then BUILD_FLAG=--no-build; else BUILD_FLAG=--build; timeout "$E2E_TIMEOUT_SECS" "${COMPOSE[@]}" build sipp || { fail "build sipp image"; exit 1; }; fi
timeout "$E2E_TIMEOUT_SECS" "${COMPOSE[@]}" up -d $BUILD_FLAG echo-app media-engine || { fail "compose up"; exit 1; }

# 2. wait for health
deadline=$((SECONDS + 60))
until [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:9001/healthz)" = "200" ]; do
  if [ "$SECONDS" -ge "$deadline" ]; then fail "media-engine health :9001 not 200 within 60s"; exit 1; fi
  sleep 1
done
until [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8091/healthz)" = "200" ]; do
  if [ "$SECONDS" -ge "$deadline" ]; then fail "echo-app :8091 not ready within 60s"; exit 1; fi
  sleep 1
done
echo "media-engine health and echo-app are 200"
source tests/e2e/wait_sip.sh
wait_sip_bound "$E2E_SIP_PORT" 30 || { fail "media-engine did not bind SIP"; exit 1; }

# 3. the call
# SIPp runs as a container (host network, CAP_NET_RAW for pcap playback; scenarios mounted).
timeout 120 "${COMPOSE[@]}" run --rm -T sipp "127.0.0.1:${E2E_SIP_PORT}" -sf /work/tests/sipp/uac_dtmf.xml \
  -i 127.0.0.1 -mi 127.0.0.1 -m 1 -timeout 30s -nostdin
rc=$?
# 4. SIPp result
if [ "$rc" -ne 0 ]; then fail "sipp exited with $rc"; exit 1; fi

# 5. media assertion
metrics="$(curl -s http://127.0.0.1:9001/metrics)"
out="$(printf '%s\n' "$metrics" | awk '$1=="rtp_packets_out_total"{print $2}' | head -1)"
echo "rtp_packets_out_total=${out:-<missing>}"
if [ -z "$out" ] || ! awk -v v="$out" 'BEGIN{exit !(v>=200)}'; then
  echo "$metrics"; fail "rtp_packets_out_total < 200"; exit 1
fi
echo "E2E PASS"
