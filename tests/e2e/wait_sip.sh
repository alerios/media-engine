# Sourced by the e2e and load scripts. /healthz answers before the engine binds SIP (the VAD models load first), and a
# SIPp started in that gap binds the free SIP port itself, so the engine cannot bind it and exits. Wait for the port.
#   wait_sip_bound PORT [SECS]   true once a socket listens on UDP PORT (start SIPp only after this)
wait_sip_bound() {
  local deadline=$((SECONDS + ${2:-30}))
  until ss -H -uln "sport = :$1" | grep -q .; do
    if [ "$SECONDS" -ge "$deadline" ]; then
      echo "media-engine did not bind SIP on UDP $1 within ${2:-30} s" >&2
      return 1
    fi
    sleep 0.2
  done
}
