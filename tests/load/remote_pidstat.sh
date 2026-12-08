#!/usr/bin/env bash
# CPU sampling on another box for a load-ladder step (the app box of a multi-box rig: voice-app + Decision Engine), run
# through LOAD_REMOTE_CMD like the load generators (see sipp_ssh.sh; the host `local` runs here).
#
#   bash tests/load/remote_pidstat.sh start <host> <remote dir> <interval s> <name=port>...
#   bash tests/load/remote_pidstat.sh stop  <host> <remote dir> <local dest dir>
#
# start: on <host>, finds the pid LISTENING on each TCP port (`ss -ltnp`, as load_ladder.sh does locally), writes
#        <remote dir>/procs.tsv (`name<TAB>pid`; repeat a name for voice-app workers) and starts
#        `pidstat -h -u -r -p <pids> <interval>` in the background into <remote dir>/pidstat.txt. Fails when a port has no
#        listener (the CPU would be undercounted).
# stop:  stops that pidstat and copies procs.tsv and pidstat.txt into <local dest dir> (collect.py reads
#        step-<N>/hosts/<name>/). Fails when either file is missing or empty.
# Meant for load_ladder.sh's step hooks, for example:
#   STEP_START_HOOK='bash tests/load/remote_pidstat.sh start app /tmp/lp-$STEP_N 1 voice-app=8100 decision-engine=8088'
#   STEP_END_HOOK='bash tests/load/remote_pidstat.sh stop app /tmp/lp-$STEP_N "$STEP_DIR/hosts/app"'
# The remote side needs ss and pidstat (sysstat); the command is POSIX sh. Values are quoted with printf %q.
set -uo pipefail
cd "$(dirname "$0")/../.."
source tests/load/sipp_ssh.sh

usage() { sed -n '5,6p' "$0" | sed 's/^# *//' >&2; exit 2; }
op="${1:-}"; host="${2:-}"; rdir="${3:-}"
[ -n "$op" ] && [ -n "$host" ] && [ -n "$rdir" ] || usage
case "$rdir" in /*) ;; *) echo "remote dir must be absolute" >&2; exit 2 ;; esac

case "$op" in
  start)
    interval="${4:-}"; shift 4 2>/dev/null || usage
    case "$interval" in ''|*[!0-9]*|0) echo "bad interval '$interval'" >&2; exit 2 ;; esac
    [ "$#" -ge 1 ] || usage
    pairs=""
    for np in "$@"; do
      case "$np" in [a-z]*=[0-9]*) ;; *) echo "bad name=port '$np'" >&2; exit 2 ;; esac
      case "${np%%=*}${np#*=}" in *[!a-z0-9-]*) echo "bad name=port '$np'" >&2; exit 2 ;; esac
      pairs="$pairs $np"
    done
    d="$(printf '%q' "$rdir")"
    cmd="mkdir -p -- $d && rm -f -- $d/pidstat.txt $d/pidstat.pid && : > $d/procs.tsv && for np in$pairs; do"
    cmd="$cmd n=\${np%%=*}; p=\${np#*=}; pid=\$(ss -H -ltnp \"sport = :\$p\" 2>/dev/null | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2);"
    cmd="$cmd [ -n \"\$pid\" ] || { echo \"no listener on TCP \$p\" >&2; exit 1; }; printf '%s\\t%s\\n' \"\$n\" \"\$pid\" >> $d/procs.tsv; done"
    cmd="$cmd && pids=\$(cut -f2 $d/procs.tsv | paste -sd, -) && { LC_ALL=C nohup pidstat -h -u -r -p \"\$pids\" $interval"
    cmd="$cmd > $d/pidstat.txt 2>&1 < /dev/null & echo \$! > $d/pidstat.pid; }"
    remote_exec "$host" "$cmd"
    ;;
  stop)
    dest="${4:-}"; [ -n "$dest" ] || usage
    d="$(printf '%q' "$rdir")"
    remote_exec "$host" "kill \$(cat $d/pidstat.pid 2>/dev/null) 2>/dev/null; sleep 1; true"
    [ "${LOAD_REMOTE_ECHO:-0}" = 1 ] && { remote_exec "$host" "cat -- $d/procs.tsv"; remote_exec "$host" "cat -- $d/pidstat.txt"; exit 0; }
    mkdir -p "$dest" || exit 1
    rc=0
    for f in procs.tsv pidstat.txt; do
      remote_exec "$host" "cat -- $d/$f" >"$dest/$f" || rc=1
      [ -s "$dest/$f" ] || { echo "remote $f from $host is missing or empty" >&2; rc=1; }
    done
    exit "$rc"
    ;;
  *) usage ;;
esac
