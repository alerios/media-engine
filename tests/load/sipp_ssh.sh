# Sourced by load_ladder.sh: builds the ssh command lines for running SIPp on a remote load generator.
# Everything interpolated into the remote shell goes through printf %q. Unit-tested in test_collect.py (construction only;
# the remote path has not been run against a real second host).

# remote_prepare_cmd <remote_dir>  -> remote command creating the .gen directory
remote_prepare_cmd() { printf 'mkdir -p -- %q' "$1/tests/sipp/.gen"; }

# remote_sipp_cmd <remote_dir> <target> <local_ip> <xml> <run> <n> <rate> <total> <timeout_s> -> remote command string
remote_sipp_cmd() {
  local rd="$1" target="$2" lip="$3" xml="$4" run="$5" n="$6" rate="$7" total="$8" tmo="$9"
  printf 'cd -- %q && sipp %q -sf %q -cid_str %q -i %q -mi %q -l %q -r %q -m %q -timeout %q -nostdin' \
    "$rd/tests/sipp" "$target" ".gen/$xml" "${run}-%u@%s" "$lip" "$lip" "$n" "$rate" "$total" "${tmo}s"
}

SSH_OPTS=(-o BatchMode=yes -o ConnectTimeout=10)

# run_remote_sipp <host> <timeout_s> <local_xml> <remote_dir> <target> <local_ip> <run> <n> <rate> <total>
# SIPP_SSH_ECHO=1 prints the argv instead of running (command-construction check).
run_remote_sipp() {
  local host="$1" tmo="$2" lxml="$3" rd="$4" target="$5" lip="$6" run="$7" n="$8" rate="$9" total="${10}"
  local xml; xml="$(basename "$lxml")"
  local prep cmd; prep="$(remote_prepare_cmd "$rd")"
  cmd="$(remote_sipp_cmd "$rd" "$target" "$lip" "$xml" "$run" "$n" "$rate" "$total" "$tmo")"
  if [ "${SIPP_SSH_ECHO:-0}" = 1 ]; then
    printf '%s\n' "ssh ${SSH_OPTS[*]} -- $host $prep" "scp -q ${SSH_OPTS[*]} -- $lxml $host:$rd/tests/sipp/.gen/$xml" "ssh ${SSH_OPTS[*]} -- $host $cmd"
    return 0
  fi
  timeout 30 ssh "${SSH_OPTS[@]}" -- "$host" "$prep" || return 1
  timeout 60 scp -q "${SSH_OPTS[@]}" -- "$lxml" "$host:$(printf '%q' "$rd/tests/sipp/.gen/$xml")" || return 1
  timeout $((tmo + 60)) ssh "${SSH_OPTS[@]}" -- "$host" "$cmd"
}

# ---- several load generators, pluggable remote command ---------------------------------------------------------
# LOAD_REMOTE_CMD is the command prefix that runs a shell command string on a host: it is called as
#   $LOAD_REMOTE_CMD <host> '<command string>'
# Default: `ssh -o BatchMode=yes -o ConnectTimeout=10 --`. Anything that takes (host, command) works, for example an
# SSM wrapper script. The host `local` (or `localhost`) runs the command with `bash -c` on this machine instead.
# LOAD_REMOTE_ECHO=1 prints `REMOTE <host> :: <command>` instead of running (command-construction check).
# The generator hosts need sipp with pcap support (CAP_NET_RAW) and a checkout of this repo at the remote dir (the
# scenario XML is sent inside the command, the pcaps are read from the checkout).

# remote_exec <host> <command string>
remote_exec() {
  local host="$1" cmd="$2"
  if [ "${LOAD_REMOTE_ECHO:-0}" = 1 ]; then printf 'REMOTE %s :: %s\n' "$host" "$cmd"; return 0; fi
  case "$host" in
    local|localhost) bash -c "$cmd" ;;
    *) local -a pre; read -r -a pre <<<"${LOAD_REMOTE_CMD:-ssh -o BatchMode=yes -o ConnectTimeout=10 --}"
       "${pre[@]}" "$host" "$cmd" ;;
  esac
}

# split_share <total> <groups> <index 0-based>  -> this group's share; the remainder goes to the first groups
split_share() {
  local total="$1" g="$2" i="$3"
  echo $(( total / g + (i < total % g ? 1 : 0) ))
}

# remote_install_xml_cmd <remote_dir> <xml basename> <base64 of the xml> -> command writing it into <remote_dir>/tests/sipp/.gen
remote_install_xml_cmd() {
  printf 'mkdir -p -- %q && printf %%s %q | base64 -d > %q' "$1/tests/sipp/.gen" "$3" "$1/tests/sipp/.gen/$2"
}

# run_sipp_hosts <hosts (space separated)> <local ips (space separated, "" = use <default ip> for all)> <default ip> <timeout_s>
#                <local_xml> <remote_dir> <target> <run> <n> <rate> <total> <log prefix>
# Splits N (concurrent calls), RATE (calls/s, at least 1 per generator) and TOTAL across the G hosts and runs one sipp per
# host in parallel; each host's output goes to <log prefix>.<i>.log (its exit code to <log prefix>.<i>.rc) and its Call-IDs
# carry "h<i>". Returns the highest rc.
run_sipp_hosts() {
  local hosts="$1" ips="$2" dip="$3" tmo="$4" lxml="$5" rd="$6" target="$7" run="$8" n="$9" rate="${10}" total="${11}" logp="${12}"
  local -a H I; read -r -a H <<<"$hosts"; read -r -a I <<<"$ips"
  local g="${#H[@]}" xml b64 i ni ri ti lip pids=() rc=0 p
  [ "$g" -ge 1 ] || { echo "no load generator hosts" >&2; return 2; }
  xml="$(basename "$lxml")"; b64="$(base64 -w0 <"$lxml")"
  for i in "${!H[@]}"; do
    ni="$(split_share "$n" "$g" "$i")"; ti="$(split_share "$total" "$g" "$i")"
    ri="$(split_share "$rate" "$g" "$i")"; [ "$ri" -lt 1 ] && ri=1
    [ "$ni" -lt 1 ] && continue
    lip="${I[$i]:-$dip}"
    ( remote_exec "${H[$i]}" "$(remote_install_xml_cmd "$rd" "$xml" "$b64") && $(remote_sipp_cmd "$rd" "$target" "$lip" "$xml" "${run}h$i" "$ni" "$ri" "$ti" "$tmo")"
      echo "$?" >"$logp.$i.rc" ) >"$logp.$i.log" 2>&1 &
    pids+=($!)
  done
  for p in "${pids[@]}"; do wait "$p"; done
  for i in "${!H[@]}"; do
    [ -f "$logp.$i.log" ] || continue
    p="$(cat "$logp.$i.rc" 2>/dev/null)"; [ -n "$p" ] || p=1
    [ "$p" -gt "$rc" ] && rc=$p
  done
  return "$rc"
}

# sipp_generators <n> <hosts (space separated)> -> how many generators get at least one call (run_sipp_hosts skips the rest)
sipp_generators() {
  local -a H; read -r -a H <<<"$2"
  local g="${#H[@]}"; echo $(( $1 < g ? $1 : g ))
}

# sipp_total <pattern> <expected logs> <log files...> -> sum of the pattern's value (the 3rd `|` column of SIPp's last
# statistics screen) over the logs; EMPTY when fewer than <expected logs> logs hold the value (a generator that never ran
# or died before its stats must not shrink the total: the caller then falls back to the planned total and the step fails).
sipp_total() {
  local pat="$1" want="$2" f v sum=0 got=0; shift 2
  for f in "$@"; do
    v="$(grep -E "$pat" "$f" 2>/dev/null | tail -1 | awk -F'|' '{print $3}' | tr -d ' ')"
    case "$v" in ''|*[!0-9]*) continue ;; esac
    sum=$(( sum + v )); got=$(( got + 1 ))
  done
  [ "$got" -ge "$want" ] && [ "$got" -ge 1 ] && echo "$sum"
  return 0
}

# sipp_reporting <log files...> -> how many logs hold a "Total Calls created" value
sipp_reporting() {
  local f n=0
  for f in "$@"; do grep -qE 'Total Calls created' "$f" 2>/dev/null && n=$(( n + 1 )); done
  echo "$n"
}
