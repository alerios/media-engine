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
