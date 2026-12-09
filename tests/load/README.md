# tests/load: load ladder, outbound driver, multi-box runs

Generic tooling; nothing here names an account, host or company. Python tests: `python3 -I -m unittest discover -s tests/load -p test_collect.py`.

## Pieces

| File | What it does |
|---|---|
| `load_ladder.sh` | Inbound ladder: SIPp `-l N -r max(N/10,1) -m 3N` per step, metrics before/after, pidstat, call logs, then `collect.py`. |
| `collect.py` | Judges each `step-<N>` directory and writes `summary.{md,json}`. |
| `outbound_uas.sh` | Starts the called parties (SIPp UAS, one process per clip per host) and writes the targets file. |
| `outbound_driver.py` | Keeps C outbound calls up through `POST /v1/calls` at <= R calls/s. |
| `sipp_ssh.sh` | Sourced helpers: pluggable remote command, splitting N over G generators, ssh sipp for one host, totals over the generator logs. |
| `remote_pidstat.sh` | `start`/`stop` pidstat on another box (the app box) for one step and fetch its files into `step-<N>/hosts/<name>/`. |
| `../sipp/uas_callee.xml` | The called party scenario (`@PCAP@`, `@ANSWER_MS@`, `@BYE_WAIT_MS@`). |

`meta.json` may carry `min_peak_calls` (int): the step fails when the peak of simultaneous calls (from the call logs' `startedAt`/`endedAt`, reported as `peak_calls`) is lower; without it nothing is checked.

## Several load generators (inbound)

```
SIPP_HOSTS="gen1 gen2 gen3 gen4" SIPP_LOCAL_IPS="<ip1> <ip2> <ip3> <ip4>" \
SIPP_REMOTE_DIR=/opt/media-engine SIPP_TARGET=<engine-ip>:5060 LOAD_REMOTE_CMD="my-run-on" \
ENGINE_CORES=<engine box cores> APP_CORES=<app box cores> \
STEP_START_HOOK='bash tests/load/remote_pidstat.sh start app /tmp/lp-$STEP_N 1 voice-app=8100 decision-engine=8088' \
STEP_END_HOOK='bash tests/load/remote_pidstat.sh stop app /tmp/lp-$STEP_N "$STEP_DIR/hosts/app"' \
VOICEAPP_METRICS_URL=http://<app-ip>:8100/metrics CALLS_DIR=<local copy of the app box's call logs> \
  bash tests/load/load_ladder.sh --no-stack --profile aws provider 100 250 500
```

The ladder samples CPU only on the box it runs on (the engine box here). Each step is judged right after it ends, so the
app box's pidstat must be in the step dir by then: `STEP_START_HOOK` / `STEP_END_HOOK` run before the load and after it
(before the call logs are copied from `CALLS_DIR` and before the judgement; append a sync of the app box's call logs into
`CALLS_DIR` to the end hook if they are not on a shared mount), and `remote_pidstat.sh` starts pidstat on the app box through `LOAD_REMOTE_CMD` (pids found by
listening port; one `voice-app=<port>` per worker) and copies `procs.tsv` + `pidstat.txt` into `hosts/app/`. Without them
every aws step fails "app box CPU: no data". The alternative is `--no-stop-at-first-fail`, then copying each box's files
into `step-<N>/hosts/<name>/` and running `collect.py --profile aws <results>` by hand. `--profile aws` refuses to start
without `ENGINE_CORES` and `APP_CORES` (or `--engine-cores` / `--app-cores` in `COLLECT_ARGS`): the ladder box's `nproc`
is neither box. A non-zero exit of any step hook fails the step (`hook_rc` in meta.json).

N, the rate and 3N are split over the hosts (remainder to the first ones, at least 1 call/s each); one sipp per host runs
in parallel, with Call-IDs `<run>h<i>-...`. `LOAD_REMOTE_CMD` is any command taking `<host> '<shell command>'` (default
`ssh -o BatchMode=yes -o ConnectTimeout=10 --`, so an SSM wrapper script works too). The scenario XML travels inside the
command; the generators need sipp with pcap support, CAP_NET_RAW and a checkout of this repo (the pcaps).
`LOAD_REMOTE_ECHO=1` prints the commands instead of running them. Each generator's exit code goes to `sipp.<i>.rc`; a
generator whose log has no final "Total Calls created" (ssh failed, host down) fails the step ("load generators: 3 of 4
reported") instead of shrinking the started count.

## Outbound (called parties and driver)

```
UAS_HOSTS="gen1,<ip1> gen2,<ip2>" UAS_REMOTE_DIR=/opt/media-engine LOAD_REMOTE_CMD="my-run-on" \
  bash tests/load/outbound_uas.sh start --targets-file targets.txt
CALLS_API_TOKEN=... python3 -I tests/load/outbound_driver.py --targets targets.txt --calls 500 --rate 35 \
  --duration 600 --out results/step-1/outbound.jsonl
bash tests/load/outbound_uas.sh stop
```

- Clips: `person` (person.wav + 10 s silence + yes-book-it.wav), `voicemail`, `voicemail-after-ringtone`, `screener` (the
  clip, then silence). Pcaps are in `tests/sipp/pcap` (see its README); ports are `UAS_BASE_PORT` + 0..3.
- `UAS_PAD_SECS=N` (default 0): after its clip each called party sends N more seconds of PCMU silence (RTP continues the clip's
  sequence numbers and timestamps), so the engine's `RTP_TIMEOUT_SECS` stays on during a long hold. Padded copies are made on each
  UAS host in `tests/sipp/pcap/.padded/` (gitignored, via `tests/sipp/pcap/pad_pcap.py IN OUT SECONDS`). `UAS_BYE_WAIT_MS` must
  exceed the longest call; with a pad and no explicit value it defaults to `(N + 60) * 1000`.
- `collect.py --expect SCENARIO=REASON` (repeatable) overrides a scenario's expected end reason for that run, in the verdict,
  the per-scenario rows and the criteria text, e.g. `--expect person=agent_hold`. Unknown scenarios and empty reasons are usage errors.
- `targets.txt` is `<scenario> sip:callee@<address>:<port>` per line, rotated in order: the file sets the clip mix and the
  spread over hosts. Engine side, direct mode needs `OUTBOUND_TO_ALLOW` to cover the UAS addresses (no proxy); set
  `OUTBOUND_MAX_CONCURRENT` / `OUTBOUND_CPS` above the driver's C and R.
- The token is read from the environment variable named by `--token-env` (default `CALLS_API_TOKEN`) and never printed;
  redirects are not followed. `--out` is truncated at start.
- Rate: the token bucket refills by elapsed time, so R is reached above the 50 ms loop rate. POSTs are sequential, so the
  ceiling is about 1 / POST latency; the summary's `achieved_cps` (accepted calls over the launch window) shows what was
  reached, `peak_inflight` the concurrency.
- A mixed ladder step: `STEP_HOOK_BG='python3 -I tests/load/outbound_driver.py ... --out "$STEP_DIR/outbound.jsonl" --duration 60'`
  runs the driver during every step (STEP_DIR and STEP_N are exported to it).

## collect.py

```
python3 -I tests/load/collect.py [--pass 1|2] [--profile local|aws] [--engine-profile media-engine|four-service] [--engine-cores N] [--app-cores N]
         [--decide-p95-ms X] [--first-prompt-p95-ms X] [--no-write] <results_dir>
```

- **Expected outcomes per scenario**: inbound (yes-book-it) -> `booked`; outbound `person` -> `booked`, `voicemail` and
  `voicemail-after-ringtone` -> `voicemail_left`, `screener` -> `screened`. Each scenario needs >= 99% of its started
  calls to end that way. Outbound calls are tied to their scenario by `step-<N>/outbound.jsonl` (the driver's `--out`)
  matching the call log's `engineCallId`; every other call log is `inbound`. Refused (429) and failed (any other non-201,
  0 = no answer) attempts are not started calls, but they are counted per scenario (`refused`, `errors`) and in the row
  (`outbound_attempts`, `outbound_refused`, `outbound_errors`): any error fails the step, and so do 429s above 1% of the
  attempts (the driver then did not reach its C or R).
- **Profiles**: `local` keeps today's values (speech end -> decision p95 < 0.8 s, `--pass 2`: 1.5 s; no first-prompt or app
  CPU rule). `aws`: decision p95 <= 1.5 s, first prompt p95 <= 1 s, app box CPU p95 <= 80% of the box. The two flags
  override either profile. First prompt is judged on inbound calls only; a step with no inbound scenario (outbound only)
  has no first prompt limit (outbound first prompts wait for the callee's greeting by design and are only reported).
- **CPU as % of the box**: media-engine p95 of the pidstat %CPU (100 = one core) must stay below 70% of the box
  (`--engine-cores`, else `cores` in meta.json; the local profile then falls back to this machine's count); the app box is
  voice-app + decision-engine summed per sample, p95 <= 80% of `--app-cores` / `app_cores`. The aws profile fails closed
  when either core count is unknown. Samples missing a process (or a worker) are left out of the box sums.
- **Latency metrics** come from the voice-app call logs, for every call and every decision on any path: speech end ->
  decision (`turns[].timing.speechEndToDecisionMs`) and first prompt (`first_prompt_ms`; voice-app defines it: answer to
  first bot audio on the person path, greeting end to message start on voicemail). Per scenario p50/p95 are reported.
- **Several hosts**: besides the files directly in a step dir, `step-<N>/hosts/<name>/{metrics/,procs.tsv,pidstat.txt}`
  holds one more box each. Service metrics are summed over hosts (like workers); CPU of a process name seen on more than
  one host comes from the busiest host. `load_ladder.sh` itself scrapes and samples only the host it runs on (plus remote
  metrics URLs); copy the other boxes' files into `hosts/<name>/` before running `collect.py`.
- **Engine profiles** (`--engine-profile media-engine|four-service`, or `engine_profile` in meta.json; default `media-engine`):
  `four-service` is the old design (processes `media-scheduler media-node call-api sip-endpoint`; `sip_rejects_total` is read
  from sip-endpoint, `rtp_packets_in_total` and `playout_dropped_frames_total` from media-node, no VAD counters). The engine
  CPU rule is applied to the sum of the profile's processes per sample (`cpu.engine-box` in summary.json), so old and new
  steps are judged by the same "% of the box" rule. Metrics files are named after the process (`metrics/media-node.before.prom`).
- Evidence recorded before the rename to `media-engine` still parses: `call-engine` is accepted as an alias (procs.tsv process names, `metrics/call-engine.*.prom`, `engine_profile` in meta.json, `--engine-profile call-engine`).
- Process names stay `media-engine`, `voice-app`, `decision-engine` (plus the four old ones under `four-service`).
