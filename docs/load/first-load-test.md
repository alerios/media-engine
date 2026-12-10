# First load test: engine plus voice-jev

Status: **tooling done and validated by a local smoke run only (single call-engine service: N=5, 10 and 25 pass; call-engine p95 CPU is 68% at N=25 against the 70% limit, a thin margin). The EC2 rig passes (Pass 1 and Pass 2) are NOT RUN.**
The service was renamed `call-engine` -> `media-engine` after these runs: the status line and the recorded smoke evidence
below keep the old name; the Tooling and Pass criteria sections describe the current tooling.
No number in this document is a capacity measurement of the engine. The smoke table below comes from a developer
laptop where the load generator and the system under test share the machine.

## Rig (as specified, NOT RUN)

| Role | Instance | Runs |
|---|---|---|
| Engine and voice-jev | EC2 c7i.xlarge (4 vCPU) | engine compose (single `media-engine` service), Decision Engine (:8088), voice-app (:8100) |
| Load generator | EC2 c7i.large, same AZ | SIPp (`tests/sipp/uac_voicejev.xml`, clip `yes-book-it`) |
| Network | private IPs only | |

## Commits

- media-engine: the commit that adds `tests/load/` (this document is part of it); parent `116fe42`.
- voice-jev (consumed, not changed here): `92af8ca` (deterministic `mock-confirm-yes` profile), `5aade03` (voice-app `/metrics`, warm-up, decide limit; docs).

## Tooling

Current options, the multi-box flow (several load generators, outbound called parties and driver, step hooks, remote
pidstat) and every collect.py rule are in [tests/load/README.md](../../tests/load/README.md); this section is the summary.

- `tests/load/load_ladder.sh [options] <provider> [steps...]` runs the ladder (default steps `10 25 50 100 200`). Per step N:
  SIPp `-l N -r max(N/10,1) -m 3N` (one compose container, or split over `SIPP_HOSTS`), metrics of media-engine (:9001)
  and voice-app scraped before and after, `docker stats --no-stream` every 5 s, `pidstat -h -u -r` every 1 s for
  media-engine (its container PID), voice-app (one listener PID per worker) and the Decision Engine (listener PID of
  :8088), and voice-app's new call logs copied to `tests/load/results/<timestamp>/step-N/` (gitignored). `--profile
  local|aws` picks the limits; `STEP_HOOK_BG` (for example the outbound driver) and `STEP_START_HOOK` / `STEP_END_HOOK`
  (for example `remote_pidstat.sh` on the app box) run per step. The stack is started once and torn down by a trap (not
  with `--no-stack`); only its own processes are killed and only compose project `media-engine-e2e` is touched.
- `tests/load/collect.py` turns the step directories into one row per step (table in `summary.md`, `summary.json`) and
  judges it, per scenario (inbound, and the outbound `person`, `voicemail`, `voicemail-after-ringtone`, `screener`) when
  the step has an `outbound.jsonl`. All criteria are constants at the top of the file. Missing data fails the step (fail
  closed). Unit tests: `python3 -I -m unittest discover -s tests/load -p test_collect.py`.
- `tests/sipp/uac_voicejev.xml`: the Via branch of INVITE and ACK includes `[call_number]`; with only the per-run
  `@RUN@` every call of one SIPp run would reuse a branch and the engine would answer later calls as retransmissions.
  Call-IDs are unique per call through `-cid_str "<run>-%u@%s"` (`<run>h<i>-...` per generator).
- Definitions: *started* = SIPp "Total Calls created" summed over the generators (a generator that did not report
  makes it fall back to 3N, so the step fails), plus the outbound calls the Calls API accepted (201); *expected %* = call
  logs with the scenario's expected reason / its started calls (a call without a log counts against it); *completed* =
  delta of `voiceapp_calls_total` (all reasons); CPU % is the p95 of 1 s pidstat samples where 100 = one core, judged
  as a fraction of the box (media-engine below 70% of the engine box's cores, so 280% on 4 cores; media-engine also does
  SIP); RSS is the peak.
  `sip_rejects_total` and `playout_dropped_frames_total` are engine counters registered at 0 on startup (a counter absent
  from a successful scrape still means 0). Scrapes are written atomically (temp file, moved only on success); a failed,
  empty or sample-less scrape is *no data* and fails the step (an empty *before* scrape of a freshly started engine is a
  zero baseline). A counter going backwards between the two scrapes (process restart) fails it too. Expected % above 100
  is a data error and fails. Percentiles use linear interpolation between ranks; with few samples p95 interpolates the
  top two.

## Pass criteria (per step)

Profile `local` (default): per scenario at least 99% of started calls end with the expected reason (inbound `booked`);
`sip_rejects_total` not increasing; `playout_dropped_frames_total` not increasing; `rtp_packets_in_total` delta of at
least 100 frames per started call (2 s of caller audio at 20 ms; catches answered calls whose RTP stopped); speech end to
decision p95 under 800 ms (Pass 1, `mock`) or 1.5 s (Pass 2, real provider, `--pass 2`); media-engine CPU p95 under 70%
of the box (`ENGINE_CORES` or the host's cores; 100% = one core); engine VAD healthy: `vad_chunks_skipped_total`,
`vad_queue_overflow_total` and `vad_errors_total` not increasing (a counter the engine does not expose, e.g. VAD off,
counts as 0). Outbound steps also fail on any outbound POST error and on 429s above 1% of the attempts.
Profile `aws` (multi-box rig): the same, with decision p95 <= 1.5 s, first prompt p95 <= 1 s (inbound calls only), app
box (voice-app + Decision Engine) CPU p95 <= 80% of its cores, and both box sizes required. Stop at the first failing
step and record which service saturated first (`pidstat.txt`, `docker_stats.txt` in the step directory).

## Local smoke run on the single call-engine service (laptop, NOT the target rig), current

- Host: Intel Core Ultra 5 125U, 14 logical CPUs, 31 GB RAM, kernel 7.0.0-44, frequency scaling active; SIPp, the
  call-engine container (host network), voice-app and Decision Engine all on this one machine next to an unrelated desktop
  workload. Load generator and system under test compete for the same cores. This is a smoke test, not a capacity figure.
- Command (default settings, no `.env`): `DECISION_PROFILE=mock-confirm-yes TTS_PROVIDER=mock E2E_SIP_PORT=15060 bash tests/load/load_ladder.sh mock-confirm-yes 5 10 25`
- Default log filter now: `info` for our crates, `warn` for every rvoip crate (`engine_common::telemetry::DEFAULT_FILTER`;
  `RUST_LOG` overrides it).

| N | started | completed | booked % | SIP rejects | playout dropped | first prompt p50/p95 ms | speech end to decision p50/p95 ms | call-engine CPU% p95 / RSS MB | voice-app | decision-engine | result |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 5 | 15 | 15 | 100.0 | 0 | 0 | 1 / 6 | 14 / 37 | 17 / 52 | 26 / 174 | 1 / 126 | PASS |
| 10 | 30 | 30 | 100.0 | 0 | 0 | 0 / 3 | 13 / 25 | 25 / 59 | 31 / 180 | 1 / 126 | PASS |
| 25 | 75 | 75 | 100.0 | 0 | 0 | 2 / 19 | 21 / 59 | 68 / 77 | 76 / 196 | 2 / 126 | PASS |

(CPU columns: p95 % of one core / peak RSS MB.) `rtp_packets_in_total` was 336 per started call in every step.

### Observations (current run)

- All three steps pass, but **the CPU margin is thin**: call-engine p95 is 68% at N=25 against the unchanged 70% limit
  (mean 9.0, 11.9, 31.8%; peak 19, 30, 75% for N=5, 10, 25). The p95 of 1 s samples at small N is noisy (N=5 shows 17% here
  against 9% in the earlier run with identical load), so read the trend, not single cells: roughly 30% of a core at 25 calls.
- voice-app is as busy as call-engine (mean 11.6, 15.4, 37.8%; p95 76% at N=25), so on the rig either can be first to hit a
  core.
- `voiceapp_media_frames_late_total`: 0, 0, 9 for N=5, 10, 25.
- Speech end to decision p95 stayed under 60 ms (mock decision); no engine error, no failed SIPp call (75 of 75).
- call-engine now registers all its counters at 0 on startup, so `/metrics` is non-empty before the first call (the
  collector's empty-before-scrape baseline remains as a fallback but is no longer exercised).
- **Pre-EC2 item (required):** the remaining CPU margin must be improved or re-measured on the rig (c7i.xlarge, no co-tenant
  generator) before Pass 1: look at the bridge path and rvoip per-frame work with `perf`/profiling, then re-run this ladder.

## 8 kHz end to end against 16 kHz (laptop, 2026-12-09)

The phone leg is 8 kHz (PCMU/PCMA). With voice-app at 16 kHz the engine upsampled every caller frame for engine VAD and
downsampled every prompt frame; at 8 kHz neither happens and Silero runs at its native 8 kHz (256-sample chunks).

- Same engine image (both rates supported), same laptop and command; only voice-app's rate differs (voice-jev `main` at
  16 kHz against its 8 kHz branch). Engine VAD on, mock decision and TTS, `DIALOGUE=confirm_only`, 4 voice-app workers:
  `NO_BUILD=1 E2E_SIP_PORT=15060 TTS_PROVIDER=mock VOICEAPP_WORKERS=4 bash tests/load/load_ladder.sh --no-stop-at-first-fail mock-confirm-yes 50 100 200`
- Two rounds, the second in reverse order (8 kHz first). Every step passed with 100% booked, 0 SIP rejects, 0 playout drops.
- Engine CPU is the mean of `media-engine`'s pidstat samples while all N calls are up (% of one core).

| N | engine CPU 16 kHz (round 1 / 2) | engine CPU 8 kHz (round 1 / 2) | change | engine RSS MB 16k / 8k | voice-app CPU p95 16k / 8k | decision-engine CPU p95 16k / 8k |
|---|---|---|---|---|---|---|
| 50 | 43 / 41 | 35 / 35 | **-17%** | 219 / 201 | 13 / 11 | 2 / 3 |
| 100 | 79 / 77 | 63 / 63 | **-19%** | 263 / 238 | 18 / 17 | 3 / 6 |
| 200 | 178 / 174 | 131 / 135 | **-24%** | 351 / 304 | 41 / 36 | 7 / 12 |

- Per call the engine went from about 0.8-0.9% of a core to 0.6-0.7%, and the saving grows with load.
- The Decision Engine now upsamples each clip to 16 kHz once (about 5% of a core more at N=200); speech end to decision
  p50 rose from 10-11 ms to 12-13 ms with the mock decision.
- A laptop measurement, not a capacity figure: the load generator and every service share the 14 cores.

## Earlier run on call-engine with rvoip info logging (FAIL at N=25; superseded, kept with its cause)

Same laptop and command as the current run above, before the default log filter quieted rvoip (call-engine then logged rvoip's
per-RTP-frame lines at `info`). Cause of the FAIL: that logging (the `RUST_LOG=warn` diagnostic below confirmed it).

- Host: Intel Core Ultra 5 125U, 14 logical CPUs, 31 GB RAM, kernel 7.0.0-44, frequency scaling active; SIPp, the
  call-engine container (host network), voice-app and Decision Engine all on this one machine next to an unrelated desktop
  workload. Load generator and system under test compete for the same cores. This is a smoke test, not a capacity figure.
- Command: `DECISION_PROFILE=mock-confirm-yes TTS_PROVIDER=mock E2E_SIP_PORT=15060 bash tests/load/load_ladder.sh mock-confirm-yes 5 10 25`
- Steps 5, 10, 25. Deterministic mock decision, mock TTS, `DIALOGUE=confirm_only`. call-engine logged at the default `info` level.

| N | started | completed | booked % | SIP rejects | playout dropped | first prompt p50/p95 ms | speech end to decision p50/p95 ms | call-engine CPU% p95 / RSS MB | voice-app | decision-engine | result |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 5 | 15 | 15 | 100.0 | 0 | 0 | 0 / 2 | 12 / 21 | 9 / 49 | 13 / 174 | 1 / 126 | PASS |
| 10 | 30 | 30 | 100.0 | 0 | 0 | 0 / 3 | 14 / 17 | 17 / 56 | 19 / 181 | 1 / 126 | PASS |
| 25 | 75 | 75 | 100.0 | 0 | 0 | 2 / 16 | 18 / 58 | 76 / 72 | 66 / 197 | 2 / 126 | **FAIL: call-engine CPU 76% >= 70%** |

(CPU columns: p95 % of one core / peak RSS MB.) The ladder stopped at N=25 because of the CPU criterion; every call still
completed (75 of 75 booked, 75 successful SIPp calls, 0 SIP rejects, 0 playout drops). Peak concurrency reached was 5, 10
and 24.

Diagnostic rerun of N=25 only with `RUST_LOG=warn` (a throwaway gitignored `.env`, removed afterwards): call-engine CPU p95
59% / RSS 67 MB, mean 26% (info run: mean 34%), result PASS, same 75/75 booked. So the per-frame `info` logging of rvoip
(`encode_and_send_audio_frame ...` for every RTP frame) is a large share of the CPU, but the margin to 70% is still thin.

### Observations of this earlier run

- **call-engine CPU is about 4x the old media-node plus call-api plus sip-endpoint** at N=25 (p95 76% against 18% for
  media-node alone in the four-service run), because rvoip-sip and the media bridge now run in one process with chatty
  `info` logs. It is a mean of 6.6, 11.9, 34.1% (peak 10, 30, 80%) for N=5, 10, 25 and grows faster than linearly between
  10 and 25. The 70% threshold is unchanged and it applies to call-engine alone.
- voice-app is comparable: mean 7.5, 12.7, 33.2% (peak 15, 31, 69%). Neither process saturated one core in the sense of
  call failures, but call-engine crossed the criterion first.
- `voiceapp_media_frames_late_total` was 0, 0, 0 in the info run and 16 in the `RUST_LOG=warn` N=25 rerun (noise at this scale).
- Speech end to decision p95 grew from 21 to 58 ms (mock decision), far below the 800 ms criterion.
- call-engine's `/metrics` was empty until the first event in this build (counters were then registered lazily; they are
  now registered at 0 on startup). The collector therefore treats an empty BEFORE scrape as a zero baseline; an empty or
  missing AFTER scrape still fails the step.

## Previous four-service stack, for comparison (laptop smoke, superseded)

This table and these observations were measured on the earlier four-service engine (media-scheduler, media-node, call-api,
sip-endpoint). They are kept only to compare with the single call-engine service above; the old CPU criterion was on media-node.

- Host: Intel Core Ultra 5 125U, 14 logical CPUs (12 cores, 2 threads/core where present), 31 GB RAM, kernel 7.0.0-44,
  frequency scaling active; SIPp, engine containers (host network), voice-app and Decision Engine all on this one machine
  next to an unrelated desktop workload. Load generator and system under test compete for the same cores.
- Command: `DECISION_PROFILE=mock-confirm-yes TTS_PROVIDER=mock E2E_SIP_PORT=15060 bash tests/load/load_ladder.sh mock-confirm-yes 5 10 25`
- Steps are 5, 10, 25 only (the 5 is a laptop safety start). Deterministic mock decision, mock TTS, `DIALOGUE=confirm_only`.

| N | started | completed | booked % | RTP timeouts | playout dropped | first prompt p50/p95 ms | speech end to decision p50/p95 ms | media-node CPU% p95 / RSS MB | call-api | sip-endpoint | voice-app | decision-engine | result |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 5 | 15 | 15 | 100.0 | 0 | 0 | 0 / 3 | 12 / 26 | 6 / 8 | 1 / 8 | 1 / 8 | 12 / 173 | 1 / 127 | PASS |
| 10 | 30 | 30 | 100.0 | 0 | 0 | 1 / 4 | 15 / 23 | 18 / 11 | 1 / 10 | 1 / 8 | 32 / 179 | 1 / 127 | PASS |
| 25 | 75 | 75 | 100.0 | 0 | 0 | 2 / 6 | 15 / 21 | 18 / 16 | 2 / 12 | 2 / 9 | 36 / 195 | 1 / 127 | PASS |

(CPU columns: p95 % of one core / peak RSS MB.) These are "smoke passes the tooling criteria at 25 concurrent", not capacity.
Peak concurrency SIPp actually reached was 5, 10 and 24 calls: with `-r N/10` the ramp is slower than the call length, so
the achieved concurrency is a little below N.

### Observations (evidence, laptop only)

- **voice-app is the busiest process and grows fastest.** Mean CPU 7.3, 15.8, 24.2% and peak 17, 44, 38% of one core for
  N=5, 10, 25 (`pidstat.txt`), versus media-node mean 4.0, 8.8, 13.1% (peak 6, 21, 19%). voice-app is one Python
  process (one core at most), so it is the first service expected to saturate on the rig, well before call-engine.
  This is inferred from slope, not observed saturation: no step failed.
- **Late frames appeared:** `voiceapp_media_frames_late_total` (frames sent more than 40 ms late) was 0, 5 and 4 for N=5, 10,
  25. Small, but it is the earliest sign of the per-frame loop in voice-app competing for its single core; the engine side
  stayed clean (0 RTP timeouts, 0 playout drops).
- The decide-latency histogram upper bound for p95 stayed at 100 ms (mock decision), so the 800 ms criterion is not stressed.
- No port or range exhaustion, no engine error, and no failed SIPp call (75 of 75 successful in the largest step).
- No voice-jev defects were found in this run.

## What the EC2 passes need (owner actions)

1. AWS account and spend approval for one c7i.xlarge and one c7i.large in the same AZ (private IPs; security group allows
   UDP+TCP 5060 and RTP 20000-20999 plus TCP 8100/9001 between them). Not provisioned by this task.
2. Deploy both hosts: the engine compose, the Decision Engine and voice-app on the xlarge; Docker with the SIPp image (or
   `sipp` built with pcap) and CAP_NET_RAW on the large. Raise `ulimit -n` for voice-app (200 calls hold about 400 websockets).
3. **Pass 1** (`mock-confirm-yes`, `TTS_PROVIDER=mock`, no external budget). **Run the ladder on the ENGINE host** (the
   c7i.xlarge), so process discovery (`pidstat` PIDs of call-engine, voice-app, Decision Engine) and
   `docker stats` are local, and point SIPp at the load generator over ssh. The engine must already be up, in compose
   project `media-engine-e2e` (containers are discovered only in that project; other names give no call-engine PID and the
   CPU criterion fails closed), with `SIP_BIND`, `SIP_ADVERTISE_IP` set to the private IP and `APP_ROUTES` pointing
   at voice-app:

   ```
   # on the engine host; the load generator needs the same repo checkout, sipp with pcap support, CAP_NET_RAW (root), and
   # key-based ssh from the engine host (BatchMode, no prompts)
   SIPP_SSH=<user>@<loadgen-private-ip> SIPP_REMOTE_DIR=<repo path on the load generator> \
   SIPP_TARGET=<engine-private-ip>:5060 SIPP_LOCAL_IP=<loadgen-private-ip> \
   ENGINE_METRICS_HOST=127.0.0.1 VOICEAPP_METRICS_URL=http://127.0.0.1:8100/metrics \
   CALLS_DIR=/var/lib/voice-app/calls \
   bash tests/load/load_ladder.sh --no-stack mock-confirm-yes 10 25 50 100 200
   ```

   **Unverified:** the `SIPP_SSH` path (remote command construction is unit-tested with hostile-looking values, quoted with
   `printf %q`, `--` before the host, `BatchMode`/`ConnectTimeout`, `timeout` around every ssh/scp) has never been run
   against a real second host. Expect to debug it on the rig. `--no-stack` on the load generator itself is tooling-only:
   there `procs.tsv` is empty, CPU/RSS are n/a and the call-engine CPU criterion fails closed, so the ladder would stop at the
   first step. Security group note: besides UDP 5060 and RTP 20000-20999 towards the engine, allow the return RTP from the
   engine to SIPp's media ports (SIPp default base 6000 upward, two ports per call, so 6000-6000+2*N_max; set with `-mp`)
   and UDP 5060 back to the load generator; scrape ports TCP 9001 and 8100 only need to be reachable locally in this recipe.
4. **Pass 2** (real-provider latency; `--pass 2`, 1.5 s limit). Needs the owner's provider credentials in voice-jev's own
   gitignored `.env` (never in this repo):
   - Cloudflare `clef-default`: 10,000 neurons/day is about 2,000 decisions; keep the run at or under 1,500 decisions
     (steps `10 25 50` use up to 3N calls each: 30 + 75 + 150 = 255 calls, one decision per call; stay below budget when rerunning).
     Set `DECIDE_MAX_INFLIGHT=10`, real TTS with `TTS_WARM=1` so static prompts see no TTS load.
   - On Cloudflare 429, rerun the failing step on `gemini-default` at a rate of at most 3 decisions/s (`-r 3`); Gemini free
     tier is 200 requests/minute and 10,000/day and free-tier inputs may be used by Google.
   - `bash tests/load/load_ladder.sh --pass 2 clef-default 10 25 50`.

## Next actions (per plan, driven by the EC2 results)

- If voice-app saturates first (expected, see observations): move the per-frame loop to Rust (spec option C), or run a
  second voice-app process and split routes in `APP_ROUTES`.
- Regain CPU margin in call-engine before the rig run (68% p95 at 25 calls on the laptop); then, if it is the limit: profile the bridge/media path inside call-engine (EN6 pooling, per-core work).
- Record the first failing step and the saturated service in this document with the real tables.
