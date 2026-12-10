# media-engine

Linux-only AI-native media engine: ONE Rust service (`media-engine`) that answers SIP calls and streams
audio to a jambonz-style application (voice-jev `voice-app`). SIP signalling and RTP both run in-process on
the rvoip core (`rvoip-sip` 0.5.1); see `docs/decisions/0002-rvoip-call-engine.md`.

- Decision record: `docs/decisions/0002-rvoip-call-engine.md` (measurements, upstream PR list). 0001 is superseded.
- API docs: `docs/api` (OpenAPI, AsyncAPI, SIP header reference); Swagger UI at `http://<host>:9001/docs`.
- Runbook: `docs/runbooks/first-real-call.md`.

## Layout

```
Cargo.toml, rust-toolchain.toml, deny.toml, .env.example
crates/engine-{calls,stream,vad,media,common}
services/media-engine                   the engine: rvoip SIP+RTP, call control, bridge to the listen stream,
                                        anchor (B/C relay), media forks (SIP dial-in and WebSocket), fork_token, calls_api
tools/echo-app                          CI-only jambonz app + /echo media socket
tests/{sipp,e2e,load,docs}   deploy/compose   docs/{api,decisions,load,runbooks}
```

- `engine-calls`: app socket (jambonz envelope), routes (`APP_ROUTES`), call actions; runs in-process behind the `CallControl` trait.
- `engine-stream`: listen stream (media socket), playout buffer (per-call cap, marks), ordered event queue.
- `engine-vad`: Silero VAD v5 (tract, pure Rust): the per-call `Detector` state machine and the batched `VadPool` threads.
- `engine-media`: only `resample` (rubato) remains; the crate name is kept for it.
- `engine-common`: config, health/metrics, telemetry.

## Setup

- Rust via rustup (user-level); `rust-toolchain.toml` pins the exact version. `export PATH=$HOME/.local/bin:$HOME/.cargo/bin:$PATH`.
- Tools: `cargo install cargo-deny --locked`; docker, sox and uv are expected on the PATH. sipp runs as a container (below).
  baresip is NOT installed (needs sudo/apt); use sipp or another softphone for manual calls.
- Upgrading from the pre-rename `call-engine` service: run `docker compose -f deploy/compose/docker-compose.yml down
  --remove-orphans` once (old checkout, or the new one) before starting `media-engine`; an orphaned `call-engine`
  container on the host network holds 5060, the RTP ports and 9001. The log `service` field is now `media-engine`.
- `cp .env.example .env` (gitignored). `.env` holds only engine settings: `SIP_BIND`, `SIP_ADVERTISE_IP`,
  `MEDIA_BIND_IP`, `RTP_PORT_MIN`, `RTP_PORT_MAX`, `RTP_TIMEOUT_SECS`, `MEDIA_ENGINE_HEALTH` (health/metrics bind;
  the pre-rename `CALL_ENGINE_HEALTH` is still read when it is unset, with a deprecation warning), `APP_ROUTES`,
  `SESSION_EXPIRES`, `MIN_SE`, plus the optional anchoring/fork/Calls API block (below) and the optional outbound block
  (`OUTBOUND_PROXY_URI`, `OUTBOUND_TO_ALLOW` IPs/CIDRs, `OUTBOUND_MAX_CONCURRENT` default 100, `OUTBOUND_CPS` default 10;
  on when the proxy (proxy mode) or the allowlist (direct mode) is set; setting both is refused), and the optional engine VAD
  pair `VAD_MODEL_PATH` (unset or empty = VAD not offered) and `VAD_THREADS` (1..=64, default max(1, cores/4);
  about 350 always-armed calls per VAD thread on a laptop core, disarmed calls cost nothing). An invalid `APP_ROUTES`, outbound or `VAD_THREADS` value makes the engine refuse to start.

## Commands (all must pass; CI runs the same)

```
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo deny check
```

## Global constraints

- Linux only. Edition 2024. One service (`media-engine`) + `echo-app`; crates named `engine-*`.
- Every dependency pinned exactly (`=x.y.z`) in `[workspace.dependencies]`; members use `workspace = true`.
- Core: rvoip-sip with `default-features = false` and `perf-system-allocator` (drops rvoip's forced mimalloc global allocator).
- TLS/FIPS: FIPS is DEFERRED until rvoip supports aws-lc-rs upstream. `deny.toml` allows `ring` (pulled in by rvoip via
  rustls/jsonwebtoken/rcgen) and bans `openssl-sys`. The upstream PR list lives in ADR 0002. SIP TLS/SRTP are out of scope.
- Heavy SIP (routing, security, NAT handling, scaling via a dispatcher, source filtering) is done by the SBC /
  OpenSIPS / Kamailio router in front of the engine; the engine is a simple UAS per instance.
- jambonz wire names are exact (app socket envelope `{type, msgid, call_sid, hook?, data}`; `session:new` needs `ack` within `APP_ACK_TIMEOUT_MS` (default 4000 ms, max 4500 ms), `verb:hook` within 5 s; media socket: JSON metadata text frame, then L16 LE mono 20 ms binary frames; DTMF text `{"event":"dtmf",...}`; `{"type":"killAudio"}`).
- Addresses: rvoip binds RTP to `MEDIA_BIND_IP` (default: the `SIP_BIND` IP; must be local or `0.0.0.0`) and advertises
  `SIP_ADVERTISE_IP` in Via/Contact/SDP (`media_public_addr` with port 0 keeps each call's RTP port). The advertised IP
  may be off-host (EC2 Elastic IP, docker/k8s node IP). `SIP_BIND=0.0.0.0` with no `SIP_ADVERTISE_IP` advertises
  127.0.0.1 and logs a warning.
- RTP timeout: `RTP_TIMEOUT_SECS` (default 30, 0 = off) is enforced by the engine's own watchdog per call
  (`engine::MediaWatch`), not by rvoip: rvoip's active-call media watchdogs are kept OFF because they ignore a peer hold
  (a held call got BYE in SIPp) and any re-INVITE/UPDATE (a plain RFC 4028 session refresh too) disarms them for the
  rest of the call. The engine polls `media_quality().packets_received` every 2 s and skips while the call is on hold;
  hold = the peer's `RemoteCallOnHold`..`RemoteCallResumed` (peer SDP direction sendonly/inactive, routed by
  `voip::Router` into a per-call flag) OR `SessionHandle::is_on_hold()` (local holds only; the engine never holds).
  After T without new RTP it sends BYE and reports `EndReason::Timeout` (`rtp_timeouts_total`,
  `rtp_timeouts_engine_total`); detection T..T+2 s after the last activity or held sample. RTP only (RTCP not counted).
  A peer offering recvonly is not a hold in rvoip (it sends us nothing and is timed out). A lost `Resumed` event
  leaves the flag set, which fails safe (that call is not timed out).
- Shutdown: SIGTERM drains for at most 10 s in total (compose `stop_grace_period: 15s`): new INVITEs and setups still
  waiting on the app get 503 (never 487, so the SBC fails them over), active calls get BYE. Hosted calls, anchored calls
  and fork legs drain concurrently inside the same 10 s: an anchor B still setting up C gets 503 and C is cancelled,
  live anchored calls get BYE on B and C, fork targets get BYE, outbound attempts still dialing are cancelled (CANCEL to
  the callee), and those BYEs are awaited until the 10 s run out. If the SIP stack stops by itself, active calls are hung up and the process exits non-zero.
- Audio: 20 ms packets, PCMU=0, PCMA=8, telephone-event 101 (rvoip hard-codes it: the SBC must normalise to PT 101), legs 8 kHz, stream rate from the action's `sampleRate` (8000 = no resampling; voice-jev uses 8000); playout buffer max 2 s unless `bidirectionalAudio.maxBufferMs` (up to 60 s), drop oldest.
- Allocations (as measured, ADR 0002): rvoip's `AudioFrame` carries a `Vec<i16>`, so there is at least one heap allocation
  per 20 ms frame in each direction. Our bridge additionally boxes a future per poll and allocates a silence `Vec` per
  tick. On anchored calls the relay clones each frame into an `Arc<Vec>` when tapped, and the media fork allocates per
  frame (`to_vec()` per stream in `dual`, the mixed `Vec` in `mono`). Engine VAD (per 32 ms chunk): `Detector::push`
  splits its leftover with `split_off` (a new `Vec` per push that completes a chunk) and copies each chunk into a queued
  `Vec<i16>` (`to_vec`); `next_for_inference` builds the `f32` chunk `Vec` sent to the pool; each pool batch allocates its
  input and state buffers and tract copies them again for padding (per batch, not per chunk). The pre-roll ring is a
  fixed-capacity `VecDeque` (no allocation); at speech start the ring is copied into a fresh utterance `Vec` that then
  grows by one chunk per chunk while in speech, and `speechEnd` converts it once into the L16 byte `Vec`. These are EN6
  items; the old "pooled `BytesMut`, no per-packet allocation" claim no longer holds.
- Engine VAD and paced playout (opt-in per `listen`, hosted calls only; anchor B/C legs and forks are untouched). A `listen`
  with `vad.enabled: true` (needs `sampleRate` 8000 or 16000; Silero runs natively at both, one batch per rate) runs Silero VAD in the engine, batched across calls on `VAD_THREADS`
  threads on a 32 ms grid; the app then gets no continuous frames, only `{"event":"vad",...}` text events and ONE binary
  message per utterance (`speechEnd` text, then L16 clip). `bidirectionalAudio.maxBufferMs` (2000..=60000, default 2000)
  raises the playout cap so the app can send whole prompts; `{"type":"mark","name"}` is reported `played` or `cleared`
  (`killAudio` clears), at most 32 outstanding marks per stream. The first metadata frame carries
  `capabilities {vad, marks, maxBufferMs}` only when `vad` or `maxBufferMs` was asked for; `vad:false` there means the engine
  has no model (`VAD_MODEL_PATH` unset or failed to load: logged once, the engine still starts) and the stream is the plain
  continuous one. `vad: {enabled:false}` is a plain listen (no `capabilities`). A `listen` without either field is unchanged.
  The model is Silero v5 ONNX, SHA-256 pinned in `scripts/fetch_vad_model.sh`, never committed: the Docker image fetches it
  at build into `/opt/models/silero_vad.onnx` (compose sets `VAD_MODEL_PATH`); locally run `scripts/fetch_vad_model.sh`.
  The pool starts before SIP is ready: the per-thread models load in parallel (about 2 s whatever `VAD_THREADS` is) and
  `/healthz` is already served (green) during that load, before SIP binds; readiness probes that need SIP should check
  the SIP port, not only `/healthz` (the e2e and load scripts do, with `tests/e2e/wait_sip.sh`: a SIPp started in that gap
  takes the free SIP port and the engine exits). Each call keeps up to 8 chunks in flight (FIFO, applied in
  order) so a burst after an RTP gap is paid back within a few ticks. Wire details: `docs/api/media-stream.asyncapi.yaml`.
- Metrics (`:9001/metrics`): `rtp_packets_out_total` = playout audio frames sent to rvoip (not silence);
  silence fill is counted in `rtp_silence_frames_out_total`.
  VAD: `vad_batches_total`, `vad_chunks_total`, `vad_errors_total`, `vad_chunks_skipped_total`, `vad_queue_overflow_total`,
  `vad_utterances_total`, `vad_streams_active` (gauge); streams: `stream_marks_total`, `stream_control_invalid_total`.
- Ports: SIP 5060 UDP+TCP, RTP UDP 20000-20999 (even), health/metrics 9001 (also serves `/docs`), Calls API
  `127.0.0.1:9080` (bearer, on whenever `CALLS_API_TOKEN` is set), echo-app 8091, voice-app 8100, Decision Engine 8088.
- Network exposure: SIP and RTP are public-facing (restrict sources in the SBC/router or security group). The
  Calls API (9080) needs `Authorization: Bearer <CALLS_API_TOKEN>` and binds loopback by default; keep it loopback or
  firewalled, it is a single shared token. The health/metrics port 9001 (`/healthz`, `/metrics`, `/docs`,
  `/openapi.json`) is UNAUTHENTICATED and the code defaults bind `0.0.0.0` (`.env.example` uses `127.0.0.1`): keep it
  private. WebSocket forks connect only where `FORK_URL_ALLOWLIST` allows (empty refuses them all). SSRF via app routes remains a concern only for the operator-supplied `APP_ROUTES` config; SIP callers
  cannot choose the app URL.
- Secrets: never commit; `.env` gitignored before creation; never log URL tokens, API keys or bearer headers.
- Out of scope: TLS/SRTP/FIPS (deferred), Calls REST beyond the documented endpoints, SIPREC, speech-gateway, ECS, Valkey, transfer.

## Media anchoring, forks and the Calls API

Opt-in: with `ANCHOR_NEXT_HOP_URI` unset no INVITE is anchored and fork dial-ins are refused 404; every INVITE takes the
`APP_ROUTES` path, with two changes that apply to ALL hosted calls: routing by the Request-URI user first (below), and
`X-Anchor-*` / `X-Fork-*` / `X-Handover-*` headers removed unless the source is in `ANCHOR_TRUSTED_SOURCES`. The header
names are configurable (`SIP_HDR_*`); see `docs/api/sip-headers.md` for the full reference, claims and check order.

- Roles by incoming INVITE: `X-Fork-Auth` = fork dial-in; `X-Fork-Allow` (with `X-Anchor-Id`) = anchored leg B; otherwise
  the hosted route. The engine originates leg C to `ANCHOR_NEXT_HOP_URI` (`X-Anchor-Id`, `X-Anchor-Return`) only after
  B's 100 Trying (rvoip Timer-100 at 200 ms; C goes out 250 ms after B arrived), and answers B only after C is answered.
  A refused or failed C fails B with 502 at once (504 if C is unanswered after 10 s). A re-INVITE on C (late offer,
  `X-Handover-Seq/-Id/-Node`) re-points the far side only; B never moves.
- Env: `ANCHOR_NEXT_HOP_URI` (e.g. `sip:<router-host>:5060`); `ANCHOR_TRUSTED_SOURCES` (REQUIRED with it: addresses or
  CIDRs that may open an anchor B leg and whose headers reach hosted apps; empty = fail closed, 403, startup error);
  `FORK_TOKEN_KEY` (HS256; SECRET, at least 32 bytes or the engine refuses to start, empty = every dial-in 503);
  `FORK_TOKEN_CLAIM_ANCHOR` / `FORK_TOKEN_CLAIM_FORK`; `FORK_URL_ALLOWLIST` (empty = REST forks refused);
  `CALLS_API_BIND` (default `127.0.0.1:9080`) and `CALLS_API_TOKEN` (SECRET; the Calls API is on whenever it is set).
  Put the secrets in the gitignored `.env` or the shell, never in a committed file; `.env.example` holds placeholders only.
- `APP_ROUTES` keys are matched against the Request-URI user, then the To user, then `*`, for every hosted call (a B2BUA
  retry leg carries the target in the Request-URI and keeps the dialled number in To).
- Fork dial-in check order (each failure has its code and `fork_denied_total{reason}`): token signature/exp 401, scope and
  every m-line `recvonly` 488, anchor id anchored live here 404, fork id on the call's allowlist 403, source = the entry's
  `expected_source` 403, 5 attaches per minute per anchored call 429, `jti` unused 401. `dual` = two `sendonly` streams
  labelled `caller` (from B) and `handler` (to the caller, from C); `mono` = one mixed stream.
- Calls API: REST under `/v1/calls` (lookup by `?anchorId=`, hangup, forks, and `POST /v1/calls` to place an outbound call:
  `{to, from?, app, timeoutSecs?, headers?}` -> 201 `{callId, state:"dialing"}`; direct mode sends the INVITE to the `to` host
  (must be in `OUTBOUND_TO_ALLOW`), proxy mode sends it to `sip:<user of to>@<proxy host:port>` (`OUTBOUND_PROXY_URI`; the
  `to` host is not used, destination filtering is the proxy's/SBC's job; `OUTBOUND_TO_ALLOW` with a proxy is a startup
  error); `session:new` `direction` is `outbound` and its `call_id` is the `callId`;
  `tests/e2e/outbound_call.sh` is the end to end), bearer-authenticated; documented in
  `docs/api/openapi.json` and served with Swagger UI on the health port.
- If UDP 5060 is taken on your machine, set `E2E_SIP_PORT` (for example `E2E_SIP_PORT=15060`).
- rvoip is pinned to the fork `alerios/rvoip` (`[patch.crates-io]`, one `rev` for all 16 crates; `deny.toml` allows that
  git source only). Bump all 16 together.
- Never log tokens: the fork-auth header and `Authorization` are stripped from the headers handed to hosted apps.
- Re-INVITEs: only leg C consumes them (handover); on hosted calls and B legs rvoip answers them and the engine ignores
  the signal (debug log only).

## SIPp tests and load tooling

SIPp-based tests are `#[ignore]`d. They run SIPp as the docker image `media-engine-sipp:dev` (host network, CAP_NET_RAW):

```
docker compose -f deploy/compose/docker-compose.yml --profile e2e build sipp   # builds media-engine-sipp:dev
SIPP=1 cargo test -p media-engine --test sipp -- --ignored
SIPP=1 cargo test -p media-engine --test audio_tap -- --ignored --nocapture
```

`tests/load/` holds the load-test tooling (`load_ladder.sh`, `sipp_ssh.sh`, `collect.py`, `outbound_uas.sh`,
`outbound_driver.py`, `remote_pidstat.sh`; options in `tests/load/README.md`). Multi-box runs: `SIPP_HOSTS` splits N over several load
generators through a pluggable `LOAD_REMOTE_CMD`; `outbound_uas.sh` starts the called-party UAS (`tests/sipp/uas_callee.xml`,
one process per clip) and `outbound_driver.py` keeps C outbound calls up at <= R cps (token from `CALLS_API_TOKEN`);
`collect.py --profile aws` judges per-scenario expected outcomes (>= 99%), engine CPU p95 < 70% and app box CPU p95 <= 80%
of the box, decision p95 <= 1.5 s and first prompt p95 <= 1 s (the default `local` profile keeps the single-host limits).
`collect.py --expect SCENARIO=REASON` (repeatable) overrides one scenario's expected end reason for a run (e.g. `person=agent_hold`).
`UAS_PAD_SECS=N` makes `outbound_uas.sh` callees send N seconds of PCMU silence after the clip (`tests/sipp/pcap/pad_pcap.py`), so
holds longer than `RTP_TIMEOUT_SECS` are not cut; raise `UAS_BYE_WAIT_MS` above the longest call (default with a pad: (N+60) s).
Its Python tests run with `python3 -I -m unittest discover -s tests/load -p test_collect.py` (pad tool:
`python3 -I -m unittest discover -s tests/sipp/pcap -p test_pad_pcap.py`).

The API docs (`docs/api`: AsyncAPI files, SIP header reference, index) have Python tests that need PyYAML:
`python3 -I -m unittest discover -s tests/docs`.

## End-to-end echo call

```
bash tests/e2e/echo_call.sh          # CI default: SIP on UDP 5060
E2E_SIP_PORT=15060 bash tests/e2e/echo_call.sh   # when UDP 5060 is taken
NO_BUILD=1 E2E_SIP_PORT=15060 bash tests/e2e/echo_call.sh   # reuse the already built media-engine:dev image
```

Builds `deploy/compose/Dockerfile`, starts the stack (host network, `--profile echo`), runs `tests/sipp/uac_dtmf.xml`
and asserts on `:9001/metrics`. If UDP 5060 is taken, set `E2E_SIP_PORT` (for example 15060).
Regenerate the SIPp pcaps with `python3 tests/sipp/pcap/make_tone_pcap.py`.

## End-to-end anchoring and forks

```
NO_BUILD=1 E2E_SIP_PORT=15060 bash tests/e2e/anchor_fork_e2e.sh   # prints PASS 7/7
```

SIPp plays the router (leg B in, leg C out, with a re-INVITE handover), a SIP dial-in fork uses a token signed by the
script, a REST WebSocket fork goes to `tests/e2e/anchor_fork/ws_sink.py`, `DELETE /v1/calls/{id}` ends everything, and a
call from an untrusted source (127.0.0.2) must reach echo-app without `X-Anchor-*`. The fork token key and the Calls API
token are generated per run and never printed. Needs the SIPp image (built unless `NO_BUILD=1`) and free TCP 9001, 9080,
8091, 18765 and UDP 15291-15294 (`ROUTER_PORT`, `SINK_PORT` override).

## End-to-end with voice-jev

```
NO_BUILD=1 E2E_SIP_PORT=15060 DECISION_PROFILE=gemini-default TTS_PROVIDER=cloudflare \
  bash tests/e2e/run_voicejev_local.sh   # wraps tests/e2e/voicejev_call.sh; real vendor keys from voice-jev's .env
```

Add `OUTBOUND_CLIPS="person_yes voicemail voicemail-after-ringtone screener"` to also place an outbound call per clip
(`tests/e2e/voicejev_outbound_call.sh`: SIPp callee plays `tests/sipp/pcap/amd_<clip>_pcmu.pcap`, `POST /v1/calls` with
`app: "outbound"`, expects `booked` / `voicemail_left` / `voicemail_left` / `screened` in voice-app's call log; a call takes up to ~40 s).
The runner then also enables the Calls API with a per-run token (TCP 9080 must be free) and the callee listens on UDP 15197 (`UAS_PORT`);
needs `jq` and `bc`. Known model miss: `voicemail` ends `unknown_answer` with gemini-default (`who` other 0.57 / machine 0.33, below the 0.6
threshold), so that line FAILs there; it is not a regression.

Needs a voice-jev checkout (`VOICE_JEV_DIR`, default `../voice-jev`) with its own `.env` for the vendor keys.
If `docker build` has no DNS, build the engine image with `--network host`, then use `NO_BUILD=1`.
