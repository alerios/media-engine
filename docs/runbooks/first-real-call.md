# Runbook: first real call into voice-jev (Milestone A)

Status: **scripted stand-in only**. Steps 2 (softphone) and 3 (PSTN) need a human and cloud accounts and are
`NOT RUN`. Everything below is prepared and checked against the code; the Results table says what was and was not run.

## Architecture

One service, `media-engine`, answers SIP and owns the RTP sockets (rvoip core, ADR 0002). Heavy SIP (routing,
security, NAT, scaling) belongs to an SBC / OpenSIPS / Kamailio dispatcher in front; add engine instances
behind it to scale.

```mermaid
flowchart LR
  P[Softphone / PSTN trunk / SBC / OpenSIPS] -- "SIP UDP+TCP 5060" --> CE[media-engine]
  P -- "RTP UDP 20000-20999" --> CE
  CE -- "ws app socket /app" --> VA[voice-app :8100]
  CE -- "ws media socket /media/token L16 20 ms" --> VA
  VA -- "HTTP decide" --> DE[Decision Engine :8088]
  DE --> LLM[Gemini decision]
  VA --> TTS[Gemini TTS]
```

```mermaid
sequenceDiagram
  participant P as Phone / trunk
  participant CE as media-engine
  participant VA as voice-app
  participant DE as Decision Engine
  P->>CE: INVITE (SDP offer PCMU/PCMA + telephone-event)
  CE->>VA: ws /app session:new (ack within 4 s, APP_ACK_TIMEOUT_MS)
  VA-->>CE: ack + listen action (url, sampleRate 16000)
  CE->>P: 200 OK (SDP answer, RTP port from the pool)
  P->>CE: ACK
  CE->>VA: ws /media/token (metadata text frame, then L16 frames)
  VA->>CE: TTS prompt audio (greeting)
  CE->>P: RTP prompt
  P->>CE: RTP caller speech (and DTMF telephone-event)
  CE->>VA: L16 frames / dtmf event
  VA->>DE: decide (speech end)
  DE-->>VA: answer + confidence
  VA->>CE: next prompt (killAudio on barge-in)
  VA->>CE: goodbye / hangup verb
  CE->>P: BYE
  P-->>CE: 200 OK
```

## Prerequisites

- voice-jev repo checked out with its own `.env` (provider keys; never copy keys into this repo).
- media-engine repo with `.env` (`cp .env.example .env`, gitignored). Docker with compose v2.
- A host IP reachable by the phone (`<host-ip>`). Ports free: TCP 9001, 8088, 8100; SIP port 5060 on UDP and TCP and
  RTP UDP 20000-20999.
- `export PATH=$HOME/.local/bin:$HOME/.cargo/bin:$PATH`.

## Start voice-jev

```bash
# Decision Engine
cd voice-jev/engine && uv run uvicorn --factory decision_engine.api:app --port 8088

# voice-app (reads provider keys from voice-jev's .env)
cd voice-jev/voice-app && DIALOGUE=u2_inbound PUBLIC_WS_BASE=ws://<host-ip>:8100 \
  DECISION_PROFILE=gemini-default TTS_WARM=1 \
  uv run uvicorn --factory voice_app.app:create_app --host 0.0.0.0 --port 8100
```

- `PUBLIC_WS_BASE` must be reachable FROM media-engine (it is the media socket URL given in the `listen` action).
- **TTS quota:** the Gemini TTS free tier is 10 requests/day (HTTP 429 after that). A real-TTS call needs a paid or
  quota-raised `GEMINI_API_KEY`; otherwise run with `TTS_PROVIDER=mock` (silent prompts, signalling and decisions still work).
- `TTS_WARM=1` pre-synthesises every static prompt at start-up; wait for `voiceapp_tts_warm_done 1` on
  `http://<host-ip>:8100/metrics` before calling. Warm-up spends quota too.
- If the key has newer TTS models, select one with `TTS_MODEL=<model>` (default `gemini-2.5-flash-preview-tts`); the
  uncached first-audio latency was ~3 s with the default (TTS is not streamed).
- Per-call JSON logs go to `CALLS_DIR` (default `voice-app/calls/`).

## Start the engine

```bash
cd media-engine
cp .env.example .env     # then edit the values below on this host
```

Set in `.env` (or the shell; the shell wins):

| Variable | Value | Notes |
|---|---|---|
| `APP_ROUTES` | `'{"*":"ws://<host-ip>:8100/app"}'` | JSON map of SIP user part (or `*`) to app URL, matched against the Request-URI user, then the To user, then `*`; invalid JSON makes the engine refuse to start |
| `SIP_ADVERTISE_IP` | `<host-ip>` (Elastic/public IP on EC2) | IP in Via/Contact and in the SDP `c=`/`o=` lines. May be an address that is NOT on any interface (EC2 Elastic IP, docker/k8s node IP). Unset with `SIP_BIND=0.0.0.0` advertises `127.0.0.1` and logs a warning |
| `SIP_BIND` | `0.0.0.0:5060` | SIP UDP and TCP listen address |
| `MEDIA_BIND_IP` | unset (= the `SIP_BIND` IP) | Interface address the RTP sockets bind to; must be an address of this host or `0.0.0.0`. Never the Elastic IP |
| `RTP_PORT_MIN`/`RTP_PORT_MAX` | `20000`/`20999` | even ports |
| `RTP_TIMEOUT_SECS` | `30` | Hang up (BYE) an answered call whose RTP stopped, or never started, for this long; app gets `call:status completed`. Not while the peer holds the call (sendonly/inactive). RTP only. `0` disables. See below |
| `MEDIA_ENGINE_HEALTH` | `127.0.0.1:9001` | health/metrics, keep private (the old name `CALL_ENGINE_HEALTH` is still read when this is unset; deprecated) |
| `SESSION_EXPIRES`/`MIN_SE` | `1200`/`90` | RFC 4028 session timer, seconds |

```bash
docker compose -f deploy/compose/docker-compose.yml up -d --build media-engine
curl -s localhost:9001/healthz
```

Compose passes the variables above to `media-engine` plus everything in `.env` via `env_file`. It uses host networking.
`stop_grace_period` is 15 s: on SIGTERM the engine drains for up to 10 s in total (new INVITEs get 503 so the SBC fails
them over, setups still waiting on the app get 503, active calls get BYE). Hosted calls, anchored calls and fork legs
drain at the same time inside those 10 s: an anchor B still waiting for C gets 503 (C is cancelled), live anchored calls
get BYE on B and C, fork targets get BYE, and the engine waits for those BYEs until the 10 s run out. The 5 s between the
drain and `stop_grace_period` cover process exit; keep `stop_grace_period` at least 3 s above the drain if you change
either. If the SIP stack stops on its own the engine hangs
up active calls and exits non-zero (so a supervisor restarts it).

**Addresses (EC2, docker bridge, k8s):** rvoip binds RTP to `MEDIA_BIND_IP` and advertises `SIP_ADVERTISE_IP` in SDP
(each call keeps its own RTP port). On EC2 the Elastic IP is not on any interface: use `SIP_BIND=0.0.0.0:5060` (or the
private IP), leave `MEDIA_BIND_IP` unset (or set the private IP), and set `SIP_ADVERTISE_IP=<elastic-ip>`. Putting the
Elastic IP in `SIP_BIND`/`MEDIA_BIND_IP` fails every call (EADDRNOTAVAIL).

**RTP timeout (engine watchdog):** the engine polls each call's received-RTP counter every 2 s and, after
`RTP_TIMEOUT_SECS` without new RTP, sends BYE and gives the app `call:status completed` (`rtp_timeouts_total` and
`rtp_timeouts_engine_total` rise); detection takes T to T+2 s. While the peer holds the call (re-INVITE with
`a=sendonly` or `a=inactive`, rvoip's RemoteCallOnHold/RemoteCallResumed) the call is not timed out, however long the
hold. rvoip's own media watchdogs are kept off: they hung up held calls and any re-INVITE/UPDATE (a session refresh
too) disarms them. Notes: only RTP counts (a silent, non-held peer that sends only RTCP is hung up after T); a peer
offering `a=recvonly` is not a hold for rvoip, sends nothing and is hung up after T; if rvoip's "resumed" event were
lost the call would just not be timed out (fails safe).

**DTMF payload type:** rvoip hard-codes telephone-event to payload type 101 (ADR 0002 upstream item 4). The SBC in
front must normalise RFC 2833 telephone-event to PT 101 in both directions; a trunk that offers another PT (96, 100,
...) gets no DTMF through the engine otherwise.

**Port 5060 busy:** if another program holds UDP 5060, set `SIP_BIND=0.0.0.0:15060` and dial `...:15060`
(`E2E_SIP_PORT=15060` for the e2e scripts). On a cloud host use 5060.

**Exposure:** SIP (UDP+TCP 5060) and RTP (UDP 20000-20999) must be reachable by the trunk/SBC. The engine does no
source-CIDR filtering: restrict who can reach them in the SBC/OpenSIPS/Kamailio router or the cloud security group.
The health/metrics port (TCP 9001) is **unauthenticated** and the code default binds `0.0.0.0`; `.env.example` sets
`127.0.0.1`. Keep 9001 closed in the security group (anyone reaching it can read call counters). SSRF via app routes
remains a concern only for the operator-supplied `APP_ROUTES` config (SIP callers cannot choose the app URL).

**RTP reflection risk (accepted, SG/router-only mitigation):** the SDP `c=` address of the INVITE is trusted by the
RTP stack, so a caller who can send an INVITE can aim the engine's outbound RTP at an arbitrary IP. The engine does
not filter SIP sources, so the mitigation is the router/SBC in front and the security group (allow SIP only from the
trunk provider).

## Step 2: softphone (NOT RUN, needs a human)

With baresip (if installed):

```
/uanew sip:test@<host-ip>
/dial sip:appointments@<host-ip>:5060
```

Alternative: any SIP softphone (Linphone, Zoiper, MicroSIP) with NO registration: dial `sip:appointments@<host-ip>:5060`
(direct URI, UDP, codecs PCMU/PCMA, RFC 2833 DTMF payload 101). Signalling-only fallback: `sipp` with
`tests/sipp/uac_dtmf.xml` (see `tests/e2e/echo_call.sh`) proves INVITE/200/BYE and RTP, not human audio.

Acceptance (all unchecked) and how to verify from logs:

- [ ] the greeting plays - NOT RUN (needs a human). voice-app call log `first_prompt_ms` set; `rtp_packets_out_total` rising on `:9001/metrics`; media-engine log shows the listen stream connected.
- [ ] saying "I'd like to book an appointment" moves to the morning/afternoon question - NOT RUN (needs a human). Call-log decision event with the intent answer, then the next node's prompt.
- [ ] the dialogue offers three slots and books the one you pick - NOT RUN (needs a human). Call log shows the slot choice; final reason `call_completed`.
- [ ] speaking over a prompt stops it within one 20 ms frame - NOT RUN (needs a human). Verify that `stream_kill_audio_total` on `:9001/metrics` increases by one each time you barge in, and by listening.
- [ ] a mapped DTMF digit picks a slot - NOT RUN (needs a human). u2_inbound maps `1/2/3` to slot_1/slot_2/slot_3 (and `1/2/3` morning/afternoon/any, `0` talk_to_agent). Call-log decision `source: dtmf`.
- [ ] "talk to a person" gives the transfer line, then the call ends - NOT RUN (needs a human). Call log reason `transfer`; then BYE.
- [ ] after the goodbye the engine sends a BYE - NOT RUN (needs a human). media-engine log shows the call ended; phone shows hang-up.
- [ ] hanging up from the phone closes voice-app's call log with `media_closed` - NOT RUN (needs a human). media-engine log shows the remote BYE, call-log `reason: media_closed`.

Counters on `:9001/metrics`: see the media-engine source for names; `rtp_timeouts_total` counts calls released by
`RTP_TIMEOUT_SECS`. `rtp_packets_out_total` counts playout audio frames
sent to rvoip; silence fill is counted separately in `rtp_silence_frames_out_total`.

## Step 3: PSTN (NOT RUN, needs cloud + trunk accounts)

1. EC2: Linux (Ubuntu 24.04), `c7i.large` or bigger, public IP (Elastic IP so it survives stop/start), docker installed.
2. Addresses: the Elastic IP is not on the instance's interface. Engine `.env`: `SIP_BIND=0.0.0.0:5060`,
   `SIP_ADVERTISE_IP=<public-ip>`, `MEDIA_BIND_IP` unset (RTP binds on all interfaces; or set the private IP from
   `ip -4 addr`). Never put the public IP in `SIP_BIND`/`MEDIA_BIND_IP`.
3. Security group inbound: UDP+TCP 5060 and UDP 20000-20999 from `TRUNK_ALLOWED_CIDRS` (your provider's signalling AND media
   ranges) only; TCP 22 from your own IP only; nothing else (8088/8100/health stay closed).
4. Copy voice-jev's `.env` over SSH (never commit it, never paste it in a chat or log):
   `scp -i <key> voice-jev/.env ubuntu@<public-ip>:~/voice-jev/.env && ssh ubuntu@<public-ip> chmod 600 ~/voice-jev/.env`.
   Clone both repos, run voice-jev as above and the engine with `SIP_ADVERTISE_IP=<public-ip>`,
   `APP_ROUTES='{"*":"ws://127.0.0.1:8100/app"}'`.
5. Trunk: origination URI `sip:<public-ip>:5060` over UDP, codecs G.711 (PCMU/PCMA) only, no TLS/SRTP (out of scope).
   Any provider with plain-UDP origination (Telnyx, Twilio Elastic SIP Trunking).
6. Call the DID from a mobile phone. Run the Step 2 checklist; DTMF must be RFC 2833 with payload type 101 (normalise
   it in the SBC if the trunk uses another PT).
7. Media-path check: `rtp_packets_in_total` rises and audio is heard although the trunk's media IP differs from the SDP
   `c=` line. NOT RUN. (Source handling is rvoip's; verify on a real trunk, and see ADR 0002 for the upstream list.)

### TEARDOWN checklist (avoid cloud cost)

- [ ] `docker compose down` on the host; stop voice-jev processes
- [ ] terminate (not just stop) the EC2 instance; delete its EBS volume
- [ ] release the Elastic IP
- [ ] delete the security group and the SSH key pair if made for this
- [ ] remove/disable the trunk DID origination URI (point it away from the released IP)
- [ ] delete `~/voice-jev/.env` copies; rotate keys if they were exposed
- [ ] check the AWS billing console next day

## Results (Step 4)

| Field | Scripted SIPp stand-in, not a real phone | Softphone | PSTN |
|---|---|---|---|
| Date | 2026-11-30 | NOT RUN (needs a human) | NOT RUN (needs cloud + trunk) |
| Engine commit | dd5fe3d | - | - |
| voice-jev commit | 8ea57f1 | - | - |
| Decision profile | gemini-default + mock TTS (dialogue confirm_only) | - | - |
| Trunk provider | none (SIPp on loopback) | - | - |
| 200 OK to first prompt audio | not measured end to end; first_prompt_ms 0-3 ms from media connect (mock TTS), media connect ~50 ms after the 200 | - | - |
| Speech end to decision | yes-book-it 1050 ms; angry-wants-human 1325 ms | - | - |
| Failures and fix commits | see below | - | - |

Scripted outcomes (`scripted SIPp stand-in, not a real phone`):

| Profile | Clip | Result | Decision |
|---|---|---|---|
| gemini-default + mock TTS | yes-book-it | PASS, booked | confirm=yes p=0.906, decision 1050 ms |
| gemini-default + mock TTS | angry-wants-human | PASS, transfer | wants_human noul 0.914, decision 1325 ms |
| mock-default + mock TTS | both | cannot satisfy the clips (hash-picked choice: yes-book-it -> other, angry -> yes) | - |

Real Gemini TTS was NOT RUN (free-tier quota exhausted, 429). Failures during test-fixture work were fixed in the e2e
commits (64c1cde, dd5fe3d); no engine crate fixes were needed.

## Media anchoring, forks and the Calls API

Everything anchoring-related is off unless `ANCHOR_NEXT_HOP_URI` is set; without it every INVITE takes the
`APP_ROUTES` path described above. The header names, token claims and check order are specified in
`docs/api/sip-headers.md`; the REST API is in `docs/api/openapi.json`.

### Anchor legs (B in, C out)

A SIP router sends the engine an INVITE with `X-Anchor-Id: <id>` and `X-Fork-Allow: <json allowlist>` (leg B, the
caller's offer). The engine does not answer B yet: it originates leg C to `ANCHOR_NEXT_HOP_URI` (`X-Anchor-Id`,
`X-Anchor-Return: <id>`), the router sends C on to the current handler (leg D), and when C is answered the engine answers
B and relays the audio between B and C for the life of the call. The caller's side (A, B) never moves.

```mermaid
sequenceDiagram
  participant A as Caller (SBC)
  participant R as SIP router
  participant E as media-engine
  participant H as Handler (D)
  A->>R: INVITE (A)
  R->>E: INVITE B (X-Anchor-Id, X-Fork-Allow)
  E-->>R: 100 Trying (stack Timer-100, 200 ms)
  Note over E: C is originated 250 ms after B arrived, after the 100
  E->>R: INVITE C (X-Anchor-Return = anchor id)
  R->>H: INVITE D
  H-->>R: 200
  R-->>E: 200 (C)
  E-->>R: 200 (B)
  R-->>A: 200 (A)
  Note over E: relay B to C and C to B, media fork on both directions
  R->>E: re-INVITE C (late offer, X-Handover-Seq/-Id/-Node) at handover
  E-->>R: 200 with a fresh offer
  R->>E: ACK (new handler's SDP)
  Note over E: remote RTP of C re-pointed, B untouched
```

- Trust: a B INVITE is accepted only from `ANCHOR_TRUSTED_SOURCES` (addresses or CIDRs, comma-separated). **Required**
  with `ANCHOR_NEXT_HOP_URI`: empty means fail closed (every anchor INVITE gets 403, error logged at start).
- Failures: C refused or failed gives B a 502 at once, C unanswered after 10 s a 504, a caller CANCEL a 487, a drain a
  503 (all counted in `anchor_failures_total`). A duplicate anchor id is checked only after C is originated, so the second
  B gets 502 if the next hop refuses the second C (a 482 only if it accepted it). Invalid `X-Fork-Allow` JSON means no
  forks (`anchor_fork_allow_invalid_total`) and the call proceeds.
- `APP_ROUTES` keys match the Request-URI user, then the To user, then `*`, for every hosted call. This changes the
  route only when the Request-URI user and the To user hit different exact keys.
- The call app gets the inbound `X-Anchor-*`, `X-Fork-*` and `X-Handover-*` headers in `session:new` `data.sip.headers`
  only when the INVITE comes from `ANCHOR_TRUSTED_SOURCES`; from any other source they are removed (a caller that reaches
  the SIP port directly cannot hand the app another call's anchor id). The fork-auth header and `Authorization` are
  always stripped.
- Trust is by source IP over UDP: the B door, `ANCHOR_TRUSTED_SOURCES` for hosted headers and a fork target's
  `expected_source` all believe the transport source address, and a fork target's media goes to its SDP `c=` address,
  which is not compared with `expected_source`. Run the engine on a private network behind an SBC that drops spoofed
  sources (anti-spoofing at the edge); then the fork token is the remaining gate for dial-ins.
- Counters on `:9001/metrics`: `anchor_calls_total`, `anchor_failures_total`, `anchor_frames_b_to_c_total`,
  `anchor_frames_c_to_b_total`, `anchor_handler_changes_total`, `anchor_relay_dropped_total`, `anchor_untrusted_total`.
  Log events: `voice.anchor.started`, `voice.anchor.handler_changed` (carries seq, id, node), `voice.anchor.ended`,
  `voice.anchor.failed` (carries code, why).

### Fork dial-in and the token key

A fork target (for example a recorder) gets a token from whatever issues them and INVITEs the engine directly with
`recvonly` audio m-lines and the headers `X-Fork-Auth: <jwt>`, `X-Anchor-Id`, `X-Fork-Id`, `X-Fork-Type`,
`X-Fork-Streams: dual|mono`. The token is an HS256 JWT with the anchor-id and fork-id claims, `scope: recvonly`,
`tenant`, `iat`, `exp` (at most 60 s) and `jti`.

The engine verifies the token with `FORK_TOKEN_KEY`, which must equal the issuer's signing key. Set it in the gitignored
`.env` or the shell (never in a committed file, never logged; the engine logs an error at start and answers every dial-in
503 `not_configured` if it is empty, and **refuses to start** if it is shorter than 32 bytes: tokens cross the network in
clear SIP, so a short key can be brute-forced offline from one captured token; generate one with `openssl rand -hex 32`).
The ordered checks and their status codes are in `docs/api/sip-headers.md` ("Fork dial-in checks"); each failure is
counted in `fork_denied_total{reason=...}` and logged as `voice.fork.denied`.

Accepted: `dual` answers two `sendonly` audio streams, labelled `caller` (audio from the caller, leg B) and `handler`
(audio played to the caller, leg C); `mono` answers one stream with both directions mixed. The recording stays unbroken
across a handover (C re-point). The engine BYEs the fork target when the anchored call ends. A fork never gates or delays
the call: a slow target loses frames (`fork_frames_dropped_total`), the relay never waits. Metrics: `fork_attached_total`,
`fork_detached_total`, `fork_frames_out_total`, `fork_frames_dropped_total`. A re-INVITE from the target renegotiates
only its first stream (rvoip fork limitation); the second keeps sending as it was. `ANCHOR_TRUSTED_SOURCES` does not
apply to fork targets; `expected_source` in `X-Fork-Allow` is the gate.

### Calls API

`CALLS_API_TOKEN` set starts it on `CALLS_API_BIND` (default `127.0.0.1:9080`; keep it loopback or firewalled, it is a
single bearer token):

```bash
curl -s -H "Authorization: Bearer $CALLS_API_TOKEN" "http://127.0.0.1:9080/v1/calls?anchorId=<anchor-id>"
```

The endpoints (lookup, hangup, WebSocket forks) are described in `docs/api/openapi.json`, which is also served with
Swagger UI at `http://<host>:9001/docs`. WebSocket forks connect only where `FORK_URL_ALLOWLIST` allows; empty refuses
them all. A missing or wrong bearer gives 401.

## Troubleshooting

- **UDP 5060 busy:** another program holds it. Use `SIP_BIND=...:15060` / `E2E_SIP_PORT=15060`. The scripts name the busy port and never stop other containers.
- **SIPp pid-1 duplicate Call-ID:** every SIPp container is pid 1, so a second call reused branch/Call-ID/From-tag and the engine replayed the old 200 (RFC 6026). Use per-run branch and `-cid_str` (done in `tests/e2e/voicejev_call.sh`).
- **TTS 429:** Gemini free tier is 10 requests/day. Raise quota/paid key or `TTS_PROVIDER=mock`.
- **TTS 400 "Model tried to generate text":** short re-ask text; `GeminiTts` retries once with a `Say clearly: ` prefix. UNVERIFIED live (quota was exhausted).
- **Loopback `SIP_ADVERTISE_IP`:** the SDP answer says 127.0.0.1, so a remote phone sends RTP nowhere (one-way/no audio). Set it to the reachable IP (public IP on EC2). No audio otherwise usually means the security group blocks the RTP range.
- **DTMF mapping:** the engine handles RFC 2833 telephone-event on PT 101 only (rvoip hard-codes it; the SBC must normalise other PTs to 101), not in-band tones. u2_inbound maps 1/2/3 per node and 0 to talk_to_agent; a digit not in the node's `dtmfMap` is ignored.
- **Calls drop after ~30 s with `rtp_timeouts_total` rising:** the peer sends no RTP to the engine (security group, NAT, wrong `SIP_ADVERTISE_IP`). `RTP_TIMEOUT_SECS=0` disables the watchdog while debugging.
- **Engine exits at start with "invalid configuration ... APP_ROUTES":** the JSON is invalid (single-quote it in `.env`).
- **voice-app unreachable (404/503 on INVITE):** check `APP_ROUTES` routes (404 = no route for the dialled user), `voice-app --host 0.0.0.0`, and that `PUBLIC_WS_BASE` is reachable from media-engine.
