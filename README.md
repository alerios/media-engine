<p align="center">
  <img src="docs/assets/banner.svg" alt="media-engine: SIP calls in, audio streams out to your voice-AI app over WebSockets" width="860">
</p>

<p align="center">
  <b>An open-source SIP media server in Rust for voice-AI apps.</b><br>
  It answers phone calls and streams the caller's audio, both ways, to your app over WebSockets.
</p>

<p align="center">
  <a href="https://github.com/alerios/media-engine/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/alerios/media-engine/actions/workflows/ci.yml/badge.svg"></a>
  <a href="LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
  <img alt="Rust 1.100, edition 2024" src="https://img.shields.io/badge/rust-1.100%20%C2%B7%20edition%202024-orange?logo=rust">
  <a href="https://github.com/eisenzopf/rvoip"><img alt="Built on rvoip-sip 0.5.1" src="https://img.shields.io/badge/built%20on-rvoip--sip%200.5.1-8a2be2"></a>
  <img alt="Linux" src="https://img.shields.io/badge/platform-Linux-lightgrey?logo=linux&logoColor=white">
  <a href="docs/api/openapi.json"><img alt="OpenAPI 3.1" src="https://img.shields.io/badge/OpenAPI-3.1-6ba539?logo=openapiinitiative&logoColor=white"></a>
  <a href="https://alerios.github.io/media-engine/demo/"><img alt="Live demo" src="https://img.shields.io/badge/demo-live-0b7285"></a>
</p>

<p align="center">
  <a href="https://alerios.github.io/media-engine/demo/">Demo</a> ·
  <a href="#features">Features</a> ·
  <a href="#how-it-fits">How it fits</a> ·
  <a href="#quick-start">Quick start</a> ·
  <a href="#apis">APIs</a> ·
  <a href="#status">Status</a> ·
  <a href="https://github.com/alerios/voice-jev">voice-jev</a>
</p>

---

## What it is

media-engine sits between the telephone network and your software. Calls arrive over SIP from your SBC or SIP
router; the engine answers them, handles RTP, codecs and resampling, and connects each call to a call app over
WebSockets using the jambonz call-app protocol. Your app hears the caller as 16 kHz audio, speaks back, and decides what
happens next.

It can also anchor a call, staying in its media path, so recorders and real-time analytics receive a read-only copy of
the audio, and the call can be handed to another handler without moving the caller.

SIP and RTP run in-process on [rvoip](https://github.com/eisenzopf/rvoip), an open-source Rust SIP and media stack.
Routing, security, NAT and spreading calls across instances stay with the SBC, OpenSIPS or Kamailio in front.

## Demo

<a href="https://alerios.github.io/media-engine/demo/"><img src="docs/assets/demo-preview.png" alt="The media-engine demo page: overview slide" width="860"></a>

[Three recorded calls](https://alerios.github.io/media-engine/demo/) to an AI booking assistant built with
[voice-jev](https://github.com/alerios/voice-jev): a real Gemini audio decision and Cloudflare TTS, with the call
videos, stereo audio, decision probabilities, SIP ladders and timings. The page source is in [docs/demo](docs/demo/).

## Features

| | |
|---|---|
| **Call apps** | Call-app protocol (jambonz-compatible): `answer`, `listen`, `hangup`, `pause`, `redirect`; number-to-app routing |
| **Audio stream** | Two-way L16 at 16 kHz over WebSocket, barge-in with `killAudio`, DTMF events, 2 s playout buffer |
| **Engine VAD and paced playout (opt-in)** | Per `listen`: Silero VAD in the engine (speech events and one clip per utterance instead of a continuous stream) and whole-prompt playout with `mark` events; the app asks, the engine states what it offers |
| **Telephony** | SIP over UDP and TCP, PCMU and PCMA, hold and resume, session timers, late offer, RFC 4733 DTMF |
| **Media forks** | Anchored calls; read-only forks over SIP dial-in (signed short-lived tokens) or WebSocket; caller and handler as two streams or one mix |
| **Handover** | A SIP re-INVITE moves the far side of an anchored call; the caller's leg and the forks keep running |
| **Outbound** | `POST /v1/calls` dials a number and hands the answered call to a call app (`direction: outbound`); direct or via an SBC proxy, destination allowlist, concurrency and rate limits |
| **REST API** | List and get calls, hang up, start and stop forks; bearer token; OpenAPI 3.1 with Swagger UI |
| **Operations** | Prometheus metrics, health check, graceful drain on SIGTERM, silent-call watchdog that never hangs up a held call |

## How it fits

```mermaid
flowchart LR
  caller(("Caller")) -->|PSTN / SIP trunk| sbc["SBC or SIP router<br/>OpenSIPS · Kamailio"]
  sbc <-->|"SIP · RTP 8 kHz"| eng["media-engine<br/>rvoip SIP + RTP<br/>8 ⇄ 16 kHz bridge"]
  eng <-->|"call-app protocol<br/>WebSocket"| app["Your call app<br/>(for example voice-jev)"]
  eng <-->|"media stream<br/>L16 16 kHz"| app
  eng -.->|"read-only fork"| fork["Recorder or analytics"]
  ops["Operator"] -->|"REST /v1/calls"| eng
```

## Quick start

Linux with Docker. Run a full call end to end: the engine, a small echo call app and a SIPp caller.

```bash
git clone https://github.com/alerios/media-engine
cd media-engine
bash tests/e2e/echo_call.sh            # add E2E_SIP_PORT=15060 if UDP 5060 is taken
```

Run the engine against your own call app:

```bash
cp .env.example .env                   # set SIP_ADVERTISE_IP and APP_ROUTES
docker compose -f deploy/compose/docker-compose.yml up --build media-engine
```

Upgrading from a checkout where the service was still called `call-engine`: its old compose container keeps running as an
orphan on the host network and holds SIP 5060, the RTP ports and 9001, so `media-engine` cannot bind. Remove it once
before pulling: `docker compose -f deploy/compose/docker-compose.yml down --remove-orphans` (with the old checkout, or with
`--remove-orphans` from the new one; add `-p <project>` if you started it under another project name). Rename
`CALL_ENGINE_HEALTH` to `MEDIA_ENGINE_HEALTH` in your `.env` (the old name still works, with a warning), and update log
queries keyed on the `service` field (`call-engine` is now `media-engine`).

`APP_ROUTES` maps the dialled number (or `*`) to your app's WebSocket URL. For an AI voice agent, run
[voice-jev](https://github.com/alerios/voice-jev) next to it with `tests/e2e/run_voicejev_local.sh`.
[AGENTS.md](AGENTS.md) has every setting, port and constraint.

## APIs

| Interface | Document |
|---|---|
| REST API for calls and media forks | [docs/api/openapi.json](docs/api/openapi.json), Swagger UI at `http://<host>:9001/docs` |
| Call-app protocol (WebSocket) | [docs/api/call-app-protocol.asyncapi.yaml](docs/api/call-app-protocol.asyncapi.yaml) |
| Media stream and WebSocket forks | [docs/api/media-stream.asyncapi.yaml](docs/api/media-stream.asyncapi.yaml) |
| SIP headers for anchoring, forks and handovers | [docs/api/sip-headers.md](docs/api/sip-headers.md) |

## Status

Working and tested: inbound calls to WebSocket call apps, two-way audio with barge-in and DTMF, anchoring, media forks,
handover, outbound calls and the REST API. CI runs unit tests, an echo call, an outbound call and an anchoring-and-forks
call end to end; fourteen SIPp scenarios cover hold, session timers, TCP, late offer and RTP timeouts.

Not yet: recording, the `play`/`say`, `gather` and `dial` verbs, the Twilio Media Streams format, TLS
and SRTP. A laptop load test passed 25 concurrent calls; capacity on server hardware has not been measured.

## Repository layout

```
services/media-engine    the engine: SIP + RTP on rvoip, call control, bridge, anchoring, forks, REST API
crates/engine-calls      call-app protocol client, routes, call actions
crates/engine-stream     media stream client and playout buffer
crates/engine-media      8 ⇄ 16 kHz resampler
crates/engine-common     config, health, metrics, telemetry
tools/echo-app           tiny call app used by CI
deploy/compose           Dockerfile and docker-compose.yml
tests/                   SIPp scenarios, end-to-end scripts, load-test tooling
docs/                    API docs, decision records, runbooks, load test, demo
```

## Development

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo deny check
```

Design decisions are in [docs/decisions](docs/decisions/); the first real call is walked through in
[docs/runbooks/first-real-call.md](docs/runbooks/first-real-call.md).

## License

Apache License 2.0. See [LICENSE](LICENSE).
