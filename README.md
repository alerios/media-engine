<p align="center">
  <img src="docs/assets/banner.svg" alt="media-engine: SIP calls in, audio streams out to your voice-AI app over WebSockets" width="860">
</p>

<p align="center">
  <b>An open-source SIP media server in Rust for voice-AI apps.</b><br>
  It answers and places phone calls and streams their audio, both ways, to your app over WebSockets.
</p>

<p align="center">
  <a href="https://github.com/alerios/rust-media-engine/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/alerios/rust-media-engine/actions/workflows/ci.yml/badge.svg"></a>
  <a href="LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
  <img alt="Rust 1.100, edition 2024" src="https://img.shields.io/badge/rust-1.100%20%C2%B7%20edition%202024-orange?logo=rust">
  <a href="https://github.com/eisenzopf/rvoip"><img alt="Built on rvoip-sip 0.5.1" src="https://img.shields.io/badge/built%20on-rvoip--sip%200.5.1-8a2be2"></a>
  <img alt="Linux" src="https://img.shields.io/badge/platform-Linux-lightgrey?logo=linux&logoColor=white">
  <a href="docs/api/openapi.json"><img alt="OpenAPI 3.1" src="https://img.shields.io/badge/OpenAPI-3.1-6ba539?logo=openapiinitiative&logoColor=white"></a>
  <a href="https://alerios.github.io/rust-media-engine/demo/"><img alt="Live demo" src="https://img.shields.io/badge/demo-live-0b7285"></a>
</p>

<p align="center">
  <a href="https://alerios.github.io/rust-media-engine/demo/">Demo</a> ·
  <a href="#features">Features</a> ·
  <a href="#how-it-fits">How it fits</a> ·
  <a href="docs/quickstart.md">Quick start</a> ·
  <a href="#apis">APIs</a> ·
  <a href="#status">Status</a> ·
  <a href="https://github.com/alerios/voice-jev">voice-jev</a>
</p>

---

## What it is

media-engine sits between the telephone network and your software. Calls arrive over SIP from your SBC or SIP
router; the engine answers them, handles RTP, codecs and resampling, and connects each call to a call app over
WebSockets through a simple call-control API<sup>1</sup>. Your app hears the caller as 16-bit audio at the rate it asks for (8 or 16 kHz typically), speaks back, and decides what
happens next.

It can also anchor a call, staying in its media path, so recorders and real-time analytics receive a read-only copy of
the audio, and the call can be handed to another handler without moving the caller.

SIP and RTP run in-process on [rvoip](https://github.com/eisenzopf/rvoip), an open-source Rust SIP and media stack.
Routing, security, NAT and spreading calls across instances stay with the SBC, OpenSIPS or Kamailio in front.

<sup>1</sup> The call-app API uses the same message model as other industry and open-source call-control APIs, such as [jambonz](https://www.jambonz.org/)'s application WebSocket API, so apps written for those need little or no change. Two wire names come from there and must be matched exactly: the `ws.jambonz.org` WebSocket subprotocol and the `jambonz:error` message type.

## Demo

<a href="https://alerios.github.io/rust-media-engine/demo/"><img src="docs/assets/demo-preview.png" alt="The media-engine demo page: overview slide" width="860"></a>

[Three recorded calls](https://alerios.github.io/rust-media-engine/demo/) to an AI booking assistant built with
[voice-jev](https://github.com/alerios/voice-jev): a real Gemini audio decision and Cloudflare TTS, with the call
videos, stereo audio, decision probabilities, SIP ladders and timings. The page source is in [docs/demo](docs/demo/).

## Features

| | |
|---|---|
| **Call apps** | A WebSocket call-control API for inbound and outbound calls: verbs `listen`, `pause`, `hangup`, `answer`, the `redirect` command, number-to-app routing. Any language that speaks WebSocket: see the [examples](examples/) |
| **Audio stream** | Two-way L16 over WebSocket at the rate the app picks (8 or 16 kHz typically), barge-in with `killAudio`, DTMF events, playout buffer of 2 s by default and up to 60 s |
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
  sbc <-->|"SIP · RTP 8 kHz"| eng["media-engine<br/>rvoip SIP + RTP<br/>resampling bridge"]
  eng <-->|"call-app protocol<br/>WebSocket"| app["Your call app<br/>(for example voice-jev)"]
  eng <-->|"media stream<br/>L16 8 or 16 kHz"| app
  eng -.->|"read-only fork"| fork["Recorder or analytics"]
  ops["Operator"] -->|"REST /v1/calls"| eng
```

### Inside the engine

<p align="center">
  <img src="docs/assets/media-engine-isometric.svg" alt="Isometric diagram of media-engine: the rvoip SIP and RTP core, call control, the app socket client, the media bridge, engine VAD, the media stream, anchoring and forks, the Calls API and health, all in one Rust process, between the SBC and your call app" width="860">
</p>

Everything above runs in one process. Dashed blocks are outside the engine; the moving lines show which way each flow goes.
The diagram is drawn by [`docs/assets/isometric/diagrams.py`](docs/assets/isometric/diagrams.py).

## Quick start

Linux with Docker. Run the engine and an example app, then call it:

```bash
git clone https://github.com/alerios/rust-media-engine media-engine
cd media-engine
cp .env.example .env                       # works as is on one machine
docker compose -f deploy/compose/docker-compose.yml up --build -d media-engine
cd examples/node-ivr && npm ci && node ivr.js   # a DTMF IVR; examples/python-listener records calls
```

Then dial `sip:1234@127.0.0.1` from a softphone or SIPp. **[docs/quickstart.md](docs/quickstart.md)** walks through
it, explains the two WebSockets your app serves, and adds outbound calls, engine VAD and going to a real network.
[docs/configuration.md](docs/configuration.md) lists every setting.

`bash tests/e2e/examples_call.sh` runs both examples end to end (inbound and outbound) with SIPp, as CI does.
For an AI voice agent, run [voice-jev](https://github.com/alerios/voice-jev) next to it with
`tests/e2e/run_voicejev_local.sh`.

Upgrading from a checkout where the service was still called `call-engine`: run
`docker compose -f deploy/compose/docker-compose.yml down --remove-orphans` once (the old container holds SIP 5060,
the RTP ports and 9001), and rename `CALL_ENGINE_HEALTH` to `MEDIA_ENGINE_HEALTH` in your `.env`.

## APIs

| Interface | Document |
|---|---|
| How a call runs, inbound and outbound: messages, verbs, errors, timeouts | [docs/api/call-flow.md](docs/api/call-flow.md) |
| REST API: outbound calls, calls, hangup, media forks | [docs/api/openapi.json](docs/api/openapi.json), Swagger UI at `http://<host>:9001/docs` |
| Call-app protocol (WebSocket) | [docs/api/call-app-protocol.asyncapi.yaml](docs/api/call-app-protocol.asyncapi.yaml) |
| Media stream and WebSocket forks | [docs/api/media-stream.asyncapi.yaml](docs/api/media-stream.asyncapi.yaml) |
| SIP headers for anchoring, forks and handovers | [docs/api/sip-headers.md](docs/api/sip-headers.md) |

## Status

Working and tested: inbound and outbound calls to WebSocket call apps, two-way audio with barge-in and DTMF, engine
VAD, anchoring, media forks, handover and the REST API. CI runs unit tests, an echo call, an outbound call, an
anchoring-and-forks call and both example apps end to end; 27 SIPp scenarios cover hold, session timers, TCP, late
offer, RTP timeouts, anchoring and forks. A cloud load test held 2,000 concurrent outbound calls on one 32-vCPU server
([results](https://alerios.github.io/rust-media-engine/demo/#scale)).

### Supported and not yet

| Area | Supported | Not yet |
|---|---|---|
| Verbs | `listen`, `pause`, `hangup`, `answer`; the `redirect` command | `play`, `say`, `gather`, `dial`, `sip:refer`, `config`, transfer: the app sends its own audio and reads DTMF from the stream |
| Audio to the app | L16 mono, any rate that is a multiple of 50 up to 96 kHz, 20 ms frames | Twilio Media Streams JSON, stereo to the call app |
| SIP | UDP and TCP, PCMU and PCMA, RFC 4733 DTMF on payload type 101, hold, session timers, late offer | TLS, SRTP, other codecs, REGISTER or digest authentication to a carrier (put an SBC in front) |
| App and API transport | `ws://` to call apps; REST with a bearer token | `wss://` to call apps (terminate TLS in a proxy), HTTP webhooks instead of WebSockets |
| Other | media forks of anchored calls, outbound limits per instance | recording to storage, SIPREC, multi-tenant accounts |

## Repository layout

```
services/media-engine    the engine: SIP + RTP on rvoip, call control, bridge, anchoring, forks, REST API
crates/engine-calls      call-app protocol client, routes, call actions
crates/engine-stream     media stream client and playout buffer
crates/engine-media      8 ⇄ 16 kHz resampler
crates/engine-common     config, health, metrics, telemetry
crates/engine-vad        Silero VAD in pure Rust, batched across calls
examples/                example call apps: node-ivr (DTMF IVR), python-listener (recorder)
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
