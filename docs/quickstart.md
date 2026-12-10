# Quickstart: build your own call app

media-engine answers and places SIP calls and streams their audio to **your** app over WebSockets. You
write a small WebSocket server in any language. The engine handles SIP, RTP, codecs, resampling,
jitter and pacing. This page takes you from a clone to a call reaching your own app in about ten minutes.

**What you get:** call control over a JSON WebSocket (the call-app API<sup>1</sup>), the caller's
audio as 16-bit PCM at the rate you choose, audio you send played to the caller, DTMF, barge-in
(`killAudio`), playback marks, optional voice activity detection in the engine, outbound calls through a REST
API, and read-only media forks.

**What you bring:** the logic and the audio. The engine has no text-to-speech, no file playback (`play`/`say`)
and no `gather`: your app sends PCM and reads DTMF itself. The two examples below show both.

## 1. Run the engine

Linux with Docker.

```bash
git clone https://github.com/alerios/rust-media-engine media-engine
cd media-engine
cp .env.example .env                 # works as is on one machine: SIP on port 5060, advertised as 127.0.0.1, app on :8080
docker compose -f deploy/compose/docker-compose.yml up --build -d media-engine
curl -s localhost:9001/healthz       # 200 when it is up; API docs at http://localhost:9001/docs
```

The engine runs with host networking. SIP listens on UDP and TCP 5060, RTP uses UDP 20000-20999, and
health, metrics and the API docs are on 9001. To run it without Docker, install Rust (`rust-toolchain.toml` pins
the version) and run `cargo run --release -p media-engine` with the same environment variables.

## 2. Run an example app

Two complete apps, each under 150 lines, are in [`examples/`](../examples):

| Example | What it shows |
|---|---|
| [`node-ivr`](../examples/node-ivr/ivr.js) (Node 18+) | play a prompt, collect DTMF until `#`, barge-in, marks, hang up; inbound and outbound |
| [`python-listener`](../examples/python-listener/listener.py) (Python 3.10+) | listen only: record each call to a WAV file, or one clip per utterance with engine VAD; the start of a recorder or transcription bot |

```bash
cd examples/node-ivr && npm ci && node ivr.js
# or
cd examples/python-listener && python3 -m venv .venv && .venv/bin/pip install -r requirements.txt && .venv/bin/python listener.py
```

`.env.example` routes every call to `ws://127.0.0.1:8080/app`, the Node IVR. For the Python listener
set `APP_ROUTES='{"*":"ws://127.0.0.1:8090/app"}'` in `.env` and restart the engine
(`docker compose -f deploy/compose/docker-compose.yml up -d media-engine`).

## 3. Call it

Any SIP softphone that can call an address directly, with no registration (Linphone, MicroSIP, Zoiper:
`sip:1234@<engine-ip>`), or SIPp:

```bash
docker compose -f deploy/compose/docker-compose.yml --profile e2e build sipp     # once
docker compose -f deploy/compose/docker-compose.yml --profile e2e run --rm -T sipp \
  127.0.0.1:5060 -sf /work/tests/sipp/uac_dtmf.xml -s 1234 -i 127.0.0.1 -mi 127.0.0.1 -m 1 -nostdin
```

The IVR logs the whole conversation (SIPp sends 5 s of tone, then `#`):

```
session:new inbound call_id=1-1@127.0.0.1 from=sipp <sip:sipp@127.0.0.1:5061>;tag=1SIPpTag031 to=<sip:1234@127.0.0.1:5060>
call:status in-progress call_id=1-1@127.0.0.1
media open callId=1-1@127.0.0.1 sampleRate=8000
mark prompt played
dtmf #
collected digits ""
mark bye played
verb:hook ivr-done reason=done (1000)
call:status completed call_id=1-1@127.0.0.1
```

If UDP 5060 is already taken on your machine, set `SIP_BIND=0.0.0.0:15060` in `.env` and call port 15060.
A softphone on another machine needs the engine to advertise a reachable address: set
`SIP_ADVERTISE_IP` to the engine host's IP (see [configuration](configuration.md#network)).

## 4. How the app works

Your server takes two WebSocket connections per call (accept the `ws.jambonz.org` subprotocol<sup>1</sup> on the app socket, as the examples do):

1. **The app socket** (`/app`, the URL in `APP_ROUTES`). The engine sends `session:new`. You reply
   `{"type":"ack","msgid":<same>,"data":[ ...verbs... ]}`, usually one `listen` verb that points at your
   media socket:

   ```json
   {"verb": "listen", "url": "ws://127.0.0.1:8080/media/<call_sid>", "sampleRate": 8000,
    "bidirectionalAudio": {"enabled": true, "streaming": true, "sampleRate": 8000, "maxBufferMs": 10000},
    "passDtmf": true, "actionHook": "ivr-done"}
   ```

2. **The media socket** (the `url` of that verb). First a JSON metadata frame, then binary frames of
   20 ms, 16-bit little-endian mono PCM at `sampleRate`, both ways. DTMF arrives as
   `{"event":"dtmf","dtmf":"5"}`. Send `{"type":"killAudio"}` to stop playback and
   `{"type":"mark","name":"x"}` to be told when playback reaches a point.

3. **Ending.** Close the media socket. The engine sends `verb:hook` with your `actionHook`; answer
   `[{"verb":"hangup"}]` to end the call, or another `listen` to keep going. When a call ends you get
   `call:status` `completed`.

The full rules (verbs, inbound vs outbound, errors, timeouts) are in
[docs/api/call-flow.md](api/call-flow.md). The message schemas are in [docs/api](api/README.md).

## Outbound calls

Turn on the REST API and outbound dialling in `.env`:

```bash
CALLS_API_TOKEN=<a long random string>     # e.g. openssl rand -hex 24; keep it out of git
OUTBOUND_TO_ALLOW=127.0.0.1                # direct mode: hosts the engine may dial (IPs or CIDRs)
# or, behind an SBC/proxy:  OUTBOUND_PROXY_URI=sip:<sbc-host>:5060
APP_ROUTES='{"ivr":"ws://127.0.0.1:8080/app","*":"ws://127.0.0.1:8080/app"}'
```

Restart the engine, then place a call. `app` is an `APP_ROUTES` key:

```bash
curl -s -X POST http://127.0.0.1:9080/v1/calls \
  -H "Authorization: Bearer $CALLS_API_TOKEN" -H 'Content-Type: application/json' \
  -d '{"to": "sip:alice@127.0.0.1:5070", "app": "ivr", "timeoutSecs": 30}'   # a softphone listening on 5070
# -> {"callId":"7eb1...","state":"dialing"}
curl -s -H "Authorization: Bearer $CALLS_API_TOKEN" http://127.0.0.1:9080/v1/calls/<callId>
```

When the callee answers, your app gets `session:new` with `"direction":"outbound"` and `call_id`
equal to the `callId`. From there it is the same protocol as an inbound call. Calls that are busy or not
answered never reach the app; their `state` becomes `failed`. The Calls API listens on
`127.0.0.1:9080` by default (`CALLS_API_BIND`); keep it private. Without `CALLS_API_TOKEN` it is off.
`tests/e2e/examples_call.sh` shows a complete outbound run with a SIPp callee
(`tests/sipp/uas_play.xml`). The engine's INVITE carries its own From (`sip:engine@<SIP_ADVERTISE_IP>`): to show
a caller ID on a real network, have your SBC set it, for example from an `X-` header you pass in `headers`.

## Recipes

* **IVR or menu bot:** `listen` with `bidirectionalAudio` and `passDtmf`. Send prompts as PCM, with
  `maxBufferMs` up to 60000 to send a whole prompt at once, and a `mark` after each prompt
  (examples/node-ivr).
* **Recorder, transcription, analytics:** `listen` without `bidirectionalAudio`; consume the frames
  (examples/python-listener). To copy the audio of calls that another system handles, anchor them in
  the engine and start read-only media forks (`POST /v1/calls/{callId}/forks`,
  [sip-headers.md](api/sip-headers.md)).
* **Voice bot with turn taking:** `listen` with `"vad":{"enabled":true}` and `sampleRate` 8000 (or 16000). The
  engine sends `speechStart`/`speechEnd` events and one clip per utterance, so your app does no VAD
  (`ENGINE_VAD=1 python listener.py`). The model ships in the Docker image; outside it, run
  `scripts/fetch_vad_model.sh` and set `VAD_MODEL_PATH`.
* **Outbound with answering-machine detection:** `POST /v1/calls`, then classify the first utterance
  with your own model. [voice-jev](https://github.com/alerios/voice-jev) is a full example with an audio
  decision model.
* **Hang up from outside the app:** `DELETE /v1/calls/{callId}`.

## Going to a real network

* Put an SBC or SIP proxy (OpenSIPS, Kamailio, a carrier SBC) in front. The engine is a plain UAS/UAC:
  it does not register to a carrier, does no digest authentication, and leaves routing, NAT handling
  and source filtering to that layer.
* Set `SIP_ADVERTISE_IP` to the address the SBC reaches, and open UDP `RTP_PORT_MIN`-`RTP_PORT_MAX`
  from the SBC's media addresses.
* Normalise to PCMU or PCMA, 20 ms, with telephone-event on payload type 101.
* Keep 9001 (health, metrics, docs) and 9080 (Calls API) private.

Every setting is in [configuration.md](configuration.md). What is not supported yet is listed in the
[README](../README.md#supported-and-not-yet).

## Check your setup end to end

`bash tests/e2e/examples_call.sh` runs both examples against the engine with SIPp: an inbound call to the
IVR, an inbound call to the listener, and an outbound call to the IVR. CI runs it on every change.

---

<sup>1</sup> The call-app API uses the same message model as other industry and open-source call-control APIs, such as [jambonz](https://www.jambonz.org/)'s application WebSocket API, so apps written for those need little or no change. Two wire names come from there and must be matched exactly: the `ws.jambonz.org` WebSocket subprotocol and the `jambonz:error` message type.
