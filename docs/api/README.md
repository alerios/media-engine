# API documentation

The engine has three kinds of interface. Each has a machine-readable description in this folder.
Start with **[call-flow.md](call-flow.md)**: how a call runs for inbound and outbound calls, the verbs, how a call
ends, errors and timeouts. New to the engine? [../quickstart.md](../quickstart.md) runs an example app in minutes.

| Interface | Document | Format |
|---|---|---|
| Calls REST API (calls, hangup, media forks) and health routes | [openapi.json](openapi.json) | OpenAPI 3.1 |
| Call-app protocol (WebSocket to your call app) | [call-app-protocol.asyncapi.yaml](call-app-protocol.asyncapi.yaml) | AsyncAPI 3.0 |
| Media stream (the `listen` socket and WebSocket media forks) | [media-stream.asyncapi.yaml](media-stream.asyncapi.yaml) | AsyncAPI 3.0 |
| SIP headers for anchoring, forks and handovers | [sip-headers.md](sip-headers.md) | Markdown |
| Call flow and verbs, inbound and outbound (narrative) | [call-flow.md](call-flow.md) | Markdown |

## REST API (Swagger UI)

Start the engine and open `http://<host>:9001/docs` (it redirects to `/docs/`). The port is the
health port, `MEDIA_ENGINE_HEALTH`, default 9001. The same document is served at
`http://<host>:9001/openapi.json`, and a committed copy is [openapi.json](openapi.json). The UI
and the document are unauthenticated; the `/v1` routes need `Authorization: Bearer
<CALLS_API_TOKEN>`, and the API listens on `CALLS_API_BIND` (default `127.0.0.1:9080`).

`callId` in the paths is, for an inbound call, the call's SIP Call-ID (for a hosted call, the
`call_id` the call app gets in `session:new`), and for an outbound call the engine-minted id that
`POST /v1/calls` returns as `callId` (the app gets the same value as `call_id`); percent-encoded.

`POST /v1/calls` places an outbound call (see the `create_call` operation in the OpenAPI document); the app
then sees `session:new` with `direction: outbound` once the callee answers.

## AsyncAPI documents

Open [AsyncAPI Studio](https://studio.asyncapi.com) (or any AsyncAPI 3 viewer) and paste the
contents of the `.asyncapi.yaml` file. There is no generated HTML in this repository.

* `call-app-protocol.asyncapi.yaml`: channel `app`, the envelope `{type, msgid, call_sid, hook?, data}`,
  `session:new` (ack within `APP_ACK_TIMEOUT_MS`, default 4000 ms, max 4500 ms) and `verb:hook` (ack within 5 s), `ack`, `call:status`, `command`
  and the error message.
* `media-stream.asyncapi.yaml`: channel `listen` (two-way: metadata frame, L16 audio both ways,
  DTMF text frames, `killAudio`; opt-in engine VAD events with one clip per utterance, `mark` and `vad` controls,
  `capabilities` in the first frame) and channel `fork` (one-way: metadata frame, then L16 20 ms
  frames, mono or dual).

## SIP headers

[sip-headers.md](sip-headers.md) lists the ten headers with their default names and `SIP_HDR_*`
variables, the `X-Fork-Allow` format, the fork token claims and key rules, and the status codes
and metric labels of a refused fork dial-in.

## Checking these documents

`python3 -I -m unittest discover -s tests/docs` (needs PyYAML) checks that the AsyncAPI files
are well formed and have an example for every message, that the message types exist in the
engine's sources, and that the header reference and this index stay complete and link-clean.
