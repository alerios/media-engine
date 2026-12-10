# Call flow and verbs (inbound and outbound)

How a call app drives a call, for calls that dial in (inbound) and calls the engine places with
`POST /v1/calls` (outbound). This is the narrative companion to the machine-readable documents:
[call-app-protocol.asyncapi.yaml](call-app-protocol.asyncapi.yaml) (the app socket),
[media-stream.asyncapi.yaml](media-stream.asyncapi.yaml) (the media socket) and
[openapi.json](openapi.json) (the REST API). Two runnable apps follow it:
[examples/node-ivr](../../examples/node-ivr) and [examples/python-listener](../../examples/python-listener).

## The two sockets

Your app is a WebSocket **server**. The engine is the client and opens two connections per call:

| Socket | Opened when | Carries |
|---|---|---|
| App socket, the URL in `APP_ROUTES` | a call arrives, or an outbound call is answered | JSON messages: `session:new`, `ack`, `verb:hook`, `call:status`, `command`, `jambonz:error` |
| Media socket, the `url` of your `listen` verb | the `listen` verb runs | a JSON metadata frame, then 16-bit PCM both ways, plus DTMF, marks and VAD events as JSON text |

Every app-socket message is `{type, msgid, call_sid, hook?, data}`<sup>1</sup>.
Only `ws://` URLs are supported (put TLS in a proxy in front of your app if you need it). The engine offers
the `ws.jambonz.org` subprotocol on the app socket; if your server does not accept it, the handshake fails and the
engine reconnects without it, so accept it (both examples do) to avoid a throwaway first connection per call.

## Inbound calls

```mermaid
sequenceDiagram
    autonumber
    participant C as Caller / SBC
    participant E as media-engine
    participant A as Your app (/app)
    participant M as Your app (/media/...)
    C->>E: INVITE sip:1234@engine
    E->>A: connect APP_ROUTES["1234"] (or "*")
    E->>A: session:new {direction: inbound, call_id, from, to, sip.headers}
    A->>E: ack [listen {url: ws://app/media/..., sampleRate, ...}]
    E->>C: 200 OK (the engine answers)
    E->>A: call:status in-progress
    E->>M: connect, metadata frame
    C-->>E: RTP (PCMU/PCMA 8 kHz)
    E-->>M: L16 frames, 20 ms, at sampleRate; DTMF as text
    M-->>E: L16 audio to play (bidirectionalAudio), mark, killAudio
    M->>E: close the media socket
    E->>A: verb:hook {hook: actionHook, reason}
    A->>E: ack [hangup]
    E->>C: BYE
    E->>A: call:status completed, then close
```

1. **Routing.** The engine picks the app URL from `APP_ROUTES` by the Request-URI user, then the To
   user, then `"*"`. No match: the INVITE gets 404.
2. **`session:new`.** `data.direction` is `inbound`, `data.call_id` is the SIP Call-ID (also the id for
   the REST API), and `data.sip.headers` has the INVITE headers (credentials removed). Reply with an
   `ack` carrying the same `msgid` and your verb list within `APP_ACK_TIMEOUT_MS` (default 4000 ms,
   at most 4500 ms).
3. **Accept or decline.** A first verb of `listen`, `pause` or `answer` accepts: the engine answers
   200 OK and runs the verbs. A first verb of `hangup`, an empty list, an unsupported verb, a first
   `listen` that fails the checks made before answering (`url` not `ws://`, `sampleRate` 0, a bad
   `vad` or `maxBufferMs` field), no ack in time (including an app whose connect hangs) or an app error
   reject the call with **480**; an app that refuses the connection gets **503**, so an SBC can fail
   the call over to another engine. A `sampleRate` that is not a multiple of 50 up to 96000, or a
   media URL the engine cannot connect to, is only found when the stream starts: the call is answered,
   then hung up with a `jambonz:error`. After the call is accepted, the app gets `call:status`
   `in-progress`.
   `data.from` and `data.to` are the raw SIP header values (display name, URI and tag).
4. **The call ends** when the caller hangs up, when your verbs run out, when you answer a `verb:hook`
   with `hangup` (or an empty list), when you `DELETE /v1/calls/{callId}`, or on the RTP timeout
   (`RTP_TIMEOUT_SECS`, default 30 s without media while not on hold). The engine also hangs up when
   your app closes or drops the **app** socket, when a `verb:hook` is not acked within 5 s, and when a
   later `listen` is invalid or its stream cannot start (with a `jambonz:error`). The app always gets
   exactly one `call:status` `completed` (if it is still connected), then the engine closes the socket.

## Outbound calls

```mermaid
sequenceDiagram
    autonumber
    participant S as Your service
    participant E as media-engine
    participant D as Callee / SBC
    participant A as Your app (/app)
    S->>E: POST /v1/calls {to, app, from?, timeoutSecs?, headers?}
    E-->>S: 201 {callId, state: dialing}
    E->>D: INVITE (direct to the `to` host, or via OUTBOUND_PROXY_URI)
    D->>E: 180, then 200 OK
    E->>A: connect APP_ROUTES[app]
    E->>A: session:new {direction: outbound, call_id: callId, to, from, sip.headers: your headers}
    A->>E: ack [listen ...]
    Note over E,A: from here on, exactly like an inbound call
    S->>E: GET /v1/calls/{callId} (state dialing / answered / completed / failed)
```

1. **Enable it** with one of `OUTBOUND_TO_ALLOW` (direct mode: the INVITE goes to the `to` host, which
   must be in the list) or `OUTBOUND_PROXY_URI` (proxy mode: every INVITE goes to your SBC/proxy as
   `sip:<user of to>@<proxy>`). The REST API needs `CALLS_API_TOKEN`; see the [quickstart](../quickstart.md#outbound-calls).
2. **Place the call.** `POST /v1/calls` with `{"to": "sip:+15551234567@192.0.2.30", "app": "<an APP_ROUTES key>"}`
   returns `201 {callId, state: "dialing"}` at once. `from` is the caller identity your app sees as
   `from` (the INVITE's own From header is the engine's), `headers` adds up to 10 `X-` headers to the
   INVITE and also reaches your app in `session:new` as `sip.headers`, and `timeoutSecs`
   (1 to 120, default 30) bounds ringing. Errors: `400` (bad body, `unknown_app`), `403 to_not_allowed`,
   `404 outbound_disabled`, `429 too_many_calls` (`OUTBOUND_MAX_CONCURRENT`, default 100) or
   `rate_limited` (`OUTBOUND_CPS`, default 10 new calls a second), `503 draining`.
3. **Your app sees nothing until the callee answers.** Then `session:new` arrives with
   `direction: outbound` and `call_id` equal to the `callId` from the 201. Busy, no answer, rejected
   or timed-out calls never reach the app: watch them with `GET /v1/calls/{callId}` (`state`
   `dialing`, `answered` once your app accepted the call, `completed` after it, or `failed`: busy, no
   answer, rejected, or declined by your app; the state gives no SIP cause). A finished call stays
   readable for 60 s, then `GET` returns 404. The `outbound_calls_total{outcome}` metric counts
   `answered`, `failed`, `timeout`, `app_declined` and `cancelled`.
   **Caller ID:** the INVITE's From is the engine's own (`sip:engine@<SIP_ADVERTISE_IP>`). To present a
   number to the network, pass it in an `X-` header and have your SBC set From or P-Asserted-Identity from it.
4. **After answer it is the same protocol as inbound.** Because the callee already answered, a
   declined `session:new` (first verb `hangup`, no ack, an app error) becomes a **BYE** to the callee
   instead of a 480. Answering-machine detection, for example, is a `listen` with engine VAD
   followed by your own classifier on the first utterance; see voice-jev for a full example.

## Verbs

The `ack` `data` (and a `redirect` command's `data`) is a list of verbs, run in order. A verb is
written flat (`{"verb": "listen", "url": ...}`) or keyed (`{"listen": {"url": ...}}`). At most 64 verbs
per message are read.

| Verb | Fields | What it does |
|---|---|---|
| `listen` | `url` (required, `ws://`), `sampleRate` (default 8000; a multiple of 50 up to 96000), `bidirectionalAudio` `{enabled, streaming, sampleRate, maxBufferMs}`, `passDtmf` (default false), `actionHook`, `metadata`, `vad` | Opens the media socket and streams the call. **`listen` is the last verb that runs**: verbs after it are ignored. When the media socket closes, the engine sends `verb:hook` with the `actionHook` name and runs the verbs in your ack; **with no `actionHook` the call is hung up** when the stream closes. |
| `pause` | `length` (whole seconds, required) | Waits, the call stays up (silence to the caller). A `pause` without `length` is an unsupported verb. |
| `hangup` | none | Ends the call: BYE once answered, 480 if it is the first verb of an inbound `session:new`. |
| `answer` | none | Accepted for compatibility<sup>1</sup> and does nothing: the engine answers the call itself when your first verb accepts it. |

**When the list runs out, the call ends** (the engine hangs up). A list that should keep
the call up must end with `listen`.

An unsupported verb (`say`, `play`, `gather`, `dial`, `sip:refer`, `config`, ...) is reported with a
`jambonz:error` message and skipped; as the first verb of `session:new` it declines the call. There is
no text-to-speech or file playback in the engine: send your own audio on the media socket (see below).

### `listen` options that change the media stream

* `bidirectionalAudio.enabled: true`: audio you send on the media socket (binary L16 at `sampleRate`,
  any chunk size) is played to the caller. Without it, audio you send is ignored.
* `bidirectionalAudio.maxBufferMs` (2000 to 60000, default 2000): the playout buffer. Raise it to send a
  whole prompt at once; the engine paces it out at 20 ms. When the buffer is full the oldest audio is dropped.
* `passDtmf: true`: DTMF digits (RFC 4733, payload type 101) arrive on the media socket as
  `{"event":"dtmf","dtmf":"5","duration":160}`.
* `vad: {enabled: true, ...}` (needs `sampleRate` 8000 or 16000 and the engine's VAD model; 8000 is the phone leg's own rate, so nothing is resampled): instead of
  continuous audio, the app gets `{"event":"vad", ...}` events and one binary clip per utterance.
  The first media frame says `capabilities.vad: false` when the engine has no model; the stream is
  then the plain continuous one.
* `metadata`: your fields, merged into the top level of the first media frame (next to `callSid`,
  `callId`, `from`, `to`, `sampleRate`).

What the media socket carries, and what it does not:

* **The caller's audio only**, as it arrives: no silence is inserted when the caller sends no RTP, so
  a recording can be shorter than the call. To record both sides, anchor the call and use a media
  fork (`dual` gives caller and handler as two streams).
* **DTMF** as RFC 4733 events only (payload type 101); SIP INFO and in-band tones are not detected.
  Digits pressed before the media socket is connected are not delivered.
* `bidirectionalAudio.sampleRate` is used only when `sampleRate` is absent; audio both ways uses one rate.
* `mark` is ignored unless `bidirectionalAudio.enabled` is true.

On the media socket the app can also send `{"type":"killAudio"}` (flush the playout buffer, for
barge-in) and `{"type":"mark","name":"p1"}` (reported back as `{"event":"mark","name":"p1","state":"played"}`
when playback reaches it, or `"cleared"` if `killAudio` flushed it first). Frame formats, limits and the
VAD tuning fields are in [media-stream.asyncapi.yaml](media-stream.asyncapi.yaml).

## Changing course mid-call

* **Close the media socket** (normal close): the engine sends `verb:hook` and runs the verbs in your
  ack (another `listen`, `pause`, `hangup`; an empty list hangs up). Ack within 5 s or the call is
  hung up. A call may fire at most 60 hooks.
* **`command: redirect`** on the app socket, at any time, replaces whatever is running:
  `{"type":"command","command":"redirect","queueCommand":false,"data":[{"verb":"hangup"}]}`. A running
  media stream is stopped first. `redirect` is the only supported command; anything else gets a
  `jambonz:error`.
* **REST:** `DELETE /v1/calls/{callId}` hangs up any call (inbound or outbound) from outside the app.

## Timeouts and limits at a glance

| What | Limit | Set by |
|---|---|---|
| `ack` to `session:new` | 4000 ms (max 4500 ms) | `APP_ACK_TIMEOUT_MS` |
| `ack` to `verb:hook` | 5 s | fixed |
| Call accepted by the app but the SIP answer never completes (no ACK) | 32 s, then the call is ended | `ANSWERING_TIMEOUT_SECS` |
| Calls being set up at once (INVITE until the app has acked) | 200; more get 503 | `SIP_MAX_CONCURRENT_SETUPS` |
| No RTP on an answered call (held calls exempt) | 30 s, then BYE | `RTP_TIMEOUT_SECS` (0 = off) |
| App stops reading the media socket | 5 s, then the stream is closed | fixed |
| App-socket or media message size | 1 MiB | fixed |
| Codecs on the SIP leg | PCMU (0), PCMA (8), telephone-event 101, 20 ms | fixed |

---

<sup>1</sup> The call-app API uses the same message model as other industry and open-source call-control APIs, such as [jambonz](https://www.jambonz.org/)'s application WebSocket API, so apps written for those need little or no change. Two wire names come from there and must be matched exactly: the `ws.jambonz.org` WebSocket subprotocol and the `jambonz:error` message type.
