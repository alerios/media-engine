# Configuration

media-engine is configured only through environment variables. With Docker Compose they come from `.env` next to
the repository root (copy [`.env.example`](../.env.example); `.env` is gitignored) or from your shell. An invalid
`APP_ROUTES`, outbound setting or `VAD_THREADS` stops the engine at startup with a message rather than failing calls
later, and so does a `FORK_TOKEN_KEY` shorter than 32 bytes when anchoring is on.

Never commit secrets (`CALLS_API_TOKEN`, `FORK_TOKEN_KEY`): keep them in `.env` or your secret store.

## Call apps

| Variable | Default | Meaning |
|---|---|---|
| `APP_ROUTES` | `{"*":"ws://127.0.0.1:8100/app"}` | JSON object: dialled user to call-app URL. Matched on the Request-URI user, then the To user, then `"*"`; no match gets 404. Outbound calls name a key with `app`. Only `ws://` URLs are used (others are dropped with a warning). Invalid JSON stops the engine. |
| `APP_ACK_TIMEOUT_MS` | `4000` | How long the app has to ack `session:new` (capped at 4500). Late: inbound 480, outbound BYE. |
| `ANSWERING_TIMEOUT_SECS` | `32` | An accepted call whose SIP answer does not complete (no ACK) in this time is ended. |
| `SIP_MAX_CONCURRENT_SETUPS` | `200` | Calls waiting for their app's ack at once; more get 503. |

## Network

| Variable | Default | Meaning |
|---|---|---|
| `SIP_BIND` | `0.0.0.0:5060` | SIP address, UDP and TCP. |
| `SIP_ADVERTISE_IP` | the `SIP_BIND` IP; `127.0.0.1` when that is `0.0.0.0` (with a warning) | The IP written in Via, Contact and SDP: the address callers and your SBC reach. It may be an address that is not on any interface (cloud elastic IP, node IP). |
| `MEDIA_BIND_IP` | the `SIP_BIND` IP | Local interface the RTP sockets bind to; must be an address of this host or `0.0.0.0`. |
| `RTP_PORT_MIN`, `RTP_PORT_MAX` | `20000`, `20999` | RTP port range. Each call takes one even port, so the default range holds about 500 calls: widen it for more. |
| `RTP_TIMEOUT_SECS` | `30` | Hang up an answered call that received no RTP for this long, unless the peer holds it. `0` turns it off. |
| `SESSION_EXPIRES`, `MIN_SE` | `1200`, `90` | RFC 4028 session timer, seconds. |
| `MEDIA_ENGINE_HEALTH` | `0.0.0.0:9001` | Health (`/healthz`), Prometheus metrics (`/metrics`) and the API docs (`/docs`). **Unauthenticated**: bind it privately (`.env.example` uses `127.0.0.1:9001`). |

The SIP leg uses PCMU or PCMA at 8 kHz in 20 ms packets, with RFC 4733 DTMF on payload type 101: have your SBC
normalise to these. The engine does not register to a carrier and does no digest authentication; routing, NAT
traversal, source filtering and load spreading belong to the SBC or SIP router in front of it.

## REST API and outbound calls

| Variable | Default | Meaning |
|---|---|---|
| `CALLS_API_TOKEN` | unset (API off) | Bearer token for `/v1/*`. The Calls API runs only when this is set. **Secret.** |
| `CALLS_API_BIND` | `127.0.0.1:9080` | Calls API address. Keep it on loopback or a private network. |
| `OUTBOUND_TO_ALLOW` | unset | Direct mode: `POST /v1/calls` sends the INVITE to the `to` host, which must match this comma-separated list of IPs or CIDRs (hostnames never match). |
| `OUTBOUND_PROXY_URI` | unset | Proxy mode: every outbound INVITE goes to this SIP URI as `sip:<user of to>@<proxy host:port>`; destination filtering is the proxy's job. Set this **or** `OUTBOUND_TO_ALLOW`; both stop the engine. Neither: outbound is off (404). |
| `OUTBOUND_MAX_CONCURRENT` | `100` | Outbound calls up at once; more get 429 `too_many_calls`. |
| `OUTBOUND_CPS` | `10` | New outbound calls per second; more get 429 `rate_limited`. |

## Engine VAD

| Variable | Default | Meaning |
|---|---|---|
| `VAD_MODEL_PATH` | unset (Docker image: `/opt/models/silero_vad.onnx`) | Silero VAD v5 ONNX model. Unset or unloadable: VAD is not offered, the engine still starts, and a `listen` asking for `vad` gets `capabilities.vad: false`. Outside Docker: `scripts/fetch_vad_model.sh`. |
| `VAD_THREADS` | `max(1, cores / 4)` | Inference threads, 1 to 64. About 350 always-listening calls per thread on a laptop core; calls that do not ask for VAD cost nothing. |

## Anchoring, forks and handover (optional)

These are needed only to keep the engine in the media path of calls that another system handles, and copy their
audio to recorders or analytics. The SIP headers and token rules are in [api/sip-headers.md](api/sip-headers.md).

| Variable | Default | Meaning |
|---|---|---|
| `ANCHOR_NEXT_HOP_URI` | unset (anchoring off) | Where the engine sends the onward leg of an anchored call (your SIP router). |
| `ANCHOR_TRUSTED_SOURCES` | none | Required with anchoring: IPs or CIDRs that may open an anchored call and whose anchoring headers reach apps. |
| `UNTRUSTED_STRIP_PREFIXES` | `X-Anchor-,X-Fork-,X-Handover-` | Header prefixes removed from INVITEs from other sources. |
| `FORK_TOKEN_KEY` | unset (SIP fork dial-ins refused) | HS256 key for fork tokens, at least 32 bytes (checked only when `ANCHOR_NEXT_HOP_URI` is set). **Secret.** |
| `FORK_TOKEN_CLAIM_ANCHOR`, `FORK_TOKEN_CLAIM_FORK` | `anchor_id`, `fork_id` | Token claim names. |
| `FORK_URL_ALLOWLIST` | empty (REST forks refused) | Hosts, IPs or CIDRs that `POST /v1/calls/{callId}/forks` may stream to. |
| `SIP_HDR_*` | the `X-Anchor-*`, `X-Fork-*`, `X-Handover-*` names | Rename the anchoring and fork headers. |

## Logging

| Variable | Default | Meaning |
|---|---|---|
| `RUST_LOG` | `info` for the engine, `warn` for the SIP stack | Standard `tracing` filter. URL tokens and bearer headers are never logged, whatever the filter. |

## Ports at a glance

| Port | Protocol | Exposure |
|---|---|---|
| 5060 | SIP, UDP and TCP | your SBC or router |
| 20000-20999 | RTP, UDP | your SBC's media addresses |
| 9001 | HTTP: health, metrics, API docs | private |
| 9080 | HTTP: Calls API | private (loopback by default) |
