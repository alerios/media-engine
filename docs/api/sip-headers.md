# SIP header reference

The engine reads and writes ten SIP headers for media anchoring, media forks and re-INVITE
handovers. Every name has a neutral default and can be changed with a `SIP_HDR_*` environment
variable, so an existing router or SBC keeps its own names. Blank values keep the default. A
name must be a valid SIP token, and the anchor-id, fork-allow and fork-auth names must differ
(the engine refuses to start otherwise). Names match case-insensitively.

Roles of an incoming INVITE (anchoring is on only when `ANCHOR_NEXT_HOP_URI` is set):

| Role | How it is recognised | Result |
|---|---|---|
| Fork dial-in | has the fork-auth header | handled by the fork front door (see "Fork dial-in checks") |
| Anchored call (leg B) | has the fork-allow header and the anchor-id header | relayed to `ANCHOR_NEXT_HOP_URI` as leg C |
| Invalid | fork-allow header without an anchor-id header (or an empty one) | 400 |
| Hosted call | anything else | the dialled number's route, the call app |

An anchored B leg from a source outside `ANCHOR_TRUSTED_SOURCES` is refused with 403
(`anchor_untrusted_total`); an empty list trusts nobody. A fork dial-in on an instance without
anchoring is refused with 404.

## Headers

Direction is from the engine's point of view: "in" is read from an INVITE the engine receives,
"out" is written to an INVITE the engine sends.

| Header (default) | Env var | Role | Direction | Format |
|---|---|---|---|---|
| `X-Anchor-Id` | `SIP_HDR_ANCHOR_ID` | Anchor id: names the anchored call. On a fork dial-in it must equal the anchor-id token claim. | in on leg B and on a fork dial-in; out on leg C | opaque non-empty string |
| `X-Anchor-Return` | `SIP_HDR_ANCHOR_RETURN` | Lets the next hop route the call back to this engine's anchor; carries the anchor id. | out on leg C | same value as the anchor id |
| `X-Fork-Allow` | `SIP_HDR_FORK_ALLOW` | The media forks this call may have. Not parseable means no forks are allowed (the call goes on, counted in `anchor_fork_allow_invalid_total`). | in on leg B | JSON array, see "X-Fork-Allow" |
| `X-Fork-Auth` | `SIP_HDR_FORK_AUTH` | Fork token: marks a fork dial-in INVITE and authorises it. Never passed to a call app. | in on a fork dial-in | compact JWS (HS256), see "Fork token" |
| `X-Fork-Id` | `SIP_HDR_FORK_ID` | Which fork this dial-in is. Must equal the fork-id token claim and an id in the call's X-Fork-Allow. | in on a fork dial-in | opaque string |
| `X-Fork-Type` | `SIP_HDR_FORK_TYPE` | Kind of fork target (for example `recorder`). Informational: the engine does not act on it; the kind it enforces is the `type` in X-Fork-Allow. | in on a fork dial-in | free string |
| `X-Fork-Streams` | `SIP_HDR_FORK_STREAMS` | Layout of the fork's audio. Without it the layout follows the offer: two or more audio m-lines mean dual, one means mono. | in on a fork dial-in | `dual` or `mono` |
| `X-Handover-Seq` | `SIP_HDR_HANDOVER_SEQ` | Sequence number of a handler handover. | in on a re-INVITE on leg C | unsigned integer (ignored if not one) |
| `X-Handover-Id` | `SIP_HDR_HANDOVER_ID` | Identity of the new handler. | in on a re-INVITE on leg C | free string |
| `X-Handover-Node` | `SIP_HDR_HANDOVER_NODE` | Node the new handler runs on. | in on a re-INVITE on leg C | free string |

The handover headers are reported in the `voice.anchor.handler_changed` event when the far side
of leg C sends a re-INVITE (re-INVITE handover: new media and headers on the same dialog).

### Untrusted sources

On a hosted INVITE (the route path) from a source outside `ANCHOR_TRUSTED_SOURCES`, the engine
removes before the call app sees `data.sip.headers`:

* every header whose name starts with one of `UNTRUSTED_STRIP_PREFIXES` (comma-separated,
  default `X-Anchor-,X-Fork-,X-Handover-`), and
* every header named by a configured `SIP_HDR_*` value, whatever the prefixes are, so renamed
  headers are covered too.

This stops a caller that reaches the SIP port directly from handing the call app another call's
anchor id. `Authorization`, `Proxy-Authorization` and the fork-auth header are removed from the
headers any call app receives, trusted source or not.

## X-Fork-Allow

A JSON array with one entry per fork target the call may have:

```json
[{"id": "rec1", "type": "recorder", "streams": "dual", "expected_source": "198.51.100.0/24"}]
```

| Field | Type | Meaning |
|---|---|---|
| `id` | string, non-empty | Fork id; a dial-in's `X-Fork-Id` and fork-id claim must equal it. |
| `type` | string | Kind of target (for example `recorder`). |
| `streams` | `"dual"` or `"mono"` | Layout allowed for this fork. |
| `expected_source` | string | IP address or IPv4/IPv6 CIDR the dial-in INVITE must come from. |

All four fields are required, and any other `streams` value invalidates the whole header. An
invalid header is treated as an empty list.

## Fork token

`X-Fork-Auth` carries a compact JWS signed with HS256 by whatever issues fork authorisations;
the engine verifies it with `FORK_TOKEN_KEY`.

| Claim | Meaning |
|---|---|
| anchor id | Anchor id of the call. Claim name: `FORK_TOKEN_CLAIM_ANCHOR`, default `anchor_id`. |
| fork id | Fork id. Claim name: `FORK_TOKEN_CLAIM_FORK`, default `fork_id`. |
| `scope` | Must be `recvonly`; anything else is refused (488 `not_recvonly`). |
| `tenant` | Tenant, a string (carried into the fork leg's events). |
| `jti` | Unique token id; a token is accepted once (replays are refused). |
| `iat` | Issued at, seconds since the epoch (at most 5 s in the future). |
| `exp` | Expiry, seconds since the epoch, at most `iat + 60`. |

Rules:

* Only `alg: HS256` is accepted (never `none`). The signature is compared in constant time.
* `FORK_TOKEN_KEY` must be at least 32 bytes; a shorter non-empty key stops the engine at start.
  Empty or unset means no token is accepted (503 `not_configured`). Generate one with
  `openssl rand -hex 32`, and give the issuer the same value.
* The two id claim names must differ and must not be one of the reserved claims `exp`, `iat`,
  `jti`, `scope`, `tenant`, `alg`, `typ`; a bad value stops the engine at start.
* Tokens over 4096 bytes are refused before decoding. The token is never logged.

## Fork dial-in checks

A fork target attaches by sending an INVITE with the fork-auth header and a `recvonly` offer to
the engine. The checks run in this order and the first failure answers the INVITE, emits
`voice.fork.denied` and increments `fork_denied_total` with the label shown:

| # | Check | SIP status | `reason` label |
|---|---|---|---|
| 0 | fork front door has a key (`FORK_TOKEN_KEY` set) | 503 | `fork_denied_total{reason="not_configured"}` |
| 1 | token signature, algorithm, `exp`, lifetime, well-formed | 401 | `fork_denied_total{reason="bad_token"}` |
| 2 | `scope` is `recvonly`, and every offered audio m-line is `recvonly` (enough of them for the layout) | 488 | `fork_denied_total{reason="not_recvonly"}` |
| 3 | the anchor-id header equals the anchor-id claim, and that call is anchored and live here | 404 | `fork_denied_total{reason="unknown_anchor"}` |
| 4 | the fork-id header equals the fork-id claim, and the id is in the call's X-Fork-Allow | 403 | `fork_denied_total{reason="fork_not_allowed"}` |
| 5 | source address matches that entry's `expected_source` | 403 | `fork_denied_total{reason="wrong_source"}` |
| 6 | at most 5 attaches per anchored call per minute | 429 | `fork_denied_total{reason="rate_limited"}` |
| 7 | `jti` not seen before | 401 | `fork_denied_total{reason="replayed"}` |
| - | the engine is shutting down | 503 | `fork_denied_total{reason="draining"}` |

If the engine fails to answer an accepted dial-in the status is 500 and the event reason is
`accept_failed`. An accepted dial-in is answered `sendonly` on each audio m-line: a dual fork has
two m-lines (labels `caller`, then `handler`), a mono fork one (`mixed`). The fork ends on the
target's BYE, when the anchored call ends, or when the engine detaches it.

Related metrics: `fork_attached_total`, `fork_detached_total`, `fork_frames_out_total`,
`fork_frames_dropped_total`, `anchor_fork_allow_invalid_total`. Events: `voice.anchor.started`,
`voice.anchor.ended`, `voice.anchor.failed`, `voice.anchor.handler_changed`,
`voice.anchor.fork_allow_invalid`, `voice.fork.attached`, `voice.fork.denied`,
`voice.fork.failed`, `voice.fork.detached`.

## WebSocket forks (Calls API)

A fork can also be started over REST (`POST /v1/calls/{callId}/forks`, see the OpenAPI document)
and pushed to a WebSocket (wire format in `media-stream.asyncapi.yaml`, channel `fork`). The
target URL must pass `FORK_URL_ALLOWLIST`, a comma-separated list of hostnames, IP addresses and
CIDRs:

* an IP-literal host must match a listed IP or CIDR;
* a hostname must itself be listed (exact, case-insensitive) and every address it resolves to
  must match a listed IP or CIDR; the engine connects only to the addresses it checked;
* ports are not restricted;
* an empty or unset list refuses every WebSocket fork (403).

A REST fork is refused 429 `too_many_forks` when the call already has 4 live forks of any kind (SIP
or WebSocket). SIP dial-in forks are not capped by this limit (only by `X-Fork-Allow` and the rate limit).

Warning: a broad CIDR (for example `10.0.0.0/8` or `0.0.0.0/0`) also admits any loopback, link-local or
cloud metadata address it covers (`127.0.0.1`, `169.254.169.254`); list the narrowest ranges you need.

## Environment variables

| Variable | Meaning |
|---|---|
| `ANCHOR_NEXT_HOP_URI` | Turns anchoring on; where leg C is sent. |
| `ANCHOR_TRUSTED_SOURCES` | Addresses or CIDRs allowed to send anchored INVITEs; empty refuses all. |
| `UNTRUSTED_STRIP_PREFIXES` | Header prefixes stripped from untrusted hosted INVITEs. |
| `SIP_HDR_*` | The ten header names above. |
| `FORK_TOKEN_KEY` | HS256 key (at least 32 bytes). |
| `FORK_TOKEN_CLAIM_ANCHOR`, `FORK_TOKEN_CLAIM_FORK` | Claim names (defaults `anchor_id`, `fork_id`). |
| `FORK_URL_ALLOWLIST` | Where WebSocket forks may connect. |
