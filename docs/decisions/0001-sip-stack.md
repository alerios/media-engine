# 0001: SIP stack for the UAS adapter (light EN0 bake-off)

Status: superseded by [0002](0002-rvoip-call-engine.md) (rvoip replaced rsipstack and the four-service layout; this record is kept for history).

## Context

The engine needs a SIP UAS (INVITE/ACK/BYE/CANCEL/OPTIONS over UDP 5060) behind the
`SipUa` trait (`crates/engine-sip/src/ua.rs`). Two candidates were spiked as throwaway
UAS programs in a scratch cargo project outside the repo (so the loser never entered
`Cargo.lock`) and exercised with the three SIPp scenarios in `tests/sipp/`:
`options.xml`, `uac_cancel.xml`, `uac_basic.xml` (INVITE with PCMU + telephone-event 101,
200 with SDP, ACK, 5 s pause, BYE, 200). Both versions exist on crates.io exactly as named
in the plan (rsipstack 0.8.9, rvoip-sip-dialog 0.5.1). Rule from the plan: pick the stack
that passes all three scenarios with no banned crate (`openssl-sys`, `ring`), ties broken
toward the smaller dependency tree. The rvoip spike was stopped after hours, well inside the one-day box; the spike code was deleted per the brief (it lived outside the repo).

## Results

| | rsipstack 0.8.9 | rvoip-sip-dialog 0.5.1 |
|---|---|---|
| SIPp `options.xml` | PASS | PASS (auto OPTIONS) |
| SIPp `uac_cancel.xml` | PASS | PASS |
| SIPp `uac_basic.xml` | PASS | FAIL within the time box (see below) |
| `cargo tree -i ring` | default features: `ring 0.17.14` via `rustls` + `tokio-rustls` (feature `rustls-ring`, on by default). **With `default-features = false, features = ["platform-tokio","std"]`: not in the graph** (`cargo tree -i ring --target all` prints "nothing to print") | `ring 0.17.14` via `rustls` (hard-coded `features = ["ring"]`) and `rustls-webpki`, pulled by `rvoip-sip-transport`. **Cannot be turned off**: `rvoip-sip-dialog` depends on `rvoip-sip-transport` with default features (`tls`, `wss`, ...) and exposes no feature to disable them |
| `cargo tree -i openssl-sys` | not in the graph | not in the graph |
| License | MIT | MIT |
| Dependency tree (spike, incl. tokio/anyhow/tracing) | 114 lines, 68 unique crates (default features: 300 lines) | 440 lines, 234 unique crates (needs `rvoip-infra-common` too) |
| Dependency tree (in this workspace) | `cargo tree -p engine-sip -e normal`: 152 lines, 90 unique crates (includes engine-media) | n/a |
| Maintenance | 192 releases; latest 0.8.9 on 2026-11-29; 105k downloads (49k recent); created 2025-01 | 21 releases; latest 0.5.1 on 2026-11-26; 2.7k downloads; created 2026-06; "beta scope" README |

### rsipstack

Full stack in one crate: transport, RFC 3261 transactions (retransmissions, CANCEL
matching, ACK absorption done by the endpoint) and a dialog layer. A UAS is a loop over
`endpoint.incoming_transactions()`: new INVITEs go to `DialogLayer::get_or_create_server_invite`
+ `dialog.handle(tx)` (sends 100, handles CANCEL with 487, waits for ACK), in-dialog requests go to
`match_dialog(tx).handle(tx)`, everything else is answered directly. Dialog changes arrive on a
`DialogState` channel. Gotchas found: UDP connections do not expose the peer address (parse the
top Via instead); `ServerInviteDialog` is deprecated in favour of `InviteDialog`;
in-dialog UPDATE/re-INVITE/INFO/OPTIONS surface as `DialogState::*` carrying a
`TransactionHandle` that the application must answer (the adapter answers 200, echoing its
answer SDP for re-INVITE; session timers are therefore accepted and never refreshed);
the incoming-transaction and dialog-state channels are unbounded inside the library, so
the adapter bounds only its own `SipEvent` queue (256, sheds load with 503).

### rvoip-sip-dialog

Layered design meant to sit under `rvoip-session-core`. Incoming calls are not returned to
the caller: they are published on a `GlobalEventCoordinator` (`rvoip-infra-common`) and the
dialog layer answers **503** unless an *authoritative* handler is registered for
`dialog_to_session` (a plain `subscribe` is not enough; found by trial). Responding goes through
session-id keyed calls (`send_response_for_session`) that need a session-to-dialog mapping
normally filled by the session layer; after three bounded attempts the 200 for the INVITE
failed with a `protocol` error, so `uac_basic` did not pass. CANCEL and OPTIONS did pass.
What was established for rvoip: it builds; OPTIONS and CANCEL pass with an authoritative
`dialog_to_session` handler registered; the INVITE 200 via `send_response_for_session` errored
after three attempts. What was NOT established: whether `uac_basic` can pass with more effort
(for example by also registering a session mapping or driving `handle_invite`/`accept_call`
directly); the failure is therefore "not achieved in the time box", not "impossible". The
decision does not rest on it: the unconditional `ring` dependency below is disqualifying alone.

## How the `SipUa` trait maps

| Trait | rsipstack | rvoip-sip-dialog |
|---|---|---|
| `next_event` | bounded `mpsc` fed from the dispatcher (`Invite`) and the `DialogState` loop (`Confirmed` -> `Ack`, `Terminated(UacBye/Timeout)` -> `Bye`, `Terminated(UacCancel)` -> `Cancel`) | would map from `DialogToSessionEvent::{IncomingCall, CallEstablished, ByeReceived, CallCancelled}` |
| `trying` | the INVITE server loop sends 100 on receipt; the call confirms the call exists | `send_trying_response` |
| `answer` | `InviteDialog::accept(Content-Type, body)`, Contact from the endpoint address, To tag fixed at dialog creation | `accept_call` / `send_response_for_session` |
| `reject` | `InviteDialog::reject(code)` | `reject_call` |
| `bye` | `InviteDialog::bye()` | `terminate_call` |

## Decision

rsipstack 0.8.9 with `default-features = false, features = ["platform-tokio", "std"]`:
it is the only candidate that passes all three scenarios **and** has no banned crate.
rvoip-sip-dialog fails the crypto rule outright (unconditional `ring`) and `uac_basic`
within the time box, so the tie-break on tree size (68 vs 234 unique crates) was not
even needed; it points the same way. The losing spike was outside the repo and is deleted.

Notes for later:
- SIP TLS (EN5) must enable `rustls-aws-lc-rs`, never `rustls-ring`; `deny.toml` keeps
  `ring` banned so a regression fails `cargo deny check`.
- `deny.toml` needed no change (rsipstack and its tree are MIT/Apache-2.0 family).
- Revisit if rsipstack's unbounded internal queues matter under load (EN6).

## Adapter behaviour (verified by `crates/engine-sip/tests/ua_sipp.rs`)

OPTIONS gets 200; CANCEL on a pending INVITE gets 200 + 487 then `SipEvent::Cancel`;
INVITE retransmissions (same branch) are absorbed by the transaction layer, a same Call-ID
with a new branch gets 482; BYE for an unknown call gets 481; garbage datagrams do not
stop the UA (a following OPTIONS is answered); the call table returns to zero after
BYE, CANCEL, reject and UAS-initiated BYE (`RsipUa::active_calls()` is the final-state
counter). An INVITE nobody answers or rejects within `unanswered_ttl` (default 30 s) is
rejected with 480 and dropped without an event; INVITEs without an SDP offer get 488;
malformed INVITEs get 400; a full event queue gives 503. `advertise_ip` overrides the
Contact address (default: the stack's first local address for the bound socket). Full SIP messages are never logged at info; auth headers are not copied into
`IncomingCall::headers`.
