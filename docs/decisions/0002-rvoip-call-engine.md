# 0002: rvoip as the engine core, co-located in one `call-engine` service

> Note: the service described here is now named `media-engine` (formerly `call-engine`); the text below keeps the old name as part of the record.

Status: accepted (Task 1 of the rvoip call-engine plan). Supersedes the four-service layout and the "no `ring`" / FIPS constraints in AGENTS.md; those are updated by later tasks.

## Decision

- rvoip-sip 0.5.1 (crates.io, exact pin, `default-features = false`) is the SIP + media core.
- SIP and media run co-located in one service, `services/call-engine`, using `MediaMode::Enabled` (rvoip owns the RTP sockets, ports `RTP_PORT_MIN..RTP_PORT_MAX`, default 20000-20999).
- FIPS is deferred. `ring` is allowed in `deny.toml` (with a comment); `openssl-sys` stays banned. `CDLA-Permissive-2.0` (webpki-roots) is added to the license allowlist.
- Existing crates/services are untouched in this task; later tasks remove them.

## Measured audio tap (SessionHandle::audio -> AudioStream::split)

Test: `SIPP=1 cargo test -p call-engine --test audio_tap -- --ignored --nocapture` (SIPp 3.7.7 container, `tests/sipp/uac_dtmf.xml`, PCMU tone pcap, loopback, debug build, engine echoes every frame back).

| Metric | Value |
|---|---|
| Sample rate / channels | 8000 Hz / mono (PCM i16) |
| Frame size | 160 samples (20 ms), 248 of 248 frames |
| Frames received (5 s tone) | 250 (second run; first run 248) |
| Inter-arrival p50 | 19.99 ms |
| Inter-arrival p99 | 20.79 ms (first run 22.47) |
| Inter-arrival max | 22.13 ms (first run 22.79) |
| First frame after `accept()` returned | 0.1 to 16.3 ms across runs (RTP can arrive before accept returns) |
| Reverse path (engine to SIPp) | 250 frames accepted by `audio_tx`, 250 `submitted_frames` by the media pump, rvoip RTP `packets_sent` = 250 (`packets_received` = 250, loss 0). Arrival at SIPp is NOT captured (no tcpdump/RTCP available; loopback UDP); inferred from the transport send counter |
| SIPp exit | 0 (engine BYE on DTMF `#`) |
| Allocations per frame | `AudioFrame.samples` is a `Vec<i16>`, so at least one heap allocation per frame in each direction (not instrumented) |

Gate (8 kHz, p99 < 60 ms, >= 200 frames echoed and submitted to RTP): passed. Session-Expires default is 1200 s (Min-SE 90) and is what the test exercises.

## Dependency count and TLS path

- `cargo tree -p call-engine -e normal | sort -u | wc -l` = 759 lines.
- `ring` 0.17.14 enters via `rcgen` (rvoip-rtp-core, DTLS/SRTP) plus rustls/jsonwebtoken paths in rvoip-sip-transport / auth-core. It cannot be removed without upstream feature gating.

## Allocator

rvoip-infra-common installs mimalloc as the global allocator unless `no-global-allocator` is on. It is reachable through rvoip-sip's `perf-system-allocator` feature (which only forwards that flag), so the workspace dependency enables it and the process uses the system allocator. mimalloc is still compiled but not installed. Revisit if profiling shows the system allocator hurts the media path.

## Upstream PR list (from the spikes)

1. Feature-gate the srtp/dtls/security crypto crates (drops `rcgen`/`ring` for plain RTP).
2. aws-lc-rs rustls provider option (path to FIPS).
3. Per-call SDP hook for `SignalingOnly` mode.
4. Configurable telephone-event payload type.
5. Pre-bound SIP socket injection.
6. Make `no-global-allocator` the default (or a first-class feature, not `perf-*`).
7. UAS Session-Expires default / refresher behaviour.
8. Expose Call-ID, source address and raw headers on `IncomingCall` directly.
9. Configurable event channel capacity.
10. (Observation, not a blocker) UAS 200 OK to the initial INVITE was retransmitted ~500 ms later even though SIPp's ACK arrived within 1 ms (seen in `sipp_hold_resume`); the call proceeds, so the first ACK appears to be ignored while the dialog is still completing. SIPp suites (`services/call-engine/tests/sipp.rs`) all pass, including hold (200 keeps the real `m=audio` port) and session timer (200 carries `Session-Expires: 90;refresher=uac`); no test needed `#[ignore = "upstream"]`.
11. Re-arm the active-call media watchdog after re-INVITE/UPDATE. `active_call_*_timeout_secs` is scheduled once, when
    the UAS dialog is confirmed (ACK, `session_event_handler.rs` ~6931), and the task exits when the session's
    `entered_state_at` changes (`unified.rs` ~13193). The executor resets `entered_state_at` on every transition,
    including Active->Active (`state_machine/executor.rs` ~3626; `default.yaml` Active+ReinviteReceived->Active,
    Active+UpdateReceived->Active), so ANY re-INVITE or UPDATE, including a plain RFC 4028 session refresh, disarms it
    for the rest of the call; with an SBC refreshing the session, a dead-media call would live forever. Confirmed by
    SIPp `sipp_rtp_stops_after_update_refresh_engine_sends_bye` (rvoip's watchdog did not fire). rvoip's check also
    detects idleness only after T..2T (it samples every T). Second defect: the watchdog ignores a PEER hold; in
    `sipp_peer_hold_longer_than_rtp_timeout_...` (re-INVITE `a=inactive` 0.5 s after ACK) rvoip's no-media watchdog
    still fired at 3 s and sent BYE to the held call (`SessionHandle::is_on_hold()` is also LOCAL hold only). The engine
    therefore keeps rvoip's watchdogs off and enforces `RTP_TIMEOUT_SECS` itself (below). Ask upstream: re-arm on
    re-INVITE/UPDATE and pause while the remote direction is sendonly/inactive.
12. Per-session event delivery without the global broadcast: `SessionHandle::events()` and `events_for_session()` are
    client-side filters over one bus subscription each, so N calls cost N deliveries per event and a lagging subscriber
    loses events. The engine works around it (see below); an upstream per-session channel would remove the workaround.
    The peer-hold flag of the RTP watchdog also rides on this router (`RemoteCallOnHold`/`RemoteCallResumed`): a lost
    `Resumed` leaves the flag set, which fails safe (the call is not timed out); a lost `OnHold` would time out a
    held call after `RTP_TIMEOUT_SECS`.
13. Configurable media-watchdog teardown reason / a typed `Event::CallEnded` cause: the engine recognises an RTP timeout
    by the watchdog's reason text (`"Active call released after ..."`), which would break silently if the wording changes
    (moot while the engine keeps rvoip's watchdog off, item 11).

## Final review fixes (2026-11-30)

- **Addresses.** rvoip uses `Config::local_ip` as the RTP bind address (`NegotiatedConfig.local_addr`), so the advertised
  IP cannot go there (EC2 Elastic IP, docker bridge, k8s: EADDRNOTAVAIL). `local_ip` is now `MEDIA_BIND_IP` (default the
  `SIP_BIND` IP), and `SIP_ADVERTISE_IP` goes to `sip_advertised_addr` and `media_public_addr = <ip>:0` (port 0 keeps the
  per-call RTP port: rvoip test `public_rtp_addr_with_zero_port_keeps_local_port`, and the hold SIPp test sees the same
  real port in all three 200s). Unit tests: `voip::tests` (config mapping, `Config::validate`).
- **RTP timeout.** Enforced by the engine only (`engine::MediaWatch`); rvoip's `active_call_*_timeout_secs` stay 0
  because of upstream item 11 (disarmed by any re-INVITE/UPDATE, and it hangs up peer-held calls). Per call the engine
  polls `SessionHandle::media_quality().packets_received` every 2 s (a third of T for short timeouts), skips while held
  (peer `RemoteCallOnHold`..`RemoteCallResumed` via the router flag, OR local `is_on_hold()`), and after T without new
  RTP takes the call's slot (single teardown owner, like every other end path), reports `EndReason::Timeout`, closes the
  bridge and sends BYE (`rtp_timeouts_total`, `rtp_timeouts_engine_total`). A peer offering recvonly is not a hold in
  rvoip. SIPp (`RTP_TIMEOUT_SECS=3`): no RTP at all -> BYE 4.1 s after answer; RTP 2.5 s + UPDATE refresh at 1 s ->
  BYE 6.1 s; peer hold `a=inactive` for 5 s -> no BYE during the hold, BYE 9.1 s after answer (resume at 6.5 s, no RTP).
  The reason-text mapping of rvoip's watchdog end (`voip::is_rtp_timeout`) is kept in case it is ever enabled.
- **Events.** The engine now holds two bus subscriptions in total: the control stream (INVITEs) and one router that
  forwards CANCEL and DTMF by session id (a CANCEL that overtakes the registration is remembered, bounded). The end of a
  call comes from `SessionHandle::wait_for_end` (the exact lifecycle watcher), which cannot be lost to bus lag. DTMF can
  still be lost if the router lags (rvoip logs "Broadcast subscriber lagged").
- **SIP behaviours checked with SIPp** (`services/call-engine/tests/sipp.rs`, all pass, none needed `#[ignore = "upstream"]`):
  late offer (INVITE without SDP: rvoip puts the offer in the 200, real RTP port, and takes the answer from the ACK; the
  call completes); session refresh by UPDATE without SDP (200 with `Session-Expires: 90;refresher=uac`); INVITE with
  `Session-Expires: 60` below Min-SE 90 gets `422 Session Interval Too Small` with `Min-SE: 90` and never reaches the app.
- **telephone-event PT.** Still hard-coded to 101 (upstream item 4); the runbook requires the SBC to normalise it.
