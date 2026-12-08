#!/usr/bin/env python3
"""Outbound load driver: keeps C outbound calls up through the engine's Calls API at no more than R calls/s.

    CALLS_API_TOKEN=... python3 -I tests/load/outbound_driver.py --targets targets.txt --calls 500 --rate 35 \
        --duration 600 --out step-1/outbound.jsonl [--api http://127.0.0.1:9080] [--app outbound]

--targets: text file, one called party per line: `<scenario> <sip-uri>` (scenario = person, voicemail,
voicemail-after-ringtone or screener; `#` comments allowed). Calls rotate through the lines in order, so the file decides
both the clip mix and the spread over the called-party (UAS) hosts; repeat a line to weight it. tests/load/outbound_uas.sh
writes such a file.
The bearer token is read from the environment variable named by --token-env (default CALLS_API_TOKEN), is sent only in
the Authorization header and is never printed or logged; error messages carry no headers.
Loop: every ~50 ms top up to C calls in flight while a token bucket allows (refilled by the elapsed time at R per second,
holding at most one loop's worth plus one, so R is reached at any rate); `GET /v1/calls` once a second tells which of our
calls ended (state completed/failed, or gone). POSTs are sequential, so the practical ceiling is about 1 / POST latency
calls/s (a few hundred per second against a local engine); the summary's `achieved_cps` (accepted calls over the launch
window) shows what was reached. A 429 (engine limits) is recorded as refused and
backs the driver off for a second. It stops launching after --duration seconds or --total calls, then waits up to
--drain-secs for the rest. --out (truncated at start) gets one JSON line per attempt {callId, scenario, to, accepted, status, t}: collect.py reads
it (step-<N>/outbound.jsonl) to tie voice-app call logs (engineCallId == callId) to their scenario. A summary JSON goes to
stdout. Exit 0 when at least one call was accepted and none got an unexpected status (401/403/404/5xx), 1 otherwise.
Redirects are not followed (a 3xx is an unexpected status), so the token never goes to another host.
Standard library only.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request

ACTIVE_STATES = {"dialing", "ringing", "answered"}
SCENARIOS = ("person", "voicemail", "voicemail-after-ringtone", "screener")


def read_targets(path):
    """`<scenario> <uri>` lines -> [(scenario, uri)]. Raises ValueError on a bad line or an empty file."""
    out = []
    with open(path) as f:
        for n, raw in enumerate(f, 1):
            line = raw.split("#", 1)[0].strip()
            if not line:
                continue
            parts = line.split()
            if len(parts) != 2 or parts[0] not in SCENARIOS or not parts[1].startswith("sip:"):
                raise ValueError(f"{path}:{n}: expected '<{'|'.join(SCENARIOS)}> sip:<uri>'")
            out.append((parts[0], parts[1]))
    if not out:
        raise ValueError(f"{path}: no targets")
    return out


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """urllib copies request headers (Authorization too) onto a redirect, even to another host: never follow one."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Api:
    def __init__(self, base, token, timeout=10.0):
        self.base, self._token, self.timeout = base.rstrip("/"), token, timeout
        self._opener = urllib.request.build_opener(_NoRedirect)

    def call(self, method, path, body=None):
        """-> (status, parsed JSON or None). Network errors -> (0, None). The token never leaves this method."""
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, method=method,
                                     headers={"Authorization": f"Bearer {self._token}", "Content-Type": "application/json"})
        try:
            with self._opener.open(req, timeout=self.timeout) as r:
                status, raw = r.status, r.read()
        except urllib.error.HTTPError as e:
            with e:
                status, raw = e.code, e.read()
        except (urllib.error.URLError, OSError, ValueError):
            return 0, None
        try:
            return status, json.loads(raw) if raw else None
        except ValueError:
            return status, None


def run(api, targets, calls, rate, duration, total, from_user, app, timeout_secs, out, drain_secs=60.0,
        clock=time.monotonic, sleep=time.sleep, poll_s=1.0, tick_s=0.05):
    """Run the driver; returns the summary dict. `out` is a writable text file object (or None)."""
    start = clock()
    tokens, last_refill = 1.0, start
    inflight = {}          # callId -> (scenario, launch time)
    stats = {"attempts": 0, "accepted": 0, "refused_429": 0, "errors": 0, "ended": 0, "failed": 0, "peak_inflight": 0,
             "by_scenario": {}, "by_status": {}}
    next_poll, backoff_until, i = start, start, 0
    launching, launch_end = True, None

    def refresh():
        status, body = api.call("GET", "/v1/calls")
        if status != 200 or not isinstance(body, list):
            return
        state = {c.get("callId"): c.get("state") for c in body if isinstance(c, dict)}
        for cid in list(inflight):
            st = state.get(cid)
            if st is None and clock() - inflight[cid][1] < 2.0:   # just placed: may not be listed yet
                continue
            if st is None or st not in ACTIVE_STATES:
                del inflight[cid]
                stats["ended"] += 1
                if st == "failed":
                    stats["failed"] += 1

    while True:
        now = clock()
        if launching and (now - start >= duration or (total is not None and stats["accepted"] >= total)):
            launching, launch_end = False, now
        if not launching and (not inflight or now - start >= duration + drain_secs):
            break
        dt = now - last_refill
        tokens = min(1.0 + rate * max(tick_s, dt), tokens + dt * rate)   # never drops what one loop period earned
        last_refill = now
        if now >= next_poll:
            refresh()
            next_poll = now + poll_s
        while launching and len(inflight) < calls and tokens >= 1.0 and now >= backoff_until:
            if total is not None and stats["accepted"] >= total:
                break
            scenario, uri = targets[i % len(targets)]
            i += 1
            body = {"to": uri, "app": app, "timeoutSecs": timeout_secs}
            if from_user:
                body["from"] = from_user
            status, resp = api.call("POST", "/v1/calls", body)
            tokens -= 1.0
            stats["attempts"] += 1
            stats["by_status"][str(status)] = stats["by_status"].get(str(status), 0) + 1
            rec = {"callId": None, "scenario": scenario, "to": uri, "accepted": False, "status": status, "t": round(clock() - start, 3)}
            if status == 201 and isinstance(resp, dict) and resp.get("callId"):
                rec.update(callId=resp["callId"], accepted=True)
                inflight[resp["callId"]] = (scenario, clock())
                stats["accepted"] += 1
                stats["by_scenario"][scenario] = stats["by_scenario"].get(scenario, 0) + 1
                stats["peak_inflight"] = max(stats["peak_inflight"], len(inflight))
            elif status == 429:
                stats["refused_429"] += 1
                backoff_until = clock() + 1.0
            else:
                stats["errors"] += 1
                backoff_until = clock() + 1.0
            if out:
                out.write(json.dumps(rec) + "\n")
                out.flush()
        sleep(tick_s)
    stats["elapsed_s"] = round(clock() - start, 1)
    window = (launch_end if launch_end is not None else clock()) - start
    stats["achieved_cps"] = round(stats["accepted"] / window, 2) if window > 0 else None
    stats["still_inflight"] = len(inflight)
    return stats


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--targets", required=True, help="file of `<scenario> <sip-uri>` lines")
    ap.add_argument("--calls", "-c", type=int, required=True, help="calls kept up at once (C)")
    ap.add_argument("--rate", "-r", type=float, required=True, help="maximum calls placed per second (R)")
    ap.add_argument("--duration", type=float, default=60.0, help="seconds to keep placing calls (default 60)")
    ap.add_argument("--total", type=int, help="stop after this many accepted calls")
    ap.add_argument("--api", default="http://127.0.0.1:9080", help="Calls API base URL")
    ap.add_argument("--token-env", default="CALLS_API_TOKEN", help="name of the environment variable holding the bearer token")
    ap.add_argument("--app", default="outbound", help="APP_ROUTES key for the calls")
    ap.add_argument("--from", dest="from_user", help="caller id (`from` field)")
    ap.add_argument("--timeout-secs", type=int, default=30, help="engine-side dial timeout per call")
    ap.add_argument("--drain-secs", type=float, default=60.0, help="how long to wait for calls in flight after the last launch")
    ap.add_argument("--out", help="JSONL file, one line per attempt (default: none)")
    args = ap.parse_args(argv)
    if args.calls < 1 or args.rate <= 0 or args.duration <= 0:
        print("--calls, --rate and --duration must be positive", file=sys.stderr)
        return 2
    token = os.environ.get(args.token_env, "")
    if not token:
        print(f"set {args.token_env} (the Calls API bearer token) in the environment", file=sys.stderr)
        return 2
    try:
        targets = read_targets(args.targets)
    except (OSError, ValueError) as e:
        print(f"targets: {e}", file=sys.stderr)
        return 2
    out = open(args.out, "w") if args.out else None
    try:
        stats = run(Api(args.api, token), targets, args.calls, args.rate, args.duration, args.total, args.from_user,
                    args.app, args.timeout_secs, out, args.drain_secs)
    finally:
        if out:
            out.close()
    print(json.dumps(stats, indent=2))
    bad = sum(n for s, n in stats["by_status"].items() if s not in ("201", "429"))
    return 0 if stats["accepted"] > 0 and bad == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
