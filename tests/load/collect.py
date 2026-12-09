#!/usr/bin/env python3
"""Turn load-ladder step directories (written by load_ladder.sh) into one row per step, judge each step
against the plan's pass criteria and emit a markdown table and JSON. Standard library only.

    python3 -I tests/load/collect.py [--pass 1|2] [--profile local|aws] [--engine-profile media-engine|four-service] [--engine-cores N] [--app-cores N]
                                     [--decide-p95-ms X] [--first-prompt-p95-ms X] [--no-write] <results_dir>

Exit code 0 when every step passes, 1 when any step fails (or has missing data), 2 on usage errors.
Step directory layout: step-<N>/{meta.json, metrics/<svc>.{before,after}.prom, procs.tsv, pidstat.txt, calls/*.json}.
voice-app may run as W worker processes: then metrics/voice-app.<k>.{before,after}.prom (k = 0..W-1) are summed worker by
worker, and procs.tsv holds one `voice-app<TAB>pid` line per worker (their CPU is summed per pidstat sample).
Several hosts: a step may also hold hosts/<name>/{metrics/, procs.tsv, pidstat.txt} (one directory per box; the files
directly in the step dir count as one more host). Metrics of a service are summed across hosts like workers; the CPU of a
process name seen on several hosts is taken from the host with the highest p95 (names are unique per box in the rig).
Outbound steps: step-<N>/outbound.jsonl (one line per placed call: {"callId", "scenario"}, written by outbound_driver.py)
ties voice-app call logs (their `engineCallId`) to a scenario; logs without a match are `inbound`. Each scenario has an
expected end reason (EXPECTED_REASONS) and must reach MIN_EXPECTED_PCT of its started calls.
meta.json may carry cores (engine box), app_cores (voice-app + Decision Engine box), min_peak_calls (int: fail when the peak of simultaneous calls in the call logs is lower), held_start_s / held_end_s / pidstat_interval_s: the held phase (see held_mean_cpu),
sipp_generators_expected / sipp_generators_reporting (several load generators: a mismatch fails the step) and hook_rc
({hook: exit code} of load_ladder.sh's step hooks: non-zero fails the step).
"""
from __future__ import annotations

import argparse
from datetime import datetime
import json
import math
import os
import re
import sys
from pathlib import Path

# ---- pass criteria: the single place to change them -------------------------------------------------
MIN_EXPECTED_PCT = 99.0        # per scenario: at least this % of its started calls end with the scenario's expected reason
MIN_BOOKED_PCT = MIN_EXPECTED_PCT   # legacy name
MAX_OUTBOUND_ERRORS = 0        # outbound POSTs answered with anything but 201/429 (0 = no answer, 403, 404, 5xx...)
MAX_OUTBOUND_REFUSED_PCT = 1.0 # 429s as % of the step's outbound attempts: above this the driver did not reach its C or R
MAX_SIP_REJECTS = 0            # sip_rejects_total delta must not exceed this (media-engine has no RTP-timeout counter)
MAX_PLAYOUT_DROPPED = 0        # playout_dropped_frames_total delta must not exceed this
DECIDE_P95_LIMIT_MS = {1: 800.0, 2: 1500.0}   # speech end -> decision p95 per pass (Pass 1 mock, Pass 2 real)
APP_CPU_BOX_FRACTION = 0.80    # voice-app + Decision Engine box: p95 of their summed %CPU must stay at or below this fraction of the box
# Profiles select the latency/CPU limits. "local" keeps the single-host ladder's values (decision per --pass, no first-prompt
# limit, no app-box rule). "aws" is the multi-box rig: decision p95 <= 1.5 s, first prompt p95 <= 1 s, app box CPU p95 <= 80%.
# None = not checked. --decide-p95-ms / --first-prompt-p95-ms override a profile.
PROFILES = {
# "explicit_cores": the engine box's cores must come from meta.json or --engine-cores (no fallback to this machine's count).
    "local": {"decide_p95_ms": None, "first_prompt_p95_ms": None, "app_cpu": False, "inclusive": False, "explicit_cores": False},
    "aws": {"decide_p95_ms": 1500.0, "first_prompt_p95_ms": 1000.0, "app_cpu": True, "inclusive": True, "explicit_cores": True},
}
ENGINE_CPU_BOX_FRACTION = 0.70  # media-engine (media + SIP in one process): p95 of the 1 s pidstat %CPU samples must stay below
                               # this fraction of the box (100 = one core; limit = fraction x 100 x cores, cores from meta.json)
MIN_RTP_IN_PER_CALL = 100.0    # rtp_packets_in_total delta / started calls: >= 100 frames (2 s of caller audio at 20 ms) per call;
                               # catches answered calls whose RTP stopped (the clip is ~11 s, about 330-560 frames/call is normal)
# Engine VAD health: these media-engine counter deltas must be 0 (a metric the engine never registered, e.g. VAD off, is 0).
VAD_ZERO_COUNTERS = (("vad_chunks_skipped", "vad_chunks_skipped_total"),   # backlog passed 1 s: chunks answered 0
                     ("vad_queue_overflow", "vad_queue_overflow_total"),   # app stopped reading VAD events
                     ("vad_errors", "vad_errors_total"))                   # model run failures
EXPECTED_REASON = "booked"     # the inbound scenario (yes-book-it clip)
# Expected end reason per scenario. "inbound" = every call log not tied to an outbound call. Outbound scenarios are the
# called party's clip: person (person.wav + pause + yes-book-it.wav), voicemail, voicemail-after-ringtone, screener.
EXPECTED_REASONS = {"inbound": "booked", "person": "booked", "voicemail": "voicemail_left",
                    "voicemail-after-ringtone": "voicemail_left", "screener": "screened"}


def expected_reasons(overrides=None):
    """EXPECTED_REASONS with per-run overrides applied ({scenario: reason})."""
    return {**EXPECTED_REASONS, **(overrides or {})}


def parse_expect(items):
    """['person=agent_hold', ...] -> {scenario: reason}. ValueError on a malformed item, an unknown scenario or an empty reason."""
    out = {}
    for it in items or ():
        name, sep, reason = it.partition("=")
        name, reason = name.strip(), reason.strip()
        if not sep or not name:
            raise ValueError(f"--expect {it!r}: want SCENARIO=REASON")
        if name not in EXPECTED_REASONS:
            raise ValueError(f"--expect {it!r}: unknown scenario {name!r} (known: {', '.join(EXPECTED_REASONS)})")
        if not reason:
            raise ValueError(f"--expect {it!r}: empty reason")
        out[name] = reason
    return out
# -----------------------------------------------------------------------------------------------------

SERVICES = ("media-engine",)
PROCESSES = ("media-engine", "voice-app", "decision-engine")
# The service was called `call-engine` before the rename. Evidence recorded before it (procs.tsv process names,
# metrics/call-engine.*.prom files, meta.json "engine_profile": "call-engine") must still parse, so the old name is an alias.
LEGACY_NAMES = {"call-engine": "media-engine"}

# Engine process profiles: which processes make up "the engine box" and which service exposes which judged counter.
#   media-engine   the current design, one process (SIP + RTP + bridge + VAD), everything on :9001.
#   four-service  the old design (media-scheduler, media-node, call-api, sip-endpoint, one container each, health ports 9001-9004
#                 in that order; the earlier four-service design, before ADR 0002). Its counters live in two services: sip_rejects_total on
#                 sip-endpoint, rtp_packets_in_total and playout_dropped_frames_total on media-node; it has no engine VAD, so the
#                 VAD counters are absent (= 0). The engine CPU rule applies to the SUM of the four processes per sample, so old
#                 and new steps are judged by the same rule ("% of the box"). Select with --engine-profile or meta.json
#                 "engine_profile".
ENGINE_PROFILES = {
    "media-engine": {"processes": ("media-engine",),
                    "metric_svc": {"sip_rejects": "media-engine", "rtp_in": "media-engine", "playout_dropped": "media-engine", "vad": "media-engine"}},
    "four-service": {"processes": ("media-scheduler", "media-node", "call-api", "sip-endpoint"),
                     "metric_svc": {"sip_rejects": "sip-endpoint", "rtp_in": "media-node", "playout_dropped": "media-node", "vad": "media-node"}},
}
DEFAULT_ENGINE_PROFILE = "media-engine"


def engine_profile_name(name):
    name = LEGACY_NAMES.get(name, name) if name else DEFAULT_ENGINE_PROFILE
    if name not in ENGINE_PROFILES:
        raise ValueError(f"unknown engine profile {name!r} (use {', '.join(sorted(ENGINE_PROFILES))})")
    return name


def percentile(values, q):
    """Linear-interpolation percentile (q in 0..100); None for an empty list."""
    xs = sorted(v for v in values if v is not None)
    if not xs:
        return None
    if len(xs) == 1:
        return float(xs[0])
    pos = (len(xs) - 1) * q / 100.0
    lo = math.floor(pos)
    hi = math.ceil(pos)
    return float(xs[lo] + (xs[hi] - xs[lo]) * (pos - lo))


_LINE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?\s+(\S+)(?:\s+\d+)?$')
_LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"')


def parse_prometheus(text):
    """Prometheus text -> {(name, ((label, value), ...sorted)): float}. Comments and bad lines are skipped."""
    out = {}
    for raw in (text or "").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        m = _LINE.match(line)
        if not m:
            continue
        try:
            value = float(m.group(3))
        except ValueError:
            continue
        labels = tuple(sorted(_LABEL.findall(m.group(2) or "")))
        out[(m.group(1), labels)] = value
    return out


def metric_total(samples, name, **labels):
    """Sum of every series of `name` whose labels include the given ones. None if the metric is absent."""
    want = set(labels.items())
    found = [v for (n, ls), v in (samples or {}).items() if n == name and want <= set(ls)]
    return sum(found) if found else None


def _workers(x):
    """One scrape (dict) or a per-worker list of scrapes -> list of scrapes (None stays None)."""
    if x is None:
        return None
    return [x] if isinstance(x, dict) else list(x)


def _pairs(before, after):
    """Worker-by-worker (before, after) pairs; [] unless both sides hold the same number of workers."""
    b, a = _workers(before), _workers(after)
    return list(zip(b, a)) if b is not None and a is not None and len(b) == len(a) else []


def load_service_samples(metrics_dir, svc, phase):
    """Every scrape of `svc` for `phase` ("before"/"after") as a list of parsed samples: `<svc>.<phase>.prom` (single
    process) or `<svc>.<k>.<phase>.prom` (worker k), ordered by k. [] when there is none (a failed scrape leaves no file)."""
    d = Path(metrics_dir)
    found = []
    legacy = next((old for old, new in LEGACY_NAMES.items() if new == svc), None)
    if legacy and not (d / f"{svc}.{phase}.prom").is_file() and (d / f"{legacy}.{phase}.prom").is_file():
        svc = legacy      # evidence recorded before the rename (call-engine)
    single = d / f"{svc}.{phase}.prom"
    if single.is_file():
        found.append((-1, single))
    pat = re.compile(rf"^{re.escape(svc)}\.(\d+)\.{re.escape(phase)}\.prom$")
    for f in d.iterdir() if d.is_dir() else ():
        m = pat.match(f.name)
        if m:
            found.append((int(m.group(1)), f))
    return [parse_prometheus(_read(f) or "") for _, f in sorted(found)]


def delta(before, after, name, **labels):
    """Counter increase between two scrapes (or, for per-worker lists, the sum of the workers' deltas). None when
    `after` lacks the metric (in every worker); a counter that went down (process restart) counts from zero.
    A metric missing in `before` counts from zero."""
    total = None
    for b_s, a_s in _pairs(before, after):
        a = metric_total(a_s, name, **labels)
        if a is None:
            continue
        b = metric_total(b_s, name, **labels) or 0.0
        total = (total or 0.0) + (a if a < b else a - b)
    return total


def restart_detected(before, after):
    """True when any counter (`*_total`) present in both scrapes went backwards: the process restarted during the
    step, which would also reset (and so mask) the lazily registered counters. With workers: any worker counts."""
    return any(
        n.endswith("_total") and (n, ls) in a_s and a_s[(n, ls)] < v
        for b_s, a_s in _pairs(before, after) if b_s and a_s for (n, ls), v in b_s.items())


def histogram_quantile(samples_before, samples_after, name, q):
    """Upper bucket bound holding the q-quantile (0..1) of the observations between two scrapes of histogram `name`.
    None without observations; inf when it lies beyond the last finite bucket."""
    def buckets(s):
        res = {}
        for (n, ls), v in (s or {}).items():
            if n == name + "_bucket":
                le = dict(ls).get("le")
                if le is not None:
                    res[math.inf if le == "+Inf" else float(le)] = v
        return res
    summed = {}
    for sb, sa in _pairs(samples_before, samples_after):   # per worker, then added up
        b = buckets(sb)
        for le, v in buckets(sa).items():
            summed[le] = summed.get(le, 0.0) + max(v - b.get(le, 0.0), 0.0)
    if not summed:
        return None
    diff = sorted(summed.items())
    total = diff[-1][1]
    if total <= 0:
        return None
    for le, c in diff:
        if c >= q * total:
            return le
    return math.inf


VOICEAPP_CMD = re.compile(r"voice_app\.(?:serve|app)\b")   # fallback match on the command (pidstat -l); not decision-engine's uvicorn


def parse_pidstat(text, pid_names):
    """`pidstat -h -u -r` output -> {name: {"time": [...], "cpu": [%CPU...], "rss_kb": [...]}}, one entry per sample time.
    A pid maps to a name through pid_names; a pid not in it whose command matches voice_app.serve / voice_app.app (needs
    `pidstat -l`) counts as "voice-app". All processes of one name (the voice-app workers) are SUMMED per sample time,
    so cpu 200 means two cores busy. "npids" is how many processes each sample held and "expected_pids" how many there
    should be (pid_names entries of that name, or the most seen): a sample with fewer is incomplete. Other pids are ignored."""
    cols = None
    acc = {}
    for raw in (text or "").splitlines():
        line = raw.strip()
        if line.startswith("#"):
            cols = line.lstrip("#").split()
            continue
        if cols is None or not line:
            continue
        tok = line.split()
        if len(tok) < len(cols) - 1 or not tok[0][:1].isdigit():
            continue
        row = dict(zip(cols, tok))
        name = pid_names.get(row.get("PID"))
        if name is None:
            if not VOICEAPP_CMD.search(" ".join(tok[len(cols) - 1:])):
                continue
            name = "voice-app"
        try:
            cpu, rss = float(row["%CPU"]), float(row["RSS"])
        except (KeyError, ValueError):
            continue
        slot = acc.setdefault(name, {}).setdefault(tok[0], [0.0, 0.0, 0])
        slot[0] += cpu
        slot[1] += rss
        slot[2] += 1
    expected = {}
    for n in pid_names.values():
        expected[n] = expected.get(n, 0) + 1
    out = {}
    for name, by_t in acc.items():
        npids = [v[2] for v in by_t.values()]
        out[name] = {"time": list(by_t), "cpu": [v[0] for v in by_t.values()], "rss_kb": [v[1] for v in by_t.values()],
                     "npids": npids, "expected_pids": max([expected.get(name, 0), *npids])}
    return out


def _sample_seconds(samples, meta):
    """Seconds after pidstat started for every sample. With meta `pidstat_start_epoch` it is the sample's Time column
    (HH:MM:SS, local time) minus that start; otherwise pidstat's first report is taken to come one interval after start."""
    step = meta.get("pidstat_interval_s") or 1
    times = samples.get("time") or []
    epoch = meta.get("pidstat_start_epoch")
    if epoch is not None:
        try:
            t0 = datetime.fromtimestamp(epoch)
            base = t0.hour * 3600 + t0.minute * 60 + t0.second
            out = []
            for t in times:
                h, m, sec = (int(x) for x in t.split(":"))
                out.append((h * 3600 + m * 60 + sec - base) % 86400)
            return out
        except (ValueError, OSError, OverflowError):
            pass
    return [(i + 1) * step for i in range(len(times))]


def incomplete_samples(samples):
    """Indices of samples that saw fewer processes than expected (a worker's pidstat line is missing)."""
    exp = (samples or {}).get("expected_pids") or 0
    return [i for i, n in enumerate((samples or {}).get("npids") or []) if n < exp]


def held_mean_cpu(samples, meta):
    """Mean of the summed %CPU samples of the held phase, ignoring incomplete samples (see incomplete_samples; a missing
    worker line would undercount). Held phase = the samples from `held_start_s` to `held_end_s` seconds after pidstat
    started (load_ladder.sh: ceil(N/rate) s after SIPp starts, i.e. once N calls are up, until the last call is launched,
    3N/rate s). Without those meta keys it is every complete sample of the step. None when nothing is left."""
    cpu = (samples or {}).get("cpu") or []
    bad = set(incomplete_samples(samples))
    lo, hi = meta.get("held_start_s"), meta.get("held_end_s")
    secs = _sample_seconds(samples, meta) if lo is not None and hi is not None else None
    held = [c for i, c in enumerate(cpu) if i not in bad and (secs is None or lo <= secs[i] <= hi)]
    return sum(held) / len(held) if held else None


def call_log_stats(logs):
    """logs: list of parsed call-log dicts -> reason counts, first_prompt_ms list, speech-end->decision list."""
    reasons, first_prompt, decide = {}, [], []
    for log in logs:
        r = log.get("reason")
        reasons[r] = reasons.get(r, 0) + 1
        fp = log.get("first_prompt_ms")
        if isinstance(fp, (int, float)):
            first_prompt.append(float(fp))
        for turn in log.get("turns") or []:
            if turn.get("source", "voice") not in ("voice", "error"):
                continue                       # silence / dtmf / noInput turns made no decide request (their 0 ms is no sample)
            t = (turn.get("timing") or {}).get("speechEndToDecisionMs")
            if isinstance(t, (int, float)):
                decide.append(float(t))
    return reasons, first_prompt, decide


def peak_concurrent(logs):
    """Peak number of simultaneous calls from the call logs' startedAt / endedAt (epoch seconds). A call without
    endedAt counts as open until the last timestamp seen. None when no log has a startedAt."""
    ev, last = [], None
    for log in logs:
        a, b = log.get("startedAt"), log.get("endedAt")
        if not isinstance(a, (int, float)):
            continue
        last = max(x for x in (last, a, b if isinstance(b, (int, float)) else None) if x is not None)
        ev.append((float(a), float(b) if isinstance(b, (int, float)) else None))
    if not ev:
        return None
    points = []
    for a, b in ev:
        points.append((a, 1))
        points.append((last if b is None else b, -1))
    cur = peak = 0
    for _, d in sorted(points, key=lambda x: (x[0], x[1])):   # an end at the same instant as a start frees first
        cur += d
        peak = max(peak, cur)
    return peak


def resolve_limits(pass_no=1, profile="local", decide_p95_ms=None, first_prompt_p95_ms=None):
    """Latency/CPU limits for one run: the profile's values, the local profile taking the decision limit from the pass.
    Explicit values override. Keys: decide_p95_ms, first_prompt_p95_ms (None = not checked), app_cpu (bool), inclusive
    (a p95 exactly at the limit passes)."""
    lim = dict(PROFILES[profile])
    if lim["decide_p95_ms"] is None:
        lim["decide_p95_ms"] = DECIDE_P95_LIMIT_MS[pass_no]
    if decide_p95_ms is not None:
        lim["decide_p95_ms"] = decide_p95_ms
    if first_prompt_p95_ms is not None:
        lim["first_prompt_p95_ms"] = first_prompt_p95_ms
    return lim


def engine_cpu_limit(cores):
    """media-engine p95 CPU limit in pidstat %CPU (100 = one core): ENGINE_CPU_BOX_FRACTION of the whole box."""
    return ENGINE_CPU_BOX_FRACTION * 100.0 * cores


def app_cpu_limit(cores):
    """App box (voice-app + Decision Engine) p95 CPU limit in pidstat %CPU: APP_CPU_BOX_FRACTION of the whole box."""
    return APP_CPU_BOX_FRACTION * 100.0 * cores


def _over(value, limit, inclusive):
    return value > limit if inclusive else value >= limit


def judge(row, pass_no=1, limits=None):
    """Return (ok, [failure reasons]). Missing data fails closed: a criterion we cannot measure is not met."""
    lim = limits or resolve_limits(pass_no)
    fails = []
    if row.get("restarted"):
        fails.append("restart detected during the step: " + ", ".join(row["restarted"]))
    exp_g, got_g = row.get("sipp_generators_expected"), row.get("sipp_generators_reporting")
    if exp_g is not None and got_g != exp_g:
        fails.append(f"load generators: {got_g} of {exp_g} reported their calls (see sipp.<i>.log)")
    for hook, rc in sorted((row.get("hook_rc") or {}).items()):
        if rc:
            fails.append(f"step hook {hook} exited {rc}")
    ob = row.get("outbound_attempts") or 0
    oerr, oref = row.get("outbound_errors") or 0, row.get("outbound_refused") or 0
    if oerr > MAX_OUTBOUND_ERRORS:
        fails.append(f"outbound POST errors {oerr} (non-201/429 answers) > {MAX_OUTBOUND_ERRORS}")
    if ob and 100.0 * oref / ob > MAX_OUTBOUND_REFUSED_PCT:
        fails.append(f"outbound 429 refused {oref}/{ob} ({100.0 * oref / ob:.1f}%) > {MAX_OUTBOUND_REFUSED_PCT:g}%")
    scenarios = row.get("scenarios")
    if scenarios is None:                      # legacy row: inbound only
        scenarios = {"inbound": {"expected_reason": EXPECTED_REASON, "pct": row.get("booked_pct")}}
    for name, sc in sorted(scenarios.items()):
        pct, want = sc.get("pct"), sc.get("expected_reason") or EXPECTED_REASONS.get(name, EXPECTED_REASON)
        label = want if name == "inbound" else f"{name} {want}"
        if pct is None:
            fails.append(f"{label}%: no data")
        elif pct > 100.0:
            fails.append(f"{label} {pct:.1f}% > 100% (data error: more call logs than calls started)")
        elif pct < MIN_EXPECTED_PCT:
            fails.append(f"{label} {pct:.1f}% < {MIN_EXPECTED_PCT:g}%")
    rj = row.get("sip_rejects")
    if rj is None:
        fails.append("sip_rejects_total: no data")
    elif rj > MAX_SIP_REJECTS:
        fails.append(f"sip_rejects_total +{rj:g} > {MAX_SIP_REJECTS}")
    pd = row.get("playout_dropped")
    if pd is None:
        fails.append("playout_dropped_frames_total: no data")
    elif pd > MAX_PLAYOUT_DROPPED:
        fails.append(f"playout_dropped_frames_total +{pd:g}")
    rin = row.get("rtp_in_per_call")
    if rin is None:
        fails.append("rtp_packets_in per call: no data")
    elif rin < MIN_RTP_IN_PER_CALL:
        fails.append(f"rtp_packets_in {rin:.0f} per call < {MIN_RTP_IN_PER_CALL:g}")
    for key, metric in VAD_ZERO_COUNTERS:
        v = row.get(key, 0)
        if v is None:
            fails.append(f"{metric}: no data")
        elif v > 0:
            fails.append(f"{metric} +{v:g}")
    mpc = row.get("min_peak_calls")
    if isinstance(mpc, int) and not isinstance(mpc, bool):
        pk = row.get("peak_calls")
        if pk is None:
            fails.append(f"peak concurrent calls: no data (need >= {mpc})")
        elif pk < mpc:
            fails.append(f"peak concurrent calls {pk} < {mpc} (the step never held the target load)")
    inc = lim.get("inclusive", False)
    limit = lim["decide_p95_ms"]
    d95 = row.get("decide_p95_ms")
    if d95 is None:
        fails.append("speech end->decision p95: no data")
    elif _over(d95, limit, inc):
        fails.append(f"decision p95 {d95:.0f} ms {'>' if inc else '>='} {limit:g} ms")
    fp_limit = lim.get("first_prompt_p95_ms")
    if fp_limit is not None:
        # Judged on inbound calls only: an outbound call's first prompt waits for the callee's greeting by design
        # (person: speech then 1.2 s of silence; voicemail: the beep), so it is reported per scenario, not gated.
        # A row with scenarios but no inbound one (an outbound-only step) has no first prompt to judge; a legacy row
        # (no scenarios) is all inbound.
        if row.get("scenarios") is None:
            judged, fp95 = True, row.get("first_prompt_p95_ms")
        else:
            inbound = row["scenarios"].get("inbound")
            judged, fp95 = inbound is not None, (inbound or {}).get("first_prompt_p95_ms")
        if not judged:
            pass
        elif fp95 is None:
            fails.append("first prompt p95: no data")
        elif _over(fp95, fp_limit, inc):
            fails.append(f"first prompt p95 {fp95:.0f} ms {'>' if inc else '>='} {fp_limit:g} ms")
    cpus = row.get("cpu") or {}
    cpu = (cpus.get("engine-box") or cpus.get("media-engine") or {}).get("p95")
    if cpu is None and "engine-box" in cpus:
        cpu = (cpus.get("media-engine") or {}).get("p95")
    label = "media-engine" if row.get("engine_profile", DEFAULT_ENGINE_PROFILE) == "media-engine" else "engine (" + "+".join(ENGINE_PROFILES["four-service"]["processes"]) + ")"
    cores = row.get("cores") or (None if lim.get("explicit_cores") else os.cpu_count())
    cpu_limit = engine_cpu_limit(cores) if cores else None
    if not cores:
        fails.append("engine cores: not given (meta cores or --engine-cores)")
    elif cpu is None:
        fails.append(f"{label} CPU: no data")
    elif cpu >= cpu_limit:
        fails.append(f"{label} CPU {cpu:.0f}% >= {ENGINE_CPU_BOX_FRACTION:.0%} of {cores} cores ({cpu_limit:.0f}%)")
    if lim.get("app_cpu"):
        acores = row.get("app_cores")
        acpu = ((row.get("cpu") or {}).get("app-box") or {}).get("p95")
        if not acores:
            fails.append("app box cores: not given (meta app_cores or --app-cores)")
        elif acpu is None:
            fails.append("app box CPU: no data")
        elif acpu > app_cpu_limit(acores):
            fails.append(f"app box CPU {acpu:.0f}% > {APP_CPU_BOX_FRACTION:.0%} of {acores} cores ({app_cpu_limit(acores):.0f}%)")
    return (not fails, fails)


def _read(path):
    try:
        return Path(path).read_text()
    except OSError:
        return None


def host_dirs(step_dir):
    """Directories holding one box's files: the step dir itself (single-host layout) and every hosts/<name>/ below it."""
    d = Path(step_dir)
    return [d, *sorted(p for p in (d / "hosts").glob("*") if p.is_dir())]


def _summed_series(ps, names):
    """Per-sample summed %CPU of the named processes present on one host, matched by the sample's time column. A sample
    time is dropped when one of those processes is missing from it or saw fewer pids than expected (incomplete: it would
    undercount). [] when nothing complete is left."""
    present = [n for n in names if ps.get(n)]
    tot = {}
    for n in present:
        s = ps[n]
        exp = s.get("expected_pids") or 0
        for t, c, k in zip(s.get("time") or [], s.get("cpu") or [], s.get("npids") or [exp] * len(s.get("time") or [])):
            v = tot.setdefault(t, [0.0, 0, True])
            v[0] += c
            v[1] += 1
            v[2] = v[2] and k >= exp
    return [v[0] for v in tot.values() if v[1] == len(present) and v[2]]


def app_box_series(ps):
    """Per-sample summed %CPU of voice-app + decision-engine on one host (see _summed_series); None when the host has no
    voice-app."""
    if not ps.get("voice-app"):
        return None
    return _summed_series(ps, ("voice-app", "decision-engine"))


def engine_box_series(ps, names):
    """Per-sample summed %CPU of the engine's processes on one host (see _summed_series); None when the host has none of
    them."""
    if not any(ps.get(n) for n in names):
        return None
    return _summed_series(ps, names)


def load_outbound(step_dir):
    """outbound.jsonl -> (callId -> scenario, scenario -> number of calls the engine accepted (201),
    scenario -> {"refused": 429 answers, "errors": any other non-201 answer, 0 = no answer}). Refused and failed attempts are
    not started calls, but they are counted (judge() fails the step on them)."""
    by_id, started, rejected = {}, {}, {}
    for line in (_read(Path(step_dir) / "outbound.jsonl") or "").splitlines():
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        sc = rec.get("scenario")
        if not sc:
            continue
        if rec.get("accepted") is False:
            kind = "refused" if rec.get("status") == 429 else "errors"
            r = rejected.setdefault(sc, {"refused": 0, "errors": 0})
            r[kind] += 1
            continue
        started[sc] = started.get(sc, 0) + 1
        if rec.get("callId"):
            by_id[rec["callId"]] = sc
    return by_id, started, rejected


def scenario_stats(logs, started_inbound, by_id, started_out, rejected=None, expect=None):
    """Per scenario: started, logs, calls with the expected reason, pct, first prompt and decision latency. Logs whose
    engineCallId is in by_id belong to that outbound scenario, every other log is inbound. Without any call logs the
    percentage is None (no data), never 0."""
    groups = {}
    for log in logs:
        groups.setdefault(by_id.get(log.get("engineCallId"), "inbound"), []).append(log)
    started = dict(started_out)
    if started_inbound or not started_out:
        started["inbound"] = started_inbound
    out = {}
    for name in sorted(started):
        want = expected_reasons(expect).get(name, EXPECTED_REASON)
        reasons, fp, dec = call_log_stats(groups.get(name, []))
        n = started[name]
        out[name] = {
            "expected_reason": want, "started": n, "logs": len(groups.get(name, [])), "expected": reasons.get(want, 0),
            "pct": (100.0 * reasons.get(want, 0) / n) if (n and logs) else None, "reasons": reasons,
            "first_prompt_p50_ms": percentile(fp, 50), "first_prompt_p95_ms": percentile(fp, 95),
            "decide_p50_ms": percentile(dec, 50), "decide_p95_ms": percentile(dec, 95)}
        if name != "inbound":
            out[name].update((rejected or {}).get(name) or {"refused": 0, "errors": 0})
    return out


def build_row(step_dir, pass_no=1, limits=None, engine_cores=None, app_cores=None, engine_profile=None, expect=None):
    d = Path(step_dir)
    hosts = host_dirs(d)
    meta = json.loads(_read(d / "meta.json") or "{}")
    prof_name = engine_profile_name(engine_profile or meta.get("engine_profile"))
    prof = ENGINE_PROFILES[prof_name]
    eng_procs = prof["processes"]
    msvc = prof["metric_svc"]
    started = meta.get("sipp_calls_created")
    if started is None:
        started = meta.get("calls_expected")
    before, after = {}, {}
    for svc in (*eng_procs, "voice-app"):
        # Per-worker lists, hosts in name order. An empty or sample-less AFTER scrape is a failed scrape (None), never a good
        # one with all counters at zero. An empty BEFORE scrape (the file exists, so the HTTP request succeeded) is a fresh
        # process that has registered no counters yet (media-engine registers them lazily): a zero baseline, {}.
        # A worker whose scrape file is missing on either side is no data for the whole service.
        # Paired per host: every host that has scrapes of the service needs as many before as after files, or the whole
        # service is no data (concatenating first would pair one host's before with another host's after).
        b, a, ok = [], [], True
        for h in hosts:
            hb = load_service_samples(h / "metrics", svc, "before")
            ha = load_service_samples(h / "metrics", svc, "after")
            ok = ok and len(hb) == len(ha)
            b += hb
            a += ha
        before[svc] = b or None
        after[svc] = a if a and all(a) and ok else None
    restarted = [svc for svc in (*eng_procs, "voice-app") if restart_detected(before.get(svc), after.get(svc))]

    def dl(svc, name, lazy=False, **lb):
        """Delta of a counter. `lazy` counters are only registered by the engine on their first increment, so a
        counter absent from a scrape that did succeed means 0 (a failed scrape stays None = no data)."""
        if before.get(svc) is None or after.get(svc) is None:
            return None
        d = delta(before[svc], after[svc], name, **lb)
        return 0.0 if d is None and lazy else d

    logs = []
    for f in sorted((d / "calls").glob("*.json")):
        try:
            logs.append(json.loads(f.read_text()))
        except (OSError, ValueError):
            pass
    reasons, first_prompt, decide = call_log_stats(logs)
    by_id, started_out, rejected = load_outbound(d)
    for sc in rejected:                          # a scenario whose every attempt was refused still gets its row (pct no data)
        started_out.setdefault(sc, 0)
    scenarios = scenario_stats(logs, started, by_id, started_out, rejected, expect)
    booked_pct = (scenarios.get("inbound") or {}).get("pct")

    ps, app_series, eng_series = {}, None, None
    for h in hosts:
        pid_names = {}
        for line in (_read(h / "procs.tsv") or "").splitlines():
            parts = line.split()
            if len(parts) == 2:
                pid_names[parts[1]] = LEGACY_NAMES.get(parts[0], parts[0])
        hp = parse_pidstat(_read(h / "pidstat.txt"), pid_names)
        for name, smp in hp.items():       # the same name on several hosts: keep the busiest one
            if name not in ps or (percentile(smp["cpu"], 95) or 0) > (percentile(ps[name]["cpu"], 95) or 0):
                ps[name] = smp
        eser = engine_box_series(hp, eng_procs)
        if eser and (eng_series is None or (percentile(eser, 95) or 0) > (percentile(eng_series, 95) or 0)):
            eng_series = eser
        ser = app_box_series(hp)
        if ser and (app_series is None or (percentile(ser, 95) or 0) > (percentile(app_series, 95) or 0)):
            app_series = ser
    cpu = {}
    for name in (*eng_procs, "voice-app", "decision-engine"):
        s = ps.get(name)
        cpu[name] = {
            "mean": sum(s["cpu"]) / len(s["cpu"]), "p95": percentile(s["cpu"], 95), "max": max(s["cpu"]),
            "rss_mb": max(s["rss_kb"]) / 1024.0,
        } if s and s["cpu"] else {"mean": None, "p95": None, "max": None, "rss_mb": None}
    cpu["engine-box"] = {"mean": sum(eng_series) / len(eng_series), "p95": percentile(eng_series, 95), "max": max(eng_series),
                         "rss_mb": None} if eng_series else {"mean": None, "p95": None, "max": None, "rss_mb": None}
    cpu["app-box"] = {"mean": sum(app_series) / len(app_series), "p95": percentile(app_series, 95), "max": max(app_series),
                      "rss_mb": None} if app_series else {"mean": None, "p95": None, "max": None, "rss_mb": None}

    vb, va = before.get("voice-app"), after.get("voice-app")
    n_workers = meta.get("voiceapp_workers") or len([1 for h in hosts for _ in load_service_samples(h / "metrics", "voice-app", "after")]) or None
    held_cpu = held_mean_cpu(ps.get("voice-app"), meta)
    conc = meta.get("concurrency")
    per_core = (conc / (held_cpu / 100.0)) if (conc and held_cpu) else None
    n_started = (started or 0) + sum(started_out.values())      # every call that should have produced RTP into the engine
    rtp_in = dl(msvc["rtp_in"], "rtp_packets_in_total", lazy=True)
    cores = engine_cores or meta.get("cores")
    n_refused = sum(r["refused"] for r in rejected.values())
    n_errors = sum(r["errors"] for r in rejected.values())
    row = {
        "cores": cores,
        "app_cores": app_cores or meta.get("app_cores"),
        "hosts": [h.name if h != d else "." for h in hosts],
        "concurrency": meta.get("concurrency"),
        "rate_cps": meta.get("rate"),
        "calls_started": started,
        "outbound_started": sum(started_out.values()),
        "outbound_attempts": sum(started_out.values()) + n_refused + n_errors,
        "outbound_refused": n_refused,
        "outbound_errors": n_errors,
        "sipp_generators_expected": meta.get("sipp_generators_expected"),
        "sipp_generators_reporting": meta.get("sipp_generators_reporting"),
        "hook_rc": meta.get("hook_rc"),
        "calls_completed": dl("voice-app", "voiceapp_calls_total"),
        "call_logs": len(logs),
        "peak_calls": peak_concurrent(logs),
        "min_peak_calls": meta.get("min_peak_calls"),
        "reasons": reasons,
        "scenarios": scenarios,
        "booked_pct": booked_pct,
        "sipp_rc": meta.get("sipp_rc"),
        "engine_profile": prof_name,
        "sip_rejects": dl(msvc["sip_rejects"], "sip_rejects_total", lazy=True),
        "playout_dropped": dl(msvc["playout_dropped"], "playout_dropped_frames_total", lazy=True),
        "rtp_in_per_call": (rtp_in / n_started) if (rtp_in is not None and n_started) else None,
        **{key: dl(msvc["vad"], metric, lazy=True) for key, metric in VAD_ZERO_COUNTERS},
        "frames_late": dl("voice-app", "voiceapp_media_frames_late_total"),
        "first_prompt_p50_ms": percentile(first_prompt, 50),
        "first_prompt_p95_ms": percentile(first_prompt, 95),
        "decide_p50_ms": percentile(decide, 50),
        "decide_p95_ms": percentile(decide, 95),
        "decide_hist_p95_le_ms": histogram_quantile(vb, va, "voiceapp_decide_ms", 0.95) if vb is not None and va is not None else None,
        "cpu": cpu,
        "voiceapp_workers": n_workers,
        "voiceapp_cpu_held_mean": held_cpu,
        "cpu_samples_incomplete": len(incomplete_samples(ps.get("voice-app"))),
        "calls_per_voiceapp_core": per_core,
        "restarted": restarted,
    }
    row["pass"], row["fail_reasons"] = judge(row, pass_no, limits)
    return row


def _f(v, fmt="{:.0f}"):
    if v is None:
        return "n/a"
    if isinstance(v, float) and math.isinf(v):
        return ">2000"
    return fmt.format(v)


def _expected_cell(r):
    sc = r.get("scenarios")
    if not sc:
        return _f(r.get("booked_pct"), "{:.1f}")
    if list(sc) == ["inbound"]:
        return _f(sc["inbound"]["pct"], "{:.1f}")
    return "; ".join(f'{n} {_f(v["pct"], "{:.1f}")}' for n, v in sc.items())


def render_markdown(rows, pass_no=1, limits=None, expect=None):
    lim = limits or resolve_limits(pass_no)
    cores = next((r.get("cores") for r in rows if r.get("cores")), None) or os.cpu_count()
    procs = (*ENGINE_PROFILES[engine_profile_name(rows[0].get("engine_profile") if rows else None)]["processes"], "voice-app", "decision-engine")
    head = ["N", "started", "completed", "expected outcome %", "SIP rejects", "playout dropped", "VAD chunks skipped",
            "first prompt p50/p95 ms",
            "speech end->decision p50/p95 ms"] + [f"{p} CPU% p95 / RSS MB" for p in procs] + ["engine box CPU% p95"] \
        + ["app box CPU% p95", "voice-app workers", "calls / voice-app core", "incomplete CPU samples", "peak calls", "result"]
    out = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    for r in rows:
        started = (r["calls_started"] or 0) + (r.get("outbound_started") or 0) if r["calls_started"] is not None else r.get("outbound_started")
        cells = [_f(r["concurrency"]), _f(started), _f(r["calls_completed"]), _expected_cell(r),
                 _f(r["sip_rejects"]), _f(r["playout_dropped"]), _f(r.get("vad_chunks_skipped", 0)),
                 f'{_f(r["first_prompt_p50_ms"])} / {_f(r["first_prompt_p95_ms"])}',
                 f'{_f(r["decide_p50_ms"])} / {_f(r["decide_p95_ms"])}']
        cells += [f'{_f(r["cpu"][p]["p95"])} / {_f(r["cpu"][p]["rss_mb"])}' for p in procs]
        cells += [_f(((r["cpu"].get("engine-box")) or {}).get("p95"))]
        cells += [_f(((r["cpu"].get("app-box")) or {}).get("p95")), _f(r.get("voiceapp_workers")),
                  _f(r.get("calls_per_voiceapp_core"), "{:.1f}"), _f(r.get("cpu_samples_incomplete")),
                  _f(r.get("peak_calls"))]
        cells.append("PASS" if r["pass"] else "FAIL: " + "; ".join(r["fail_reasons"]))
        out.append("| " + " | ".join(cells) + " |")
    out.append("")
    cmp_ = "<=" if lim.get("inclusive") else "<"
    fp = f", first prompt p95 {cmp_} {lim['first_prompt_p95_ms']:g} ms" if lim.get("first_prompt_p95_ms") is not None else ""
    app = f", app box (voice-app + Decision Engine) CPU p95 <= {APP_CPU_BOX_FRACTION:.0%} of the box" if lim.get("app_cpu") else ""
    expect = ", ".join(f"{n} -> {w}" for n, w in expected_reasons(expect).items())
    out.append(f"Criteria (Pass {pass_no}): per scenario >= {MIN_EXPECTED_PCT:g}% of started calls end with the expected reason ({expect}), "
               f"sip_rejects_total delta <= {MAX_SIP_REJECTS}, "
               f"playout_dropped_frames_total delta <= {MAX_PLAYOUT_DROPPED}, rtp_packets_in per started call >= {MIN_RTP_IN_PER_CALL:g}, "
               f"{', '.join(m for _, m in VAD_ZERO_COUNTERS)} deltas = 0 (absent = 0), "
               f"speech end->decision p95 {cmp_} "
               f"{lim['decide_p95_ms']:g} ms{fp}, media-engine CPU p95 < {ENGINE_CPU_BOX_FRACTION:.0%} of the box ({cores} cores = {engine_cpu_limit(cores):.0f}%; 100 = one core; the process also does SIP){app}. "
               "calls / voice-app core = N / (mean summed voice-app CPU% over the held phase / 100); voice-app CPU% is the sum over its workers.")
    scen = [f"- step {r['concurrency']}: " + ", ".join(
        f"{n} {v['expected']}/{v['started']} {v['expected_reason']} (first prompt p95 {_f(v['first_prompt_p95_ms'])} ms, decision p95 {_f(v['decide_p95_ms'])} ms)"
        for n, v in r["scenarios"].items()) for r in rows if r.get("scenarios") and list(r["scenarios"]) != ["inbound"]]
    if scen:
        out += ["", "Per scenario:", *scen]
    return "\n".join(out) + "\n"


def step_dirs(results_dir):
    def key(p):
        m = re.search(r"(\d+)$", p.name)
        return int(m.group(1)) if m else 0
    return sorted((p for p in Path(results_dir).glob("step-*") if p.is_dir()), key=key)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("results_dir")
    ap.add_argument("--pass", dest="pass_no", type=int, choices=(1, 2), default=1)
    ap.add_argument("--profile", choices=sorted(PROFILES), default="local",
                    help="local: today's single-host limits; aws: decision p95 1.5 s, first prompt p95 1 s, app box CPU rule")
    ap.add_argument("--decide-p95-ms", type=float, help="override the speech end -> decision p95 limit")
    ap.add_argument("--first-prompt-p95-ms", type=float, help="override (or enable) the first prompt p95 limit")
    ap.add_argument("--engine-cores", type=int, help="cores of the media-engine box (default: meta.json cores; the local profile "
                    "falls back to this machine's count, aws fails closed)")
    ap.add_argument("--app-cores", type=int, help="cores of the voice-app box (default: meta.json app_cores)")
    ap.add_argument("--engine-profile", choices=sorted((*ENGINE_PROFILES, *LEGACY_NAMES)),
                    help="engine process set: media-engine (default, or meta.json engine_profile) or four-service (the old design)")
    ap.add_argument("--expect", action="append", default=[], metavar="SCENARIO=REASON",
                    help="override the expected end reason of a scenario for this run (repeatable), e.g. --expect person=agent_hold; "
                    "scenarios: " + ", ".join(EXPECTED_REASONS))
    ap.add_argument("--no-write", action="store_true", help="print only; do not write summary.{md,json}")
    args = ap.parse_args(argv)
    try:
        expect = parse_expect(args.expect)
    except ValueError as e:
        ap.error(str(e))
    dirs = step_dirs(args.results_dir)
    if not dirs:
        print(f"no step-* directories in {args.results_dir}", file=sys.stderr)
        return 2
    lim = resolve_limits(args.pass_no, args.profile, args.decide_p95_ms, args.first_prompt_p95_ms)
    rows = [build_row(d, args.pass_no, lim, args.engine_cores, args.app_cores, args.engine_profile, expect) for d in dirs]
    md = render_markdown(rows, args.pass_no, lim, expect)
    sys.stdout.write(md)
    if not args.no_write:
        Path(args.results_dir, "summary.md").write_text(md)
        Path(args.results_dir, "summary.json").write_text(json.dumps({"pass": args.pass_no, "profile": args.profile, "limits": lim, "steps": rows}, indent=2, default=str))
    return 0 if all(r["pass"] for r in rows) else 1


if __name__ == "__main__":
    sys.exit(main())
