#!/usr/bin/env python3
"""Turn load-ladder step directories (written by load_ladder.sh) into one row per step, judge each step
against the plan's pass criteria and emit a markdown table and JSON. Standard library only.

    python3 -I tests/load/collect.py [--pass 1|2] [--no-write] <results_dir>

Exit code 0 when every step passes, 1 when any step fails (or has missing data), 2 on usage errors.
Step directory layout: step-<N>/{meta.json, metrics/<svc>.{before,after}.prom, procs.tsv, pidstat.txt, calls/*.json}.
voice-app may run as W worker processes: then metrics/voice-app.<k>.{before,after}.prom (k = 0..W-1) are summed worker by
worker, and procs.tsv holds one `voice-app<TAB>pid` line per worker (their CPU is summed per pidstat sample).
meta.json may carry held_start_s / held_end_s / pidstat_interval_s: the held phase (see held_mean_cpu).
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
MIN_BOOKED_PCT = 99.0          # at least this % of the started calls end `booked`
MAX_SIP_REJECTS = 0            # sip_rejects_total delta must not exceed this (call-engine has no RTP-timeout counter)
MAX_PLAYOUT_DROPPED = 0        # playout_dropped_frames_total delta must not exceed this
DECIDE_P95_LIMIT_MS = {1: 800.0, 2: 1500.0}   # speech end -> decision p95 per pass (Pass 1 mock, Pass 2 real)
ENGINE_CPU_BOX_FRACTION = 0.70  # call-engine (media + SIP in one process): p95 of the 1 s pidstat %CPU samples must stay below
                               # this fraction of the box (100 = one core; limit = fraction x 100 x cores, cores from meta.json)
MIN_RTP_IN_PER_CALL = 100.0    # rtp_packets_in_total delta / started calls: >= 100 frames (2 s of caller audio at 20 ms) per call;
                               # catches answered calls whose RTP stopped (the clip is ~11 s, about 330-560 frames/call is normal)
# Engine VAD health: these call-engine counter deltas must be 0 (a metric the engine never registered, e.g. VAD off, is 0).
VAD_ZERO_COUNTERS = (("vad_chunks_skipped", "vad_chunks_skipped_total"),   # backlog passed 1 s: chunks answered 0
                     ("vad_queue_overflow", "vad_queue_overflow_total"),   # app stopped reading VAD events
                     ("vad_errors", "vad_errors_total"))                   # model run failures
EXPECTED_REASON = "booked"
# -----------------------------------------------------------------------------------------------------

SERVICES = ("call-engine",)
PROCESSES = ("call-engine", "voice-app", "decision-engine")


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
            t = (turn.get("timing") or {}).get("speechEndToDecisionMs")
            if isinstance(t, (int, float)):
                decide.append(float(t))
    return reasons, first_prompt, decide


def engine_cpu_limit(cores):
    """call-engine p95 CPU limit in pidstat %CPU (100 = one core): ENGINE_CPU_BOX_FRACTION of the whole box."""
    return ENGINE_CPU_BOX_FRACTION * 100.0 * cores


def judge(row, pass_no=1):
    """Return (ok, [failure reasons]). Missing data fails closed: a criterion we cannot measure is not met."""
    fails = []
    if row.get("restarted"):
        fails.append("restart detected during the step: " + ", ".join(row["restarted"]))
    booked = row.get("booked_pct")
    if booked is None:
        fails.append("booked%: no data")
    elif booked > 100.0:
        fails.append(f"booked {booked:.1f}% > 100% (data error: more call logs than calls started)")
    elif booked < MIN_BOOKED_PCT:
        fails.append(f"booked {booked:.1f}% < {MIN_BOOKED_PCT:g}%")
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
    limit = DECIDE_P95_LIMIT_MS[pass_no]
    d95 = row.get("decide_p95_ms")
    if d95 is None:
        fails.append("speech end->decision p95: no data")
    elif d95 >= limit:
        fails.append(f"decision p95 {d95:.0f} ms >= {limit:g} ms")
    cpu = ((row.get("cpu") or {}).get("call-engine") or {}).get("p95")
    cores = row.get("cores") or os.cpu_count()
    cpu_limit = engine_cpu_limit(cores)
    if cpu is None:
        fails.append("call-engine CPU: no data")
    elif cpu >= cpu_limit:
        fails.append(f"call-engine CPU {cpu:.0f}% >= {ENGINE_CPU_BOX_FRACTION:.0%} of {cores} cores ({cpu_limit:.0f}%)")
    return (not fails, fails)


def _read(path):
    try:
        return Path(path).read_text()
    except OSError:
        return None


def build_row(step_dir, pass_no=1):
    d = Path(step_dir)
    meta = json.loads(_read(d / "meta.json") or "{}")
    started = meta.get("sipp_calls_created")
    if started is None:
        started = meta.get("calls_expected")
    before, after = {}, {}
    for svc in (*SERVICES, "voice-app"):
        # Per-worker lists. An empty or sample-less AFTER scrape is a failed scrape (None), never a good one with all
        # counters at zero. An empty BEFORE scrape (the file exists, so the HTTP request succeeded) is a fresh process
        # that has registered no counters yet (call-engine registers them lazily): a zero baseline, {}.
        # A worker whose scrape file is missing on either side is no data for the whole service.
        b, a = load_service_samples(d / "metrics", svc, "before"), load_service_samples(d / "metrics", svc, "after")
        before[svc] = b or None
        after[svc] = a if a and all(a) and len(a) == len(b) else None
    restarted = [svc for svc in (*SERVICES, "voice-app") if restart_detected(before.get(svc), after.get(svc))]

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
    booked_n = reasons.get(EXPECTED_REASON, 0)
    booked_pct = (100.0 * booked_n / started) if (started and logs) else None

    pid_names = {}
    for line in (_read(d / "procs.tsv") or "").splitlines():
        parts = line.split()
        if len(parts) == 2:
            pid_names[parts[1]] = parts[0]
    ps = parse_pidstat(_read(d / "pidstat.txt"), pid_names)
    cpu = {}
    for name in PROCESSES:
        s = ps.get(name)
        cpu[name] = {
            "mean": sum(s["cpu"]) / len(s["cpu"]), "p95": percentile(s["cpu"], 95), "max": max(s["cpu"]),
            "rss_mb": max(s["rss_kb"]) / 1024.0,
        } if s and s["cpu"] else {"mean": None, "p95": None, "max": None, "rss_mb": None}

    vb, va = before.get("voice-app"), after.get("voice-app")
    n_workers = meta.get("voiceapp_workers") or len(load_service_samples(d / "metrics", "voice-app", "after")) or None
    held_cpu = held_mean_cpu(ps.get("voice-app"), meta)
    conc = meta.get("concurrency")
    per_core = (conc / (held_cpu / 100.0)) if (conc and held_cpu) else None
    rtp_in = dl("call-engine", "rtp_packets_in_total", lazy=True)
    cores = meta.get("cores")
    row = {
        "cores": cores if cores is not None else os.cpu_count(),
        "concurrency": meta.get("concurrency"),
        "rate_cps": meta.get("rate"),
        "calls_started": started,
        "calls_completed": dl("voice-app", "voiceapp_calls_total"),
        "call_logs": len(logs),
        "reasons": reasons,
        "booked_pct": booked_pct,
        "sipp_rc": meta.get("sipp_rc"),
        "sip_rejects": dl("call-engine", "sip_rejects_total", lazy=True),
        "playout_dropped": dl("call-engine", "playout_dropped_frames_total", lazy=True),
        "rtp_in_per_call": (rtp_in / started) if (rtp_in is not None and started) else None,
        **{key: dl("call-engine", metric, lazy=True) for key, metric in VAD_ZERO_COUNTERS},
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
    row["pass"], row["fail_reasons"] = judge(row, pass_no)
    return row


def _f(v, fmt="{:.0f}"):
    if v is None:
        return "n/a"
    if isinstance(v, float) and math.isinf(v):
        return ">2000"
    return fmt.format(v)


def render_markdown(rows, pass_no=1):
    cores = next((r.get("cores") for r in rows if r.get("cores")), None) or os.cpu_count()
    head = ["N", "started", "completed", "booked %", "SIP rejects", "playout dropped", "VAD chunks skipped",
            "first prompt p50/p95 ms",
            "speech end->decision p50/p95 ms"] + [f"{p} CPU% p95 / RSS MB" for p in PROCESSES] \
        + ["voice-app workers", "calls / voice-app core", "incomplete CPU samples", "result"]
    out = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    for r in rows:
        cells = [_f(r["concurrency"]), _f(r["calls_started"]), _f(r["calls_completed"]), _f(r["booked_pct"], "{:.1f}"),
                 _f(r["sip_rejects"]), _f(r["playout_dropped"]), _f(r.get("vad_chunks_skipped", 0)),
                 f'{_f(r["first_prompt_p50_ms"])} / {_f(r["first_prompt_p95_ms"])}',
                 f'{_f(r["decide_p50_ms"])} / {_f(r["decide_p95_ms"])}']
        cells += [f'{_f(r["cpu"][p]["p95"])} / {_f(r["cpu"][p]["rss_mb"])}' for p in PROCESSES]
        cells += [_f(r.get("voiceapp_workers")), _f(r.get("calls_per_voiceapp_core"), "{:.1f}"),
                  _f(r.get("cpu_samples_incomplete"))]
        cells.append("PASS" if r["pass"] else "FAIL: " + "; ".join(r["fail_reasons"]))
        out.append("| " + " | ".join(cells) + " |")
    out.append("")
    out.append(f"Criteria (Pass {pass_no}): booked >= {MIN_BOOKED_PCT:g}% of started, sip_rejects_total delta <= {MAX_SIP_REJECTS}, "
               f"playout_dropped_frames_total delta <= {MAX_PLAYOUT_DROPPED}, rtp_packets_in per started call >= {MIN_RTP_IN_PER_CALL:g}, "
               f"{', '.join(m for _, m in VAD_ZERO_COUNTERS)} deltas = 0 (absent = 0), "
               f"speech end->decision p95 < "
               f"{DECIDE_P95_LIMIT_MS[pass_no]:g} ms, call-engine CPU p95 < {ENGINE_CPU_BOX_FRACTION:.0%} of the box ({cores} cores = {engine_cpu_limit(cores):.0f}%; 100 = one core; the process also does SIP). "
               "calls / voice-app core = N / (mean summed voice-app CPU% over the held phase / 100); voice-app CPU% is the sum over its workers.")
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
    ap.add_argument("--no-write", action="store_true", help="print only; do not write summary.{md,json}")
    args = ap.parse_args(argv)
    dirs = step_dirs(args.results_dir)
    if not dirs:
        print(f"no step-* directories in {args.results_dir}", file=sys.stderr)
        return 2
    rows = [build_row(d, args.pass_no) for d in dirs]
    md = render_markdown(rows, args.pass_no)
    sys.stdout.write(md)
    if not args.no_write:
        Path(args.results_dir, "summary.md").write_text(md)
        Path(args.results_dir, "summary.json").write_text(json.dumps({"pass": args.pass_no, "steps": rows}, indent=2, default=str))
    return 0 if all(r["pass"] for r in rows) else 1


if __name__ == "__main__":
    sys.exit(main())
