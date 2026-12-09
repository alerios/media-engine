"""Unit tests for collect.py with tiny synthetic data. Run: python3 -I -m unittest discover -s tests/load -t tests/load"""
import contextlib
import http.server
import threading
import time
import io
import json
import subprocess
import math
import os
import sys
import tempfile
import unittest
import unittest.mock
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import collect  # noqa: E402
import outbound_driver  # noqa: E402

PROM = """# HELP voiceapp_calls_total x
# TYPE voiceapp_calls_total counter
voiceapp_calls_total{reason="booked"} 7
voiceapp_calls_total{reason="transfer"} 1
voiceapp_decide_ms_bucket{le="100"} 2
voiceapp_decide_ms_bucket{le="250"} 8
voiceapp_decide_ms_bucket{le="+Inf"} 10
voiceapp_decide_ms_sum 1234.5
voiceapp_decide_ms_count 10
sip_rejects_total 0
garbage line here
"""

PIDSTAT = """Linux 7.0 (host) \t11/30/26 \t_x86_64_\t(14 CPU)

# Time        UID       PID    %usr %system  %guest   %wait    %CPU   CPU  minflt/s  majflt/s     VSZ     RSS   %MEM  Command
09:16:32     1000       100    10.00    5.00    0.00    0.00   15.00     8      0.00      0.00   10268    2048   0.01  media-engine
09:16:32     1000       200    1.00    1.00    0.00    0.00    2.00     8      0.00      0.00   10268    1024   0.01  voice-app
09:16:32     1000       999    1.00    1.00    0.00    0.00    2.00     8      0.00      0.00   10268    1024   0.01  other
09:16:33     1000       100    20.00   10.00    0.00    0.00   30.00     8      0.00      0.00   10268    4096   0.01  media-engine
"""


def good_row():
    return {"booked_pct": 100.0, "sip_rejects": 0.0, "playout_dropped": 0.0, "rtp_in_per_call": 336.0, "decide_p95_ms": 100.0,
            "cores": 12, "cpu": {"media-engine": {"p95": 10.0}}}


class Percentile(unittest.TestCase):
    def test_empty_single_interpolated(self):
        self.assertIsNone(collect.percentile([], 50))
        self.assertEqual(collect.percentile([7], 95), 7.0)
        self.assertEqual(collect.percentile([1, 2, 3, 4], 50), 2.5)
        self.assertEqual(collect.percentile([4, 1, 3, 2], 100), 4.0)
        self.assertAlmostEqual(collect.percentile(list(range(1, 101)), 95), 95.05)

    def test_none_ignored(self):
        self.assertEqual(collect.percentile([None, 10, 20], 50), 15.0)


class Prometheus(unittest.TestCase):
    def test_labels_and_histogram(self):
        s = collect.parse_prometheus(PROM)
        self.assertEqual(collect.metric_total(s, "voiceapp_calls_total"), 8)
        self.assertEqual(collect.metric_total(s, "voiceapp_calls_total", reason="booked"), 7)
        self.assertIsNone(collect.metric_total(s, "nope"))
        self.assertEqual(collect.metric_total(s, "voiceapp_decide_ms_bucket", le="+Inf"), 10)
        self.assertEqual(collect.metric_total(s, "voiceapp_decide_ms_sum"), 1234.5)
        self.assertEqual(collect.metric_total(s, "sip_rejects_total"), 0)

    def test_delta(self):
        b = collect.parse_prometheus("c_total 5\n")
        a = collect.parse_prometheus("c_total 12\nnew_total 3\n")
        self.assertEqual(collect.delta(b, a, "c_total"), 7)
        self.assertEqual(collect.delta(b, a, "new_total"), 3)   # missing before = from zero
        self.assertIsNone(collect.delta(b, a, "gone_total"))     # missing after = no data
        self.assertEqual(collect.delta(a, b, "c_total"), 5)      # restart: counts from zero

    def test_histogram_quantile(self):
        b = collect.parse_prometheus("")
        a = collect.parse_prometheus(PROM)
        self.assertEqual(collect.histogram_quantile(b, a, "voiceapp_decide_ms", 0.5), 250.0)
        self.assertTrue(math.isinf(collect.histogram_quantile(b, a, "voiceapp_decide_ms", 0.95)))
        self.assertIsNone(collect.histogram_quantile(a, a, "voiceapp_decide_ms", 0.5))
        self.assertIsNone(collect.histogram_quantile(b, b, "voiceapp_decide_ms", 0.5))


class Pidstat(unittest.TestCase):
    def test_parse_maps_pids(self):
        r = collect.parse_pidstat(PIDSTAT, {"100": "media-engine", "200": "voice-app"})
        self.assertEqual(r["media-engine"]["cpu"], [15.0, 30.0])
        self.assertEqual(r["media-engine"]["rss_kb"], [2048.0, 4096.0])
        self.assertEqual(set(r), {"media-engine", "voice-app"})

    def test_empty(self):
        self.assertEqual(collect.parse_pidstat("", {"1": "x"}), {})


class Judge(unittest.TestCase):
    def test_pass(self):
        self.assertEqual(collect.judge(good_row()), (True, []))

    def test_each_criterion(self):
        for key, bad in (("booked_pct", 98.9), ("sip_rejects", 1.0), ("playout_dropped", 1.0), ("decide_p95_ms", 800.0),
                          ("rtp_in_per_call", 99.0)):
            r = good_row()
            r[key] = bad
            ok, why = collect.judge(r)
            self.assertFalse(ok, key)
            self.assertEqual(len(why), 1)
        r = good_row()
        r["cpu"]["media-engine"]["p95"] = 840.0     # 70% of 12 cores
        self.assertFalse(collect.judge(r)[0])

    def test_engine_cpu_limit_is_70pct_of_box(self):
        r = good_row()                              # meta cores 12 -> limit 840 %
        r["cpu"]["media-engine"]["p95"] = 839.0
        self.assertTrue(collect.judge(r)[0])
        r["cpu"]["media-engine"]["p95"] = 840.0
        ok, why = collect.judge(r)
        self.assertFalse(ok)
        self.assertEqual(why, ["media-engine CPU 840% >= 70% of 12 cores (840%)"])

    def test_engine_cpu_limit_defaults_to_cpu_count(self):
        # no `cores` key in meta.json: build_row takes os.cpu_count() (patched to 4 -> limit 280 %)
        for cpu, passes in ((279.0, True), (280.0, False)):
            with tempfile.TemporaryDirectory() as t, unittest.mock.patch("os.cpu_count", return_value=4):
                d = Path(t) / "step-1"
                (d / "metrics").mkdir(parents=True)
                (d / "calls").mkdir()
                (d / "meta.json").write_text(json.dumps({"concurrency": 1, "rate": 1, "calls_expected": 3, "sipp_rc": 0}))
                (d / "procs.tsv").write_text("media-engine\t21\n")
                times = ["10:00:01", "10:00:02", "10:00:03"]
                (d / "pidstat.txt").write_text(pidstat_lines([(tm, 21, cpu, 1000, "media-engine") for tm in times]))
                row = collect.build_row(d)
            self.assertIsNone(row["cores"])          # the local profile falls back to os.cpu_count() when judging
            self.assertEqual(row["cpu"]["media-engine"]["p95"], cpu)
            cpu_reasons = [w for w in row["fail_reasons"] if w.startswith("media-engine CPU")]
            self.assertEqual(not cpu_reasons, passes, cpu)

    def test_legacy_call_engine_names_still_parse(self):
        """Evidence recorded before the rename (call-engine) must still parse: process, metrics file and profile aliases."""
        self.assertEqual(collect.engine_profile_name("call-engine"), "media-engine")
        with tempfile.TemporaryDirectory() as t:
            d = Path(t) / "step-1"
            (d / "metrics").mkdir(parents=True)
            (d / "calls").mkdir()
            (d / "meta.json").write_text(json.dumps({"concurrency": 1, "rate": 1, "calls_expected": 3, "sipp_rc": 0,
                                                     "cores": 4, "engine_profile": "call-engine"}))
            (d / "procs.tsv").write_text("call-engine\t21\n")
            (d / "metrics" / "call-engine.before.prom").write_text("rtp_packets_in_total 0\n")
            (d / "metrics" / "call-engine.after.prom").write_text("rtp_packets_in_total 300\n")
            times = ["10:00:01", "10:00:02", "10:00:03"]
            (d / "pidstat.txt").write_text(pidstat_lines([(tm, 21, 50.0, 1000, "call-engine") for tm in times]))
            row = collect.build_row(d)
        self.assertEqual(row["engine_profile"], "media-engine")
        self.assertEqual(row["cpu"]["media-engine"]["p95"], 50.0)

    def test_boundaries_pass(self):
        r = good_row()
        r["booked_pct"], r["decide_p95_ms"] = 99.0, 799.0
        self.assertTrue(collect.judge(r)[0])

    def test_pass2_limit(self):
        r = good_row()
        r["decide_p95_ms"] = 1000.0
        self.assertFalse(collect.judge(r, 1)[0])
        self.assertTrue(collect.judge(r, 2)[0])

    def test_vad_counters_zero_pass_any_increase_fails(self):
        r = good_row()
        r.update({"vad_chunks_skipped": 0.0, "vad_queue_overflow": 0.0, "vad_errors": 0.0})
        self.assertEqual(collect.judge(r), (True, []))
        for key, metric in (("vad_chunks_skipped", "vad_chunks_skipped_total"),
                            ("vad_queue_overflow", "vad_queue_overflow_total"), ("vad_errors", "vad_errors_total")):
            r = good_row()
            r[key] = 3.0
            ok, why = collect.judge(r)
            self.assertFalse(ok, key)
            self.assertEqual(why, [f"{metric} +3"])
            r[key] = None                          # failed scrape
            self.assertEqual(collect.judge(r)[1], [f"{metric}: no data"])

    def test_missing_data_fails_closed(self):
        r = {"cpu": {}}
        ok, why = collect.judge(r)
        self.assertFalse(ok)
        self.assertEqual(len(why), 6)


class EndToEnd(unittest.TestCase):
    def write_step(self, root, n, reasons, timeouts=0, dropped=0, rtp_in=300):
        d = Path(root) / f"step-{n}"
        (d / "metrics").mkdir(parents=True)
        (d / "calls").mkdir()
        (d / "meta.json").write_text(json.dumps({"concurrency": n, "rate": 1, "calls_expected": len(reasons), "sipp_rc": 0}))
        (d / "metrics" / "media-engine.before.prom").write_text("sip_rejects_total 1\nplayout_dropped_frames_total 4\nrtp_packets_in_total 10\n")
        (d / "metrics" / "media-engine.after.prom").write_text(f"sip_rejects_total {1 + timeouts}\nplayout_dropped_frames_total {4 + dropped}\nrtp_packets_in_total {10 + rtp_in * len(reasons)}\n")
        (d / "metrics" / "voice-app.before.prom").write_text("voiceapp_calls_total{reason=\"booked\"} 0\n")
        (d / "metrics" / "voice-app.after.prom").write_text('voiceapp_calls_total{reason="booked"} 3\n')
        (d / "procs.tsv").write_text("media-engine\t100\nvoice-app\t200\n")
        (d / "pidstat.txt").write_text(PIDSTAT)
        for i, r in enumerate(reasons):
            (d / "calls" / f"{i}.json").write_text(json.dumps(
                {"reason": r, "first_prompt_ms": 100 + i, "turns": [{"timing": {"speechEndToDecisionMs": 10 * (i + 1)}}, {"timing": {}}]}))
        return d

    def test_row_and_cli(self):
        with tempfile.TemporaryDirectory() as t:
            self.write_step(t, 5, ["booked"] * 3)
            self.write_step(t, 10, ["booked", "booked", "transfer"], timeouts=2, dropped=1)
            rows = [collect.build_row(d) for d in collect.step_dirs(t)]
            self.assertEqual([r["concurrency"] for r in rows], [5, 10])
            self.assertEqual(rows[0]["booked_pct"], 100.0)
            self.assertEqual(rows[0]["sip_rejects"], 0)
            self.assertEqual(rows[0]["decide_p95_ms"], 29.0)
            self.assertEqual(rows[0]["rtp_in_per_call"], 300.0)
            self.assertEqual(rows[0]["first_prompt_p50_ms"], 101.0)
            self.assertEqual(rows[0]["cpu"]["media-engine"]["max"], 30.0)
            self.assertEqual(rows[0]["cpu"]["media-engine"]["rss_mb"], 4.0)
            self.assertIsNone(rows[0]["cpu"]["decision-engine"]["p95"])
            self.assertEqual(rows[0]["calls_completed"], 3)
            self.assertEqual(rows[0]["fail_reasons"], [])
            self.assertTrue(rows[0]["pass"])
            self.assertFalse(rows[1]["pass"])
            self.assertAlmostEqual(rows[1]["booked_pct"], 66.666, places=2)
            self.assertEqual(rows[1]["sip_rejects"], 2)
            self.assertEqual(rows[1]["playout_dropped"], 1)
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(collect.main([t]), 1)
            self.assertTrue((Path(t) / "summary.json").exists())
            md = collect.render_markdown(rows)
            self.assertIn("FAIL", md)
            self.assertIn("| 5 |", md)

    def test_missing_step_data(self):
        with tempfile.TemporaryDirectory() as t:
            (Path(t) / "step-5").mkdir()
            row = collect.build_row(Path(t) / "step-5")
            self.assertFalse(row["pass"])
            self.assertIsNone(row["booked_pct"])
            collect.render_markdown([row])

    def test_lazy_counters_absent_means_zero(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write_step(t, 5, ["booked"])
            (d / "metrics" / "media-engine.after.prom").write_text("rtp_packets_in_total 400\n")
            (d / "metrics" / "media-engine.before.prom").write_text("rtp_packets_in_total 0\n")
            row = collect.build_row(d)
            self.assertEqual(row["sip_rejects"], 0)
            self.assertEqual(row["playout_dropped"], 0)
            (d / "metrics" / "media-engine.after.prom").unlink()   # failed scrape: no data, not zero
            self.assertIsNone(collect.build_row(d)["sip_rejects"])

    def test_vad_counters_from_metrics(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write_step(t, 5, ["booked"] * 3)
            # No VAD metrics at all (VAD off): counted as zero, the step passes.
            row = collect.build_row(d)
            self.assertEqual((row["vad_chunks_skipped"], row["vad_queue_overflow"], row["vad_errors"]), (0, 0, 0))
            self.assertTrue(row["pass"], row["fail_reasons"])
            self.assertIn("VAD chunks skipped", collect.render_markdown([row]))
            ce = d / "metrics" / "media-engine"
            base = Path(f"{ce}.before.prom").read_text()
            after = Path(f"{ce}.after.prom").read_text()
            Path(f"{ce}.before.prom").write_text(base + "vad_chunks_skipped_total 5\nvad_queue_overflow_total 0\nvad_errors_total 0\n")
            Path(f"{ce}.after.prom").write_text(after + "vad_chunks_skipped_total 5\nvad_queue_overflow_total 0\nvad_errors_total 0\n")
            row = collect.build_row(d)
            self.assertTrue(row["pass"], row["fail_reasons"])
            # A skip during the step fails it and shows in the table.
            Path(f"{ce}.after.prom").write_text(after + "vad_chunks_skipped_total 17\nvad_queue_overflow_total 0\nvad_errors_total 0\n")
            row = collect.build_row(d)
            self.assertEqual(row["vad_chunks_skipped"], 12)
            self.assertFalse(row["pass"])
            self.assertEqual(row["fail_reasons"], ["vad_chunks_skipped_total +12"])
            self.assertIn("| 12 |", collect.render_markdown([row]))

    def test_empty_and_zero_sample_scrape_is_no_data(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write_step(t, 5, ["booked"])
            (d / "metrics" / "media-engine.after.prom").write_text("")
            self.assertIsNone(collect.build_row(d)["sip_rejects"])
            (d / "metrics" / "media-engine.after.prom").write_text("# HELP x y\n# TYPE x counter\n")
            row = collect.build_row(d)
            self.assertIsNone(row["playout_dropped"])
            self.assertFalse(row["pass"])

    def test_fresh_engine_empty_before_scrape_is_zero_baseline(self):
        # media-engine registers counters lazily: a /metrics scrape before the first call is a valid, empty 200.
        with tempfile.TemporaryDirectory() as t:
            d = self.write_step(t, 5, ["booked"])
            (d / "metrics" / "media-engine.before.prom").write_text("")
            (d / "metrics" / "media-engine.after.prom").write_text("rtp_packets_in_total 300\nrtp_packets_out_total 100\nsip_invites_total 3\n")
            row = collect.build_row(d)
            self.assertEqual(row["sip_rejects"], 0)
            self.assertEqual(row["playout_dropped"], 0)
            self.assertEqual(row["restarted"], [])
            self.assertTrue(row["pass"], row["fail_reasons"])
            (d / "metrics" / "media-engine.after.prom").write_text("")   # empty AFTER is still no data
            self.assertIsNone(collect.build_row(d)["sip_rejects"])

    def test_answered_calls_with_stalled_rtp_fail(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write_step(t, 5, ["booked"] * 3, rtp_in=20)   # calls answered, RTP stopped early
            row = collect.build_row(d)
            self.assertEqual(row["rtp_in_per_call"], 20.0)
            self.assertFalse(row["pass"])
            self.assertIn("rtp_packets_in", " ".join(row["fail_reasons"]))
            ok = self.write_step(t, 10, ["booked"] * 3, rtp_in=100)   # exactly the floor passes
            self.assertTrue(collect.build_row(ok)["pass"])

    def test_restart_detected_fails(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write_step(t, 5, ["booked"])
            (d / "metrics" / "media-engine.before.prom").write_text("rtp_packets_in_total 500\n")
            (d / "metrics" / "media-engine.after.prom").write_text("rtp_packets_in_total 20\n")
            row = collect.build_row(d)
            self.assertEqual(row["restarted"], ["media-engine"])
            self.assertFalse(row["pass"])
        self.assertFalse(collect.restart_detected(None, {("a_total", ()): 1.0}))

    def test_booked_over_100_is_data_error(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write_step(t, 5, ["booked"] * 3)
            meta = json.loads((d / "meta.json").read_text())
            meta["calls_expected"] = 2
            (d / "meta.json").write_text(json.dumps(meta))
            row = collect.build_row(d)
            self.assertGreater(row["booked_pct"], 100)
            self.assertFalse(row["pass"])
            self.assertIn("data error", " ".join(row["fail_reasons"]))

    def test_no_steps(self):
        with tempfile.TemporaryDirectory() as t:
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(collect.main([t]), 2)


def pidstat_lines(rows):
    """rows: [(time, pid, cpu, rss, command)] -> pidstat -h -u -r -l text."""
    head = "# Time        UID       PID    %usr %system  %guest   %wait    %CPU   CPU  minflt/s  majflt/s     VSZ     RSS   %MEM  Command\n"
    return head + "".join(
        f"{t}     1000  {pid:>8}    {cpu/2:.2f}    {cpu/2:.2f}    0.00    0.00  {cpu:6.2f}     3      0.00      0.00  900000  {rss:>7}   0.10  {cmd}\n"
        for t, pid, cpu, rss, cmd in rows)


SPAWN = "/home/u/voice-app/.venv/bin/python -c from multiprocessing.spawn import spawn_main; spawn_main(tracker_fd=5, pipe_handle=7) --multiprocessing-fork"


class PerWorker(unittest.TestCase):
    def write_workers(self, root, before, after, svc="voice-app"):
        m = Path(root) / "metrics"
        m.mkdir(parents=True, exist_ok=True)
        for k, (b, a) in enumerate(zip(before, after)):
            (m / f"{svc}.{k}.before.prom").write_text(b)
            (m / f"{svc}.{k}.after.prom").write_text(a)

    def test_sums_per_worker_counters(self):
        with tempfile.TemporaryDirectory() as t:
            self.write_workers(t, ['voiceapp_calls_total{reason="booked"} 1\n'] * 3,
                               ['voiceapp_calls_total{reason="booked"} 4\n', 'voiceapp_calls_total{reason="booked"} 6\n',
                                'voiceapp_calls_total{reason="booked"} 11\n'])
            b = collect.load_service_samples(Path(t) / "metrics", "voice-app", "before")
            a = collect.load_service_samples(Path(t) / "metrics", "voice-app", "after")
            self.assertEqual(len(a), 3)
            self.assertEqual(collect.delta(b, a, "voiceapp_calls_total"), 3 + 5 + 10)
            self.assertFalse(collect.restart_detected(b, a))

    def test_histogram_sums_workers(self):
        w = 'h_bucket{le="100"} %d\nh_bucket{le="+Inf"} %d\n'
        b = [collect.parse_prometheus(w % (0, 0))] * 2
        a = [collect.parse_prometheus(w % (10, 10)), collect.parse_prometheus(w % (0, 10))]
        self.assertEqual(collect.histogram_quantile(b, a, "h", 0.5), 100.0)
        self.assertTrue(math.isinf(collect.histogram_quantile(b, a, "h", 0.9)))

    def test_restart_in_one_worker_is_detected(self):
        with tempfile.TemporaryDirectory() as t:
            self.write_workers(t, ["c_total 5\n", "c_total 5\n"], ["c_total 9\n", "c_total 1\n"])
            b = collect.load_service_samples(Path(t) / "metrics", "voice-app", "before")
            a = collect.load_service_samples(Path(t) / "metrics", "voice-app", "after")
            self.assertTrue(collect.restart_detected(b, a))

    def test_single_file_still_works(self):
        with tempfile.TemporaryDirectory() as t:
            m = Path(t) / "metrics"
            m.mkdir()
            (m / "voice-app.before.prom").write_text("c_total 5\n")
            (m / "voice-app.after.prom").write_text("c_total 8\n")
            b = collect.load_service_samples(m, "voice-app", "before")
            a = collect.load_service_samples(m, "voice-app", "after")
            self.assertEqual((len(b), len(a)), (1, 1))
            self.assertEqual(collect.delta(b, a, "c_total"), 3)
            self.assertEqual(collect.load_service_samples(m, "voice-app", "nope"), [])
            self.assertEqual(collect.load_service_samples(m, "other", "after"), [])

    def test_worker_files_sorted_numerically(self):
        with tempfile.TemporaryDirectory() as t:
            self.write_workers(t, [f"c_total {k}\n" for k in range(11)], [f"c_total {k}\n" for k in range(11)])
            a = collect.load_service_samples(Path(t) / "metrics", "voice-app", "after")
            self.assertEqual([collect.metric_total(s, "c_total") for s in a], list(range(11)))

    def test_pidstat_sums_worker_cpu(self):
        txt = pidstat_lines([(t, pid, 50.0, 1000, SPAWN) for t in ("10:00:01", "10:00:02") for pid in (11, 12, 13, 14)]
                            + [("10:00:01", 99, 7.0, 500, "uvicorn --factory decision_engine.api:app")])
        # by pid (how load_ladder.sh does it: spawn children's command lines say nothing about voice_app)
        r = collect.parse_pidstat(txt, {"11": "voice-app", "12": "voice-app", "13": "voice-app", "14": "voice-app", "99": "decision-engine"})
        self.assertEqual(r["voice-app"]["cpu"], [200.0, 200.0])
        self.assertEqual(r["voice-app"]["rss_kb"], [4000.0, 4000.0])
        self.assertEqual(r["decision-engine"]["cpu"], [7.0])

    def test_pidstat_matches_command_pattern(self):
        txt = pidstat_lines([("10:00:01", 11, 50.0, 1000, "/x/python -m voice_app.serve"),
                             ("10:00:01", 12, 30.0, 1000, "/x/python -m uvicorn --factory voice_app.app:create_app --port 8100"),
                             ("10:00:01", 13, 9.0, 1000, "/x/python -m uvicorn --factory decision_engine.api:app")])
        r = collect.parse_pidstat(txt, {})
        self.assertEqual(r["voice-app"]["cpu"], [80.0])
        self.assertNotIn("decision-engine", r)

    def write_step(self, root, n, cpu, workers=None, meta_extra=None, samples=None):
        d = Path(root) / f"step-{n}"
        (d / "metrics").mkdir(parents=True)
        (d / "calls").mkdir()
        meta = {"concurrency": n, "rate": 1, "calls_expected": 3, "sipp_rc": 0}
        meta.update(meta_extra or {})
        (d / "meta.json").write_text(json.dumps(meta))
        (d / "procs.tsv").write_text("voice-app\t11\nvoice-app\t12\n")
        times = samples or ["10:00:01", "10:00:02", "10:00:03"]
        (d / "pidstat.txt").write_text(pidstat_lines([(tm, pid, c, 1000, SPAWN) for tm, c in zip(times, cpu) for pid in (11, 12)]))
        names = ["voice-app"] if workers is None else [f"voice-app.{k}" for k in range(workers)]
        for name in names:
            (d / "metrics" / f"{name}.before.prom").write_text('voiceapp_calls_total{reason="booked"} 0\n')
            (d / "metrics" / f"{name}.after.prom").write_text('voiceapp_calls_total{reason="booked"} 2\n')
        return d

    def test_calls_per_core(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write_step(t, 100, [25.0, 25.0, 25.0])      # two pids x 25 % = 50 % of voice-app
            row = collect.build_row(d)
            self.assertEqual(row["cpu"]["voice-app"]["mean"], 50.0)
            self.assertEqual(row["calls_per_voiceapp_core"], 200.0)
            self.assertEqual(row["voiceapp_workers"], 1)
            self.assertEqual(row["calls_completed"], 2)

    def test_calls_per_core_uses_held_phase_and_worker_count(self):
        from datetime import datetime
        start = datetime(2026, 12, 6, 10, 0, 0).timestamp()   # pidstat started 10:00:00, first report 10:00:01
        with tempfile.TemporaryDirectory() as t:
            # samples 1..5 s after start; held window 2..3 s (inclusive) = the two 50+50 % samples
            d = self.write_step(t, 100, [5.0, 50.0, 50.0, 5.0, 5.0], workers=3,
                                meta_extra={"held_start_s": 2, "held_end_s": 3, "pidstat_interval_s": 1, "pidstat_start_epoch": start},
                                samples=["10:00:01", "10:00:02", "10:00:03", "10:00:04", "10:00:05"])
            row = collect.build_row(d)
            self.assertEqual(row["voiceapp_workers"], 3)
            self.assertEqual(row["calls_completed"], 6)
            self.assertEqual(row["voiceapp_cpu_held_mean"], 100.0)
            self.assertEqual(row["calls_per_voiceapp_core"], 100.0)

    def test_held_window_without_start_epoch_offsets_one_interval(self):
        with tempfile.TemporaryDirectory() as t:
            # no Time-based start: sample i is (i+1) s after start, so 2..3 s = samples 1 and 2
            d = self.write_step(t, 100, [5.0, 50.0, 50.0, 5.0], meta_extra={"held_start_s": 2, "held_end_s": 3, "pidstat_interval_s": 1})
            self.assertEqual(collect.build_row(d)["voiceapp_cpu_held_mean"], 100.0)

    def test_incomplete_samples_are_dropped_and_counted(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write_step(t, 100, [25.0, 25.0, 25.0])
            lines = (d / "pidstat.txt").read_text().splitlines(keepends=True)
            kept = [ln for ln in lines if not (ln.startswith("10:00:02") and " 12 " in ln)]   # worker pid 12 missing at 10:00:02
            self.assertEqual(len(kept), len(lines) - 1)
            (d / "pidstat.txt").write_text("".join(kept))
            row = collect.build_row(d)
            self.assertEqual(row["cpu_samples_incomplete"], 1)
            self.assertEqual(row["voiceapp_cpu_held_mean"], 50.0)    # the 25 % half-sample is not averaged in
            self.assertEqual(row["calls_per_voiceapp_core"], 200.0)
            self.assertIn("incomplete CPU samples", collect.render_markdown([row]))
            ok = collect.build_row(self.write_step(Path(t) / "ok", 100, [25.0] * 3))
            self.assertEqual(ok["cpu_samples_incomplete"], 0)

    def test_held_window_without_samples_is_no_data(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write_step(t, 100, [50.0] * 3, meta_extra={"held_start_s": 20, "held_end_s": 30, "pidstat_interval_s": 1})
            row = collect.build_row(d)
            self.assertIsNone(row["calls_per_voiceapp_core"])

    def test_no_cpu_data_gives_none_and_renders(self):
        with tempfile.TemporaryDirectory() as t:
            (Path(t) / "step-5").mkdir()
            row = collect.build_row(Path(t) / "step-5")
            self.assertIsNone(row["calls_per_voiceapp_core"])
            self.assertIn("calls / voice-app core", collect.render_markdown([row]))

    def test_restart_in_one_worker_fails_row(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write_step(t, 10, [10.0] * 3, workers=2)
            (d / "metrics" / "voice-app.0.before.prom").write_text("c_total 9\n")
            (d / "metrics" / "voice-app.0.after.prom").write_text("c_total 1\n")
            row = collect.build_row(d)
            self.assertEqual(row["restarted"], ["voice-app"])
            self.assertFalse(row["pass"])

    def test_missing_worker_scrape_is_no_data(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write_step(t, 10, [10.0] * 3, workers=3)
            (d / "metrics" / "voice-app.2.after.prom").unlink()     # failed scrape of worker 2
            self.assertIsNone(collect.build_row(d)["calls_completed"])


class AwsProfile(unittest.TestCase):
    def aws_row(self):
        r = good_row()
        r.update({"first_prompt_p95_ms": 500.0, "app_cores": 96, "cores": 32,
                  "cpu": {"media-engine": {"p95": 100.0}, "app-box": {"p95": 100.0}}})
        return r

    def test_profiles_keep_local_values(self):
        loc = collect.resolve_limits(1)
        self.assertEqual((loc["decide_p95_ms"], loc["first_prompt_p95_ms"], loc["app_cpu"]), (800.0, None, False))
        self.assertEqual(collect.resolve_limits(2)["decide_p95_ms"], 1500.0)
        aws = collect.resolve_limits(1, "aws")
        self.assertEqual((aws["decide_p95_ms"], aws["first_prompt_p95_ms"], aws["app_cpu"]), (1500.0, 1000.0, True))
        self.assertEqual(collect.resolve_limits(1, "aws", 900.0, 400.0)["first_prompt_p95_ms"], 400.0)

    def test_local_ignores_first_prompt_and_app_cpu(self):
        r = self.aws_row()
        r["first_prompt_p95_ms"], r["cpu"]["app-box"]["p95"] = 99999.0, 99999.0
        self.assertTrue(collect.judge(r)[0])

    def test_aws_boundaries_are_inclusive(self):
        lim = collect.resolve_limits(1, "aws")
        r = self.aws_row()
        r["decide_p95_ms"], r["first_prompt_p95_ms"] = 1500.0, 1000.0
        r["cpu"]["app-box"]["p95"] = 0.8 * 100 * 96
        self.assertEqual(collect.judge(r, 1, lim), (True, []))
        r["decide_p95_ms"] = 1500.5
        self.assertEqual(collect.judge(r, 1, lim)[1], ["decision p95 1500 ms > 1500 ms"])
        r = self.aws_row()
        r["first_prompt_p95_ms"] = 1001.0
        self.assertEqual(collect.judge(r, 1, lim)[1], ["first prompt p95 1001 ms > 1000 ms"])

    def test_engine_cpu_is_percent_of_box(self):
        lim = collect.resolve_limits(1, "aws")
        r = self.aws_row()
        r["cpu"]["media-engine"]["p95"] = 0.70 * 100 * 32 - 1       # 32-core box
        self.assertTrue(collect.judge(r, 1, lim)[0])
        r["cpu"]["media-engine"]["p95"] = 0.70 * 100 * 32
        self.assertFalse(collect.judge(r, 1, lim)[0])

    def test_app_box_cpu_rule(self):
        lim = collect.resolve_limits(1, "aws")
        r = self.aws_row()
        r["cpu"]["app-box"]["p95"] = 0.8 * 100 * 96 + 1
        ok, why = collect.judge(r, 1, lim)
        self.assertFalse(ok)
        self.assertTrue(why[0].startswith("app box CPU 7681% > 80% of 96 cores"), why)
        r["app_cores"] = None
        self.assertEqual(collect.judge(r, 1, lim)[1], ["app box cores: not given (meta app_cores or --app-cores)"])
        r = self.aws_row()
        r["cpu"]["app-box"]["p95"] = None
        self.assertEqual(collect.judge(r, 1, lim)[1], ["app box CPU: no data"])

    def test_first_prompt_missing_fails_closed_only_when_limited(self):
        r = self.aws_row()
        r["first_prompt_p95_ms"] = None
        self.assertTrue(collect.judge(r)[0])
        self.assertEqual(collect.judge(r, 1, collect.resolve_limits(1, "aws"))[1], ["first prompt p95: no data"])


class Scenarios(unittest.TestCase):
    """Outbound steps: call logs are tied to a scenario through engineCallId <-> outbound.jsonl callId."""

    def write(self, root, inbound, outbound, *, hosts=False, app_cores=None, cores=32, refused=0, errors=0):
        """inbound: list of reasons; outbound: list of (scenario, reason) -> one 201 line and one call log each."""
        d = Path(root) / "step-100"
        (d / "calls").mkdir(parents=True)
        meta = {"concurrency": 100, "rate": 10, "calls_expected": len(inbound), "cores": cores, "sipp_rc": 0}
        if app_cores:
            meta["app_cores"] = app_cores
        (d / "meta.json").write_text(json.dumps(meta))
        eng, app = (d / "hosts" / "engine", d / "hosts" / "app") if hosts else (d, d)
        for h in {eng, app}:
            (h / "metrics").mkdir(parents=True, exist_ok=True)
        n = len(inbound) + len(outbound)
        (eng / "metrics" / "media-engine.before.prom").write_text("rtp_packets_in_total 0\n")
        (eng / "metrics" / "media-engine.after.prom").write_text(f"sip_rejects_total 0\nplayout_dropped_frames_total 0\nrtp_packets_in_total {300 * n}\n")
        (app / "metrics" / "voice-app.before.prom").write_text("voiceapp_calls_total 0\n")
        (app / "metrics" / "voice-app.after.prom").write_text(f"voiceapp_calls_total {n}\n")
        (eng / "procs.tsv").write_text("media-engine\t100\n")
        (app / "procs.tsv").write_text(("" if app is eng else "") + "voice-app\t200\ndecision-engine\t300\n" if app is not eng else "media-engine\t100\nvoice-app\t200\ndecision-engine\t300\n")
        times = ["10:00:01", "10:00:02", "10:00:03"]
        ps_eng = [(t, 100, 500, 1000, "media-engine") for t in times]
        ps_app = [(t, 200, 3000, 2000, "voice-app") for t in times] + [(t, 300, 600, 1000, "decision-engine") for t in times]
        (eng / "pidstat.txt").write_text(pidstat_lines(ps_eng + (ps_app if app is eng else [])))
        if app is not eng:
            (app / "pidstat.txt").write_text(pidstat_lines(ps_app))
        i = 0
        for r in inbound:
            (d / "calls" / f"{i}.json").write_text(json.dumps({"reason": r, "first_prompt_ms": 400, "turns": [{"timing": {"speechEndToDecisionMs": 300}}]}))
            i += 1
        lines = []
        for k, (sc, r) in enumerate(outbound):
            lines.append(json.dumps({"callId": f"c{k}", "scenario": sc, "accepted": True}))
            (d / "calls" / f"{i}.json").write_text(json.dumps({"reason": r, "engineCallId": f"c{k}", "first_prompt_ms": 600,
                                                                  "turns": [{"timing": {"speechEndToDecisionMs": 500}}]}))
            i += 1
        lines += [json.dumps({"scenario": "person", "accepted": False, "status": 429})] * refused   # refused: not started
        lines += [json.dumps({"scenario": "voicemail", "accepted": False, "status": 503})] * errors
        (d / "outbound.jsonl").write_text("\n".join(lines) + "\n")
        return d

    def test_expected_reason_map(self):
        self.assertEqual(collect.EXPECTED_REASONS, {"inbound": "booked", "person": "booked", "voicemail": "voicemail_left",
                                                    "voicemail-after-ringtone": "voicemail_left", "screener": "screened"})

    def test_expect_override_changes_verdict_and_report(self):
        out = [("person", "agent_hold")] * 50 + [("voicemail", "voicemail_left")] * 50
        with tempfile.TemporaryDirectory() as t:
            d = self.write(t, [], out)
            default = collect.build_row(d)
            self.assertFalse(default["pass"])                       # default: person must end booked
            self.assertEqual(default["scenarios"]["person"]["expected_reason"], "booked")
            row = collect.build_row(d, expect={"person": "agent_hold"})
            self.assertTrue(row["pass"], row["fail_reasons"])
            self.assertEqual(row["scenarios"]["person"]["expected_reason"], "agent_hold")
            self.assertEqual(row["scenarios"]["voicemail"]["expected_reason"], "voicemail_left")   # others untouched
            md = collect.render_markdown([row], expect={"person": "agent_hold"})
            self.assertIn("person -> agent_hold", md)
            self.assertIn("voicemail -> voicemail_left", md)
            self.assertIn("person -> booked", collect.render_markdown([default]))
            self.assertEqual(collect.EXPECTED_REASONS["person"], "booked")   # the module default is never mutated

    def test_expect_cli_option(self):
        out = [("person", "agent_hold")] * 10
        with tempfile.TemporaryDirectory() as t:
            self.write(t, [], out)
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(collect.main([t, "--no-write"]), 1)
                self.assertEqual(collect.main([t, "--no-write", "--expect", "person=agent_hold"]), 0)
                self.assertEqual(collect.main([t, "--no-write", "--expect", "person=booked", "--expect", "person=agent_hold"]), 0)

    def test_expect_rejects_bad_values(self):
        for bad in ("person", "=x", "person=", "person= ", "nobody=booked"):
            with self.assertRaises(ValueError, msg=bad):
                collect.parse_expect([bad])
        self.assertEqual(collect.parse_expect(["person=agent_hold", "screener=screened"]), {"person": "agent_hold", "screener": "screened"})
        self.assertEqual(collect.parse_expect([]), {})
        with tempfile.TemporaryDirectory() as t, contextlib.redirect_stderr(io.StringIO()):
            self.write(t, [], [("person", "booked")])
            for bad in ("nobody=x", "person="):
                with self.assertRaises(SystemExit) as cm:
                    collect.main([t, "--no-write", "--expect", bad])
                self.assertEqual(cm.exception.code, 2)

    def test_mixed_step_passes_per_scenario(self):
        out = [("person", "booked")] * 3 + [("voicemail", "voicemail_left")] * 2 + [("voicemail-after-ringtone", "voicemail_left"), ("screener", "screened")]
        with tempfile.TemporaryDirectory() as t:
            d = self.write(t, ["booked"] * 10, out)
            row = collect.build_row(d, 1, collect.resolve_limits(1, "aws"), app_cores=96)
        self.assertEqual(row["fail_reasons"], [])
        sc = row["scenarios"]
        self.assertEqual(sc["inbound"]["started"], 10)
        self.assertEqual(sc["person"]["started"], 3)
        self.assertEqual(sc["screener"]["pct"], 100.0)
        self.assertEqual(row["rtp_in_per_call"], 300.0)
        self.assertEqual(sc["voicemail"]["first_prompt_p95_ms"], 600.0)
        self.assertEqual(row["cpu"]["app-box"]["p95"], 3600.0)

    def test_one_scenario_below_99_fails_even_if_overall_is_high(self):
        out = [("person", "booked")] * 99 + [("voicemail", "voicemail_left"), ("voicemail", "unknown_answer")]
        with tempfile.TemporaryDirectory() as t:
            d = self.write(t, ["booked"] * 100, out)
            row = collect.build_row(d)
        self.assertFalse(row["pass"])
        self.assertEqual([w for w in row["fail_reasons"] if "%" in w], ["voicemail voicemail_left 50.0% < 99%"])
        self.assertEqual(row["scenarios"]["inbound"]["pct"], 100.0)

    def test_wrong_reason_for_scenario_does_not_count(self):
        # screener ending `booked` is not the expected `screened`
        with tempfile.TemporaryDirectory() as t:
            d = self.write(t, [], [("screener", "booked")])
            row = collect.build_row(d)
        self.assertEqual(row["scenarios"]["screener"]["pct"], 0.0)
        self.assertNotIn("inbound", row["scenarios"])
        self.assertIn("screener screened 0.0% < 99%", row["fail_reasons"])

    def test_inbound_only_step_is_unchanged(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write(t, ["booked"] * 3, [])
            (d / "outbound.jsonl").unlink()
            row = collect.build_row(d)
        self.assertEqual(list(row["scenarios"]), ["inbound"])
        self.assertEqual(row["booked_pct"], 100.0)

    def test_no_logs_at_all_is_no_data(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write(t, [], [])
            row = collect.build_row(d)
        self.assertIn("booked%: no data", row["fail_reasons"])

    def test_two_hosts_and_cli_flags(self):
        out = [("person", "booked")] * 2
        with tempfile.TemporaryDirectory() as t:
            d = self.write(t, ["booked"] * 2, out, hosts=True)
            row = collect.build_row(d, 1, collect.resolve_limits(1, "aws"), app_cores=96)
            self.assertEqual(row["hosts"], [".", "app", "engine"])
            self.assertEqual(row["cpu"]["media-engine"]["p95"], 500.0)
            self.assertEqual(row["cpu"]["voice-app"]["p95"], 3000.0)
            self.assertEqual(row["cpu"]["app-box"]["p95"], 3600.0)
            self.assertEqual(row["calls_completed"], 4)
            self.assertEqual(row["rtp_in_per_call"], 300.0)
            self.assertEqual(row["fail_reasons"], [])
            # CLI: aws profile without --app-cores fails closed; with it passes; --engine-cores 8 makes 500% >= 70% of 4 cores
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(collect.main(["--profile", "aws", "--no-write", t]), 1)
                self.assertEqual(collect.main(["--profile", "aws", "--app-cores", "96", "--no-write", t]), 0)
                self.assertEqual(collect.main(["--profile", "aws", "--app-cores", "96", "--engine-cores", "4", "--no-write", t]), 1)
                # first prompt is judged on inbound calls only (400 ms here); the outbound person calls (600 ms) are not gated
                self.assertEqual(collect.main(["--profile", "aws", "--app-cores", "96", "--first-prompt-p95-ms", "500", "--no-write", t]), 0)
                self.assertEqual(collect.main(["--profile", "aws", "--app-cores", "96", "--first-prompt-p95-ms", "300", "--no-write", t]), 1)

    def test_one_host_missing_worker_scrape_is_no_data(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write(t, ["booked"], [("person", "booked")], hosts=True)
            (d / "hosts" / "app" / "metrics" / "voice-app.after.prom").unlink()
            row = collect.build_row(d)
        self.assertIsNone(row["calls_completed"])

    def test_markdown_lists_scenarios(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write(t, ["booked"], [("person", "booked")])
            row = collect.build_row(d)
        md = collect.render_markdown([row], 1, collect.resolve_limits(1, "aws"))
        self.assertIn("inbound 100.0; person 100.0", md)
        self.assertIn("Per scenario:", md)
        self.assertIn("first prompt p95 <= 1000 ms", md)

    def test_refused_and_failed_posts_are_counted_and_fail_the_step(self):
        out = [("person", "booked")] * 199 + [("voicemail", "voicemail_left")]
        with tempfile.TemporaryDirectory() as t:
            d = self.write(t, ["booked"] * 2, out, refused=2)          # 2 of 202 attempts = 0.99%: within the threshold
            row = collect.build_row(d)
        self.assertEqual((row["outbound_attempts"], row["outbound_refused"], row["outbound_errors"]), (202, 2, 0))
        self.assertEqual(row["scenarios"]["person"]["refused"], 2)
        self.assertEqual(row["fail_reasons"], [])
        with tempfile.TemporaryDirectory() as t:
            d = self.write(t, ["booked"] * 2, out, refused=3)          # 3 of 203 = 1.5%
            row = collect.build_row(d)
        self.assertEqual(row["fail_reasons"], ["outbound 429 refused 3/203 (1.5%) > 1%"])
        with tempfile.TemporaryDirectory() as t:
            d = self.write(t, ["booked"] * 2, out, errors=1)           # one 503: any non-201/429 fails
            row = collect.build_row(d)
        self.assertEqual(row["scenarios"]["voicemail"]["errors"], 1)
        self.assertEqual(row["fail_reasons"], ["outbound POST errors 1 (non-201/429 answers) > 0"])

    def test_scenario_with_only_refused_attempts_is_no_data(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write(t, ["booked"], [], errors=2)
            row = collect.build_row(d)
        self.assertEqual(row["scenarios"]["voicemail"]["started"], 0)
        self.assertIn("voicemail voicemail_left%: no data", row["fail_reasons"])

    def test_outbound_only_step_skips_first_prompt(self):
        # aws profile, no inbound scenario: the outbound first prompts (5 s here) are not gated
        with tempfile.TemporaryDirectory() as t:
            d = self.write(t, [], [("voicemail", "voicemail_left")] * 3, app_cores=96)
            for f in (d / "calls").glob("*.json"):
                log = json.loads(f.read_text())
                log["first_prompt_ms"] = 5000
                f.write_text(json.dumps(log))
            meta = json.loads((d / "meta.json").read_text())
            del meta["calls_expected"]
            (d / "meta.json").write_text(json.dumps(meta))
            row = collect.build_row(d, 1, collect.resolve_limits(1, "aws"))
        self.assertNotIn("inbound", row["scenarios"])
        self.assertEqual(row["first_prompt_p95_ms"], 5000.0)
        self.assertEqual(row["fail_reasons"], [])

    def test_missing_generator_and_failed_hook_fail_the_step(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write(t, ["booked"] * 3, [])
            meta = json.loads((d / "meta.json").read_text())
            meta.update(sipp_generators_expected=4, sipp_generators_reporting=3, hook_rc={"bg": 0, "end": 2})
            (d / "meta.json").write_text(json.dumps(meta))
            row = collect.build_row(d)
        self.assertEqual(row["fail_reasons"], ["load generators: 3 of 4 reported their calls (see sipp.<i>.log)",
                                               "step hook end exited 2"])

    def test_aws_needs_engine_cores(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write(t, ["booked"], [], cores=None, app_cores=96)
            row = collect.build_row(d, 1, collect.resolve_limits(1, "aws"))
            self.assertEqual(row["fail_reasons"], ["engine cores: not given (meta cores or --engine-cores)"])
            row = collect.build_row(d, 1, collect.resolve_limits(1, "aws"), engine_cores=32)
            self.assertEqual(row["fail_reasons"], [])

    def test_per_host_scrapes_are_paired_within_the_host(self):
        # host app: before only; host engine: after only -> 1 before and 1 after overall, but no host has a pair
        with tempfile.TemporaryDirectory() as t:
            d = self.write(t, ["booked"], [], hosts=True)
            (d / "hosts" / "app" / "metrics" / "voice-app.after.prom").rename(d / "hosts" / "engine" / "metrics" / "voice-app.after.prom")
            row = collect.build_row(d)
        self.assertIsNone(row["calls_completed"])

    def test_app_box_drops_incomplete_samples(self):
        ps = {"voice-app": {"time": ["t1", "t2", "t3"], "cpu": [100.0, 100.0, 50.0], "npids": [2, 2, 1], "expected_pids": 2},
              "decision-engine": {"time": ["t1", "t3"], "cpu": [10.0, 10.0], "npids": [1, 1], "expected_pids": 1}}
        self.assertEqual(collect.app_box_series(ps), [110.0])     # t2 lacks decision-engine, t3 lacks a voice-app worker


class FakeCallsApi:
    """Tiny Calls API: POST /v1/calls -> 201, a call lives `life` s then turns `completed`; GET /v1/calls lists them."""

    def __init__(self, life=0.4, cap=None, status=201):
        self.life, self.cap, self.status = life, cap, status
        self.calls, self.auth, self.bodies, self.peak = {}, set(), [], 0
        outer = self

        class H(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def reply(self, code, obj):
                raw = json.dumps(obj).encode()
                self.send_response(code)
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_POST(self):
                outer.auth.add(self.headers.get("Authorization"))
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                outer.bodies.append(body)
                active = sum(1 for t in outer.calls.values() if time.monotonic() - t < outer.life)
                if outer.status != 201:
                    return self.reply(outer.status, {"error": "x"})
                if outer.cap is not None and active >= outer.cap:
                    return self.reply(429, {"error": "too_many_calls"})
                cid = f"call-{len(outer.calls)}"
                outer.calls[cid] = time.monotonic()
                outer.peak = max(outer.peak, active + 1)
                self.reply(201, {"callId": cid, "state": "dialing"})

            def do_GET(self):
                now = time.monotonic()
                self.reply(200, [{"callId": c, "state": "dialing" if now - t < outer.life else "completed"}
                                 for c, t in outer.calls.items()])

        self.srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.url = f"http://127.0.0.1:{self.srv.server_address[1]}"
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def close(self):
        self.srv.shutdown()
        self.srv.server_close()


class OutboundDriver(unittest.TestCase):
    TOKEN = "s3cr3t-token-value"

    def targets(self, t, lines=None):
        p = Path(t) / "targets.txt"
        p.write_text("\n".join(lines or ["person sip:callee@192.0.2.1:15200", "voicemail sip:callee@192.0.2.1:15201",
                                       "# comment", "screener sip:callee@192.0.2.2:15203"]) + "\n")
        return str(p)

    def run_main(self, api, t, *extra):
        out = Path(t) / "outbound.jsonl"
        env = {"CALLS_API_TOKEN": self.TOKEN}
        buf, err = io.StringIO(), io.StringIO()
        with unittest.mock.patch.dict(os.environ, env), contextlib.redirect_stdout(buf), contextlib.redirect_stderr(err):
            rc = outbound_driver.main(["--targets", self.targets(t), "--api", api.url, "--out", str(out), *extra])
        return rc, buf.getvalue(), err.getvalue(), [json.loads(x) for x in out.read_text().splitlines()]

    def test_keeps_c_up_rotates_targets_and_hides_token(self):
        api = FakeCallsApi(life=0.4)
        try:
            with tempfile.TemporaryDirectory() as t:
                rc, stdout, stderr, recs = self.run_main(api, t, "--calls", "3", "--rate", "100", "--total", "9", "--duration", "20")
        finally:
            api.close()
        self.assertEqual(rc, 0, stderr)
        self.assertEqual(len(recs), 9)
        self.assertTrue(all(r["accepted"] and r["callId"] for r in recs))
        self.assertEqual([r["scenario"] for r in recs[:4]], ["person", "voicemail", "screener", "person"])
        self.assertEqual(recs[0]["to"], "sip:callee@192.0.2.1:15200")
        self.assertLessEqual(api.peak, 3)
        self.assertEqual(api.bodies[0], {"to": "sip:callee@192.0.2.1:15200", "app": "outbound", "timeoutSecs": 30})
        self.assertEqual(api.auth, {f"Bearer {self.TOKEN}"})
        self.assertEqual(json.loads(stdout)["accepted"], 9)
        self.assertNotIn(self.TOKEN, stdout + stderr + json.dumps(recs))

    def test_rate_cap(self):
        api = FakeCallsApi(life=0.05)
        try:
            with tempfile.TemporaryDirectory() as t:
                t0 = time.monotonic()
                rc, _, _, recs = self.run_main(api, t, "--calls", "50", "--rate", "10", "--total", "6", "--duration", "20")
                took = time.monotonic() - t0
        finally:
            api.close()
        self.assertEqual(rc, 0)
        self.assertGreaterEqual(took, 0.45)        # 6 calls at 10/s with burst 1: first at 0, the 6th at 0.5 s
        self.assertLess(took, 5)

    def test_429_is_refused_not_started(self):
        api = FakeCallsApi(life=0.6, cap=2)
        try:
            with tempfile.TemporaryDirectory() as t:
                rc, stdout, _, recs = self.run_main(api, t, "--calls", "5", "--rate", "100", "--total", "4", "--duration", "20")
        finally:
            api.close()
        self.assertEqual(rc, 0)
        self.assertEqual(json.loads(stdout)["accepted"], 4)
        self.assertGreaterEqual(json.loads(stdout)["refused_429"], 1)
        self.assertTrue(any(r["status"] == 429 and not r["accepted"] and r["callId"] is None for r in recs))

    def test_unexpected_status_fails(self):
        api = FakeCallsApi(status=401)
        try:
            with tempfile.TemporaryDirectory() as t:
                rc, stdout, _, _ = self.run_main(api, t, "--calls", "1", "--rate", "5", "--duration", "0.5", "--drain-secs", "0")
        finally:
            api.close()
        self.assertEqual(rc, 1)

    def test_rate_reaches_r_above_the_loop_rate(self):
        # fake clock: 35/s for 10 s must place about 350 calls (the old burst-1 bucket capped it at 1 per 50 ms loop = 200)
        class Clock:
            t = 0.0

        class Fake:
            n = 0

            def call(self, method, path, body=None):
                if method == "GET":
                    return 200, [{"callId": f"c{k}", "state": "dialing"} for k in range(self.n)]
                self.n += 1
                return 201, {"callId": f"c{self.n - 1}"}

        def sleep(s):
            Clock.t += s
        stats = outbound_driver.run(Fake(), [("person", "sip:a@192.0.2.1")], 100000, 35.0, 10.0, None, None, "outbound", 30,
                                    None, drain_secs=0.0, clock=lambda: Clock.t, sleep=sleep)
        self.assertGreaterEqual(stats["accepted"], 345)
        self.assertLessEqual(stats["accepted"], 352)
        self.assertAlmostEqual(stats["achieved_cps"], 35.0, delta=0.6)

    def test_out_is_truncated_and_redirects_are_not_followed(self):
        class Redirect(http.server.BaseHTTPRequestHandler):
            seen = []

            def log_message(self, *a):
                pass

            def do_POST(self):
                Redirect.seen.append((self.path, self.headers.get("Authorization")))
                self.send_response(307)
                self.send_header("Location", "/elsewhere")
                self.send_header("Content-Length", "0")
                self.end_headers()
        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Redirect)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            api = outbound_driver.Api(f"http://127.0.0.1:{srv.server_address[1]}", self.TOKEN)
            self.assertEqual(api.call("POST", "/v1/calls", {})[0], 307)
        finally:
            srv.shutdown()
            srv.server_close()
        self.assertEqual([p for p, _ in Redirect.seen], ["/v1/calls"])
        api = FakeCallsApi(life=0.05)
        try:
            with tempfile.TemporaryDirectory() as t:
                (Path(t) / "outbound.jsonl").write_text('{"stale": 1}\n' * 5)
                rc, _, _, recs = self.run_main(api, t, "--calls", "2", "--rate", "100", "--total", "2", "--duration", "20")
        finally:
            api.close()
        self.assertEqual(rc, 0)
        self.assertEqual(len(recs), 2)

    def test_usage_errors(self):
        with tempfile.TemporaryDirectory() as t, contextlib.redirect_stderr(io.StringIO()):
            with unittest.mock.patch.dict(os.environ, {}, clear=True):
                self.assertEqual(outbound_driver.main(["--targets", self.targets(t), "--calls", "1", "--rate", "1"]), 2)   # no token
            with unittest.mock.patch.dict(os.environ, {"CALLS_API_TOKEN": "x"}):
                self.assertEqual(outbound_driver.main(["--targets", self.targets(t, ["bogus sip:a@b"]), "--calls", "1", "--rate", "1"]), 2)
                self.assertEqual(outbound_driver.main(["--targets", self.targets(t), "--calls", "0", "--rate", "1"]), 2)


LIB = Path(__file__).resolve().parent / "sipp_ssh.sh"
HOSTILE = "a b;rm -rf x"


class SippSshCommand(unittest.TestCase):
    """Command construction only; the remote path is unverified against a real second host."""

    def bash(self, script):
        return subprocess.run(["bash", "-c", f"source {LIB}\n{script}"], capture_output=True, text=True, timeout=20)

    def test_remote_cmd_quotes_hostile_values(self):
        r = self.bash(f'cmd="$(remote_sipp_cmd "/srv/{HOSTILE}" "h:5060;id" "1.2.3.4 x" "f $(echo y).xml" 99 5 1 3 60)"\n'
                      'cd(){ printf "CD[%s]\\n" "$@"; }; sipp(){ printf "A[%s]\\n" "$@"; }; eval "$cmd"')
        self.assertEqual(r.returncode, 0, r.stderr)
        out = r.stdout.splitlines()
        self.assertEqual(out[0], f"CD[--]")
        self.assertEqual(out[1], f"CD[/srv/{HOSTILE}/tests/sipp]")
        self.assertIn("A[h:5060;id]", out)
        self.assertIn("A[.gen/f y.xml]", out)
        self.assertIn("A[1.2.3.4 x]", out)
        self.assertIn("A[99-%u@%s]", out)
        self.assertIn("A[60s]", out)

    def test_prepare_quotes_and_echo_mode_uses_options_and_dashdash(self):
        r = self.bash(f'SIPP_SSH_ECHO=1 run_remote_sipp "-oProxyCommand=evil" 60 tests/sipp/.gen/x.xml "/srv/{HOSTILE}" t 1.1.1.1 r 5 1 15')
        self.assertEqual(r.returncode, 0, r.stderr)
        lines = r.stdout.splitlines()
        self.assertEqual(len(lines), 3)
        for ln in (lines[0], lines[2]):
            self.assertIn("-o BatchMode=yes -o ConnectTimeout=10 -- -oProxyCommand=evil", ln)
        self.assertIn("-o BatchMode=yes -o ConnectTimeout=10 -- tests/sipp/.gen/x.xml", lines[1])
        self.assertIn(r"mkdir -p -- /srv/a\ b\;rm\ -rf\ x/tests/sipp/.gen", lines[0])


class MultiGenerator(unittest.TestCase):
    """Splitting N over G load generators and the pluggable remote command (command construction only)."""

    def bash(self, script, env=None):
        e = dict(os.environ, **(env or {}))
        return subprocess.run(["bash", "-c", f"source {LIB}\n{script}"], capture_output=True, text=True, timeout=30, env=e)

    def test_split_share_sums_and_spreads_remainder(self):
        r = self.bash('for n in 10 100 250 1000 2500; do t=0; o=""; for i in 0 1 2 3; do s=$(split_share $n 4 $i); t=$((t+s)); o="$o $s"; done; echo "$n:$t:$o"; done')
        rows = [x.split(":") for x in r.stdout.splitlines()]
        self.assertEqual([(a, b) for a, b, _ in rows], [("10", "10"), ("100", "100"), ("250", "250"), ("1000", "1000"), ("2500", "2500")])
        self.assertEqual(rows[0][2].split(), ["3", "3", "2", "2"])
        self.assertEqual(rows[2][2].split(), ["63", "63", "62", "62"])

    def test_remote_exec_uses_the_plug_and_local_runs_here(self):
        with tempfile.TemporaryDirectory() as t:
            plug = Path(t) / "plug.sh"
            plug.write_text('#!/bin/bash\nprintf "PLUG[%s]\\n" "$@"\n')
            plug.chmod(0o755)
            r = self.bash('remote_exec "i-abc def" "echo hi; id"', {"LOAD_REMOTE_CMD": f"{plug} --region x"})
            self.assertEqual(r.stdout.splitlines(), ["PLUG[--region]", "PLUG[x]", "PLUG[i-abc def]", "PLUG[echo hi; id]"])
            self.assertEqual(self.bash('remote_exec local "echo here"').stdout, "here\n")

    def test_run_sipp_hosts_splits_and_labels_each_generator(self):
        with tempfile.TemporaryDirectory() as t:
            xml = Path(t) / "x.xml"
            xml.write_text("<scenario/>")
            r = self.bash(f'run_sipp_hosts "g1 g2 g3 g4" "192.0.2.1 192.0.2.2" 192.0.2.98 100 {xml} /srv/me 192.0.2.99:5060 RUN 1000 100 3000 {t}/sipp; echo rc=$?',
                          {"LOAD_REMOTE_ECHO": "1"})
            self.assertIn("rc=0", r.stdout, r.stderr)
            cmds = [(Path(t) / f"sipp.{i}.log").read_text() for i in range(4)]
        for i, c in enumerate(cmds):
            self.assertIn(f"REMOTE g{i + 1} ::", c)
            self.assertIn("-cid_str RUNh%s-%%u@%%s" % i, c)
            self.assertIn("-l 250", c)
            self.assertIn("-r 25", c)
            self.assertIn("-m 750", c)
            self.assertIn("base64 -d", c)
        self.assertIn("-i 192.0.2.1 -mi 192.0.2.1", cmds[0])
        self.assertIn("-i 192.0.2.2 -mi 192.0.2.2", cmds[1])
        self.assertIn("-i 192.0.2.98 -mi 192.0.2.98", cmds[2])        # no ip given for the third: the default

    def test_small_n_gives_every_generator_at_least_one_cps_and_skips_empty_ones(self):
        with tempfile.TemporaryDirectory() as t:
            xml = Path(t) / "x.xml"
            xml.write_text("<scenario/>")
            self.bash(f'run_sipp_hosts "a b c" "" 1.1.1.1 60 {xml} /r T:1 RUN 2 1 6 {t}/s', {"LOAD_REMOTE_ECHO": "1"})
            logs = {i: (Path(t) / f"s.{i}.log") for i in range(3)}
            self.assertIn("-l 1", logs[0].read_text())
            self.assertIn("-r 1", logs[0].read_text())
            self.assertIn("-l 1", logs[1].read_text())
            self.assertFalse(logs[2].exists())                      # 0 calls for the third generator: nothing started

    def test_sipp_total_needs_every_generator(self):
        with tempfile.TemporaryDirectory() as t:
            logs = []
            for i, created in enumerate(("750", "750", None, "750")):
                f = Path(t) / f"sipp.{i}.log"
                f.write_text(f"  Total Calls created  |  0  |  {created}\n" if created else "ssh: connect to host g3: No route to host\n")
                logs.append(str(f))
            files = " ".join(logs)
            r = self.bash(f'echo "[$(sipp_total "Total Calls created" 4 {files})]"; echo "[$(sipp_reporting {files})]"; '
                          f'echo "[$(sipp_total "Total Calls created" 3 {logs[0]} {logs[1]} {logs[3]})]"; '
                          f'echo "[$(sipp_generators 1000 "g1 g2 g3 g4")] [$(sipp_generators 2 "a b c")]"')
        self.assertEqual(r.stdout.splitlines(), ["[]", "[3]", "[2250]", "[4] [2]"], r.stderr)

    def test_run_sipp_hosts_records_each_generator_rc(self):
        with tempfile.TemporaryDirectory() as t:
            xml = Path(t) / "x.xml"
            xml.write_text("<scenario/>")
            plug = Path(t) / "plug.sh"
            plug.write_text('#!/bin/bash\n[ "$1" = bad ] && { echo "ssh: no route" >&2; exit 255; }\necho ok\n')
            plug.chmod(0o755)
            r = self.bash(f'run_sipp_hosts "g1 bad" "" 1.1.1.1 60 {xml} /r T:1 RUN 10 2 30 {t}/s; echo rc=$?', {"LOAD_REMOTE_CMD": str(plug)})
            self.assertIn("rc=255", r.stdout, r.stderr)
            self.assertEqual((Path(t) / "s.0.rc").read_text().strip(), "0")
            self.assertEqual((Path(t) / "s.1.rc").read_text().strip(), "255")


class RemotePidstat(unittest.TestCase):
    """remote_pidstat.sh through the `local` host, with fake ss / pidstat on the PATH."""
    SCRIPT = Path(__file__).resolve().parent / "remote_pidstat.sh"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        t = Path(self.tmp.name)
        (t / "bin").mkdir()
        (t / "bin" / "ss").write_text('#!/bin/sh\ncase "$*" in *":8100"*) echo \'LISTEN users:(("py",pid=4100,fd=3))\';; '
                                      '*":8088"*) echo \'LISTEN users:(("uv",pid=4088,fd=3))\';; esac\n')
        (t / "bin" / "pidstat").write_text('#!/bin/sh\necho "# Time PID %CPU args=$*"; exec sleep 30\n')
        for f in (t / "bin").iterdir():
            f.chmod(0o755)
        self.env = dict(os.environ, PATH=f"{t / 'bin'}:{os.environ['PATH']}")
        self.t = t

    def tearDown(self):
        self.tmp.cleanup()

    def run_script(self, *args):
        return subprocess.run(["bash", str(self.SCRIPT), *args], capture_output=True, text=True, timeout=30, env=self.env)

    def test_start_then_stop_fetches_the_files(self):
        r = self.run_script("start", "local", str(self.t / "remote"), "1", "voice-app=8100", "decision-engine=8088")
        self.assertEqual(r.returncode, 0, r.stderr)
        pid = int((self.t / "remote" / "pidstat.pid").read_text())
        time.sleep(0.2)
        r = self.run_script("stop", "local", str(self.t / "remote"), str(self.t / "dest"))
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual((self.t / "dest" / "procs.tsv").read_text(), "voice-app\t4100\ndecision-engine\t4088\n")
        self.assertIn("args=-h -u -r -p 4100,4088 1", (self.t / "dest" / "pidstat.txt").read_text())
        with self.assertRaises(ProcessLookupError):
            os.kill(pid, 0)

    def test_missing_listener_and_missing_files_fail(self):
        r = self.run_script("start", "local", str(self.t / "remote"), "1", "voice-app=8100", "x=9999")
        self.assertEqual(r.returncode, 1)
        self.assertIn("no listener on TCP 9999", r.stderr)
        self.assertFalse((self.t / "remote" / "pidstat.pid").exists())
        r = self.run_script("stop", "local", str(self.t / "nothing"), str(self.t / "dest"))
        self.assertEqual(r.returncode, 1)
        self.assertEqual(self.run_script("start", "local", "relative/dir", "1", "a=1").returncode, 2)
        self.assertEqual(self.run_script("start", "local", "/tmp/x", "1", "a;b=1").returncode, 2)


class LadderOptions(unittest.TestCase):
    LADDER = Path(__file__).resolve().parent / "load_ladder.sh"

    def test_aws_profile_needs_explicit_box_sizes(self):
        def run(**env):
            e = {k: v for k, v in os.environ.items() if k not in ("ENGINE_CORES", "APP_CORES", "COLLECT_ARGS")}
            return subprocess.run(["bash", str(self.LADDER), "--no-stack", "--profile", "aws", "prov", "10"], capture_output=True,
                                  text=True, timeout=30, env=dict(e, **env))
        r = run()
        self.assertEqual(r.returncode, 2)
        self.assertIn("needs ENGINE_CORES", r.stderr)
        r = run(ENGINE_CORES="8")
        self.assertEqual(r.returncode, 2)
        self.assertIn("needs APP_CORES", r.stderr)
        self.assertEqual(run(ENGINE_CORES="8", APP_CORES="x").returncode, 2)


class OutboundUas(unittest.TestCase):
    SCRIPT = Path(__file__).resolve().parent / "outbound_uas.sh"

    def run_script(self, *args, env=None):
        return subprocess.run(["bash", str(self.SCRIPT), *args], capture_output=True, text=True, timeout=30,
                              env=dict(os.environ, **(env or {})))

    def test_targets_are_host_major_with_one_port_per_clip(self):
        r = self.run_script("targets", env={"UAS_HOSTS": "u@h1,192.0.2.5 h2", "UAS_BASE_PORT": "16000"})
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(r.stdout.splitlines(), [
            "person sip:callee@192.0.2.5:16000", "voicemail sip:callee@192.0.2.5:16001",
            "voicemail-after-ringtone sip:callee@192.0.2.5:16002", "screener sip:callee@192.0.2.5:16003",
            "person sip:callee@h2:16000", "voicemail sip:callee@h2:16001",
            "voicemail-after-ringtone sip:callee@h2:16002", "screener sip:callee@h2:16003"])
        with tempfile.TemporaryDirectory() as t:                    # the driver accepts what the script writes
            f = Path(t) / "targets.txt"
            f.write_text(r.stdout)
            self.assertEqual(len(outbound_driver.read_targets(str(f))), 8)

    def test_start_echo_builds_one_command_per_clip_and_host(self):
        r = self.run_script("start", "--echo", env={"UAS_HOSTS": "h1 h2", "UAS_REMOTE_DIR": "/srv/x y", "UAS_ANSWER_MS": "1500"})
        self.assertEqual(r.returncode, 0, r.stderr)
        cmds = [x for x in r.stdout.splitlines() if x.startswith("REMOTE ")]
        self.assertEqual(len(cmds), 8)
        self.assertIn("REMOTE h1 ::", cmds[0])
        self.assertIn("-p 15200 -mp 30000", cmds[0])
        self.assertIn("-p 15203 -mp 45000", cmds[3])
        self.assertIn(r"/srv/x\ y/tests/sipp", cmds[0])
        self.assertIn("-i h1 -mi h1", cmds[0])

    def test_pad_secs_pads_pcaps_and_raises_bye_wait(self):
        env = {"UAS_HOSTS": "h1", "UAS_REMOTE_DIR": "/srv/x", "UAS_PAD_SECS": "240"}
        r = self.run_script("start", "--echo", env=env)
        self.assertEqual(r.returncode, 0, r.stderr)
        cmds = [x for x in r.stdout.splitlines() if x.startswith("REMOTE ")]
        self.assertEqual(len(cmds), 8)                                   # one pad + one start per clip
        self.assertIn("pad_pcap.py tests/sipp/pcap/amd_person_yes_pcmu.pcap tests/sipp/pcap/.padded/amd_person_yes_pcmu_pad240.pcap 240", cmds[0])
        import base64
        xml = base64.b64decode(cmds[1].split("printf %s ")[1].split(" ")[0]).decode("latin-1")
        self.assertIn("/srv/x/tests/sipp/pcap/.padded/amd_person_yes_pcmu_pad240.pcap", xml)
        self.assertIn('timeout="300000"', xml)                           # (240 + 60) s
        r = self.run_script("start", "--echo", env=dict(env, UAS_BYE_WAIT_MS="500000"))
        self.assertIn(b"500000", base64.b64decode([x for x in r.stdout.splitlines() if x.startswith("REMOTE ")][1].split("printf %s ")[1].split(" ")[0]))

    def test_default_pad_is_unchanged(self):
        r = self.run_script("start", "--echo", env={"UAS_HOSTS": "h1"})
        self.assertNotIn("pad_pcap", r.stdout)
        self.assertEqual(len([x for x in r.stdout.splitlines() if x.startswith("REMOTE ")]), 4)

    def test_bad_usage(self):
        self.assertEqual(self.run_script("nope").returncode, 2)
        self.assertEqual(self.run_script("targets", env={"UAS_PAD_SECS": "-1"}).returncode, 2)
        self.assertEqual(self.run_script("targets", env={"UAS_PAD_SECS": ""}).returncode, 0)
        self.assertEqual(self.run_script("targets", env={"UAS_BASE_PORT": "x"}).returncode, 2)

    def test_pcaps_exist_for_every_clip(self):
        pc = Path(__file__).resolve().parents[1] / "sipp" / "pcap"
        for n in ("amd_person_yes_pcmu.pcap", "amd_voicemail_pcmu.pcap", "amd_voicemail-after-ringtone_pcmu.pcap", "amd_screener_pcmu.pcap"):
            self.assertTrue((pc / n).is_file(), n)
        xml = (Path(__file__).resolve().parents[1] / "sipp" / "uas_callee.xml").read_text()
        for ph in ("@PCAP@", "@ANSWER_MS@", "@BYE_WAIT_MS@"):
            self.assertIn(ph, xml)


class FourServiceProfile(unittest.TestCase):
    """The old design (media-scheduler, media-node, call-api, sip-endpoint) is judged by the same rules as media-engine."""
    TIMES = [f"10:00:{i:02d}" for i in range(20)]

    def write_step(self, root, per_proc_cpu, meta_profile="four-service", rejects=0, dropped=0, mn_restart=False):
        d = Path(root) / "step-100"
        (d / "metrics").mkdir(parents=True)
        (d / "calls").mkdir()
        (d / "meta.json").write_text(json.dumps({"concurrency": 100, "rate": 10, "calls_expected": 4, "sipp_rc": 0, "cores": 8,
                                                 "engine_profile": meta_profile}))
        m = d / "metrics"
        (m / "sip-endpoint.before.prom").write_text("sip_rejects_total 2\n")
        (m / "sip-endpoint.after.prom").write_text(f"sip_rejects_total {2 + rejects}\n")
        (m / "media-node.before.prom").write_text("rtp_packets_in_total 100\nplayout_dropped_frames_total 0\n")
        (m / "media-node.after.prom").write_text(f"rtp_packets_in_total {100 + 4 * 300}\nplayout_dropped_frames_total {dropped}\n" if not mn_restart
                                                 else "rtp_packets_in_total 5\n")
        for svc in ("media-scheduler", "call-api"):
            (m / f"{svc}.before.prom").write_text("x_total 1\n")
            (m / f"{svc}.after.prom").write_text("x_total 2\n")
        (m / "voice-app.before.prom").write_text('voiceapp_calls_total{reason="booked"} 0\n')
        (m / "voice-app.after.prom").write_text('voiceapp_calls_total{reason="booked"} 4\n')
        names = ["media-scheduler", "media-node", "call-api", "sip-endpoint"]
        (d / "procs.tsv").write_text("".join(f"{n}\t{10 + i}\n" for i, n in enumerate(names)) + "voice-app\t200\n")
        rows = [(t, 10 + i, per_proc_cpu, 1000, n) for t in self.TIMES for i, n in enumerate(names)]
        rows += [(t, 200, 50.0, 4000, "voice-app") for t in self.TIMES]
        (d / "pidstat.txt").write_text(pidstat_lines(rows))
        for i in range(4):
            (d / "calls" / f"{i}.json").write_text(json.dumps({"reason": "booked", "first_prompt_ms": 100, "turns": [{"timing": {"speechEndToDecisionMs": 50}}]}))
        return d

    def test_counters_come_from_the_right_services_and_cpu_is_summed(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write_step(t, 100.0)                       # 4 x 100% = 400% of an 8-core box (limit 560%)
            r = collect.build_row(d)
            self.assertEqual(r["engine_profile"], "four-service")
            self.assertEqual(r["sip_rejects"], 0)               # sip-endpoint
            self.assertEqual(r["playout_dropped"], 0)           # media-node
            self.assertEqual(r["rtp_in_per_call"], 300.0)       # media-node, 4 calls
            self.assertEqual(r["cpu"]["engine-box"]["p95"], 400.0)
            self.assertEqual(r["cpu"]["media-node"]["p95"], 100.0)
            self.assertEqual(r["fail_reasons"], [])
            self.assertTrue(r["pass"])
            self.assertIn("media-node CPU% p95 / RSS MB", collect.render_markdown([r]))
            self.assertNotIn("media-engine CPU% p95", collect.render_markdown([r]))

    def test_sum_of_the_four_processes_is_judged_against_the_box(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write_step(t, 140.0)                       # 560% = exactly 70% of 8 cores: fails (strictly below)
            r = collect.build_row(d)
            self.assertFalse(r["pass"])
            self.assertEqual(len(r["fail_reasons"]), 1)
            self.assertTrue(r["fail_reasons"][0].startswith("engine (media-scheduler+media-node+call-api+sip-endpoint) CPU 560%"), r["fail_reasons"])
        with tempfile.TemporaryDirectory() as t:
            self.assertTrue(collect.build_row(self.write_step(t, 139.0))["pass"])

    def test_rejects_drops_and_restarts(self):
        with tempfile.TemporaryDirectory() as t:
            r = collect.build_row(self.write_step(t, 10.0, rejects=3, dropped=2))
            self.assertEqual((r["sip_rejects"], r["playout_dropped"]), (3, 2))
            self.assertEqual(len(r["fail_reasons"]), 2)
        with tempfile.TemporaryDirectory() as t:
            r = collect.build_row(self.write_step(t, 10.0, mn_restart=True))
            self.assertEqual(r["restarted"], ["media-node"])
            self.assertFalse(r["pass"])

    def test_a_missing_process_is_no_data_not_zero(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write_step(t, 10.0)
            (d / "procs.tsv").write_text("voice-app\t200\n")
            r = collect.build_row(d)
            self.assertIsNone(r["cpu"]["engine-box"]["p95"])
            self.assertIn("engine (media-scheduler+media-node+call-api+sip-endpoint) CPU: no data", r["fail_reasons"])

    def test_profile_selection(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write_step(t, 10.0, meta_profile=None)     # no meta key: the media-engine default, so the old files are no data
            self.assertEqual(collect.build_row(d)["engine_profile"], "media-engine")
            self.assertFalse(collect.build_row(d)["pass"])
            self.assertEqual(collect.build_row(d, engine_profile="four-service")["engine_profile"], "four-service")
            self.assertTrue(collect.build_row(d, engine_profile="four-service")["pass"])
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(collect.main(["--engine-profile", "four-service", "--no-write", t]), 0)
            with self.assertRaises(ValueError):
                collect.build_row(d, engine_profile="nope")

    def test_media_engine_profile_unchanged_by_engine_box_series(self):
        with tempfile.TemporaryDirectory() as t:
            d = EndToEnd().write_step(t, 5, ["booked"] * 3)
            r = collect.build_row(d)
            self.assertEqual(r["cpu"]["engine-box"], {**r["cpu"]["media-engine"], "rss_mb": None})


class DecideSourceAndPeak(unittest.TestCase):
    def test_only_voice_error_and_unlabelled_turns_count_for_decide(self):
        t = lambda src, ms: ({"source": src} if src else {}) | {"timing": {"speechEndToDecisionMs": ms}}
        log = {"turns": [t("voice", 500), t("error", 700), t(None, 900), t("silence", 0), t("dtmf", 0), t("noInput", 0)]}
        self.assertEqual(collect.call_log_stats([log])[2], [500.0, 700.0, 900.0])

    def test_peak_concurrent_sweep(self):
        logs = [{"startedAt": 0, "endedAt": 10}, {"startedAt": 5, "endedAt": 15}, {"startedAt": 10, "endedAt": 12},
                {"startedAt": 20, "endedAt": 30}]
        self.assertEqual(collect.peak_concurrent(logs), 2)       # end at 10 frees before the start at 10
        self.assertEqual(collect.peak_concurrent([{"startedAt": 0, "endedAt": 5}, {"startedAt": 1}, {"startedAt": 9, "endedAt": 10}]), 2)
        self.assertIsNone(collect.peak_concurrent([{}]))

    def test_min_peak_calls_gate(self):
        r = good_row()
        self.assertEqual(collect.judge(r), (True, []))           # no meta key: unchanged
        r.update(min_peak_calls=1900, peak_calls=1899)
        ok, why = collect.judge(r)
        self.assertFalse(ok)
        self.assertEqual(len(why), 1)
        self.assertIn("1899 < 1900", why[0])
        r["peak_calls"] = 1900
        self.assertTrue(collect.judge(r)[0])
        r["peak_calls"] = None
        self.assertFalse(collect.judge(r)[0])


if __name__ == "__main__":
    unittest.main()
