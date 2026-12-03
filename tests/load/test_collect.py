"""Unit tests for collect.py with tiny synthetic data. Run: python3 -I -m unittest discover -s tests/load -t tests/load"""
import contextlib
import io
import json
import subprocess
import math
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import collect  # noqa: E402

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
09:16:32     1000       100    10.00    5.00    0.00    0.00   15.00     8      0.00      0.00   10268    2048   0.01  call-engine
09:16:32     1000       200    1.00    1.00    0.00    0.00    2.00     8      0.00      0.00   10268    1024   0.01  voice-app
09:16:32     1000       999    1.00    1.00    0.00    0.00    2.00     8      0.00      0.00   10268    1024   0.01  other
09:16:33     1000       100    20.00   10.00    0.00    0.00   30.00     8      0.00      0.00   10268    4096   0.01  call-engine
"""


def good_row():
    return {"booked_pct": 100.0, "sip_rejects": 0.0, "playout_dropped": 0.0, "rtp_in_per_call": 336.0, "decide_p95_ms": 100.0,
            "cpu": {"call-engine": {"p95": 10.0}}}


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
        r = collect.parse_pidstat(PIDSTAT, {"100": "call-engine", "200": "voice-app"})
        self.assertEqual(r["call-engine"]["cpu"], [15.0, 30.0])
        self.assertEqual(r["call-engine"]["rss_kb"], [2048.0, 4096.0])
        self.assertEqual(set(r), {"call-engine", "voice-app"})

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
        r["cpu"]["call-engine"]["p95"] = 70.0
        self.assertFalse(collect.judge(r)[0])

    def test_boundaries_pass(self):
        r = good_row()
        r["booked_pct"], r["decide_p95_ms"] = 99.0, 799.0
        self.assertTrue(collect.judge(r)[0])

    def test_pass2_limit(self):
        r = good_row()
        r["decide_p95_ms"] = 1000.0
        self.assertFalse(collect.judge(r, 1)[0])
        self.assertTrue(collect.judge(r, 2)[0])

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
        (d / "metrics" / "call-engine.before.prom").write_text("sip_rejects_total 1\nplayout_dropped_frames_total 4\nrtp_packets_in_total 10\n")
        (d / "metrics" / "call-engine.after.prom").write_text(f"sip_rejects_total {1 + timeouts}\nplayout_dropped_frames_total {4 + dropped}\nrtp_packets_in_total {10 + rtp_in * len(reasons)}\n")
        (d / "metrics" / "voice-app.before.prom").write_text("voiceapp_calls_total{reason=\"booked\"} 0\n")
        (d / "metrics" / "voice-app.after.prom").write_text('voiceapp_calls_total{reason="booked"} 3\n')
        (d / "procs.tsv").write_text("call-engine\t100\nvoice-app\t200\n")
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
            self.assertEqual(rows[0]["cpu"]["call-engine"]["max"], 30.0)
            self.assertEqual(rows[0]["cpu"]["call-engine"]["rss_mb"], 4.0)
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
            (d / "metrics" / "call-engine.after.prom").write_text("rtp_packets_in_total 400\n")
            (d / "metrics" / "call-engine.before.prom").write_text("rtp_packets_in_total 0\n")
            row = collect.build_row(d)
            self.assertEqual(row["sip_rejects"], 0)
            self.assertEqual(row["playout_dropped"], 0)
            (d / "metrics" / "call-engine.after.prom").unlink()   # failed scrape: no data, not zero
            self.assertIsNone(collect.build_row(d)["sip_rejects"])

    def test_empty_and_zero_sample_scrape_is_no_data(self):
        with tempfile.TemporaryDirectory() as t:
            d = self.write_step(t, 5, ["booked"])
            (d / "metrics" / "call-engine.after.prom").write_text("")
            self.assertIsNone(collect.build_row(d)["sip_rejects"])
            (d / "metrics" / "call-engine.after.prom").write_text("# HELP x y\n# TYPE x counter\n")
            row = collect.build_row(d)
            self.assertIsNone(row["playout_dropped"])
            self.assertFalse(row["pass"])

    def test_fresh_engine_empty_before_scrape_is_zero_baseline(self):
        # call-engine registers counters lazily: a /metrics scrape before the first call is a valid, empty 200.
        with tempfile.TemporaryDirectory() as t:
            d = self.write_step(t, 5, ["booked"])
            (d / "metrics" / "call-engine.before.prom").write_text("")
            (d / "metrics" / "call-engine.after.prom").write_text("rtp_packets_in_total 300\nrtp_packets_out_total 100\nsip_invites_total 3\n")
            row = collect.build_row(d)
            self.assertEqual(row["sip_rejects"], 0)
            self.assertEqual(row["playout_dropped"], 0)
            self.assertEqual(row["restarted"], [])
            self.assertTrue(row["pass"], row["fail_reasons"])
            (d / "metrics" / "call-engine.after.prom").write_text("")   # empty AFTER is still no data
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
            (d / "metrics" / "call-engine.before.prom").write_text("rtp_packets_in_total 500\n")
            (d / "metrics" / "call-engine.after.prom").write_text("rtp_packets_in_total 20\n")
            row = collect.build_row(d)
            self.assertEqual(row["restarted"], ["call-engine"])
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


if __name__ == "__main__":
    unittest.main()
