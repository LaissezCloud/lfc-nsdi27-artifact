#!/usr/bin/env python3
"""A JSON record printed right after a message without a newline is still parsed.

The line below is from a unit log: the market's refusal was printed without a newline, so
the "add" event follows it on the same line. Run: python3 harness/scripts/test_parse_app_logs.py
"""
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_evals  # noqa: E402

GLUED = ('post to trade-orders in submit buy: POST http://exchange_app:4000/trade-orders/'
         '502c1f9d-bce5-43f8-8bf5-cf8a6cf5f3d4: 400 Bad Request: "Could not find ObByType: A100"'
         '{"ts":1797366123734,"event":"add","machine":"H100_0003"}')


class JsonRecordTest(unittest.TestCase):
    def test_record_after_text(self):
        self.assertEqual(run_evals.json_record(GLUED),
                         {"ts": 1797366123734, "event": "add", "machine": "H100_0003"})

    def test_plain_and_none(self):
        self.assertEqual(run_evals.json_record('{"a": 1}'), {"a": 1})
        self.assertIsNone(run_evals.json_record("no json here {not json"))

    def test_parse_app_logs_keeps_glued_event(self):
        log = "\n".join([
            GLUED,
            '{"ts":1797366133734,"event":"remove","machine":"H100_0003"}',
            '{"start_time":0,"exec_time":10,"work_done":5,"slo_pass":true,"slo_rate":0.5,"goal_attainment":0.5}',
        ])
        with tempfile.TemporaryDirectory() as td:
            exp = Path(td)
            (exp / "per_app").mkdir()
            run_evals.parse_app_logs({"infer-app": ["ns_infer-app_1"]}, exp, {"H100_0003": 3},
                                     {"H100_0003": 1.43}, "fcfs", container_logs={"ns_infer-app_1": log})
            rows = (exp / "per_app" / "ns_infer-app_1.csv").read_text().splitlines()
            self.assertEqual(rows[1], "H100_0003,3,1797366123734,1797366133734")

    def test_stats_request_columns(self):
        """Infer's request counts and window score are appended; other apps leave them empty."""
        infer = ('{"start_time":0,"exec_time":751,"work_done":9,"slo_pass":false,"slo_rate":0.75,'
                 '"goal_attainment":0.75,"requests_total":8,"requests_on_time":6,'
                 '"goal_attainment_windows":0.5,"total_spend":1.5}')
        batch = '{"start_time":0,"exec_time":10,"work_done":5,"slo_pass":true,"slo_rate":0.5,"goal_attainment":0.5}'
        with tempfile.TemporaryDirectory() as td:
            exp = Path(td)
            (exp / "per_app").mkdir()
            run_evals.parse_app_logs({"infer-app": ["ns_infer-app_1"], "batch-app": ["ns_batch-app_1"]}, exp, {}, {},
                                     "fcfs", container_logs={"ns_infer-app_1": infer, "ns_batch-app_1": batch})
            import csv
            with (exp / "stats.csv").open(newline="") as f:
                header = next(csv.reader(f))
            self.assertEqual(header, run_evals.STATS_HEADER)
            self.assertEqual(header[-3:], ["requests_total", "requests_on_time", "goal_attainment_windows"])
            with (exp / "stats.csv").open(newline="") as f:
                rows = {r["app"]: r for r in csv.DictReader(f)}
            i = rows["infer-app"]
            self.assertEqual((i["goal_attainment"], i["slo_rate"], i["slo_pass"]), ("0.75", "0.75", "False"))
            self.assertEqual((i["requests_total"], i["requests_on_time"], i["goal_attainment_windows"]), ("8", "6", "0.5"))
            b = rows["batch-app"]
            self.assertEqual((b["requests_total"], b["requests_on_time"], b["goal_attainment_windows"]), ("", "", ""))


if __name__ == "__main__":
    unittest.main()
