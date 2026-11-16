"""Regression tests for current and legacy worker event logs."""
import csv
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from analyze import analyze
from eventlog import EventLog


class AnalyzeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.directory = Path(self.tmp.name)
        self.write_log("server_events.csv", [
            (1, "DISPATCH", 1, 3, 1, ""),
            (2, "RESULT_ACCEPTED", 1, 3, 1, ""),
        ])

    def write_log(self, name, rows):
        with (self.directory / name).open("w", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(EventLog.HEADER)
            writer.writerows(rows)

    def test_uuid_log_uses_assigned_id_and_duration_not_result(self):
        self.write_log("worker_abcdef12_events.csv", [
            (1, "WORKER_START", "", 0, "", ""),
            (1.1, "WORKER_JOINED", "", 3, "", ""),
            (1.5, "EXEC_DURATION_MS", 1, 3, 1, "25"),
            (1.5, "EXEC", 1, 3, 1, "999999999"),
            (2, "WORKER_EXIT", "", 3, "", ""),
        ])
        metrics = analyze(self.directory, 1)
        self.assertEqual(metrics["worker_idle_time_ms"], {3: 975.0})
        self.assertTrue(metrics["PASS_all_complete"])
        self.assertTrue(metrics["PASS_exactly_once"])

    def test_legacy_log_does_not_treat_hash_as_duration(self):
        self.write_log("worker7_events.csv", [
            (1, "WORKER_START", "", 7, "", ""),
            (1.5, "EXEC", 1, 7, 1, "999999999"),
            (2, "WORKER_EXIT", "", 7, "", ""),
        ])
        self.assertEqual(analyze(self.directory, 1)["worker_idle_time_ms"], {7: None})

    def test_duplicate_accounting_and_execution_are_detected(self):
        self.write_log("server_events.csv", [
            (1, "DISPATCH", 1, 3, 1, ""),
            (2, "RESULT_ACCEPTED", 1, 3, 1, ""),
            (3, "RESULT_ACCEPTED", 1, 3, 2, ""),
        ])
        for worker in (3, 4):
            self.write_log(f"worker_uuid{worker}_events.csv", [
                (1, "WORKER_JOINED", "", worker, "", ""),
                (2, "EXEC", 1, worker, 1, "123"),
            ])
        metrics = analyze(self.directory, 1)
        self.assertFalse(metrics["PASS_exactly_once"])
        self.assertEqual(metrics["duplicate_executions"], 1)


if __name__ == "__main__":
    unittest.main()
