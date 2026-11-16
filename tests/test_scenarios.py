"""End-to-end scenario tests (server + 4 real workers), mirroring the PDF's test table.

netem needs Linux, so impairments come from tests/netsim.py (a UDP loss/delay proxy) and the
worker crash is a real process kill. Same acceptance criteria, runs on Windows too.

Run:  python -m unittest -v tests/test_scenarios.py      (needs PYTHONPATH=src)
"""
import csv
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, os.path.dirname(__file__))

from netsim import LossyProxy
from server import Server


class ScenarioCase(unittest.TestCase):
    def run_scenario(self, tasks, proxy_kw=None, timeout_ms=200, hb_timeout=6.0,
                     crash_after=None, limit=90):
        self.dir = tempfile.mkdtemp()
        self.srv = Server(host="127.0.0.1", port=0, tasks=tasks, timeout_ms=timeout_ms,
                          log_dir=self.dir, heartbeat_timeout=hb_timeout,
                          min_workers=4, linger_s=0.5)
        self.proxy = LossyProxy(("127.0.0.1", self.srv.port), **(proxy_kw or {})) if proxy_kw else None
        port = self.proxy.port if self.proxy else self.srv.port
        thread = threading.Thread(target=self.srv.serve, daemon=True)
        thread.start()
        self.procs = [subprocess.Popen(
            [sys.executable, os.path.join(ROOT, "src", "worker.py"), "--id", str(i),
             "--server", f"127.0.0.1:{port}", "--log-dir", self.dir],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=ROOT) for i in range(1, 5)]
        t0 = time.monotonic()
        try:
            if crash_after is not None:
                while self.srv.manager.stats()["COMPLETED"] < crash_after:
                    self.assertLess(time.monotonic() - t0, limit, "never reached crash point")
                    time.sleep(0.005)
                self.procs[0].kill()                        # hard kill, like the PDF's scenario
            thread.join(timeout=limit)
            self.elapsed = time.monotonic() - t0
            self.assertFalse(thread.is_alive(), f"server did not finish in {limit}s: "
                             f"{self.srv.manager.stats()}")
        finally:
            self.srv.stop()
            for p in self.procs:
                p.kill()
                p.wait(timeout=5)
            if self.proxy:
                self.proxy.close()
        with open(os.path.join(self.dir, "server_events.csv")) as f:
            self.rows = list(csv.DictReader(f))

    def count(self, event):
        return sum(r["event"] == event for r in self.rows)

    def assert_exactly_once(self, tasks):
        accepted = [int(r["task_id"]) for r in self.rows if r["event"] == "RESULT_ACCEPTED"]
        self.assertEqual(sorted(accepted), list(range(1, tasks + 1)),
                         "every task must be accepted exactly once")


class ScenarioTests(ScenarioCase):
    def test_baseline_lan(self):
        self.run_scenario(tasks=300)
        self.assert_exactly_once(300)
        self.assertEqual(self.count("REASSIGN"), 0)
        self.assertEqual(self.count("RESULT_DUP_DROPPED"), 0)

    def test_worker_crash(self):
        # 15 ms each way keeps the run long enough to kill a worker mid-flight
        self.run_scenario(tasks=150, proxy_kw=dict(delay_up_ms=15, delay_down_ms=15),
                          crash_after=30)
        self.assert_exactly_once(150)
        self.assertGreaterEqual(self.count("REASSIGN"), 1, "crashed worker's task was not reassigned")
        dispatched_to = {r["worker_id"] for r in self.rows if r["event"] == "DISPATCH"}
        self.assertGreaterEqual(len(dispatched_to), 4)

    def test_worker_crash_declared_dead(self):
        self.run_scenario(tasks=300, proxy_kw=dict(delay_up_ms=15, delay_down_ms=15),
                          crash_after=30, hb_timeout=1.0)
        self.assert_exactly_once(300)
        self.assertGreaterEqual(self.count("WORKER_DEAD"), 1)

    def test_severe_loss_10_percent(self):
        self.run_scenario(tasks=100, proxy_kw=dict(loss_up=0.10, loss_down=0.10, seed=1))
        self.assert_exactly_once(100)
        sent = self.proxy.forwarded["up"] + self.proxy.forwarded["down"]
        dropped = self.proxy.dropped["up"] + self.proxy.dropped["down"]
        self.assertGreater(dropped, 0, "proxy did not drop anything")
        print(f"\n  loss test: {dropped} of {dropped + sent} packets dropped, "
              f"{self.count('RESULT_DUP_DROPPED')} duplicate results dropped, "
              f"{self.count('REASSIGN')} reassignments, {self.elapsed:.1f}s")

    def test_delayed_acks_150ms(self):
        # PDF: delay 150ms on server outbound. Timeout raised (README: derive it from RTT).
        self.run_scenario(tasks=60, proxy_kw=dict(delay_down_ms=150), timeout_ms=600)
        self.assert_exactly_once(60)
        self.assertEqual(self.count("RESULT_DUP_DROPPED"), 0)
        self.assertLess(self.elapsed, 60)


if __name__ == "__main__":
    unittest.main()