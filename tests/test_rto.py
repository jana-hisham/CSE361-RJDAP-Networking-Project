import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from rto import AdaptiveTimeout


class AdaptiveTimeoutTests(unittest.TestCase):
    def test_initial_timeout(self):
        timer = AdaptiveTimeout()
        self.assertEqual(timer.timeout_ms(1), 200)
        self.assertEqual(timer.timeout_ms(2), 400)

    def test_first_sample_separates_network_and_compute(self):
        timer = AdaptiveTimeout()
        timer.observe(attempt=1, elapsed_ms=100, compute_ms=20)
        self.assertEqual((timer.srtt, timer.rttvar, timer.c_est), (80, 40, 20))
        self.assertEqual(timer.timeout_ms(1), 260)

    def test_smoothing_uses_previous_srtt_for_rttvar(self):
        timer = AdaptiveTimeout()
        timer.observe(attempt=1, elapsed_ms=100, compute_ms=20)
        timer.observe(attempt=1, elapsed_ms=160, compute_ms=40)
        self.assertEqual((timer.srtt, timer.rttvar, timer.c_est), (85, 40, 22.5))
        self.assertEqual(timer.timeout_ms(1), 267.5)

    def test_retries_leave_estimates_unchanged(self):
        timer = AdaptiveTimeout()
        timer.observe(attempt=2, elapsed_ms=500, compute_ms=100)
        self.assertIsNone(timer.srtt)
        timer.observe(attempt=1, elapsed_ms=100, compute_ms=20)
        timer.observe(attempt=3, elapsed_ms=500, compute_ms=100)
        self.assertEqual((timer.srtt, timer.rttvar, timer.c_est), (80, 40, 20))

    def test_bounds_apply_before_backoff(self):
        timer = AdaptiveTimeout()
        timer.observe(attempt=1, elapsed_ms=5, compute_ms=2)
        self.assertEqual(timer.timeout_ms(3), 400)
        timer = AdaptiveTimeout()
        timer.observe(attempt=1, elapsed_ms=1500, compute_ms=100)
        self.assertEqual(timer.timeout_ms(3), 8000)

    def test_invalid_inputs(self):
        with self.assertRaises(ValueError):
            AdaptiveTimeout(float("inf"))
        timer = AdaptiveTimeout()
        with self.assertRaises(ValueError):
            timer.timeout_ms(0)
        with self.assertRaises(ValueError):
            timer.observe(attempt=1, elapsed_ms=1, compute_ms=2)


class TaskManagerAdaptiveRtoTests(unittest.TestCase):
    def test_adaptive_rto_updates_on_first_attempt_and_backs_off(self):
        from task_manager import TaskManager
        tm = TaskManager(count=5, timeout_ms=200, adaptive_rto=True)
        t1 = tm.assign(1)
        self.assertIsNotNone(tm.rto)
        self.assertEqual(tm.complete(t1["task_id"], 1, t1["attempt"], 42), "accepted")
        self.assertIsNotNone(tm.rto.srtt)
        # Re-attempting a task applies exponential backoff via AdaptiveTimeout.
        self.assertEqual(tm.rto.timeout_ms(2), tm.rto.timeout_ms(1) * 2)

    def test_static_timeout_leaves_rto_disabled(self):
        from task_manager import TaskManager
        tm = TaskManager(count=5, timeout_ms=200, adaptive_rto=False)
        self.assertIsNone(tm.rto)
