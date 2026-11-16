import unittest
from src.task_manager import TaskManager

class TaskManagerTests(unittest.TestCase):
    def test_baseline(self):
        m = TaskManager(count=1000)
        for i in range(1000):
            task = m.assign((i % 4) + 1)
            self.assertEqual(m.complete(task['task_id'], task['worker_id'], task['attempt'], 123), 'accepted')
        self.assertEqual(m.stats()['COMPLETED'], 1000)
        self.assertIsNotNone(m.stats()['total_completion_time_ms'])

    def test_duplicate(self):
        m = TaskManager(count=1)
        t = m.assign(1)
        self.assertEqual(m.complete(1, 1, 1, 5), 'accepted')
        self.assertEqual(m.complete(1, 1, 1, 5), 'duplicate')
        self.assertEqual(m.stats()['duplicate_results_dropped'], 1)

    def test_timeout_and_stale(self):
        m = TaskManager(count=1)
        first = m.assign(1)
        m.requeue_expired(now=float('inf'))
        second = m.assign(2)
        self.assertEqual(m.complete(1, 1, first['attempt'], 5), 'stale')
        self.assertEqual(m.complete(1, 2, second['attempt'], 5), 'accepted')
        self.assertEqual(m.stats()['reassigned_task_count'], 1)

    def test_crashed_worker(self):
        m = TaskManager(count=2)
        m.assign(1)
        m.assign(2)
        self.assertEqual(m.requeue_worker(1), [1])
        self.assertEqual(m.assign(3)['task_id'], 1)

if __name__ == '__main__':
    unittest.main()
