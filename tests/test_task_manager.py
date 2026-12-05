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


    def test_requeue_does_not_count_as_reassignment(self):
        m = TaskManager(count=1)
        m.assign(1)

        m.requeue_expired(now=float('inf'))

        self.assertEqual(
            m.stats()['reassigned_task_count'], 0
        )

    def test_reassignment_to_different_worker(self):
        m = TaskManager(count=1)
        m.assign(1)

        m.requeue_expired(now=float('inf'))
        m.assign(2)

        self.assertEqual(
            m.stats()['reassigned_task_count'], 1
        )

    def test_reassignment_to_same_worker(self):
        m = TaskManager(count=1)
        m.assign(1)

        m.requeue_expired(now=float('inf'))
        m.assign(1)

        self.assertEqual(
            m.stats()['reassigned_task_count'], 0
        )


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


    def test_unknown_task(self):
        m = TaskManager(count=1)
        self.assertEqual(m.complete(999, 1, 1, 50), 'unknown')

    def test_wrong_worker(self):
        m = TaskManager(count=1)
        t = m.assign(1)

        self.assertEqual(
            m.complete(1, 2, t['attempt'], 50), 'stale'
        )
        self.assertEqual(m.stats()['RUNNING'], 1)

    def test_unassigned_task(self):
        m = TaskManager(count=1)
        self.assertEqual(m.complete(1, 1, 1, 50), 'stale')
        self.assertEqual(m.stats()['PENDING'], 1)

    def test_empty_queue(self):
        m = TaskManager(count=1)
        m.assign(1)
        self.assertIsNone(m.assign(2))

    def test_duplicate_preserves_result(self):
        m = TaskManager(count=1)
        m.assign(1)

        self.assertEqual(m.complete(1, 1, 1, 50), 'accepted')
        self.assertEqual(m.complete(1, 1, 1, 999), 'duplicate')
        self.assertEqual(m.tasks[1].result, 50)
        self.assertEqual(m.stats()['COMPLETED'], 1)

    def test_multiple_reassignments(self):
        m = TaskManager(count=1)

        first = m.assign(1)
        m.requeue_expired(now=float('inf'))

        second = m.assign(2)
        m.requeue_expired(now=float('inf'))

        third = m.assign(3)

        self.assertEqual(first['attempt'], 1)
        self.assertEqual(second['attempt'], 2)
        self.assertEqual(third['attempt'], 3)

        self.assertEqual(m.complete(1, 1, 1, 50), 'stale')
        self.assertEqual(m.complete(1, 2, 2, 50), 'stale')
        self.assertEqual(m.complete(1, 3, 3, 50), 'accepted')

    def test_multiple_tasks_crashed_worker(self):
        m = TaskManager(count=3)

        m.assign(1)
        m.assign(1)
        m.assign(2)

        self.assertEqual(m.requeue_worker(1), [1, 2])
        self.assertEqual(m.stats()['PENDING'], 2)
        self.assertEqual(m.stats()['RUNNING'], 1)

    def test_task_ranges(self):
        m = TaskManager(count=1000, chunk_size=100)

        self.assertEqual(len(m.tasks), 1000)

        for i in range(1, 1001):
            self.assertEqual(m.tasks[i].start, i * 100)
            self.assertEqual(m.tasks[i].end, (i + 1) * 100)


    def test_full_workload_with_failures(self):
        m = TaskManager(count=1000, timeout_ms=200)

        # Simulate Worker 1 crashing
        crashed_task = m.assign(1)
        m.requeue_worker(1)

        # Simulate Worker 2 timing out
        timed_out_task = m.assign(2)
        m.requeue_expired(now=float('inf'))

        # Remaining workers complete all tasks
        workers = [3, 4, 2]

        for i in range(1000):
            worker_id = workers[i % 3]
            task = m.assign(worker_id)

            self.assertIsNotNone(task)

            status = m.complete(
                task['task_id'],
                worker_id,
                task['attempt'],
                123
            )

            self.assertEqual(status, 'accepted')

            # Simulate duplicate results
            if i % 10 == 0:
                self.assertEqual(
                    m.complete(
                        task['task_id'],
                        worker_id,
                        task['attempt'],
                        123
                    ),
                    'duplicate'
                )

        stats = m.stats()

        self.assertEqual(stats['COMPLETED'], 1000)
        self.assertEqual(stats['PENDING'], 0)
        self.assertEqual(stats['RUNNING'], 0)
        self.assertEqual(stats['reassigned_task_count'], 2)
        self.assertEqual(stats['duplicate_results_dropped'], 100)
        self.assertIsNotNone(stats['total_completion_time_ms'])
        self.assertIsNone(m.assign(3))


if __name__ == '__main__':
    unittest.main()
