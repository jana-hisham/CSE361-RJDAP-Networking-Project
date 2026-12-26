
"""Unit tests for SQLite task persistence."""

import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

# Allow importing modules from src.
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from task_store import TaskStore


def make_task(task_id=1, status="PENDING", worker_id=None,
              previous_worker_id=None, attempt=0, result=None):
    """Create a simple task object for TaskStore tests."""
    return SimpleNamespace(
        task_id=task_id,
        start=task_id * 100,
        end=(task_id + 1) * 100,
        status=SimpleNamespace(value=status),
        worker_id=worker_id,
        previous_worker_id=previous_worker_id,
        attempt=attempt,
        result=result,
    )


class TaskStoreTests(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        db_path = Path(self.temp_dir.name) / "test_tasks.db"
        self.store = TaskStore(db_path)

    def tearDown(self):
        self.store.close()
        self.temp_dir.cleanup()

    def test_initialize_tasks_saves_tasks(self):
        """Initial tasks should be inserted into SQLite."""
        tasks = [make_task(1), make_task(2)]

        self.store.initialize_tasks(tasks)
        saved = self.store.load_tasks()

        self.assertEqual(len(saved), 2)
        self.assertEqual(saved[0]["task_id"], 1)
        self.assertEqual(saved[1]["task_id"], 2)

    def test_initialize_tasks_does_not_overwrite_existing_tasks(self):
        """Restart initialization must preserve existing task state."""
        original = make_task(
            task_id=1,
            status="COMPLETED",
            attempt=2,
            result=12345,
        )
        self.store.initialize_tasks([original])

        # Try initializing the same ID with different values.
        replacement = make_task(task_id=1, status="PENDING")
        self.store.initialize_tasks([replacement])

        saved = self.store.load_tasks()[0]

        self.assertEqual(saved["status"], "COMPLETED")
        self.assertEqual(saved["attempt"], 2)
        self.assertEqual(saved["result"], 12345)

    def test_save_task_updates_existing_task(self):
        """Task updates should be persisted."""
        task = make_task(1)
        self.store.initialize_tasks([task])

        task.status = SimpleNamespace(value="RUNNING")
        task.worker_id = 7
        task.attempt = 1

        self.store.save_task(task)
        saved = self.store.load_tasks()[0]

        self.assertEqual(saved["status"], "RUNNING")
        self.assertEqual(saved["worker_id"], 7)
        self.assertEqual(saved["attempt"], 1)

    def test_load_tasks_returns_tasks_ordered_by_id(self):
        """Tasks should be returned in ascending task ID order."""
        self.store.initialize_tasks([
            make_task(3),
            make_task(1),
            make_task(2),
        ])

        saved = self.store.load_tasks()
        task_ids = [task["task_id"] for task in saved]

        self.assertEqual(task_ids, [1, 2, 3])


if __name__ == "__main__":
    unittest.main()
