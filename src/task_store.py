
"""SQLite persistence for server-side tasks."""

import sqlite3
import threading
from pathlib import Path


class TaskStore:
    def __init__(self, db_path="tasks.db"):
        self.db_path = str(db_path)

        # NEW: Protect SQLite operations when the connection is shared
        # between the main thread and the server thread.
        self.lock = threading.RLock()

        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)

        # CHANGED: Allow the connection to be used by different threads.
        # The lock above ensures that database operations do not overlap.
        self.connection = sqlite3.connect(
            self.db_path,
            check_same_thread=False,
        )
        self.connection.row_factory = sqlite3.Row

        self._create_table()

    def _create_table(self):
        """Create the tasks table if it does not already exist."""
        with self.lock:
            with self.connection:
                self.connection.execute("""
                    CREATE TABLE IF NOT EXISTS tasks (
                        task_id INTEGER PRIMARY KEY,
                        start INTEGER NOT NULL,
                        end INTEGER NOT NULL,
                        status TEXT NOT NULL,
                        worker_id INTEGER,
                        previous_worker_id INTEGER,
                        attempt INTEGER NOT NULL DEFAULT 0,
                        result INTEGER
                    )
                """)

    def initialize_tasks(self, tasks):
        """
        Insert initial tasks only when their IDs do not already exist.

        Existing task states and results are preserved during restart.
        """
        with self.lock:
            with self.connection:
                for task in tasks:
                    self.connection.execute(
                        """
                        INSERT OR IGNORE INTO tasks (
                            task_id, start, end, status,
                            worker_id, previous_worker_id,
                            attempt, result
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            task.task_id,
                            task.start,
                            task.end,
                            task.status.value,
                            task.worker_id,
                            task.previous_worker_id,
                            task.attempt,
                            task.result,
                        ),
                    )

    def load_tasks(self):
        """Return all persisted tasks ordered by task ID."""
        with self.lock:
            cursor = self.connection.execute(
                "SELECT * FROM tasks ORDER BY task_id"
            )
            return cursor.fetchall()

    def save_task(self, task):
        """
        Persist the current state of one task.

        The transaction commits before this method returns, so the
        server can safely ACK a result after persistence.
        """
        with self.lock:
            with self.connection:
                self.connection.execute(
                    """
                    UPDATE tasks
                    SET status = ?,
                        worker_id = ?,
                        previous_worker_id = ?,
                        attempt = ?,
                        result = ?
                    WHERE task_id = ?
                    """,
                    (
                        task.status.value,
                        task.worker_id,
                        task.previous_worker_id,
                        task.attempt,
                        task.result,
                        task.task_id,
                    ),
                )

    def close(self):
        """Close the SQLite connection safely."""
        with self.lock:
            self.connection.close()
