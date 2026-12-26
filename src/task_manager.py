
"""RJDAP server-side task queue. No networking dependencies."""
from collections import deque
from dataclasses import dataclass
from enum import Enum
import threading
import time

try:
    from rto import AdaptiveTimeout
except ImportError:
    from src.rto import AdaptiveTimeout


class Status(str, Enum):
    PENDING = 'PENDING'
    RUNNING = 'RUNNING'
    COMPLETED = 'COMPLETED'


@dataclass
class Task:
    task_id: int
    start: int
    end: int
    status: Status = Status.PENDING
    worker_id: int | None = None
    previous_worker_id: int | None = None
    attempt: int = 0
    deadline: float = 0.0
    dispatched_at: float = 0.0
    result: int | None = None


class TaskManager:
    def __init__(self, count=1000, timeout_ms=200, chunk_size=100, adaptive_rto=False,store=None,):
        if count < 1 or timeout_ms <= 0 or chunk_size < 1:
            raise ValueError('count, timeout_ms, chunk_size must be positive')
        self.lock = threading.RLock()
        self.store = store
        self.tasks = {i: Task(i, i * chunk_size, (i + 1) * chunk_size)
                      for i in range(1, count + 1)}
        self.pending = deque(self.tasks)
        self.timeout_s = timeout_ms / 1000
        self.rto = AdaptiveTimeout(initial_ms=timeout_ms) if adaptive_rto else None
        self.reassigned_task_count = 0
        self.duplicate_results_dropped = 0
        self.started_at = time.monotonic()
        self.finished_at = None

        if self.store is not None:
            # NEW: Insert initial tasks only if they do not already exist.
            # This preserves previously saved task states during a restart.
            self.store.initialize_tasks(self.tasks.values())

            # NEW: Load the actual saved tasks from SQLite.
            self.tasks = {}

            for row in self.store.load_tasks():
                task = Task(
                    task_id=row["task_id"],
                    start=row["start"],
                    end=row["end"],
                    status=Status(row["status"]),
                    worker_id=row["worker_id"],
                    previous_worker_id=row["previous_worker_id"],
                    attempt=row["attempt"],
                    result=row["result"],
                )

                # NEW: A RUNNING task belongs to the old server process.
                # Requeue it because its previous worker may no longer exist.
                if task.status == Status.RUNNING:
                    task.previous_worker_id = task.worker_id
                    task.worker_id = None
                    task.status = Status.PENDING

                    # NEW: Monotonic timestamps are invalid after process restart.
                    task.deadline = 0.0
                    task.dispatched_at = 0.0

                    # Save the recovered state before it can be dispatched.
                    self.store.save_task(task)

                # Keep the restored task, including its previous attempt/result.
                self.tasks[task.task_id] = task

            # NEW: Only PENDING tasks should be placed in the dispatch queue.
            # COMPLETED tasks must not be executed again.
            self.pending = deque(
                task_id for task_id, task in self.tasks.items()
                if task.status == Status.PENDING
            )

            # NEW: Handle a database where all tasks were already completed.
            if self.tasks and all(
                task.status == Status.COMPLETED for task in self.tasks.values()
            ):
                self.finished_at = time.monotonic()

    def assign(self, worker_id):
        """Return a task snapshot dict, or None."""
        with self.lock:
            while self.pending:
                task = self.tasks[self.pending.popleft()]

                if task.status != Status.PENDING:
                    continue

                # Count reassignment to a different worker
                if (
                    task.previous_worker_id is not None
                    and task.previous_worker_id != worker_id
                ):
                    self.reassigned_task_count += 1

                now = time.monotonic()
                task.status = Status.RUNNING
                task.worker_id = worker_id

                # Every actual assignment increments the attempt number.
                # A recovered task keeps its old attempt until this point.
                task.attempt += 1

                task.dispatched_at = now
                timeout_s = (
                    self.rto.timeout_ms(task.attempt) / 1000.0
                    if self.rto is not None else self.timeout_s
                )
                task.deadline = now + timeout_s
                if self.store is not None:
                    self.store.save_task(task)
                return self._snapshot(task)

            return None

    def complete(self, task_id, worker_id, attempt, result, compute_ms=0.0):
        """Return accepted, duplicate, stale, or unknown.

        The server should ACK accepted AND duplicate results to stop retries.
        """
        with self.lock:
            task = self.tasks.get(task_id)
            if task is None:
                return 'unknown'
            if task.status == Status.COMPLETED:
                self.duplicate_results_dropped += 1
                return 'duplicate'
            if (task.status != Status.RUNNING or task.worker_id != worker_id
                    or task.attempt != attempt):
                return 'stale'
            if self.rto is not None and attempt == 1 and task.dispatched_at > 0:
                elapsed_ms = max(0.0, (time.monotonic() - task.dispatched_at) * 1000.0)
                c_ms = min(max(0.0, compute_ms), elapsed_ms)
                self.rto.observe(attempt=attempt, elapsed_ms=elapsed_ms, compute_ms=c_ms)
            task.result = result
            task.status = Status.COMPLETED
            task.deadline = 0.0
            if self.store is not None:
                self.store.save_task(task)

            if self.finished_at is None and all(
                t.status == Status.COMPLETED for t in self.tasks.values()
            ):
                self.finished_at = time.monotonic()
            return 'accepted'

    def requeue_expired(self, now=None):
        """Requeue timed-out tasks."""
        with self.lock:
            now = time.monotonic() if now is None else now
            expired = []

            for task in self.tasks.values():
                if task.status == Status.RUNNING and now >= task.deadline:

                    task.previous_worker_id = task.worker_id
                    task.status = Status.PENDING
                    task.worker_id = None
                    task.deadline = 0.0

                    self.pending.append(task.task_id)
                    expired.append(task.task_id)
                    if self.store is not None:
                        self.store.save_task(task)

            return expired

    def requeue_worker(self, worker_id):
        """Recover unfinished tasks from a failed worker."""
        with self.lock:
            ids = []

            for task in self.tasks.values():
                if task.status == Status.RUNNING and task.worker_id == worker_id:

                    task.previous_worker_id = task.worker_id
                    task.status = Status.PENDING
                    task.worker_id = None
                    task.deadline = 0.0

                    self.pending.append(task.task_id)
                    ids.append(task.task_id)
                    if self.store is not None:
                        self.store.save_task(task)

            return ids

    def stats(self):
        with self.lock:
            counts = {s.value: sum(t.status == s for t in self.tasks.values())
                      for s in Status}
            return {'total': len(self.tasks), **counts,
                    'reassigned_task_count': self.reassigned_task_count,
                    'duplicate_results_dropped': self.duplicate_results_dropped,
                    'total_completion_time_ms': (
                        round((self.finished_at - self.started_at) * 1000, 2)
                        if self.finished_at is not None else None)}

    @staticmethod
    def _snapshot(task):
        return {'task_id': task.task_id, 'start': task.start,
                'end': task.end, 'attempt': task.attempt,
                'worker_id': task.worker_id}
