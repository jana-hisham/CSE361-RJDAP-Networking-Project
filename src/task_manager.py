"""RJDAP server-side task queue. No networking dependencies."""
from collections import deque
from dataclasses import dataclass
from enum import Enum
import threading
import time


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
    result: int | None = None


class TaskManager:
    def __init__(self, count=1000, timeout_ms=200, chunk_size=100):
        if count < 1 or timeout_ms <= 0 or chunk_size < 1:
            raise ValueError('count, timeout_ms, chunk_size must be positive')
        self.lock = threading.RLock()
        self.tasks = {i: Task(i, i * chunk_size, (i + 1) * chunk_size)
                      for i in range(1, count + 1)}
        self.pending = deque(self.tasks)
        self.timeout_s = timeout_ms / 1000
        self.reassigned_task_count = 0
        self.duplicate_results_dropped = 0
        self.started_at = time.monotonic()
        self.finished_at = None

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

                task.status = Status.RUNNING
                task.worker_id = worker_id
                task.attempt += 1
                task.deadline = time.monotonic() + self.timeout_s

                return self._snapshot(task)

            return None

    def complete(self, task_id, worker_id, attempt, result):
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
            task.result = result
            task.status = Status.COMPLETED
            task.deadline = 0.0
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
