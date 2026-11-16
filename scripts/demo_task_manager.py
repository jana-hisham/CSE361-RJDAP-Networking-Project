from src.task_manager import TaskManager

# Standalone demo: simulated workers, no UDP yet.
manager = TaskManager(count=1000, timeout_ms=200)
workers = [1, 2, 3, 4]
for i in range(1000):
    task = manager.assign(workers[i % len(workers)])
    # Example stateless computation: sum of integers in [start, end)
    result = sum(range(task['start'], task['end']))
    outcome = manager.complete(task['task_id'], task['worker_id'], task['attempt'], result)
    assert outcome == 'accepted'

assert manager.stats()['COMPLETED'] == 1000
assert manager.stats()['PENDING'] == 0
assert manager.stats()['RUNNING'] == 0
print('Baseline:', manager.stats())

# Lost ACK -> duplicate result must not be counted again.
assert manager.complete(task['task_id'], task['worker_id'], task['attempt'], result) == 'duplicate'
print('Duplicate test:', manager.stats())

# Simulate a timeout and reassignment.
manager2 = TaskManager(count=1, timeout_ms=200)
first = manager2.assign(1)
assert manager2.requeue_expired(now=float('inf')) == [1]
second = manager2.assign(2)
assert second['attempt'] == 2
assert manager2.complete(1, 1, first['attempt'], 42) == 'stale'
assert manager2.complete(1, 2, second['attempt'], 42) == 'accepted'
print('Timeout/reassignment:', manager2.stats())
