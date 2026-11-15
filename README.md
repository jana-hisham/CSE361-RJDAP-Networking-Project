# CSE361-RJDAP-Networking-Project
# Task 4: Task Generation, Queue and Completion Tracking

Python 3.10+; standard library only; Windows and Linux.

```bash
python demo.py
python -m unittest -v test_task_manager.py
```

## Integration with UDP server 

```python
from task_manager import TaskManager
manager = TaskManager(count=1000, timeout_ms=200)

# On an available registered worker:
task = manager.assign(worker_id=7)
# Encode task_id, attempt, start, end using teammate 1's binary protocol,
# then send TASK_DISPATCH using teammate 2's UDP socket.

# On a decoded TASK_RESULT:
status = manager.complete(task_id, worker_id, attempt, result)
if status in ('accepted', 'duplicate'):
    # Send ACK_RESULT using teammate 1's agreed binary format.
    pass

# In a periodic server timer (e.g. every 20ms):
expired_ids = manager.requeue_expired()
# If a heartbeat timeout indicates worker failure:
manager.requeue_worker(worker_id)

# For metrics:
print(manager.stats())
```

## Contract and notes

- Task IDs are 1..1000; task payload is `[start, end)`; example computation is sum(range(start, end)). Coordinate the operation and numeric result encoding with teammates 1 and 3.
- `assign()` returns a dict or None. `complete()` returns `accepted`, `duplicate`, `stale`, or `unknown`.
- Only `accepted` changes completion state. Repeated results for completed tasks are `duplicate`.
- `attempt` increases on reassignment, so results from old assignments are `stale` until the task is completed.
- A duplicate `TASK_RESULT` should be ACKed again even though it is not counted twice.
- This module guarantees at-most-once **result accounting**, not physical exactly-once execution. A worker can execute before its response is lost, then a second worker may execute after timeout.
- Timeout is a demonstration default, not a tuned performance guarantee. In a high-delay test, raise it or calculate from measured RTT.
- Server owns worker availability, UDP sockets, packet checksum/fragmentation, and packet logs. No UDP messages are sent by this module alone.
- Phase 1 full-team submission also needs proposal, Mini-RFC draft, UDP INIT/DATA exchange, baseline automation, README with demo-video link, and logs.
