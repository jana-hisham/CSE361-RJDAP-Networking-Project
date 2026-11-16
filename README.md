# CSE361-RJDAP-Networking-Project

## Worker Implementation
The worker is responsible for receiving and executing tasks assigned by the server using the RJDAP protocol over UDP.

### Main functionality
- Registers with the server using `WORKER_JOIN` and receives an assigned ID through `JOIN_ACCEPT`.
- Receives `TASK_DISPATCH` messages and performs a range-based hash calculation.
- Returns the calculated result using `TASK_RESULT`.
- Waits for `ACK_RESULT` and retransmits unacknowledged results.
- Sends periodic `HEARTBEAT` messages using a separate thread.
- Records packet transmission, reception, and task execution events in CSV log files.

### Run a worker

```bash
python src/worker.py
```

The default server address is `127.0.0.1:9000`. Use `--server IP:PORT` to specify a different server address.

Multiple worker instances can be launched independently to connect to the same server.

## Automated baseline

Install dependencies with `python -m pip install -r requirements.txt`, then run:

```bash
python scripts/run_baseline.py --run 2 --tasks 1000
```

Choose a new run number each time; existing run directories are preserved. The runner
starts a server and four workers, waits for all four to register, stops the processes
after completion, and writes logs and `metrics.txt` under `results/baseline/run2`.
Workers receive their IDs from the server and write UUID-named CSV logs. The analyzer
reads IDs from those logs and uses separate execution-duration events for idle time.
Idle time is reported as `None` for older logs without durations. A scenario name
only changes the output label; it does not apply network impairments. Optional
`--pcap` requires tcpdump and capture permissions (the capture uses interface `lo`).

### Baseline Test Results

- Workers registered: 4
- Tasks completed: 1,000 / 1,000
- Duplicate executions: 0
- Reassigned tasks: 0
- Analyzer verdict: PASS

Results saved in `results/baseline/run2/`.



## Task 4: Task Generation, Queue and Completion Tracking

Python 3.10+; standard library only; Windows and Linux.

```bash
python scripts/demo_task_manager.py
python -m unittest discover -s tests -p test_task_manager.py -v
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

- Task IDs are 1..1000. Each task contains a range `[start, end)`. The worker performs a deterministic range-based hash calculation.
- `assign()` returns a dict or None. `complete()` returns `accepted`, `duplicate`, `stale`, or `unknown`.
- Only `accepted` changes completion state. Repeated results for completed tasks are `duplicate`.
- `attempt` increases on reassignment, so results from old assignments are `stale` until the task is completed.
- A duplicate `TASK_RESULT` should be ACKed again even though it is not counted twice.
- This module guarantees at-most-once **result accounting**, not physical exactly-once execution. A worker can execute before its response is lost, then a second worker may execute after timeout.
- Timeout is a demonstration default, not a tuned performance guarantee. In a high-delay test, raise it or calculate from measured RTT.
- Server owns worker availability, UDP sockets, packet checksum/fragmentation, and packet logs. No UDP messages are sent by this module alone.
- Phase 1 submission includes the proposal, Mini-RFC draft, working UDP server-worker demonstration, automated baseline test, logs, and demo video link.
