# CSE361-RJDAP-Networking-Project

## Part 1: Binary Protocol and Message Formats

`src/protocol.py` implements the shared RJDAP packet format used by the server and workers. It defines the message types, serializes packets into bytes, and validates incoming packets before they are processed.

### Packet header

Every RJDAP datagram uses a **16-byte header** followed by a fixed-size payload. The header uses Python `struct.Struct("!BBIHHHI")`, where `!` means network byte order (big-endian).

| Field | Bytes | Byte offset | Purpose |
|---|---:|---:|---|
| Version | 1 | 0 | Protocol version (`1`) |
| Message Type | 1 | 1 | Identifies the packet type |
| Task ID | 4 | 2–5 | Identifies the task; zero for registration and heartbeat packets |
| Worker ID | 2 | 6–7 | Server-assigned worker identifier |
| Attempt Number | 2 | 8–9 | Identifies the dispatch attempt; zero for registration and heartbeats |
| Payload Length | 2 | 10–11 | Number of payload bytes |
| Payload Checksum | 4 | 12–15 | CRC32 of the **payload only** |

The encoder rejects packets larger than **512 bytes total** (header included). The decoder checks packet size, version, message type, payload length, checksum, and message-specific identifier rules.

### Message types and payloads

| Code | Message | Direction | Payload |
|---:|---|---|---|
| 1 | `WORKER_JOIN` | Worker → Server | Empty (0 bytes) |
| 2 | `HEARTBEAT` | Worker → Server | Empty (0 bytes) |
| 3 | `TASK_DISPATCH` | Server → Worker | `start`, `end`: two signed 32-bit integers (8 bytes) |
| 4 | `TASK_RESULT` | Worker → Server | Numeric result: one signed 64-bit integer (8 bytes) |
| 5 | `ACK_RESULT` | Server → Worker | Empty (0 bytes) |
| 6 | `JOIN_ACCEPT` | Server → Worker | Empty (0 bytes); assigned Worker ID is in the header |

`WORKER_JOIN` has zero IDs. `JOIN_ACCEPT` and `HEARTBEAT` use a positive Worker ID with zero Task ID and Attempt Number. Task messages require all three IDs to be positive. The task interval is half-open: `[start, end)`.

### Encoding and validation

- `Packet` stores `kind`, `task_id`, `worker_id`, `attempt`, and message-specific `values`.
- `encode_packet()` packs the header and payload in network byte order and calculates payload CRC32.
- `decode_packet()` reconstructs and validates the packet, raising `ValueError` for invalid data.
- Packet validation protects message structure and payload integrity; CRC32 is **not** encryption or authentication.
- The current implementation uses small, fixed-size payloads. **Fragmentation and reassembly are not implemented.**

### Protocol tests

`tests/test_protocol.py` contains unit tests for message round trips, byte order, payload lengths, checksums, invalid identifiers, truncated packets, and the 512-byte size limit. Run these tests from the repository root with:

```bash
python -m unittest discover -s tests -p test_protocol.py -v
```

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

## Part 2: UDP Server and Worker Registration

`src/server.py` is the RJDAP **Command Hub**. It owns the UDP socket, keeps the worker
registry, detects dead workers, and connects the network to the `TaskManager` (Part 4).

Python 3.10+, standard library only (plus `eventlog.py` and `protocol.py` from the team).

## Run

```bash
python src/server.py --port 9000 --tasks 1000 --log-dir results/video_demo --min-workers 4
```

| Option | Default | Meaning |
|---|---|---|
| `--port` | `9000` | UDP port to listen on |
| `--host` | `0.0.0.0` | Interface to bind |
| `--tasks` | `1000` | Number of tasks to hand out |
| `--timeout-ms` | `200` | Task timeout passed to `TaskManager` |
| `--heartbeat-timeout` | `6.0` | Seconds of silence before a worker is declared dead |
| `--min-workers` | `1` | Do not dispatch until this many workers have joined |
| `--log-dir` | required | Folder for `server_events.csv` |
| `--seed` | ignored | Accepted only so `run_baseline.py` can pass it |

The server stops by itself about 1 second after the last task is accepted. The pause lets late
duplicate results still receive an ACK.

## What the server does

```
worker                                   server
  | -- WORKER_JOIN (all ids 0) ---------> |  assign worker_id, store address
  | <-------- JOIN_ACCEPT (worker_id) --- |
  | -- HEARTBEAT (every ~2 s) ----------> |  refresh last_seen
  | <-------- TASK_DISPATCH (id, start, end)
  | -- TASK_RESULT (id, attempt, value) ->|  TaskManager.complete()
  | <-------- ACK_RESULT ---------------- |  also sent again for duplicates
```

### Registration

- A new address gets the next `worker_id` (1, 2, 3, ...).
- A retransmitted `WORKER_JOIN` from a known address gets the **same id** again, so a lost
  `JOIN_ACCEPT` is harmless.
- Messages from an unknown `worker_id`, or from the wrong address for that id, are intended to be dropped
  and logged as `DROP_UNKNOWN_WORKER` (one automated logging test currently fails).

### Heartbeats and dead workers

- Every packet from a worker refreshes its `last_seen`.
- Silence longer than `--heartbeat-timeout` (default 6 s = 3 missed heartbeats) logs
  `WORKER_DEAD`, removes the worker, and calls `manager.requeue_worker(worker_id)` so its
  running task goes back to the queue (`REASSIGN`, info `worker_dead`).

### Dispatch

- A worker gets one task at a time. `try_dispatch()` calls `manager.assign(worker_id)` after
  a join, after an accepted result, and on every sweep (every 20 ms).
- The dispatch payload is `(start, end)`, with `task_id` and `attempt` in the header.

### Results and duplicates

| `manager.complete()` returns | Server action |
|---|---|
| `accepted` | log `RESULT_ACCEPTED`, send `ACK_RESULT`, dispatch the next task |
| `duplicate` | log `RESULT_DUP_DROPPED`, send `ACK_RESULT` again, not counted twice |
| `stale` / `unknown` | log only; no ACK (the worker keeps retrying until the task is done) |

### Timeouts and suspect workers

- Every 20 ms `sweep()` calls `manager.requeue_expired()`. A task that passed `--timeout-ms`
  is requeued and logged as `REASSIGN` (info `timeout`).
- The worker that held it is marked **suspect** and gets no new task until it sends a
  heartbeat or a result. This prevents a timed-out worker from immediately receiving another task until it communicates again.

### Bad packets

A packet that fails `decode_packet()` (size, version, checksum, IDs) is logged as
`DROP_BAD_PACKET` and ignored. The server keeps running.

## Log events (`server_events.csv`)

Columns: `ts, event, task_id, worker_id, attempt, info`

| Event | When |
|---|---|
| `RUN_START` / `RUN_END` | server started / all tasks accepted |
| `WORKER_JOIN`, `JOIN_RETRANSMIT` | new worker / repeated JOIN from a known address |
| `DISPATCH` | task sent to a worker |
| `RESULT_ACCEPTED`, `RESULT_DUP_DROPPED`, `RESULT_STALE`, `RESULT_UNKNOWN` | result outcomes |
| `REASSIGN` | task requeued (`timeout` or `worker_dead`) |
| `WORKER_DEAD` | heartbeat timeout |
| `DROP_BAD_PACKET`, `DROP_UNKNOWN_WORKER`, `DROP_UNEXPECTED_TYPE` | packets ignored |
| `PKT_TX`, `PKT_RX` | successfully encoded/decoded packets, with type and length |

`analyze.py` reads `DISPATCH`, `RESULT_ACCEPTED`, `REASSIGN`, `RESULT_DUP_DROPPED` and
`WORKER_DEAD` from this file.

## Tests

The repository includes tests for the server, worker, protocol, task manager, analysis, and system-level scenarios. The required **Phase 1 baseline** can be run with the automated baseline command above; it completed 1,000 tasks with four workers and returned **PASS**.

To run the complete automated test suite (including Phase 2 reliability scenarios):

```bash
python -m unittest discover -s tests -p "test_*.py" -v
```

In the previously observed run, the full suite completed **56 tests with 3 failures** (two worker-crash scenarios and one wrong-address heartbeat logging assertion). The full suite is **not yet passing**; these Phase 2 issues do not change the independently verified Phase 1 baseline result.

## Integration notes

- **Worker id:** `WORKER_JOIN` carries no ID; the server assigns it through `JOIN_ACCEPT`. The worker has no `--id` argument and writes UUID-named CSV logs.
- **TaskManager:** imported from `src/task_manager.py`, with a fallback to
  `TASKS.task_manager`. Methods used: `assign`, `complete`, `requeue_expired`,
  `requeue_worker`, `finished_at`, `stats`.

- **Timeout:** the 200 ms default is a demo value. With high delay raise `--timeout-ms`
  (about 2x the measured RTT or more).

- **Delivery guarantee:** a task result is *counted* at most once. A task may still be
  *executed* twice, for example when a worker finishes just after a timeout.

- **Platform:** The server catches `ConnectionResetError` (which may occur on Windows when an unreachable UDP destination reports an error) and continues running.

## Task 4: Task Generation, Queue and Completion Tracking

Python 3.10+; standard library only; Windows and Linux.

From the repository root, run the standalone demonstration and task-manager tests. These commands set `PYTHONPATH` so Python can import `src/task_manager.py`.

**Windows PowerShell**

```powershell
$env:PYTHONPATH="src"; python scripts/demo_task_manager.py
$env:PYTHONPATH="src"; python -m unittest discover -s tests -p test_task_manager.py -v
```

**Linux/macOS**

```bash
PYTHONPATH=src python scripts/demo_task_manager.py
PYTHONPATH=src python -m unittest discover -s tests -p test_task_manager.py -v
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
## === BASELINE TEST (logging + automation) ===

Setup:      pip install -r requirements.txt
Run:        python scripts/run_baseline.py --run 1              (Linux / Windows)
With pcap:  sudo python scripts/run_baseline.py --run 1 --pcap  (Linux)
            Windows: capture with Wireshark, filter udp.port==9000
Re-analyze: python src/analyze.py results/baseline/run1
Output:     results/baseline/run1/{server_events.csv, worker*_events.csv,
            metrics.txt, capture.pcap};  results/summary.csv (one row per run)
Expected:   tasks_completed: 1000, tasks_counted_more_than_once: 0,
            duplicate_executions: 0, reassigned_task_count: 0, VERDICT: PASS
Logging:    every process writes its own CSV via src/eventlog.py
            (events + PKT_TX/PKT_RX packet records).

## Contract and notes

- Task IDs are 1..1000. Each task contains a range `[start, end)`. The worker performs a deterministic range-based hash calculation.
- `assign()` returns a dict or None. `complete()` returns `accepted`, `duplicate`, `stale`, or `unknown`.
- Only `accepted` changes completion state. Repeated results for completed tasks are `duplicate`.
- `attempt` increases on reassignment, so results from old assignments are `stale` until the task is completed.
- A duplicate `TASK_RESULT` should be ACKed again even though it is not counted twice.
- This module guarantees at-most-once **result accounting**, not physical exactly-once execution. A worker can execute before its response is lost, then a second worker may execute after timeout.
- Timeout is a demonstration default, not a tuned performance guarantee. In a high-delay test, raise it or calculate from measured RTT.
- Server owns worker availability, UDP sockets, packet validation, and packet logs. No UDP messages are sent by this module alone. Fragmentation/reassembly is not implemented in the current protocol.
- Phase 1 submission includes the proposal, Mini-RFC draft, working UDP server-worker demonstration, automated baseline test, logs, and demo video link.


