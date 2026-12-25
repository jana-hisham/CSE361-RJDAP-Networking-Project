
# CSE361-RJDAP-Networking-Project

## Project Overview

RJDAP (Distributed Fleet Defense) is a distributed task
processing system implemented using UDP and a custom
binary communication protocol.

The server distributes independent range-based hashing
tasks among multiple workers, tracks task completion,
detects worker failures, and recovers unfinished tasks.

The system supports reliable result accounting despite
packet loss, worker crashes, delayed acknowledgments,
and duplicate result transmissions.

## Requirements & Tested Environment (Appendix B)

- **Operating Systems:**
  - **Linux (recommended grading testbed):** Ubuntu / Debian / WSL2 / Docker with `iproute2` (`tc` + `netem`) and `tcpdump`. All `.sh` scripts use Unix `LF` line endings.
  - **Windows:** Windows 10/11 (development & unit/integration tests via `tests/netsim.py`; manual impairments via Clumsy + Wireshark).
- **Python Version:** Python 3.10+ (verified on Python **3.12** on Linux and Python **3.13.14** on Windows).
- **Protocol Runtime Dependencies:** Python standard library only (`socket`, `struct`, `zlib`, `threading`, `csv`, `argparse`) — no external networking libraries.
- **Analysis & Plotting Libraries** (`requirements.txt`):
  - `pandas` (tested with `3.1.2`)
  - `matplotlib` (tested with `3.11.2`)
- **Topology & Workload:** 1 UDP Command Hub + 4 concurrent workers, 1,000 tasks by default (`--timeout-ms 200`, optional `--adaptive-rto`).

Install dependencies:

```bash
python3 -m pip install -r requirements.txt
```

### Exact Reproducible Commands (Linux)

```bash
# 1. Run full unit + integration test suite (86 tests)
python3 -m unittest discover -s tests -p "test_*.py" -v

# 2. Run a single Appendix B experiment (timestamp + seed output dir, optional netem + pcap)
bash ./run_experiment.sh baseline 43 9000
sudo bash ./run_experiment.sh loss10 43 9000
sudo bash ./run_experiment.sh delay150 43 9000

# 3. Run the complete 4-scenario x 5-run benchmark suite (20 runs + pcaps + CSVs + plots)
sudo bash scripts/run_experiments.sh 5 9000 42

# 4. Re-aggregate CSVs and regenerate all plots from saved results/
python3 scripts/aggregate.py --results results --expected 1000
python3 scripts/plot.py --results results

# 5. Manually apply / clear netem rules on loopback (lo)
sudo bash scripts/netem_apply.sh loss10 lo 9000
sudo bash scripts/netem_apply.sh delay150 lo 9000
sudo bash scripts/netem_clear.sh lo
```

Each run automatically records `environment.txt` (UTC timestamp, OS, Python version, library versions, seed, scenario, port) alongside `server_events.csv`, `worker_*_events.csv`, `metrics.txt`, and `capture.pcap` (when `tcpdump` is installed).

---

## Part 1: Binary Protocol and Message Formats

The src/protocol.py module implements the shared RJDAP
binary packet format used by the server and workers.

### Packet Header

Every RJDAP datagram contains a 16-byte header followed
by a message-specific payload.

The header uses:

```python
struct.Struct("!BBIHHHI")
```

The protocol uses network byte order (big-endian).

| Field | Bytes | Purpose |
|---|---:|---|
| Version | 1 | Protocol version |
| Message Type | 1 | Packet type |
| Task ID | 4 | Unique task identifier |
| Worker ID | 2 | Assigned worker identifier |
| Attempt Number | 2 | Task assignment attempt |
| Payload Length | 2 | Payload size |
| Payload Checksum | 4 | CRC32 of the payload |

The maximum encoded packet size is 512 bytes,
including the header.

### Message Types

| Code | Message | Direction |
|---:|---|---|
| 1 | WORKER_JOIN | Worker to Server |
| 2 | HEARTBEAT | Worker to Server |
| 3 | TASK_DISPATCH | Server to Worker |
| 4 | TASK_RESULT | Worker to Server |
| 5 | ACK_RESULT | Server to Worker |
| 6 | JOIN_ACCEPT | Server to Worker |
| 7 | TASK_FRAGMENT | Server to Worker |

### Encoding and Validation

- Packet stores message type, Task ID, Worker ID,
  attempt number, and payload values.
- encode_packet() serializes packets into bytes.
- decode_packet() reconstructs and validates packets.
- CRC32 detects payload corruption.
- Invalid packets are rejected.
- CRC32 provides error detection, not encryption
  or authentication.

### Protocol Tests

```bash
python -m unittest discover -s tests -p test_protocol.py -v
```

---

## Part 2: UDP Server and Worker Registration

The src/server.py module acts as the RJDAP Command Hub.

It manages UDP communication, worker registration,
task distribution, result processing, and failure detection.

### Main Functionality

- Creates and manages the UDP server socket.
- Registers workers and assigns unique Worker IDs.
- Maintains a registry of available workers.
- Receives periodic heartbeat messages.
- Detects unavailable workers.
- Distributes tasks through the Task Manager.
- Processes task results and sends acknowledgments.
- Recovers unfinished tasks after timeouts or crashes.
- Records communication and reliability events.
- Terminates automatically after task completion.

### Run the Server

```bash
python src/server.py --port 9000 --tasks 1000 --log-dir results/video_demo --min-workers 4
```

### Server Options

| Option | Default | Description |
|---|---|---|
| --host | 0.0.0.0 | Interface to bind |
| --port | 9000 | UDP listening port |
| --tasks | 1000 | Number of tasks |
| --timeout-ms | 200 | Task timeout in milliseconds |
| --heartbeat-timeout | 1.5 | Worker failure timeout in seconds |
| --min-workers | 1 | Minimum workers before dispatch |
| --log-dir | Required | Output directory |

### Communication Flow

```text
Worker                              Server
   |                                   |
   |---------- WORKER_JOIN ----------->|
   |<--------- JOIN_ACCEPT ------------|
   |---------- HEARTBEAT ------------->|
   |<--------- TASK_DISPATCH ----------|
   |                                   |
   |       Execute range hashing       |
   |                                   |
   |---------- TASK_RESULT ----------->|
   |<--------- ACK_RESULT -------------|
   |                                   |
```

### Worker Registration

A new worker receives a unique Worker ID.

Repeated registration requests from the same address
receive the existing Worker ID.

### Heartbeats and Failure Detection

Workers send heartbeat messages periodically.

If a worker remains silent for longer than the configured
heartbeat timeout, the server removes it from the registry
and returns its unfinished tasks to the pending queue.

### Task Dispatch and Timeouts

The server periodically checks for expired tasks
and available workers.

Timed-out tasks are returned to the pending queue
and become available for reassignment.

### Result Handling

| Result Status | Server Action |
|---|---|
| accepted | Store result and send ACK_RESULT |
| duplicate | Drop duplicate and resend ACK_RESULT |
| stale | Log outdated result and send ACK_RESULT to stop retries |
| unknown | Log unknown task result |

Invalid packets are ignored and recorded in the server log.

---

## Part 3: Worker Implementation

The src/worker.py module receives and executes tasks
assigned by the server using the RJDAP protocol over UDP.

### Main Functionality

- Registers using WORKER_JOIN.
- Receives its Worker ID through JOIN_ACCEPT.
- Receives tasks through TASK_DISPATCH.
- Performs deterministic range-based hashing.
- Returns results through TASK_RESULT.
- Retransmits unacknowledged results.
- Receives ACK_RESULT messages.
- Sends periodic HEARTBEAT messages using a separate thread.
- Caches calculated results by Task ID and attempt number.
- Records packet and task execution events in CSV files.

### Range-Based Hashing

Each task contains a numerical range [start, end).

The worker calculates the hash using:

```python
def execute_task(start, end):
    result = 0

    for number in range(start, end):
        result = (result * 31 + number) % 1000000007

    return result
```

The starting value is inclusive and the ending value
is exclusive.

The calculation is deterministic, meaning that executing
the same range produces the same result.

### Run a Worker

```bash
python src/worker.py
```

The default server address is 127.0.0.1:9000.

To specify a different server address:

```bash
python src/worker.py --server 127.0.0.1:9000
```

To specify a logging directory:

```bash
python src/worker.py --server 127.0.0.1:9000 --log-dir results/video_demo
```

Launch four independent worker instances to perform
the baseline experiment.

Worker IDs are assigned automatically by the server.

---

## Part 4: Task Generation, Queue and Completion Tracking

The src/task_manager.py module manages task generation,
range partitioning, assignment, recovery, completion
tracking, and task-related statistics.

It uses the Python standard library and does not depend
on UDP sockets or networking operations.

### Task Generation

The Task Manager generates 1,000 independent tasks
by default, with a chunk size of 100 integers.

Each task contains:

- Task ID.
- Starting value.
- Ending value.
- Task status.
- Current Worker ID.
- Previous Worker ID.
- Attempt number.
- Execution deadline.
- Result.

Example task ranges:

| Task ID | Start | End (Exclusive) |
|---:|---:|---:|
| 1 | 100 | 200 |
| 2 | 200 | 300 |
| 3 | 300 | 400 |
| 4 | 400 | 500 |
| 1000 | 100000 | 100100 |

The Task Manager generates the ranges only.
The workers perform the hashing calculations.

### Task States

Tasks transition between three states:

- PENDING: Waiting for assignment.
- RUNNING: Assigned to a worker.
- COMPLETED: Result successfully accepted.

```text
PENDING ---- Assignment ----> RUNNING
   ^                             |
   |                             |
   +---- Timeout / Crash --------+
                                 |
                          Accepted result
                                 |
                                 v
                             COMPLETED
```

### Main Methods

| Method | Description |
|---|---|
| assign(worker_id) | Assigns the next pending task |
| complete(task_id, worker_id, attempt, result) | Processes a task result |
| requeue_expired() | Returns timed-out tasks to the queue |
| requeue_worker(worker_id) | Recovers unfinished tasks from a failed worker |
| stats() | Returns task and reliability statistics |

### Reliability Mechanisms

#### Timeout Recovery

Each assigned task receives an execution deadline.

If the deadline expires before an accepted result is
received, the task returns to the pending queue.

The default timeout is 200 milliseconds and can be
configured according to network conditions.

#### Worker Crash Recovery

When the server detects a failed worker, it calls
requeue_worker() to recover that worker's unfinished tasks.

All unfinished tasks belonging to that worker return
to the pending queue and become available for reassignment.

#### Reassignment Tracking

The Task Manager preserves the previous Worker ID
when a task returns to the pending queue.

The reassigned_task_count increases only when a
previously assigned task is assigned to a different worker
following a timeout or worker failure.

Returning a task to the pending queue does not
increase the reassignment counter.

Assigning a task again to the same worker does not
increase the reassignment counter.

For example:

| Event | Reassignment Counter |
|---|---:|
| Task assigned to Worker 1 | 0 |
| Task times out | 0 |
| Task returns to pending queue | 0 |
| Task assigned to Worker 2 | 1 |

The counter measures cross-worker reassignment events,
rather than the number of unique reassigned tasks.

Server logging and analyzer metrics must use the same
definition to ensure consistent experimental results.

#### Attempt Tracking

The attempt number increases each time a task is assigned.

This prevents results from previous assignments from
overwriting the current assignment's result.

#### Duplicate Result Suppression

If a completed task receives another result, the Task
Manager classifies it as a duplicate.

Duplicate results do not overwrite accepted results
or increase the completed task count.

The duplicate_results_dropped counter increases
whenever a duplicate result is detected.

#### Result Validation

The complete() method returns one of four statuses:

| Status | Meaning |
|---|---|
| accepted | Result matches the current active assignment |
| duplicate | Task has already been completed |
| stale | Result does not match an active assignment |
| unknown | Task ID does not exist |

#### Thread Safety

The Task Manager uses threading.RLock to protect shared
task states, queue operations, and statistics.

### Integration with the UDP Server

Initialize the Task Manager:

```python
from task_manager import TaskManager

manager = TaskManager(count=1000, timeout_ms=200)
```

Assign a task to an available worker:

```python
task = manager.assign(worker_id=7)
```

Process a received result:

```python
status = manager.complete(
    task_id,
    worker_id,
    attempt,
    result
)
```

The server sends ACK_RESULT for accepted and duplicate
results.

Recover timed-out tasks:

```python
expired_ids = manager.requeue_expired()
```

Recover tasks belonging to a failed worker:

```python
manager.requeue_worker(worker_id)
```

Retrieve statistics:

```python
print(manager.stats())
```

### Task Manager Statistics

The Task Manager reports:

| Metric | Description |
|---|---|
| total | Total generated tasks |
| PENDING | Tasks waiting for assignment |
| RUNNING | Currently assigned tasks |
| COMPLETED | Successfully completed tasks |
| reassigned_task_count | Cross-worker reassignment events |
| duplicate_results_dropped | Duplicate results discarded |
| total_completion_time_ms | Total completion time in milliseconds |

### Phase 2 Unit Testing

The original four unit tests were expanded to 16 tests
to verify reliability, error handling, and correct
reassignment counting.

| Test | Purpose |
|---|---|
| test_baseline | Complete 1,000 tasks |
| test_crashed_worker | Recover a crashed worker's task |
| test_duplicate | Suppress duplicate results |
| test_timeout_and_stale | Recover timed-out tasks and reject stale results |
| test_unknown_task | Reject nonexistent Task IDs |
| test_wrong_worker | Reject results from incorrect workers |
| test_unassigned_task | Reject results for pending tasks |
| test_empty_queue | Handle an empty pending queue |
| test_duplicate_preserves_result | Protect previously accepted results |
| test_multiple_reassignments | Handle repeated task failures |
| test_multiple_tasks_crashed_worker | Recover multiple unfinished tasks |
| test_task_ranges | Verify generated numerical ranges |
| test_full_workload_with_failures | Complete 1,000 tasks under simulated failures |
| test_requeue_does_not_count_as_reassignment | Verify that requeueing does not increase the counter |
| test_reassignment_to_different_worker | Verify cross-worker reassignment counting |
| test_reassignment_to_same_worker | Verify that same-worker retries are not counted |

Run the tests from the repository root:

```bash
python -m unittest discover -s tests -p test_task_manager.py -v
```

### Simulated Failure Test

The full workload unit test simulates:

- 1,000 independent tasks.
- Four workers.
- Worker crash recovery.
- Timeout recovery.
- Task reassignment.
- Duplicate result submissions.

Expected results with the corrected reassignment counter:

| Metric | Result |
|---|---:|
| Total tasks | 1000 |
| Completed tasks | 1000 |
| Pending tasks | 0 |
| Running tasks | 0 |
| Cross-worker reassignments | 2 |
| Duplicate results dropped | 100 |
| Completion rate | 100% |

This test simulates worker results and failures without
using actual UDP communication.

### Delivery Guarantee

The Task Manager guarantees at-most-once result accounting,
not exactly-once physical execution.

A task may be executed more than once after a timeout
or worker failure, but its result is accepted only once.

---

## Part 5: Logging, Metrics and Automated Experiments

The logging and automation components collect system
events, calculate performance metrics, and automate
distributed experiments.

### Logging

The src/eventlog.py module records events in CSV files.

Each server and worker maintains its own log file.

CSV columns:

```text
ts,event,task_id,worker_id,attempt,info
```

### Main Server Events

| Event | Description |
|---|---|
| RUN_START | Server execution started |
| RUN_END | All tasks accepted |
| WORKER_JOIN | Worker registered |
| JOIN_RETRANSMIT | Repeated registration request |
| DISPATCH | Task assigned to a worker |
| RESULT_ACCEPTED | Result successfully accepted |
| RESULT_DUP_DROPPED | Duplicate result discarded |
| RESULT_STALE | Outdated result received |
| RESULT_UNKNOWN | Unknown task result received |
| REASSIGN | Task recovery or reassignment event |
| WORKER_DEAD | Worker failure detected |
| DROP_BAD_PACKET | Invalid packet discarded |
| DROP_UNKNOWN_WORKER | Unknown worker packet discarded |
| DROP_UNEXPECTED_TYPE | Unexpected message discarded |
| PKT_TX | Packet transmitted |
| PKT_RX | Packet received |

Worker logs also record task execution, execution duration,
result acknowledgments, and worker lifecycle events.

### Performance Metrics

The collected metrics include:

- Total completion time.
- Number of completed tasks.
- Reassigned task count.
- Duplicate results dropped.
- Duplicate executions.
- Tasks counted more than once.
- Worker idle time.

Worker idle time is calculated using execution-duration
events. Older logs without these events report idle
time as None.

### Automated Baseline Experiment

Run:

```bash
python scripts/run_baseline.py --run 2 --tasks 1000
```

The baseline runner:

- Starts the UDP server.
- Starts four workers.
- Waits for all four workers to register.
- Distributes 1,000 tasks.
- Collects server and worker logs.
- Stops processes after completion.
- Generates performance metrics.

Choose a new run number for each experiment because
existing run directories are preserved.

### Phase 1 Baseline Results

| Metric | Result |
|---|---:|
| Workers registered | 4 |
| Total tasks | 1000 |
| Completed tasks | 1000 |
| Duplicate executions | 0 |
| Reassigned tasks | 0 |
| Analyzer verdict | PASS |

Results are stored in:

```text
results/baseline/run2/
```

### Packet Capture

Linux:

```bash
sudo python scripts/run_baseline.py --run 3 --tasks 1000 --pcap
```

Packet capture requires tcpdump and appropriate permissions.

On Windows, Wireshark can be used with the display filter:

```text
udp.port == 9000
```

### Re-analyze an Experiment

```bash
python src/analyze.py results/baseline/run2
```

### Experiment Output

```text
results/
├── baseline/
│   └── run2/
│       ├── server_events.csv
│       ├── worker_*_events.csv
│       ├── metrics.txt
│       └── capture.pcap
└── summary.csv
```

The capture.pcap file is generated only when packet
capture is enabled.

A scenario name changes the experiment output label.
It does not automatically apply network impairments.

---

## Phase 2: UDP Integration and Reliability Testing

The tests/test_scenarios.py module performs end-to-end
testing using a real UDP server and four worker processes.

The tests/netsim.py module simulates packet loss
and network delays, allowing reliability tests to run
on Windows and Linux.

### Integration Test Scenarios

| Scenario | Tasks | Test Condition |
|---|---:|---|
| Baseline LAN | 300 | Normal communication |
| Worker crash | 150 | Worker terminated during execution |
| Worker declared dead | 300 | Heartbeat failure detection |
| Severe packet loss | 100 | 10% packet loss |
| Delayed ACKs | 60 | 150 ms server-outbound delay |

### Windows Network Simulator Fix

During worker-crash testing, a Windows UDP socket
ConnectionResetError could terminate the shared
network simulator receiving loop.

Exception handling was updated in both receiving
functions in tests/netsim.py.

```python
except socket.timeout:
    continue
except ConnectionResetError:
    continue
except OSError:
    break
```

This prevents the observed connection-reset error
from terminating communication with remaining workers.

Both previously failing worker-crash tests passed
after the modification.

### Run Integration Tests

```bash
python -m unittest discover -s tests -p test_scenarios.py -v
```

### Phase 2 Testing Summary

| Test Category | Number of Tests |
|---|---:|
| Task Manager unit tests | 16 |
| UDP integration tests | 5 |
| Total | 21 |

The previous verified regression run passed all 13
Task Manager unit tests and all five UDP integration tests.

Three additional unit tests were added to verify the
corrected reassignment counter.

The updated 21-test regression suite should be verified
before final submission.

The integration tests use smaller workloads and
simulated network impairments. Full-scale 1,000-task
network impairment experiments are evaluated separately.

### Full-Scale Network Impairment Experiments

Full-scale experiments were executed in Linux using `tc/netem` with one UDP server, four workers, and 1,000 tasks per run (**5 runs per scenario**, deterministic seeds `43..47`, `tcpdump` packet captures on runs 1–2):

| Scenario | Runs Passed | Completion Time (min / med / max) | Reassigned (med) | Dups Dropped (med) | Max Sends / Task |
|---|---:|---|---:|---:|---:|
| `baseline` | **5/5** | 0.177 / **0.186** / 0.188 s | 0 | 0 | 1 |
| `crash` | **5/5** | 4.689 / **10.782** / 11.958 s | 1 | 0 | 1–2 |
| `loss10` | **5/5** | 21.612 / **25.525** / 31.302 s | 264 | 117 | 6–10 |
| `delay150` | **5/5** | 41.275 / **41.358** / 41.838 s | 8 | 0 | 2–3 |

Across all **20/20 passing runs**, 1,000/1,000 tasks completed with **0 tasks counted more than once** (strict exactly-once accounting).

**Run the full automated Phase 2 suite (Linux / WSL2 / Docker):**

```bash
sudo bash scripts/run_experiments.sh 5 9000 42
```

This runs all 4 scenarios (`baseline`, `crash`, `loss10`, `delay150`), aggregates `results/runs.csv` and `results/stats.csv` (min/median/max), and generates plots under `results/plots/`.

**Saved evidence:**
- `results/<scenario>/run1..run5/` — `server_events.csv`, `worker_*_events.csv`, `metrics.txt`, and terminal logs.
- `results/<scenario>/run1..run2/capture.pcap` — packet captures for all 4 scenarios.
- `results/runs.csv` & `results/stats.csv` — per-run metrics and aggregated min/median/max summaries.
- `results/plots/` — PNG charts (`completion_time_by_scenario.png`, `reassignments_and_duplicates.png`, `worker_idle_time.png`, `retransmissions_by_scenario.png`, `loss_vs_reassignments.png`).
- `MINI-RFC.md` — unified Phase 2 Mini-RFC (Sections 1–7).
---

## Complete Automated Test Suite

To run all repository tests:

```bash
python -m unittest discover -s tests -p "test_*.py" -v
```

The repository includes tests for:

- Binary protocol.
- UDP server.
- Worker implementation.
- Task Manager.
- Log analysis.
- End-to-end reliability scenarios.

---

## Project Structure

```text
CSE361-RJDAP-Networking-Project/
├── run_experiment.sh
├── MINI-RFC.md
├── requirements.txt
├── README.md
├── README.txt
├── src/
│   ├── protocol.py
│   ├── rto.py
│   ├── server.py
│   ├── worker.py
│   ├── task_manager.py
│   ├── eventlog.py
│   └── analyze.py
├── scripts/
│   ├── run_baseline.py
│   ├── run_scenario.py
│   ├── run_experiments.sh
│   ├── netem_apply.sh
│   ├── netem_clear.sh
│   ├── aggregate.py
│   └── plot.py
├── tests/
│   ├── netsim.py
│   ├── test_protocol.py
│   ├── test_rto.py
│   ├── test_server.py
│   ├── test_worker.py
│   ├── test_task_manager.py
│   ├── test_analyze.py
│   └── test_scenarios.py
└── results/
    ├── baseline/ crash/ loss10/ delay150/
    ├── runs.csv
    ├── stats.csv
    └── plots/
```

## Current Limitations

- UDP does not provide built-in reliable delivery; task execution may occur more than once under loss/timeout (at-least-once execution), though server result accounting is strictly **exactly-once** (at most once stored).
- `src/rto.py` (`AdaptiveTimeout`) is wired into `TaskManager` and `src/server.py` via `--adaptive-rto` (opt-in; static `--timeout-ms 200` remains the default for reproducible benchmark runs). Wire-level worker compute-time reporting in `TASK_RESULT` is deferred to v2 to preserve the 24-byte `TASK_RESULT` format.
- `TASK_FRAGMENT` framing (`src/protocol.py`) and worker reassembly (`src/worker.py`) are implemented and tested; default range-hash tasks fit inside a single 24-byte `TASK_DISPATCH`.
- Each worker processes one task at a time (stop-and-wait per worker), which caps throughput under high one-way latency (`delay150`).
- CRC32 provides accidental corruption detection only (no encryption or authentication), and the central Command Hub is a single point of failure.

## Project Phases

### Phase 1: Working Prototype

- Project proposal and Mini-RFC draft (Sections 1–3).
- Binary protocol implementation (`src/protocol.py`).
- UDP server and worker communication (`src/server.py`, `src/worker.py`).
- Automated baseline experiment, logging, and Phase 1 demo video.

### Phase 2: Feature Completion and Testing

- Timeout-based task recovery, worker crash recovery, and heartbeat-based failure detection.
- Duplicate result suppression, stale result handling, and exponential-backoff result retransmission.
- Full-scale Linux `tc/netem` impairment experiments (4 scenarios × 5 runs = 20/20 passing), PCAP captures, and updated Mini-RFC (Sections 1–7).

### Phase 3: Final Report and Presentation

- Finalized Mini-RFC (Sections 1–9) including Limitations & Future Work and References.
- Opt-in `--adaptive-rto` server integration, Appendix B single-test `./run_experiment.sh`, automatic `environment.txt` metadata logging, and Linux portability hardening.
- Complete Technical Report (methodology, min/median/max analysis, plots, variance interpretation, and limitations), presentation slides, and final demo video.

