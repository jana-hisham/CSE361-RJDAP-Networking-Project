
# CSE361-RJDAP-Networking-Project

## Project Overview

RJDAP (Distributed Fleet Defense) is a distributed task
processing system implemented using UDP and a custom binary
communication protocol.

The server distributes independent range-based hashing tasks
among multiple workers, tracks task completion, detects worker
failures, and recovers unfinished tasks.

The system supports reliable result accounting despite packet
loss, worker crashes, delayed acknowledgments, and duplicate
result transmissions.

## Requirements

- Python 3.10 or later.
- Windows or Linux.
- Four workers for baseline experiments.
- 1,000 tasks by default.
- Linux netem for network impairment experiments.
- tcpdump or Wireshark for packet capture.

Install dependencies:

```bash
python -m pip install -r requirements.txt
```

---

## Part 1: Binary Protocol and Message Formats

The `src/protocol.py` module implements the shared RJDAP
binary packet format used by the server and workers.

### Packet Header

Every RJDAP datagram contains a 16-byte header followed
by a message-specific payload.

The header uses:

```python
struct.Struct("!BBIHHHI")
```

The `!` specifies network byte order (big-endian).

| Field | Bytes | Offset | Purpose |
|---|---:|---:|---|
| Version | 1 | 0 | Protocol version |
| Message Type | 1 | 1 | Packet type |
| Task ID | 4 | 2–5 | Unique task identifier |
| Worker ID | 2 | 6–7 | Assigned worker identifier |
| Attempt Number | 2 | 8–9 | Task assignment attempt |
| Payload Length | 2 | 10–11 | Payload size |
| Payload Checksum | 4 | 12–15 | CRC32 of the payload |

The maximum encoded packet size is 512 bytes,
including the header.

### Message Types

| Code | Message | Direction | Payload |
|---:|---|---|---|
| 1 | WORKER_JOIN | Worker to Server | Empty |
| 2 | HEARTBEAT | Worker to Server | Empty |
| 3 | TASK_DISPATCH | Server to Worker | Two signed 32-bit integers |
| 4 | TASK_RESULT | Worker to Server | One signed 64-bit integer |
| 5 | ACK_RESULT | Server to Worker | Empty |
| 6 | JOIN_ACCEPT | Server to Worker | Empty |

WORKER_JOIN uses zero identifiers.

JOIN_ACCEPT and HEARTBEAT use a positive Worker ID
with zero Task ID and Attempt Number.

Task-related messages require positive Task ID,
Worker ID, and Attempt Number values.

### Encoding and Validation

- Packet stores the message type, Task ID, Worker ID,
  attempt number, and payload values.
- encode_packet() serializes packets into bytes.
- decode_packet() reconstructs and validates packets.
- CRC32 detects payload corruption.
- Invalid packet sizes, versions, message types,
  checksums, and identifiers are rejected.
- CRC32 provides error detection, not encryption
  or authentication.
- Fragmentation and reassembly are not implemented.

### Protocol Tests

```bash
python -m unittest discover -s tests -p test_protocol.py -v
```

---

## Part 2: UDP Server and Worker Registration

The `src/server.py` module acts as the RJDAP Command Hub.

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
| --heartbeat-timeout | 6.0 | Worker failure timeout in seconds |
| --min-workers | 1 | Minimum workers before dispatch |
| --log-dir | Required | Output directory |
| --seed | Ignored | Baseline runner compatibility |

The server automatically stops approximately one second
after all tasks have been accepted. This allows late
duplicate results to receive acknowledgments.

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

Messages from unknown workers or mismatched addresses
are intended to be rejected and logged.

### Heartbeats and Failure Detection

Workers send heartbeat messages approximately every
two seconds.

If a worker remains silent for longer than the configured
heartbeat timeout, the server removes it from the registry
and returns its unfinished tasks to the pending queue.

### Task Dispatch and Timeouts

Each worker receives one active task at a time.

The server periodically checks for expired tasks
and available workers.

Timed-out tasks are returned to the pending queue.
The previous worker is marked as suspect until it
communicates with the server again.

### Result Handling

| Result Status | Server Action |
|---|---|
| accepted | Store result, send ACK_RESULT, dispatch next task |
| duplicate | Drop duplicate and resend ACK_RESULT |
| stale | Log result without acknowledging it |
| unknown | Log result without acknowledging it |

Invalid packets are ignored and recorded in the server log.

On Windows, the server handles ConnectionResetError
without terminating its receiving loop.

---

## Part 3: Worker Implementation

The `src/worker.py` module receives and executes tasks
assigned by the server using the RJDAP protocol over UDP.

### Main Functionality

- Registers using WORKER_JOIN.
- Receives its assigned Worker ID through JOIN_ACCEPT.
- Receives tasks through TASK_DISPATCH.
- Performs deterministic range-based hashing.
- Returns results through TASK_RESULT.
- Retransmits results that have not been acknowledged.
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

The `src/task_manager.py` module manages task generation,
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
- Assigned Worker ID.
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
adjusted according to network conditions.

#### Worker Crash Recovery

When the server detects a failed worker, it calls
requeue_worker() to recover that worker's unfinished tasks.

The recovered tasks become available for reassignment.

#### Attempt Tracking

The attempt number increases each time a task is assigned.

This prevents results from previous assignments from
overwriting the current assignment's result.

#### Duplicate Result Suppression

If a completed task receives another result, the Task
Manager classifies it as a duplicate.

Duplicate results do not overwrite accepted results
or increase the completed task count.

#### Result Validation

The complete() method returns one of four statuses:

| Status | Meaning |
|---|---|
| accepted | Valid result matching the current assignment |
| duplicate | Task has already been completed |
| stale | Result does not match an active assignment |
| unknown | Task ID does not exist |

#### Thread Safety

The Task Manager uses threading.RLock to protect shared
task states, queue operations, and statistics.

### Integration with the UDP Server

The server imports and initializes the Task Manager:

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

- Total tasks.
- Pending tasks.
- Running tasks.
- Completed tasks.
- Reassigned task count.
- Duplicate results dropped.
- Total completion time in milliseconds.

The reassigned_task_count currently measures task
requeue events rather than confirmed subsequent dispatches.

### Phase 2 Unit Testing

The original four unit tests were expanded to 13 tests
to verify additional reliability and error-handling cases.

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

Run the tests from the repository root:

```bash
python -m unittest discover -s tests -p test_task_manager.py -v
```

All 13 unit tests passed successfully.

### Simulated Failure Test Results

| Metric | Result |
|---|---:|
| Total tasks | 1000 |
| Completed tasks | 1000 |
| Pending tasks | 0 |
| Running tasks | 0 |
| Task requeue events | 2 |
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

The `src/eventlog.py` module records events in CSV files.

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
| REASSIGN | Task returned to pending queue |
| WORKER_DEAD | Worker failure detected |
| DROP_BAD_PACKET | Invalid packet discarded |
| DROP_UNKNOWN_WORKER | Unknown worker packet discarded |
| DROP_UNEXPECTED_TYPE | Unexpected message discarded |
| PKT_TX | Packet transmitted |
| PKT_RX | Packet received |

Worker logs also record task execution, execution duration,
result acknowledgments, and worker lifecycle events.

### Performance Metrics

The `src/analyze.py` module analyzes experiment logs.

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
The automated capture uses the Linux loopback interface.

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

The `tests/test_scenarios.py` module performs end-to-end
testing using a real UDP server and four worker processes.

The `tests/netsim.py` module simulates packet loss
and network delays, allowing reliability tests to run
on Windows and Linux.

### Integration Test Scenarios

| Scenario | Tasks | Test Condition | Result |
|---|---:|---|---|
| Baseline LAN | 300 | Normal communication | PASS |
| Worker crash | 150 | Worker terminated during execution | PASS |
| Worker declared dead | 300 | Heartbeat failure detection | PASS |
| Severe packet loss | 100 | 10% packet loss | PASS |
| Delayed ACKs | 60 | 150 ms server-outbound delay | PASS |

### Windows Network Simulator Fix

During worker-crash testing, a Windows UDP socket
ConnectionResetError could terminate the shared
network simulator receiving loop.

Exception handling was updated in both receiving
functions in `tests/netsim.py`.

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

### Worker Crash Test Results

| Metric | Worker Crash | Worker Declared Dead |
|---|---:|---:|
| Total tasks | 150 | 300 |
| Completed tasks | 150 | 300 |
| Pending tasks | 0 | 0 |
| Running tasks | 0 | 0 |
| Task requeue events | 2 | 3 |
| Completion rate | 100% | 100% |

### Run Integration Tests

```bash
python -m unittest discover -s tests -p test_scenarios.py -v
```

All five integration tests passed in the latest
reported regression run.

### Phase 2 Verified Testing Summary

| Test Category | Passed | Total |
|---|---:|---:|
| Task Manager unit tests | 13 | 13 |
| UDP integration tests | 5 | 5 |
| Verified tests | 18 | 18 |

These results apply to the Task Manager and UDP
integration test suites.

The integration tests use smaller workloads and
simulated network impairments. Full-scale 1,000-task
network impairment experiments are evaluated separately.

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

A previous full-suite run reported three failures,
including two worker-crash scenarios and one
wrong-address heartbeat logging assertion.

The two worker-crash scenarios have since been fixed
and successfully retested.

The remaining logging assertion and the complete
repository test suite require final verification.

---

## Project Structure

```text
CSE361-RJDAP-Networking-Project/
├── src/
│   ├── protocol.py
│   ├── server.py
│   ├── worker.py
│   ├── task_manager.py
│   ├── eventlog.py
│   └── analyze.py
├── scripts/
│   ├── run_baseline.py
│   ├── run_experiments.sh
│   ├── netem_apply.sh
│   ├── netem_clear.sh
│   └── plot.py
├── tests/
│   ├── netsim.py
│   ├── test_protocol.py
│   ├── test_server.py
│   ├── test_worker.py
│   ├── test_task_manager.py
│   ├── test_analyze.py
│   └── test_scenarios.py
├── requirements.txt
└── README.md
```

## Current Limitations

- UDP does not provide built-in reliable delivery.
- Task execution may occur more than once.
- Result accounting is performed at most once.
- Stale and unknown results are not acknowledged
  by the current server implementation.
- The default task timeout may require adjustment
  under high-delay network conditions.
- CRC32 provides corruption detection but not security.
- Fragmentation and reassembly are not implemented.
- Full-scale network impairment experiments and
  complete test-suite verification remain separate
  from the verified Task Manager and integration tests.

## Project Phases

### Phase 1: Working Prototype

- Project proposal.
- Mini-RFC draft.
- Binary protocol implementation.
- UDP server and worker communication.
- Task generation and execution.
- Automated baseline experiment.
- Logging and performance measurements.
- Demonstration video.

### Phase 2: Feature Completion and Testing

- Timeout-based task recovery.
- Worker crash recovery.
- Heartbeat-based failure detection.
- Duplicate result suppression.
- Stale result handling.
- Result retransmission.
- Expanded Task Manager unit testing.
- UDP integration reliability testing.
- Network impairment experiments.
- Performance evaluation and packet capture.
- Updated Mini-RFC documentation.
