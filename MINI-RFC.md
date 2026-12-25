# Mini-RFC: RJDAP — Reliable Job Dispatch & Aggregation Protocol (v1)

**Course:** CSE361 — Computer Networks Major Task (Fall 2026)  
**Project:** Project 2 — RJDAP (Distributed Fleet Defense)  
**Phase:** Phase 3 — Final Specification, Report & Presentation  
**Protocol Version:** `1` (`0x01`)  
**Transport:** UDP (default server port `9000`)  

---

## 1. Introduction

### 1.1 Purpose & Use Case
The **Reliable Job Dispatch & Aggregation Protocol (RJDAP)** is a compact, application-layer protocol over UDP that distributes stateless computational tasks from a central **Command Hub** (server) to a pool of **Worker** nodes (clients). Each task is a deterministic polynomial range-hash over `[start, end)` (representing a lightweight, isolated compute workload for a distributed fleet defense queue). RJDAP isolates the core transport challenges of distributed job clusters: dynamic worker registration, liveness tracking, compact binary framing, payload fragmentation, timeout-based reassignment, bounded retries, and **exactly-once result accounting** under packet loss, delay, and worker crashes.

### 1.2 Why a New Protocol Is Needed (Justification vs. Existing Protocols)
Existing general-purpose protocols do not cleanly fit a stateless, per-task UDP dispatch pool:
- **TCP / gRPC / HTTP:** Enforces a strict byte-stream ordering and per-connection state. A stalled or crashed worker causes head-of-line blocking and connection teardown overhead rather than allowing the dispatcher to immediately reassign an individual task to a healthy peer.
- **MQTT-SN:** Designed for lightweight publish/subscribe telemetry with broker topics and QoS 0/1/2. It does not natively express an exclusive, attempt-versioned pull/dispatch lease (`(task_id, worker_id, attempt)`), suspect-worker gating, or compute-aware reassignment.
- **TFTP:** Supports stop-and-wait UDP transfer of a single file, not concurrent multi-worker task scheduling with server-side duplicate suppression across distinct worker identities.

### 1.3 Originality & Distinct Mechanisms
RJDAP is implemented strictly using Python's standard `socket`, `struct`, `zlib`, and `threading` libraries (no external networking libraries). It introduces the following original design mechanisms beyond basic UDP request/reply:
1. **Attempt-Scoped Lease Identity with Four-Way Result Classification:** Every task packet carries a 3-tuple `(Task_ID, Worker_ID, Attempt_Num)`. The server classifies each arriving `TASK_RESULT` into `accepted`, `duplicate`, `stale`, or `unknown`, acknowledging `accepted`, `duplicate`, **and** `stale` results to terminate unnecessary worker retries without ever double-counting a result.
2. **Suspect-Worker Gating:** When a worker's task times out, the server marks the worker `suspect = True` and suppresses new dispatches to it until it proves liveness again (via `HEARTBEAT` or `TASK_RESULT`), preventing a silently dead or partitioned worker from absorbing queued work before its heartbeat timeout expires.
3. **Compute-Separated Adaptive Timeout Estimator (`src/rto.py`):** Extends RFC 6298 Jacobson/Karels RTO estimation by subtracting measured worker compute time $C$ from elapsed dispatch-to-result time, smoothing network RTT ($SRTT$, $RTTVAR$) and compute time ($C_{\text{est}}$) independently.
4. **Attempt-Bound Fragment Framing (`TASK_FRAGMENT`, type 7):** Supports payloads larger than a single 512-byte datagram by scoping fragment reassembly to `(sender, Task_ID, Worker_ID, Attempt_Num)` so retries on a new attempt never collide with stale fragments.

### 1.4 Assumptions & Operational Constraints

| Parameter | Constraint / Value |
|---|---|
| Transport | UDP only (no TCP data or control channel) |
| Maximum Datagram Size | `<= 512` bytes total (16-byte header + `<= 496` bytes payload) |
| Maximum Fragment Data | `492` bytes per `TASK_FRAGMENT` (`496 - 4` bytes fragment header) |
| Minimum Worker Pool | `4` concurrent workers (`--min-workers 4`) |
| Task Queue Volume | `1,000` continuous tasks by default (`chunk_size = 100`) |
| Default Dispatch Timeout | `200 ms` (`--timeout-ms 200`) |
| Worker Heartbeat Interval | `400 ms` (`0.4 s` in `src/worker.py`) |
| Server Heartbeat Timeout | `1.5 s` (`HEARTBEAT_TIMEOUT_S` in `src/server.py`) |
| Server Shutdown Linger | `1.0 s` after all tasks complete (`LINGER_S`) |
| Security Scope | CRC32 detects accidental corruption only; no encryption or authentication |

---

## 2. Protocol Architecture

### 2.1 Entities
- **Command Hub (`src/server.py` + `src/task_manager.py`):** Single authoritative UDP server. Owns worker registration and ID assignment, heartbeat liveness monitoring, the FIFO pending task queue, deadline sweeping, duplicate suppression, and result accounting. Uses a single event-driven `recvfrom()` loop whose socket timeout is dynamically set to the nearest pending task, heartbeat, or linger deadline (no polling thread).
- **Worker Node (`src/worker.py`):** Stateless compute client. Registers via `WORKER_JOIN`, runs a background daemon thread emitting `HEARTBEAT` every `0.4 s`, receives one task at a time, computes the deterministic range hash, and retransmits `TASK_RESULT` with exponential backoff until acknowledged (or until `max_result_retries` is reached).

### 2.2 Normal Session Sequence Flow

```text
Worker (1..4)                         Command Hub (Server :9000)
     |                                           |
     |------------- WORKER_JOIN ---------------->|  (task=0, worker=0, att=0)
     |<------------ JOIN_ACCEPT -----------------|  (assigns unique worker_id)
     |------------- HEARTBEAT ------------------>|  (every 0.4 s on bg thread)
     |                                           |  [waits until 4 workers join]
     |<------------ TASK_DISPATCH ---------------|  (task_id, worker_id, att=1, [start, end))
     |                                           |
     |   execute_task(start, end)                |
     |                                           |
     |------------- TASK_RESULT ---------------->|  (task_id, worker_id, att=1, hash)
     |<------------ ACK_RESULT ------------------|  (stops worker retries)
```

### 2.3 Finite-State Machines (FSM)

#### Server-Side Task Lifecycle & Duplicate Suppression FSM
```text
                         +-------------+
                         |   PENDING   | (in FIFO queue)
                         +------+------+
                                | assign(worker_id) [attempt += 1, set deadline]
                                v
      requeue_expired()   +-------------+
      or requeue_worker() |   RUNNING   |
      +------------------ | (owner, att)|
      | [attempt kept;    +------+------+
      |  next assign ++]         |
      |                          | complete(tid, wid, att, res)
      |                          |   - matching owner & att -> 'accepted' (store res, ACK)
      |                          |   - mismatch owner/att   -> 'stale'    (ignore, ACK)
      v                          v
  (back to PENDING)       +-------------+
                          |  COMPLETED  |
                          +------+------+
                                 |
                                 +--> any later complete() -> 'duplicate'
                                      (increment duplicate_results_dropped, ACK, no overwrite)
```

#### Server-Side Worker Liveness FSM
```text
  [UNREGISTERED] -- WORKER_JOIN --> [ACTIVE (suspect=False)]
                                       |                ^
               task timeout            |                | HEARTBEAT or
               (requeue_expired)       v                | TASK_RESULT
                                [SUSPECT (no new work)]-+
                                       |
               silence > 1.5 s         | (from ACTIVE or SUSPECT)
                                       v
                                [DEAD / REMOVED] (requeue all RUNNING tasks)
```

---

## 3. Message Formats

### 3.1 Common 16-Byte Binary Header
Every RJDAP datagram begins with a fixed **16-byte header** in network byte order (big-endian), encoded with Python's `struct.Struct("!BBIHHHI")` (`src/protocol.py`):

| Byte Offset | Field | Size (bits) | Size (bytes) | Struct | Description |
|---:|---|---:|---:|:---:|---|
| `0` | `Version` | 8 | 1 | `B` | Protocol version (must be `1`) |
| `1` | `Message_Type` | 8 | 1 | `B` | Packet type code (`1`–`7`) |
| `2..5` | `Task_ID` | 32 | 4 | `I` | Unique task identifier (`0` for non-task messages) |
| `6..7` | `Worker_ID` | 16 | 2 | `H` | Assigned worker ID (`0` only in `WORKER_JOIN`) |
| `8..9` | `Attempt_Num` | 16 | 2 | `H` | 1-based dispatch attempt counter (`0` for non-task) |
| `10..11` | `Payload_Length` | 16 | 2 | `H` | Byte length of payload following the header (`0`–`496`) |
| `12..15` | `Payload_Checksum` | 32 | 4 | `I` | `zlib.crc32(payload)` (`0x00000000` for empty payload) |

The 512-byte datagram limit allows at most `496` payload bytes. Any packet shorter than 16 bytes, longer than 512 bytes, with an unsupported version, mismatched `Payload_Length`, trailing bytes, invalid CRC32, or invalid ID tuple is immediately rejected and logged as `DROP_BAD_PACKET`.

### 3.2 Message Types, Payloads & ID Validation Rules

| Code | Name | Direction | Payload Struct | Payload Bytes | Total Bytes | Required IDs |
|---:|---|---|:---:|---:|---:|---|
| `1` | `WORKER_JOIN` | Worker -> Server | `!` | 0 | 16 | `task=0, worker=0, att=0` |
| `2` | `HEARTBEAT` | Worker -> Server | `!` | 0 | 16 | `task=0, worker>0, att=0` |
| `3` | `TASK_DISPATCH` | Server -> Worker | `!ii` | 8 | 24 | `task>0, worker>0, att>0` |
| `4` | `TASK_RESULT` | Worker -> Server | `!q` | 8 | 24 | `task>0, worker>0, att>0` |
| `5` | `ACK_RESULT` | Server -> Worker | `!` | 0 | 16 | `task>0, worker>0, att>0` |
| `6` | `JOIN_ACCEPT` | Server -> Worker | `!` | 0 | 16 | `task=0, worker>0, att=0` |
| `7` | `TASK_FRAGMENT` | Server -> Worker | `!HH` + data | 5..496 | 21..512 | `task>0, worker>0, att>0` |

- `TASK_DISPATCH` carries two signed 32-bit integers `(start, end)`.
- `TASK_RESULT` carries one signed 64-bit integer `result` computed as `result = (result * 31 + n) % 1000000007` over `range(start, end)`.

### 3.3 Sample Encoded Packet
`TASK_DISPATCH` for `task_id=1`, `worker_id=4`, `attempt=1`, payload `8` bytes (`struct.pack("!BBIHHHI", 1, 3, 1, 4, 1, 8, 0x9c2f4466)`):
```text
Header (16 B): 01 03 00000001 0004 0001 0008 9c2f4466
               ^  ^  ^        ^    ^    ^    ^
               v1 T3 task=1   w=4  a=1  len8 crc32
```

### 3.4 Payload Fragmentation (`TASK_FRAGMENT`, Type 7)
A regular `TASK_DISPATCH` (type `3`) carries the two signed 32-bit range endpoints. An explicit byte payload uses `TASK_FRAGMENT` (type `7`). Each fragment payload begins with a 4-byte fragment header (`struct.Struct("!HH")`):
- `frag_index` (16-bit unsigned, `1..frag_count`)
- `frag_count` (16-bit unsigned, `1..65535`)
- `chunk` (`1..492` bytes of task data)

The header `Payload_Checksum` (CRC32) covers both the fragment header and the task data. The receiver validates each packet before grouping fragments by `(sender, Task_ID, Worker_ID, Attempt_Num)`:
- Each group requires a single consistent `frag_count`.
- Identical duplicates are ignored; conflicting bytes for the same `frag_index` or conflicting `frag_count` invalidate and discard the group.
- Once all `frag_count` fragments arrive, the worker concatenates chunks in numerical order, decodes, and executes the task.
- Any retry uses a new `Attempt_Num` and forms a distinct group.

---

## 4. Communication Procedures

### 4.1 Session Start & Worker Registration
1. A worker creates a UDP socket (receive timeout `0.1 s`) and sends `WORKER_JOIN` with `(0, 0, 0)`. If no `JOIN_ACCEPT` arrives, the worker retries every `0.5 s`.
2. On receiving `WORKER_JOIN`, the server checks `addr_to_id[addr]`:
   - **New address:** assigns `next_id`, stores `{addr, last_seen, current=None, suspect=False}`, logs `WORKER_JOIN`, and returns `JOIN_ACCEPT(worker_id)`.
   - **Known address (retransmitted join):** refreshes `last_seen`, logs `JOIN_RETRANSMIT`, and returns the same `worker_id` (idempotent).
3. The server holds dispatch until `len(workers) >= min_workers` (4 for standard experiments), then dispatches one task to each idle worker.
4. Once `JOIN_ACCEPT` is received from the configured server address (packets from other addresses are ignored), the worker starts its `HEARTBEAT` thread (`0.4 s` interval).

### 4.2 Normal Task Exchange
1. `try_dispatch(wid)` skips workers that already hold a task (`current is not None`) or are marked `suspect`. Otherwise it calls `manager.assign(wid)` (which increments `attempt` and sets `deadline = now + timeout_s`) and sends `TASK_DISPATCH`.
2. The worker executes `execute_task(start, end)`, records `EXEC_DURATION_MS` and `EXEC`, caches the result (so duplicate `TASK_DISPATCH` for the same `(task_id, attempt)` is not re-executed), and sends `TASK_RESULT`.
3. The server verifies `(worker_id, source_addr)` via `known_worker()` (refreshing `last_seen` and clearing `suspect`), calls `manager.complete()`, logs `RESULT_ACCEPTED`, clears `w["current"]`, replies with `ACK_RESULT`, and immediately dispatches the next pending task.
4. On receiving `ACK_RESULT`, the worker clears its pending retransmission state.

### 4.3 Error Recovery Procedures
- **Lost `TASK_DISPATCH` or `TASK_RESULT` (Server Timeout):** When `now >= task.deadline`, `sweep()` calls `manager.requeue_expired()`. The task returns to `PENDING` (with `previous_worker_id` saved), the previous worker's `current` is cleared and `suspect` is set to `True`, and the server logs `REASSIGN (timeout)`. When `assign()` later gives the task to a *different* worker, `reassigned_task_count` is incremented.
- **Worker Crash (`SIGKILL`):** When `now - last_seen > 1.5 s`, `sweep()` removes the worker from `workers` and `addr_to_id`, logs `WORKER_DEAD`, and calls `manager.requeue_worker(wid)` to immediately return its in-flight task(s) to `PENDING` (logging `REASSIGN (worker_dead)`).
- **Lost `ACK_RESULT` (Duplicate Result):** The worker retransmits `TASK_RESULT`. Because the task is already `COMPLETED`, `manager.complete()` returns `'duplicate'`, increments `duplicate_results_dropped`, does **not** overwrite the result, and the server replies with `ACK_RESULT` so the worker stops retrying.
- **Delayed / Reassigned Result (Stale Result):** If a slow worker returns a result after its task was requeued or reassigned to a newer attempt/worker, `manager.complete()` returns `'stale'`. The server logs `RESULT_STALE` and still sends `ACK_RESULT` to stop infinite retransmissions.
- **Corrupt / Spoofed Packets:** Rejected by `decode_packet()` (`DROP_BAD_PACKET`) or `known_worker()` (`DROP_UNKNOWN_WORKER`). On the worker, corrupt packets are ignored without crashing.
- **Zero-Deadline Non-Blocking Read:** When `next_deadline_timeout()` returns `0.0`, `sock.settimeout(0.0)` places the socket in non-blocking mode; the server catches `(socket.timeout, BlockingIOError)` and runs `sweep()`.

### 4.4 Shutdown
When all tasks transition to `COMPLETED`, the server logs `RUN_END`, prints final stats, and lingers for `LINGER_S = 1.0 s` so any final `ACK_RESULT` retransmissions can be served before closing its socket and log file. The experiment runner then terminates the worker processes and stops `tcpdump`.

---

## 5. Reliability & Performance Features

### 5.1 Worker Retransmission & Exponential Backoff
In `src/worker.py`, unacknowledged `TASK_RESULT` packets are retransmitted using bounded exponential backoff:
- Initial retry interval: `retry_interval = 0.5 s` (`500 ms`)
- Backoff rule: doubles after each retry, capped at `max_retry_interval = 4.0 s`
- Maximum retries: `max_result_retries = 8` (at most `9` sends per task attempt, preventing infinite retransmission storms)

### 5.2 Timeout Selection
- **Active Server Configuration:** `src/server.py` currently uses a static per-task dispatch timeout configured via `--timeout-ms` (default **`200 ms`**), paired with `HEARTBEAT_TIMEOUT_S = 1.5 s` and worker `heartbeat_interval = 0.4 s` (allowing up to 3 consecutive dropped heartbeats before a worker is declared dead).
- **Adaptive Dispatch Timeout (`src/rto.py`):** Implemented and unit-tested (`tests/test_rto.py`) as an RFC 6298-style estimator ready for integration into `TaskManager`. All durations are in milliseconds, starting from a `200 ms` base. For each accepted first-attempt result (`attempt == 1`), let $C$ be worker compute time and $R = \text{elapsed} - C \ge 0$. On the first observation:
  - $SRTT = R$, $RTTVAR = R / 2$, $C_{\text{est}} = C$
  
  For subsequent first-attempt observations (retries do not update the estimator):
  1. $RTTVAR = \frac{3}{4} \cdot RTTVAR + \frac{1}{4} \cdot |SRTT_{\text{old}} - R|$
  2. $SRTT = \frac{7}{8} \cdot SRTT_{\text{old}} + \frac{1}{8} \cdot R$
  3. $C_{\text{est}} = \frac{7}{8} \cdot C_{\text{est}} + \frac{1}{8} \cdot C$
  
  The base timeout is clamped to `[100, 2000]` ms:
  $$\text{base} = \text{clamp}(SRTT + 4 \cdot RTTVAR + C_{\text{est}},\ 100,\ 2000)$$
  and the deadline offset applies exponential backoff per attempt:
  $$\text{timeout}(\text{attempt}) = \text{base} \times 2^{\text{attempt} - 1}$$

### 5.3 Duplicate Suppression Table

| `manager.complete()` Return | Condition | Result Stored? | Counter Incremented | `ACK_RESULT` Sent? | Next Task Dispatched? |
|---|---|---:|---|---:|---:|
| `accepted` | `RUNNING` and matching `worker_id` & `attempt` | Yes | `tasks_completed` | Yes | Yes |
| `duplicate` | Already `COMPLETED` | No | `duplicate_results_dropped` | Yes | No |
| `stale` | `PENDING`, wrong `worker_id`, or older `attempt` | No | None (logged) | Yes | No |
| `unknown` | `task_id` not in `tasks` | No | None (logged) | No | No |

---

## 6. Experimental Evaluation Plan

### 6.1 Test Topology & Baselines
All experiments run a single RJDAP Command Hub (`src/server.py`, UDP port `9000`) and four concurrent worker processes (`src/worker.py`) executing a continuous queue of **1,000 deterministic range-hashing tasks** (`--tasks 1000`, `--min-workers 4`). Each run uses a deterministic seed (`seed = 42 + run_index`). The **Baseline (LAN)** scenario runs on loopback (`127.0.0.1`) with no artificial impairments.

### 6.2 Metrics & Measurement Methodology
Both the server and every worker write structured, flushed CSV event logs (`server_events.csv`, `worker_<id>_events.csv`) via `src/eventlog.py`, recording every transmitted/received packet (`PKT_TX`, `PKT_RX`) alongside lifecycle events (`DISPATCH`, `REASSIGN`, `RESULT_ACCEPTED`, `RESULT_DUP_DROPPED`, `RESULT_STALE`, `WORKER_DEAD`, `EXEC`, `EXEC_DURATION_MS`).

`src/analyze.py` computes the four mandatory RJDAP metrics plus safety checks per run:

| Metric | Definition | Source |
|---|---|---|
| `total_completion_time` | Wall-clock time from first `DISPATCH` to final `RESULT_ACCEPTED` (seconds) | `server_events.csv` |
| `reassigned_task_count` | Number of tasks reassigned to another worker after timeout or worker death (`REASSIGN`) | `server_events.csv` |
| `duplicate_results_dropped` | Count of retransmitted `TASK_RESULT` packets ignored without double-counting (`RESULT_DUP_DROPPED`) | `server_events.csv` |
| `worker_idle_time_ms` | Per-worker waiting time: `(total_completion_time - sum(EXEC_DURATION_MS)) * 1000` | `worker_*_events.csv` |

Each scenario is repeated **5 times** (`run1`..`run5`). `scripts/aggregate.py` writes `results/runs.csv` and `results/stats.csv` (min / median / max) and verifies acceptance checks. Packet captures (`capture.pcap`) are recorded via `tcpdump` for runs 1 and 2 of every scenario. `scripts/plot.py` generates PNG charts under `results/plots/`.

### 6.3 Test Scenarios & Acceptance Criteria

| Scenario | Impairment / Fault | Acceptance Criteria |
|---|---|---|
| `baseline` | None (loopback LAN) | 1,000/1,000 tasks complete; 0 duplicate executions; 0 reassignments. |
| `crash` | Hard `SIGKILL` of 1 worker mid-run (`--crash-after 1.0`) | Server detects timeout, reassigns pending task(s) to remaining 3 workers; 1,000/1,000 complete. |
| `loss10` | `tc netem loss 10%` on `lo` | Duplicate suppression triggers (`duplicate_results_dropped > 0`); 0 tasks counted more than once; 1,000/1,000 complete. |
| `delay150` | `tc netem delay 150ms` on server-outbound traffic (`sport 9000`) | Workers handle delayed ACKs without crashing or unbounded retransmissions (`max_result_sends_per_task <= 10`); 1,000/1,000 complete. |

### 6.4 Network Impairment Commands & Automation Scripts

**Linux / Docker / WSL2 (`tc` + `netem`):**
```bash
# Apply 10% symmetric packet loss (scripts/netem_apply.sh loss10 lo 9000)
sudo tc qdisc del dev lo root 2>/dev/null || true
sudo tc qdisc add dev lo root netem loss 10%

# Apply 150 ms server-outbound delay only (scripts/netem_apply.sh delay150 lo 9000)
sudo tc qdisc del dev lo root 2>/dev/null || true
sudo tc qdisc add dev lo root handle 1: prio
sudo tc qdisc add dev lo parent 1:3 handle 30: netem delay 150ms
sudo tc filter add dev lo protocol ip parent 1:0 prio 3 u32 \
    match ip sport 9000 0xffff flowid 1:3

# Remove all impairments (scripts/netem_clear.sh lo)
sudo tc qdisc del dev lo root
```

**Windows Alternative:** **Clumsy** (`https://jagt.github.io/clumsy/`) with `udp and (udp.DstPort == 9000 or udp.SrcPort == 9000)` for loss or `outbound and udp.SrcPort == 9000` for server-outbound delay, plus **Wireshark** (`udp.port == 9000`). Cross-platform unit integration tests also use `tests/netsim.py`.

**Automated Execution:**
```bash
# Single Appendix B test (timestamp + seed output dir, optional netem + pcap)
sudo bash ./run_experiment.sh loss10 43 9000

# Full 4-scenario x 5-run benchmark suite (20 runs + CSV aggregation + plots)
sudo bash scripts/run_experiments.sh 5 9000 42
```

### 6.5 Experimental Verification Summary (20/20 Runs Passing)

| Scenario | Pass | Completion Time (min / med / max) | Reassigned (med) | Dups Dropped (med) | Max Sends / Task |
|---|---:|---|---:|---:|---:|
| `baseline` | 5/5 | 0.177 / **0.186** / 0.188 s | 0 | 0 | 1 |
| `crash` | 5/5 | 4.689 / **10.782** / 11.958 s | 1 | 0 | 1–2 |
| `loss10` | 5/5 | 21.612 / **25.525** / 31.302 s | 264 | 117 | 6–10 |
| `delay150` | 5/5 | 41.275 / **41.358** / 41.838 s | 8 | 0 | 2–3 |

---

## 7. Example Use Case Walkthrough

The trace below is taken from a live 10% packet-loss experiment (`loss10/run1`, 4 workers, UDP port `9000`). It illustrates normal registration, task dispatch, a dropped `ACK_RESULT`, worker retransmission, and server-side duplicate suppression.

### 7.1 End-to-End Session Trace (Server Event Log)

```text
Rel. Time (s) | Event              | Task | Worker | Att | Details
--------------+--------------------+------+--------+-----+---------------------------------
+0.000000     | PKT_RX             | 0    | 0      | 0   | type=WORKER_JOIN len=16 frag=1/1
+0.000625     | WORKER_JOIN        | -    | 1      | -   | 127.0.0.1:49918
+0.001368     | PKT_TX             | 0    | 1      | 0   | type=JOIN_ACCEPT len=16 frag=1/1
...           | (Workers 2, 3, 4 join and receive IDs 2, 3, 4)
+0.015037     | DISPATCH           | 1    | 4      | 1   | First task dispatched once 4 workers ready
+0.015449     | PKT_TX             | 1    | 4      | 1   | type=TASK_DISPATCH len=24 frag=1/1
+0.018056     | PKT_RX             | 1    | 4      | 1   | type=TASK_RESULT len=24 frag=1/1
+0.018369     | RESULT_ACCEPTED    | 1    | 4      | 1   | Exactly-once result recorded
+0.018675     | PKT_TX             | 1    | 4      | 1   | type=ACK_RESULT len=16 frag=1/1
...
+0.026684     | DISPATCH           | 9    | 1      | 1   | Dispatched to Worker 1
+0.026953     | PKT_TX             | 9    | 1      | 1   | type=TASK_DISPATCH len=24 frag=1/1
+0.029368     | PKT_RX             | 9    | 1      | 1   | type=TASK_RESULT len=24 frag=1/1
+0.029655     | RESULT_ACCEPTED    | 9    | 1      | 1   | Task 9 completed; ACK sent (dropped by netem)
+0.030029     | PKT_TX             | 9    | 1      | 1   | type=ACK_RESULT len=16 frag=1/1  [LOST]
+0.534714     | PKT_RX             | 9    | 1      | 1   | type=TASK_RESULT len=24 frag=1/1 [RETX]
+0.537141     | RESULT_DUP_DROPPED | 9    | 1      | 1   | Duplicate ignored; not double-counted
+0.538429     | PKT_TX             | 9    | 1      | 1   | type=ACK_RESULT len=16 frag=1/1  [RE-ACK]
```

### 7.2 Decoded PCAP Excerpt (Appendix — `capture.pcap`)

Decoded using `!BBIHHHI` (`Version`, `MsgType`, `TaskID`, `WorkerID`, `Attempt`, `PayloadLen`, `CRC32`):

```text
Frame  Rel.Time    Src->Dst      Len  MsgType        Task  Worker  Att  16-Byte Header (hex)
#1     +0.000000s  49918->9000   16   WORKER_JOIN       0       0    0  01010000000000000000000000000000
#2     +0.001490s  9000->49918   16   JOIN_ACCEPT       0       1    0  01060000000000010000000000000000
#9     +0.015593s  9000->48874   24   TASK_DISPATCH     1       4    1  0103000000010004000100089c2f4466
#11    +0.017173s  48874->9000   24   TASK_RESULT       1       4    1  0104000000010004000100085b64bfb4
#15    +0.018810s  9000->48874   16   ACK_RESULT        1       4    1  01050000000100040001000000000000
...
#27    +0.027088s  9000->49918   24   TASK_DISPATCH     9       1    1  010300000009000100010008222c821c
#29    +0.028331s  49918->9000   24   TASK_RESULT       9       1    1  010400000009000100010008d1d51912
#83    +0.534769s  49918->9000   24   TASK_RESULT       9       1    1  010400000009000100010008d1d51912
#85    +0.538551s  9000->49918   16   ACK_RESULT        9       1    1  01050000000900010001000000000000
```

### 7.3 Walkthrough Explanation
1. **Registration (Frames #1–#2):** Worker 1 sends a 16-byte `WORKER_JOIN` (`0x01`, `worker=0`); the server assigns `worker=1` in `JOIN_ACCEPT` (`0x06`).
2. **Normal Completion (Frames #9, #11, #15):** Once all four workers register, the server dispatches Task 1 (24 bytes) to Worker 4, receives `TASK_RESULT` (24 bytes), records it once, and replies with `ACK_RESULT` (16 bytes).
3. **Lost ACK & Duplicate Suppression (Frames #27, #29, #83, #85):** Worker 1 completes Task 9 at `+0.028s`; the server accepts it and emits `ACK_RESULT`, which is dropped by `netem`. After its retry timer expires (`+0.535s`, ~506 ms later), Worker 1 retransmits the identical `TASK_RESULT` (`CRC32 = 0xd1d51912`). The server sees Task 9 is already `COMPLETED`, logs `RESULT_DUP_DROPPED` without double-counting, and re-sends `ACK_RESULT` (Frame #85).

---

## 8. Limitations & Future Work

1. **At-Least-Once Execution vs. Exactly-Once Accounting:** Because UDP is unreliable, a lost `ACK_RESULT` or premature dispatch timeout can cause a task to be executed by more than one worker (median 107 duplicate executions under `loss10`, 8 under `delay150`). RJDAP guarantees **exactly-once result accounting** at the Command Hub (0 tasks counted more than once across all 20 runs), which is safe for deterministic, stateless compute tasks, but non-idempotent side-effecting workloads would require distributed transaction coordination.
2. **Stop-and-Wait Concurrency per Worker:** Each worker processes one `TASK_DISPATCH` at a time and waits for `ACK_RESULT` before receiving the next task. Under 150 ms server-outbound delay (`delay150`), each task requires at least one 150 ms outbound `TASK_DISPATCH` plus 150 ms outbound `ACK_RESULT`, inflating median completion time from `0.186 s` (baseline) to `41.358 s` (and mean worker idle time to `41.35 s`). Introducing a per-worker pipelining window (e.g., 4–8 in-flight tasks per worker) or piggybacking the next `TASK_DISPATCH` onto `ACK_RESULT` would cut round-trip stalls substantially.
3. **Adaptive Timeout & Wire-Level Compute Reporting:** `AdaptiveTimeout` (`src/rto.py`) is integrated into `TaskManager` and `src/server.py` via the opt-in `--adaptive-rto` flag (static `--timeout-ms 200` remains the default for reproducible benchmark runs). However, because v1 `TASK_RESULT` carries only the 8-byte signed result (`!q`), the server currently observes total dispatch-to-result turnaround (`compute_ms = 0.0`). Extending `TASK_RESULT` in v2 to include a 32-bit worker-measured compute duration (`!qI`) would let the server separate network RTT from compute time on live traffic.
4. **Fragmentation Lifecycle & Expiry:** `TASK_FRAGMENT` framing (`src/protocol.py`, with configurable `chunk_size`), server-side fragmented dispatch (`src/server.py` via the opt-in `--fragment-size` flag; `0` = plain `TASK_DISPATCH` by default), and worker-side reassembly (`src/worker.py`) are implemented and tested. Adding a per-attempt worker-side fragment reassembly expiry timer (to bound worker memory if a fragment is permanently lost) is left for v2.
5. **Security & Single Point of Failure:** CRC32 detects accidental bit errors only and provides no confidentiality, authentication, or replay protection against malicious peers. Production deployments should wrap RJDAP in DTLS or add HMAC-SHA256 authentication. Finally, the central Command Hub is a single point of failure; replicating task state via Raft or a standby hub would eliminate this bottleneck.

## 9. References
- J. Postel, *User Datagram Protocol*, RFC 768, IETF, August 1980.
- V. Paxson, M. Allman, J. Chu, M. Sargent, *Computing TCP's Retransmission Timer*, RFC 6298, IETF, June 2011.
- Linux Traffic Control `tc-netem(8)` manual page (`iproute2`), https://man7.org/linux/man-pages/man8/tc-netem.8.html.
- Python 3 Standard Library Documentation (`socket`, `struct`, `zlib`, `threading`), https://docs.python.org/3/library/.
- Wireshark / `tcpdump` Packet Capture Documentation, https://www.tcpdump.org/.
