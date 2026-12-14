# Mini-RFC | Phase 2 Part 5 (Sections 6 & 7)

## 6. Experimental Evaluation Plan

### 6.1 Test Topology & Baselines
All experiments run a single RJDAP Command Hub (`src/server.py`, UDP port `9000`) and four concurrent worker processes (`src/worker.py`) executing a continuous queue of **1,000 deterministic range-hashing tasks** (`--tasks 1000`, `--min-workers 4`). Each run uses a deterministic seed (`seed = 42 + run_index`) so task generation and results are reproducible across machines.

The **Baseline (LAN)** scenario runs on loopback (`127.0.0.1`) with no artificial impairments and establishes the reference completion time, idle time, and zero-reassignment/zero-duplicate behavior.

### 6.2 Metrics & Measurement Methodology
Both the server and every worker write structured, flushed CSV event logs (`server_events.csv`, `worker_<id>_events.csv`) via `src/eventlog.py`, recording every transmitted/received packet (`PKT_TX`, `PKT_RX` with Unix timestamp, message type, byte length, task ID, worker ID, attempt, and fragment index) alongside lifecycle events (`DISPATCH`, `REASSIGN`, `RESULT_ACCEPTED`, `RESULT_DUP_DROPPED`, `RESULT_STALE`, `WORKER_DEAD`, `EXEC`, `EXEC_DURATION_MS`).

`src/analyze.py` computes the four mandatory RJDAP metrics plus safety checks per run:

| Metric | Definition | Source |
|---|---|---|
| `total_completion_time` | Wall-clock time from first `DISPATCH` to final `RESULT_ACCEPTED` (seconds) | `server_events.csv` |
| `reassigned_task_count` | Number of tasks reassigned to another worker after timeout or worker death (`REASSIGN`) | `server_events.csv` |
| `duplicate_results_dropped` | Count of retransmitted `TASK_RESULT` packets ignored without double-counting (`RESULT_DUP_DROPPED`) | `server_events.csv` |
| `worker_idle_time_ms` | Per-worker waiting time: `(total_completion_time - sum(EXEC_DURATION_MS)) * 1000` | `worker_*_events.csv` |

Each scenario is repeated **5 times** (`run1`..`run5`). `scripts/aggregate.py` aggregates all runs into `results/runs.csv` and `results/stats.csv`, reporting **min / median / max** per metric and verifying scenario acceptance criteria. Packet captures (`capture.pcap`) are recorded via `tcpdump` for at least runs 1 and 2 of every scenario. `scripts/plot.py` generates reproducible PNG plots under `results/plots/`.

### 6.3 Test Scenarios & Acceptance Criteria

| Scenario | Impairment / Fault | Acceptance Criteria |
|---|---|---|
| `baseline` | None (loopback LAN) | 1,000/1,000 tasks complete; 0 duplicate executions; 0 reassignments. |
| `crash` | Hard `SIGKILL` of 1 worker mid-run (`--crash-after 1.0`) | Server detects timeout, reassigns pending task(s) to remaining 3 workers; 1,000/1,000 tasks complete. |
| `loss10` | `tc netem loss 10%` on `lo` | Duplicate suppression triggers (`duplicate_results_dropped > 0`); 0 tasks counted more than once; 1,000/1,000 complete. |
| `delay150` | `tc netem delay 150ms` on server-outbound traffic (`sport 9000`) | Workers handle delayed ACKs without crashing or unbounded retransmissions (`max_result_sends_per_task <= 10`); 1,000/1,000 complete. |

### 6.4 Network Impairment Commands & Automation Scripts

**Linux / WSL2 (`tc` + `netem`):**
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

**Windows Alternative:**
- **Clumsy** (`https://jagt.github.io/clumsy/`) with filter `udp and (udp.DstPort == 9000 or udp.SrcPort == 9000)` for loss, or `outbound and udp.SrcPort == 9000` for server-outbound delay, plus **Wireshark** (`udp.port == 9000`) for packet capture.
- Automated cross-platform integration tests also use `tests/netsim.py` (a user-space UDP proxy simulating loss and delay on both Windows and Linux).

**Automated Execution:**
```bash
# Run all 4 scenarios x 5 runs (pcaps on runs 1-2), aggregate stats, and generate plots
sudo bash scripts/run_experiments.sh 5 9000 42
```

---

## 7. Example Use Case Walkthrough

The trace below is taken from a live 10% packet-loss experiment (`results/loss10/run1/server_events.csv` and `results/loss10/run1/capture.pcap`, 4 workers, UDP port `9000`). It illustrates normal registration, task dispatch, a dropped `ACK_RESULT`, worker retransmission, and server-side duplicate suppression.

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

### 7.2 Decoded PCAP Excerpt (Appendix — `results/loss10/run1/capture.pcap`)

Extracted with `tshark` / binary header decode (`!BBIHHHI`: Version, MsgType, TaskID, WorkerID, Attempt, PayloadLen, CRC32):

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
2. **Normal Completion (Frames #9, #11, #15):** Once all four workers register, the server dispatches Task 1 (24 bytes: 16-byte header + two 32-bit range endpoints) to Worker 4, receives `TASK_RESULT` (24 bytes: header + 64-bit hash), records it once, and replies with `ACK_RESULT` (16 bytes).
3. **Lost ACK & Duplicate Suppression (Frames #27, #29, #83, #85):** Worker 1 completes Task 9 at `+0.028s`, and the server accepts it and emits `ACK_RESULT`, which is dropped by `netem`. After its retry timer expires (`+0.535s`, ~506 ms later), Worker 1 retransmits the identical `TASK_RESULT` (`CRC32 = 0xd1d51912`). The server recognizes Task 9 is already `COMPLETED`, logs `RESULT_DUP_DROPPED` without incrementing completion count, and re-sends `ACK_RESULT` (Frame #85), ending retransmission cleanly.
