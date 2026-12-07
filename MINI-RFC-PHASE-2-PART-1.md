# Mini-RFC | Phase 2 protocol amendments

## 3. Binary message format

The version-1 header is 16 bytes. It carries Version (1 byte), Message Type
(1 byte), Task ID (4 bytes), Worker ID (2 bytes), Attempt (2 bytes), Payload
Length (2 bytes), and Payload CRC32 (4 bytes) in network byte order.
Payload Length counts the bytes after the header. The 512-byte datagram
limit allows at most 496 payload bytes.

A regular TASK_DISPATCH (type 3) carries the two signed 32-bit range
endpoints. An explicit byte payload uses TASK_FRAGMENT (type 7). Each
fragment payload begins with a 16-bit unsigned fragment number and a
16-bit unsigned fragment count, both in network byte order, followed by
1 to 492 bytes of task data. Fragment numbers start at 1 and cannot
exceed the count. The CRC32 covers the metadata and task data.

The receiver validates packets before grouping fragments by sender,
Task ID, Worker ID, and Attempt. Each group uses a single fragment count.
Identical duplicates can be ignored. Conflicting bytes for the same number
or conflicting counts invalidate the group. The worker concatenates the
chunks in numerical order once every fragment is present, then decodes and
executes the task. The worker expires incomplete groups after a bounded
interval. Any retry uses a new Attempt and starts a distinct group.

## 5. Reliability and performance | Adaptive dispatch timeout

All durations are in milliseconds. Start with a 200 ms base unless
configured otherwise. Use an accepted first-attempt result for timing.
Let C be worker compute time and R be the server's monotonic elapsed time
from dispatch to result minus C. An observation requires both durations
and a nonnegative R. The worker and server must agree on how compute time
is made available to the estimator.

On the first observation, initialize SRTT = R, RTTVAR = R / 2,
and C_est = C. For subsequent observations, update in this order.

1. RTTVAR = (3/4) × RTTVAR + (1/4) × |SRTT_old − R|
2. SRTT = (7/8) × SRTT_old + (1/8) × R
3. C_est = (7/8) × C_est + (1/8) × C

The computation estimate uses the same smoothing weight as SRTT. Once
observations are available, the base is clamp(SRTT + 4 × RTTVAR + C_est,
100, 2000). Apply the same bounds to the initial base. The deadline offset
is base × 2^(Attempt − 1), so retries can exceed 2 seconds. Retry
observations do not update the estimator.
