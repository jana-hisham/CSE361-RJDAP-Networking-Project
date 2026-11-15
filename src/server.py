"""Fake server: writes plausible log rows so run_baseline/analyze can be tested."""
import argparse, os, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "src"))
from eventlog import EventLog

p = argparse.ArgumentParser()
p.add_argument("--port"); p.add_argument("--tasks", type=int, default=1000)
p.add_argument("--seed"); p.add_argument("--log-dir", required=True)
a = p.parse_args()
log = EventLog(f"{a.log_dir}/server_events.csv")
log.log("RUN_START")
for w in range(1, 5):
    log.log("WORKER_JOIN", worker_id=w)
for t in range(1, a.tasks + 1):
    w = (t % 4) + 1
    log.log("DISPATCH", t, w, 1)
    log.log("RESULT_ACCEPTED", t, w, 1)
log.log("RUN_END")
time.sleep(2)   # let the stub workers finish writing
