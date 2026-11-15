"""Fake worker: logs one EXEC per task it 'owns' (same rule as the stub server)."""
import argparse, os, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "src"))
from eventlog import EventLog

p = argparse.ArgumentParser()
p.add_argument("--id", type=int, required=True); p.add_argument("--server")
p.add_argument("--tasks", type=int, default=1000); p.add_argument("--log-dir", required=True)
a = p.parse_args()
log = EventLog(f"{a.log_dir}/worker{a.id}_events.csv")
log.log("WORKER_START", worker_id=a.id)
for t in range(1, a.tasks + 1):
    if (t % 4) + 1 == a.id:
        log.log("EXEC", t, a.id, 1, "1.5")
time.sleep(0.5)
log.log("WORKER_EXIT", worker_id=a.id)
