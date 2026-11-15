"""Checks analyze.py detects a double-counted task. Run: python tests/test_analyze.py"""
import os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from eventlog import EventLog
from analyze import analyze

d = tempfile.mkdtemp()
s = EventLog(f"{d}/server_events.csv")
for t in (1, 2, 3):
    s.log("DISPATCH", t, 1, 1); s.log("RESULT_ACCEPTED", t, 1, 1)
s.log("RESULT_ACCEPTED", 2, 1, 2)        # BUG: task 2 counted twice
w = EventLog(f"{d}/worker1_events.csv"); w.log("WORKER_START", worker_id=1)
w.log("EXEC", 1, 1, 1, "2"); w.log("WORKER_EXIT", worker_id=1)
m = analyze(d, expected_tasks=3)
assert m["tasks_counted_more_than_once"] == 1 and not m["PASS_exactly_once"]
print("test_analyze OK")
