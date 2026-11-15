"""eventlog.py - shared CSV event logger (Part 5). Import in server.py and worker.py.

    from eventlog import EventLog
    log = EventLog(f"{args.log_dir}/server_events.csv")
    log.log("DISPATCH", task_id, worker_id, attempt)
    log.tx("TASK_DISPATCH", len(pkt), task_id, worker_id, attempt, frag="2/4")
"""
import csv, os, threading, time


class EventLog:
    HEADER = ("ts", "event", "task_id", "worker_id", "attempt", "info")

    def __init__(self, path):
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        self._f = open(path, "w", newline="")
        self._w = csv.writer(self._f)
        self._w.writerow(self.HEADER)
        self._f.flush()
        self._lock = threading.Lock()  # worker has a heartbeat thread

    def log(self, event, task_id="", worker_id="", attempt="", info=""):
        with self._lock:
            self._w.writerow([f"{time.time():.6f}", event, task_id,
                              worker_id, attempt, info])
            self._f.flush()  # survives a hard kill (crash test)

    # packet-level logging (required by the project PDF)
    def tx(self, msg_type, length, task_id="", worker_id="", attempt="", frag="1/1"):
        self.log("PKT_TX", task_id, worker_id, attempt,
                 f"type={msg_type} len={length} frag={frag}")

    def rx(self, msg_type, length, task_id="", worker_id="", attempt="", frag="1/1"):
        self.log("PKT_RX", task_id, worker_id, attempt,
                 f"type={msg_type} len={length} frag={frag}")

    def close(self):
        with self._lock:
            self._f.close()
