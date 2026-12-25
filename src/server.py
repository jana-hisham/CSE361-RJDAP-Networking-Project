import argparse
import os
import socket
import struct
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))  # repo root

from eventlog import EventLog
from protocol import MessageType as M, Packet, decode_packet, encode_packet, fragment

try:
    from task_manager import TaskManager     
except ImportError:
    from TASKS.task_manager import TaskManager   

HEARTBEAT_TIMEOUT_S = 1.5
LINGER_S = 1.0             


class Server:
    def __init__(self, host="0.0.0.0", port=9000, tasks=1000, timeout_ms=200,
                 log_dir="results", heartbeat_timeout=HEARTBEAT_TIMEOUT_S,
                 min_workers=1, linger_s=LINGER_S, adaptive_rto=False,
                 fragment_size=0):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((host, port))
        self.port = self.sock.getsockname()[1]
        self.log = EventLog(f"{log_dir}/server_events.csv")
        self.manager = TaskManager(count=tasks, timeout_ms=timeout_ms,
                                   adaptive_rto=adaptive_rto)
        self.heartbeat_timeout = heartbeat_timeout
        self.min_workers = min_workers   
        self.linger_s = linger_s
        self.fragment_size = fragment_size  # 0 = plain TASK_DISPATCH
        self.started = False
        self.workers = {}    
        self.addr_to_id = {}  
        self.next_id = 1
        self._stop = False
        self._done_at = None

    def stop(self):
        self._stop = True
        # Wake a blocking recvfrom immediately without adding a poll interval.
        try:
            bound_host = self.sock.getsockname()[0]
            wake_host = "127.0.0.1" if bound_host == "0.0.0.0" else bound_host
            self.sock.sendto(b"", (wake_host, self.port))
        except OSError:
            pass

    def send(self, addr, kind, worker_id, task_id=0, attempt=0, values=()):
        data = encode_packet(Packet(kind, task_id, worker_id, attempt, values))
        self.sock.sendto(data, addr)
        self.log.tx(kind.name, len(data), task_id, worker_id, attempt)

    def on_join(self, addr, pkt):
        now = time.monotonic()
        wid = self.addr_to_id.get(addr)
        if wid is None:  
            wid = self.next_id
            self.next_id += 1
            self.addr_to_id[addr] = wid
            self.workers[wid] = {"addr": addr, "last_seen": now, "current": None, "suspect": False}
            self.log.log("WORKER_JOIN", worker_id=wid, info=f"{addr[0]}:{addr[1]}")
        else:            
            self.workers[wid]["last_seen"] = now
            self.log.log("JOIN_RETRANSMIT", worker_id=wid)
        self.send(addr, M.JOIN_ACCEPT, wid)
        self.try_dispatch(wid)

    def known_worker(self, addr, pkt):
        """Return the registry entry if worker_id and source address match, else None."""
        w = self.workers.get(pkt.worker_id)
        if w is None or w["addr"] != addr:
            self.log.log("DROP_UNKNOWN_WORKER", pkt.task_id, pkt.worker_id, pkt.attempt,
                         f"{pkt.kind.name} from {addr[0]}:{addr[1]}")
            return None
        w["last_seen"] = time.monotonic()
        w["suspect"] = False   
        return w

    def on_heartbeat(self, addr, pkt):
        self.known_worker(addr, pkt)

    def on_result(self, addr, pkt):
        w = self.known_worker(addr, pkt)
        if w is None:
            return
        tid, wid, att = pkt.task_id, pkt.worker_id, pkt.attempt
        status = self.manager.complete(tid, wid, att, pkt.values[0])
        if status == "accepted":
            self.log.log("RESULT_ACCEPTED", tid, wid, att)
            if w["current"] == tid:
                w["current"] = None
        elif status == "duplicate":
            self.log.log("RESULT_DUP_DROPPED", tid, wid, att)
        else: 
            self.log.log("RESULT_" + status.upper(), tid, wid, att)
        if status in ("accepted", "duplicate", "stale"):
            self.send(addr, M.ACK_RESULT, wid, tid, att)
        if status == "accepted":
            self.try_dispatch(wid)

    def try_dispatch(self, wid):
        w = self.workers[wid]
        if w["current"] is not None or w["suspect"]:
            return
        if not self.started:
            self.started = len(self.workers) >= self.min_workers
            if not self.started:
                return
        task = self.manager.assign(wid)
        if task is None:
            return
        w["current"] = task["task_id"]
        self.log.log("DISPATCH", task["task_id"], wid, task["attempt"])
        # CHANGED: dispatch now goes through send_dispatch().
        self.send_dispatch(w["addr"], wid, task)

    # NEW: sends one task, either as TASK_DISPATCH or as TASK_FRAGMENTs.
    def send_dispatch(self, addr, wid, task):
        tid, att = task["task_id"], task["attempt"]
        values = (task["start"], task["end"])
        if not self.fragment_size:
            self.send(addr, M.TASK_DISPATCH, wid, tid, att, values)
            return
        # The worker expects exactly 8 reassembled bytes: "!ii" = (start, end).
        packet = Packet(M.TASK_DISPATCH, tid, wid, att, values)
        datagrams = fragment(packet, payload=struct.pack("!ii", *values),
                             chunk_size=self.fragment_size)
        for i, data in enumerate(datagrams, start=1):
            self.sock.sendto(data, addr)
            self.log.tx(M.TASK_FRAGMENT.name, len(data), tid, wid, att,
                        frag=f"{i}/{len(datagrams)}")

    def sweep(self):
        now = time.monotonic()
        dead = [i for i, w in self.workers.items() if now - w["last_seen"] > self.heartbeat_timeout]
        for wid in dead:
            w = self.workers.pop(wid)
            self.addr_to_id.pop(w["addr"], None)
            self.log.log("WORKER_DEAD", worker_id=wid, info=f"{w['addr'][0]}:{w['addr'][1]}")
            for tid in self.manager.requeue_worker(wid):
                task = self.manager.tasks[tid]
                self.log.log("REASSIGN", tid, wid, task.attempt + 1, "worker_dead")
        # Save old owners before TaskManager clears them during requeue.
        owners = {w["current"]: wid for wid, w in self.workers.items()
                  if w["current"] is not None}
        for tid in self.manager.requeue_expired():
            owner = owners.get(tid, "")
            task = self.manager.tasks[tid]
            self.log.log("REASSIGN", tid, owner, task.attempt + 1, "timeout")
            if owner != "":
                self.workers[owner]["current"] = None
                self.workers[owner]["suspect"] = True
        for wid in list(self.workers):
            self.try_dispatch(wid)

    def next_deadline_timeout(self, now=None):
        """Seconds until the nearest task, heartbeat, or completion deadline."""
        now = time.monotonic() if now is None else now
        deadlines = [w["last_seen"] + self.heartbeat_timeout for w in self.workers.values()]
        deadlines.extend(t.deadline for t in self.manager.tasks.values()
                         if t.status.value == "RUNNING" and t.deadline > 0)
        if self._done_at is not None:
            deadlines.append(self._done_at + self.linger_s)
        if not deadlines:
            return None
        return max(0.0, min(deadlines) - now)

    def handle(self, data, addr):
        try:
            pkt = decode_packet(data)
        except (ValueError, struct.error) as e:
            self.log.log("DROP_BAD_PACKET", info=f"{addr[0]}:{addr[1]} {e}")
            return
        self.log.rx(pkt.kind.name, len(data), pkt.task_id, pkt.worker_id, pkt.attempt)
        handler = {M.WORKER_JOIN: self.on_join, M.HEARTBEAT: self.on_heartbeat,
                   M.TASK_RESULT: self.on_result}.get(pkt.kind)
        if handler:
            handler(addr, pkt)
        else:
            self.log.log("DROP_UNEXPECTED_TYPE", pkt.task_id, pkt.worker_id, pkt.attempt, pkt.kind.name)

    def serve(self):
        print(f"[server] listening on {self.sock.getsockname()}", flush=True)
        self.log.log("RUN_START")
        try:
            while True:
                if self._done_at is None and self.manager.finished_at is not None:
                    self._done_at = time.monotonic()
                    self.log.log("RUN_END")
                    print("[server] all tasks complete:", self.manager.stats(), flush=True)
                if self._done_at is not None and time.monotonic() - self._done_at >= self.linger_s:
                    break
                # UDP receive waits directly until the next task or heartbeat deadline;
                # no polling thread or fixed-interval sweep is needed.
                self.sock.settimeout(self.next_deadline_timeout())
                try:
                    data, addr = self.sock.recvfrom(2048)
                except (socket.timeout, BlockingIOError):
                    self.sweep()
                    continue
                except ConnectionResetError:  
                    continue
                if self._stop and not data:
                    break
                self.handle(data, addr)
                self.sweep()
        except KeyboardInterrupt:
            pass
        finally:
            self.log.close()
            self.sock.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--tasks", type=int, default=1000)
    ap.add_argument("--timeout-ms", type=int, default=200)
    ap.add_argument("--seed", default=None, help="accepted for run_baseline.py; unused")
    ap.add_argument("--log-dir", required=True)
    ap.add_argument("--heartbeat-timeout", type=float, default=HEARTBEAT_TIMEOUT_S)
    ap.add_argument("--min-workers", type=int, default=1)
    ap.add_argument("--adaptive-rto", action="store_true",
                    help="enable RFC 6298 AdaptiveTimeout dispatch estimator")
    ap.add_argument("--fragment-size", type=int, default=0,
                    help="split each dispatch into TASK_FRAGMENTs of N bytes (0 = off)")
    a = ap.parse_args()
    Server(a.host, a.port, a.tasks, a.timeout_ms, a.log_dir,
           a.heartbeat_timeout, a.min_workers,
           adaptive_rto=a.adaptive_rto,
           fragment_size=a.fragment_size).serve()
