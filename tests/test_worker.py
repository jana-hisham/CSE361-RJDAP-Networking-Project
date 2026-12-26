"""Tests for src/worker.py (Part 3), driven by a hand-controlled fake server.

Run:  python -m unittest -v tests/test_worker.py      (needs PYTHONPATH=src)
"""
import csv
from pathlib import Path
import os
import socket
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "src"))

from protocol import MessageType as M, Packet, decode_packet, encode_packet


def expected_result(start, end):          # same formula as worker.execute_task
    r = 0
    for n in range(start, end):
        r = (r * 31 + n) % 1000000007
    return r


class FakeServer:
    def __init__(self):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.port = self.sock.getsockname()[1]
        self.worker_addr = None

    def recv(self, kind=None, timeout=2.0):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            self.sock.settimeout(max(end - time.monotonic(), 0.01))
            try:
                data, addr = self.sock.recvfrom(512)
            except socket.timeout:
                return None
            pkt = decode_packet(data)
            self.worker_addr = addr
            if kind is None or pkt.kind == kind:
                return pkt
        return None

    def send(self, pkt, sock=None):
        (sock or self.sock).sendto(encode_packet(pkt), self.worker_addr)


class WorkerTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.srv = FakeServer()
        self.proc = subprocess.Popen(
            [sys.executable, os.path.join(ROOT, "src", "worker.py"),
             "--server", f"127.0.0.1:{self.srv.port}", "--log-dir", self.dir],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=ROOT)

    def tearDown(self):
        self.proc.terminate()
        self.proc.wait(timeout=5)
        self.srv.sock.close()

    def join(self, assigned=3):
        self.assertIsNotNone(self.srv.recv(M.WORKER_JOIN))
        self.srv.send(Packet(M.JOIN_ACCEPT, worker_id=assigned))

    def test_join_packet_has_zero_ids(self):
        pkt = self.srv.recv(M.WORKER_JOIN)
        self.assertEqual((pkt.task_id, pkt.worker_id, pkt.attempt), (0, 0, 0))

    def test_join_is_retried_until_accepted(self):
        first = self.srv.recv(M.WORKER_JOIN)
        second = self.srv.recv(M.WORKER_JOIN, timeout=2.0)     # we never answered the first
        self.assertIsNotNone(first)
        self.assertIsNotNone(second)

    def test_join_accept_from_wrong_address_is_ignored(self):
        self.srv.recv(M.WORKER_JOIN)
        impostor = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        impostor.bind(("127.0.0.1", 0))
        self.srv.send(Packet(M.JOIN_ACCEPT, worker_id=3), sock=impostor)
        impostor.close()
        self.assertIsNotNone(self.srv.recv(M.WORKER_JOIN, timeout=2.0),
                             "worker accepted a JOIN_ACCEPT from a stranger")

    def test_worker_adopts_server_assigned_id(self):
        self.join(assigned=3)
        self.srv.send(Packet(M.TASK_DISPATCH, 5, 3, 1, (10, 20)))
        result = self.srv.recv(M.TASK_RESULT)
        self.assertIsNotNone(result, "no result: worker did not adopt the assigned id")
        self.assertEqual(result.worker_id, 3)

    def test_result_value_and_header_fields(self):
        self.join()
        self.srv.send(Packet(M.TASK_DISPATCH, 5, 3, 2, (10, 20)))
        result = self.srv.recv(M.TASK_RESULT)
        self.assertEqual((result.task_id, result.attempt), (5, 2))
        self.assertEqual(result.values, (expected_result(10, 20),))

    def test_result_retransmitted_until_acked(self):
        self.join()
        self.srv.send(Packet(M.TASK_DISPATCH, 5, 3, 1, (10, 20)))
        first = self.srv.recv(M.TASK_RESULT)
        again = self.srv.recv(M.TASK_RESULT, timeout=2.0)       # no ACK sent
        self.assertIsNotNone(again, "worker did not retransmit the unacked result")
        self.assertEqual(first, again)
        self.srv.send(Packet(M.ACK_RESULT, 5, 3, 1))
        time.sleep(0.2)
        while self.srv.recv(M.TASK_RESULT, timeout=0.1):        # drain in-flight retransmits
            pass
        self.assertIsNone(self.srv.recv(M.TASK_RESULT, timeout=1.2), "kept retrying after ACK")

    def test_duplicate_dispatch_is_executed_once(self):
        self.join()
        for _ in range(2):                                      # server retransmits TASK_DISPATCH
            self.srv.send(Packet(M.TASK_DISPATCH, 5, 3, 1, (10, 20)))
        self.srv.recv(M.TASK_RESULT)
        self.srv.send(Packet(M.ACK_RESULT, 5, 3, 1))
        time.sleep(0.3)
        self.proc.terminate()
        self.proc.wait(timeout=5)
        with open(next(Path(self.dir).glob("worker*_events.csv"))) as f:
            execs = [r for r in csv.DictReader(f) if r["event"] == "EXEC"]
        self.assertEqual(len(execs), 1)

    def test_heartbeats_are_sent_after_join(self):
        self.join()
        hb = self.srv.recv(M.HEARTBEAT, timeout=3.5)            # interval is 2 s
        self.assertIsNotNone(hb)
        self.assertEqual((hb.worker_id, hb.task_id, hb.attempt), (3, 0, 0))

    def test_corrupt_packet_does_not_crash_worker(self):
        self.join()
        self.srv.sock.sendto(b"garbage", self.srv.worker_addr)
        self.srv.send(Packet(M.TASK_DISPATCH, 5, 3, 1, (10, 20)))
        self.assertIsNotNone(self.srv.recv(M.TASK_RESULT))
        self.assertIsNone(self.proc.poll())

    def test_log_files_written(self):
        self.join()
        self.srv.send(Packet(M.TASK_DISPATCH, 5, 3, 1, (10, 20)))
        self.srv.recv(M.TASK_RESULT)
        self.srv.send(Packet(M.ACK_RESULT, 5, 3, 1))
        time.sleep(0.3)
        with open(next(Path(self.dir).glob("worker*_events.csv"))) as f:
            events = {r["event"] for r in csv.DictReader(f)}
        self.assertTrue({"WORKER_START", "WORKER_JOINED", "EXEC", "RESULT_ACKED", "PKT_TX", "PKT_RX"} <= events)


    def test_worker_updates_id_after_server_restart(self):
        # Join the original server session.
        self.join(assigned=3)

        # Send a task and leave its result unacknowledged.
        self.srv.send(Packet(M.TASK_DISPATCH, 5, 3, 1, (10, 20)))
        old_result = self.srv.recv(M.TASK_RESULT)

        self.assertIsNotNone(old_result)
        self.assertEqual(old_result.worker_id, 3)

        # Simulate server restart: worker registers again.
        self.assertIsNotNone(
            self.srv.recv(M.WORKER_JOIN, timeout=3.0)
        )

        # The restarted server assigns a new worker ID.
        self.srv.send(Packet(M.JOIN_ACCEPT, worker_id=7))

        # Wait for a pending result carrying the new worker ID.
        deadline = time.monotonic() + 3.0
        updated_result = None

        while time.monotonic() < deadline:
            packet = self.srv.recv(timeout=0.3)

            if (
                packet is not None
                and packet.kind == M.TASK_RESULT
                and packet.worker_id == 7
            ):
                updated_result = packet
                break

        self.assertIsNotNone(
            updated_result,
            "Worker did not update the pending result to the new worker ID"
        )
        self.assertEqual(updated_result.task_id, 5)
        self.assertEqual(updated_result.attempt, 1)
if __name__ == "__main__":
    unittest.main()