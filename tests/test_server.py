import csv
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "src"))

from protocol import MessageType as M, Packet, decode_packet, encode_packet
from server import Server


class Client:

    def __init__(self, port):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.dst = ("127.0.0.1", port)
        self.wid = 0

    def send(self, kind, task_id=0, attempt=0, values=(), wid=None):
        wid = self.wid if wid is None else wid
        self.sock.sendto(encode_packet(Packet(kind, task_id, wid, attempt, values)), self.dst)

    def recv_kind(self, kind, timeout=1.0):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            self.sock.settimeout(max(end - time.monotonic(), 0.01))
            try:
                pkt = decode_packet(self.sock.recvfrom(512)[0])
            except socket.timeout:
                return None
            if pkt.kind == kind:
                return pkt
        return None

    def join(self):
        self.send(M.WORKER_JOIN)
        accept = self.recv_kind(M.JOIN_ACCEPT)
        assert accept is not None, "no JOIN_ACCEPT"
        self.wid = accept.worker_id
        return self.wid

    def close(self):
        self.sock.close()


class ServerTestCase(unittest.TestCase):
    def start(self, **kw):
        self.dir = tempfile.mkdtemp()
        kw.setdefault("tasks", 10)
        kw.setdefault("timeout_ms", 1000)
        kw.setdefault("linger_s", 0.1)
        self.srv = Server(host="127.0.0.1", port=0, log_dir=self.dir, **kw)
        self.thread = threading.Thread(target=self.srv.serve, daemon=True)
        self.thread.start()
        self.clients = []
        return self.srv

    def client(self):
        c = Client(self.srv.port)
        self.clients.append(c)
        return c

    def tearDown(self):
        for c in self.clients:
            c.close()
        if hasattr(self, "srv"):
            self.srv.stop()
            self.thread.join(timeout=5)

    def events(self, name=None):
        self.srv.stop()
        self.thread.join(timeout=5)
        with open(os.path.join(self.dir, "server_events.csv")) as f:
            rows = list(csv.DictReader(f))
        return [r for r in rows if name is None or r["event"] == name]


class RegistrationTests(ServerTestCase):
    def test_default_heartbeat_timeout_is_1_5_seconds(self):
        self.start()
        self.assertEqual(self.srv.heartbeat_timeout, 1.5)

    def test_receive_deadline_uses_nearest_task_deadline(self):
        self.start(tasks=1, timeout_ms=250, heartbeat_timeout=1.5)
        a = self.client()
        a.join()
        self.assertIsNotNone(a.recv_kind(M.TASK_DISPATCH))
        timeout = self.srv.next_deadline_timeout()
        self.assertGreaterEqual(timeout, 0)
        self.assertLess(timeout, 0.5)

    def test_join_assigns_unique_ids(self):
        self.start()
        a, b = self.client(), self.client()
        self.assertEqual({a.join(), b.join()}, {1, 2})

    def test_retransmitted_join_keeps_same_id(self):
        self.start()
        a = self.client()
        first = a.join()
        a.send(M.WORKER_JOIN, wid=0)
        again = a.recv_kind(M.JOIN_ACCEPT)
        self.assertEqual(again.worker_id, first)
        self.assertEqual(len(self.events("WORKER_JOIN")), 1)
        self.assertEqual(len(self.events("JOIN_RETRANSMIT")), 1)

    def test_join_accept_has_zero_task_fields(self):
        self.start()
        a = self.client()
        a.send(M.WORKER_JOIN)
        accept = a.recv_kind(M.JOIN_ACCEPT)
        self.assertEqual((accept.task_id, accept.attempt), (0, 0))

    def test_unknown_heartbeat_is_ignored(self):
        self.start()
        a = self.client()
        a.send(M.HEARTBEAT, wid=5)
        self.assertIsNone(a.recv_kind(M.JOIN_ACCEPT, timeout=0.3))
        self.assertEqual(len(self.events("DROP_UNKNOWN_WORKER")), 1)

    def test_heartbeat_from_wrong_address_is_ignored(self):
        self.start()
        a, thief = self.client(), self.client()
        wid = a.join()
        thief.send(M.HEARTBEAT, wid=wid)
        self.assertEqual(len(self.events("DROP_UNKNOWN_WORKER")), 1)

    def test_bad_packet_is_logged_and_server_survives(self):
        self.start()
        a = self.client()
        a.sock.sendto(b"garbage", a.dst)
        a.sock.sendto(b"\x01" * 40, a.dst)
        self.assertEqual(a.join(), 1)
        self.assertEqual(len(self.events("DROP_BAD_PACKET")), 2)

    def test_silent_worker_declared_dead(self):
        self.start(heartbeat_timeout=0.3)
        a = self.client()
        a.join()
        time.sleep(0.6)
        self.assertEqual(len(self.events("WORKER_DEAD")), 1)

    def test_heartbeats_keep_worker_alive(self):
        self.start(heartbeat_timeout=0.4)
        a = self.client()
        a.join()
        for _ in range(8):
            time.sleep(0.1)
            a.send(M.HEARTBEAT)
        self.assertEqual(len(self.events("WORKER_DEAD")), 0)

    def test_min_workers_delays_dispatch(self):
        self.start(min_workers=2)
        a, b = self.client(), self.client()
        a.join()
        self.assertIsNone(a.recv_kind(M.TASK_DISPATCH, timeout=0.3))
        b.join()
        self.assertIsNotNone(a.recv_kind(M.TASK_DISPATCH))


class DispatchTests(ServerTestCase):
    def test_joined_worker_gets_task(self):
        self.start()
        a = self.client()
        a.join()
        t = a.recv_kind(M.TASK_DISPATCH)
        self.assertEqual((t.task_id, t.worker_id, t.attempt), (1, a.wid, 1))

    def test_one_task_at_a_time_per_worker(self):
        self.start()
        a = self.client()
        a.join()
        self.assertIsNotNone(a.recv_kind(M.TASK_DISPATCH))
        self.assertIsNone(a.recv_kind(M.TASK_DISPATCH, timeout=0.3))

    def test_result_is_acked_and_next_task_sent(self):
        self.start()
        a = self.client()
        a.join()
        t = a.recv_kind(M.TASK_DISPATCH)
        a.send(M.TASK_RESULT, t.task_id, t.attempt, (42,))
        ack = a.recv_kind(M.ACK_RESULT)
        self.assertEqual((ack.task_id, ack.attempt), (t.task_id, t.attempt))
        self.assertEqual(a.recv_kind(M.TASK_DISPATCH).task_id, t.task_id + 1)

    def test_duplicate_result_reacked_but_counted_once(self):
        self.start()
        a = self.client()
        a.join()
        t = a.recv_kind(M.TASK_DISPATCH)
        for _ in range(2):
            a.send(M.TASK_RESULT, t.task_id, t.attempt, (42,))
            self.assertIsNotNone(a.recv_kind(M.ACK_RESULT))
        self.assertEqual(len(self.events("RESULT_ACCEPTED")), 1)
        self.assertEqual(len(self.events("RESULT_DUP_DROPPED")), 1)
        self.assertEqual(self.srv.manager.duplicate_results_dropped, 1)

    def test_result_from_wrong_address_is_rejected(self):
        self.start()
        a, thief = self.client(), self.client()
        a.join()
        t = a.recv_kind(M.TASK_DISPATCH)
        thief.send(M.TASK_RESULT, t.task_id, t.attempt, (42,), wid=a.wid)
        self.assertIsNone(thief.recv_kind(M.ACK_RESULT, timeout=0.3))
        self.assertEqual(len(self.events("RESULT_ACCEPTED")), 0)

    def test_stale_result_is_acked_to_stop_retries(self):
        self.start(tasks=2, timeout_ms=300)
        a, b = self.client(), self.client()
        a.join()
        t1 = a.recv_kind(M.TASK_DISPATCH)
        b.join()
        t2 = b.recv_kind(M.TASK_DISPATCH)
        b.send(M.TASK_RESULT, t2.task_id, t2.attempt, (42,))
        self.assertIsNotNone(b.recv_kind(M.ACK_RESULT))
        reassigned = b.recv_kind(M.TASK_DISPATCH, timeout=2.0)
        self.assertEqual((reassigned.task_id, reassigned.attempt), (t1.task_id, t1.attempt + 1))

        # A's delayed attempt 1 result arrives after the task moved to B's attempt 2.
        a.send(M.TASK_RESULT, t1.task_id, t1.attempt, (42,))
        ack = a.recv_kind(M.ACK_RESULT)
        self.assertEqual((ack.task_id, ack.attempt), (t1.task_id, t1.attempt))
        self.assertEqual(len(self.events("RESULT_STALE")), 1)

    def test_timed_out_task_is_reassigned_to_another_worker(self):
        self.start(tasks=2, timeout_ms=100)
        a, b = self.client(), self.client()
        a.join()
        t1 = a.recv_kind(M.TASK_DISPATCH)
        b.join()
        t2 = b.recv_kind(M.TASK_DISPATCH)
        b.send(M.TASK_RESULT, t2.task_id, t2.attempt, (7,))
        again = b.recv_kind(M.TASK_DISPATCH, timeout=2.0)
        self.assertEqual((again.task_id, again.attempt), (t1.task_id, 2))
        reassignments = self.events("REASSIGN")
        self.assertEqual(len(reassignments), 1)
        self.assertEqual(reassignments[0]["attempt"], "2")

    def test_suspect_worker_gets_no_new_work_until_it_speaks(self):
        self.start(tasks=5, timeout_ms=100)
        a = self.client()
        a.join()
        a.recv_kind(M.TASK_DISPATCH)
        self.assertIsNone(a.recv_kind(M.TASK_DISPATCH, timeout=0.5))
        a.send(M.HEARTBEAT)
        self.assertIsNotNone(a.recv_kind(M.TASK_DISPATCH, timeout=1.0))

    def test_dead_worker_task_requeued_immediately(self):
        self.start(tasks=1, timeout_ms=5000, heartbeat_timeout=0.3)
        a, b = self.client(), self.client()
        a.join()
        a.recv_kind(M.TASK_DISPATCH)
        b.join()
        for _ in range(8):
            time.sleep(0.1)
            b.send(M.HEARTBEAT)
        t = b.recv_kind(M.TASK_DISPATCH, timeout=1.0)
        self.assertEqual((t.task_id, t.attempt), (1, 2))
        self.assertEqual(len(self.events("WORKER_DEAD")), 1)
        reassignments = self.events("REASSIGN")
        self.assertEqual(len(reassignments), 1)
        self.assertEqual(reassignments[0]["attempt"], "2")

    def test_server_stops_after_all_tasks_complete(self):
        self.start(tasks=3)
        a = self.client()
        a.join()
        for _ in range(3):
            t = a.recv_kind(M.TASK_DISPATCH)
            a.send(M.TASK_RESULT, t.task_id, t.attempt, (1,))
            self.assertIsNotNone(a.recv_kind(M.ACK_RESULT))
        self.thread.join(timeout=3)
        self.assertFalse(self.thread.is_alive())
        self.assertEqual(len(self.events("RESULT_ACCEPTED")), 3)
        self.assertEqual(len(self.events("RUN_END")), 1)


class IntegrationWithRealWorkers(ServerTestCase):
    def test_four_workers_complete_all_tasks_exactly_once(self):
        self.start(tasks=60, linger_s=0.3, min_workers=4)
        procs = [subprocess.Popen(
            [sys.executable, os.path.join(ROOT, "src", "worker.py"),
             "--server", f"127.0.0.1:{self.srv.port}", "--log-dir", self.dir],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=ROOT) for i in range(1, 5)]
        try:
            self.thread.join(timeout=30)
            self.assertFalse(self.thread.is_alive(), "server did not finish")
        finally:
            for p in procs:
                p.terminate()
                p.wait(timeout=5)
        accepted = [r["task_id"] for r in self.events("RESULT_ACCEPTED")]
        self.assertEqual(sorted(map(int, accepted)), list(range(1, 61)))
        self.assertEqual(len(set(accepted)), 60)
        self.assertEqual(len(self.events("REASSIGN")), 0)
        self.assertEqual(len({r["worker_id"] for r in self.events("DISPATCH")}), 4)

class PersistentRecoveryTests(unittest.TestCase):

    def test_running_task_is_recovered_after_server_restart(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = os.path.join(temp_dir, "tasks.db")

            # Start the first server using a persistent database.
            first_server = Server(
                host="127.0.0.1",
                port=0,
                tasks=2,
                timeout_ms=5000,
                log_dir=temp_dir,
                db_path=db_path,
            )

            first_thread = threading.Thread(
                target=first_server.serve,
                daemon=True,
            )
            first_thread.start()

            first_client = Client(first_server.port)

            try:
                first_client.join()

                first_task = first_client.recv_kind(M.TASK_DISPATCH)
                self.assertIsNotNone(first_task)

                self.assertEqual(first_task.task_id, 1)
                self.assertEqual(first_task.attempt, 1)

            finally:
                # Stop the first server while task 1 is still RUNNING.
                first_server.stop()
                first_thread.join(timeout=5)
                first_client.close()

            self.assertFalse(first_thread.is_alive())

            # Start a new server using the same database.
            second_server = Server(
                host="127.0.0.1",
                port=0,
                tasks=2,
                timeout_ms=5000,
                log_dir=temp_dir,
                db_path=db_path,
            )

            second_thread = threading.Thread(
                target=second_server.serve,
                daemon=True,
            )
            second_thread.start()

            second_client = Client(second_server.port)

            try:
                second_client.join()

                recovered_task = second_client.recv_kind(M.TASK_DISPATCH)

                self.assertIsNotNone(recovered_task)

                # The task is reassigned with a newer attempt number.
                self.assertEqual(recovered_task.task_id, 1)
                self.assertEqual(recovered_task.attempt, 2)

                second_client.send(
                    M.TASK_RESULT,
                    recovered_task.task_id,
                    recovered_task.attempt,
                    (42,),
                )

                ack = second_client.recv_kind(M.ACK_RESULT)
                self.assertIsNotNone(ack)

                # The next task should still be available.
                next_task = second_client.recv_kind(M.TASK_DISPATCH)
                self.assertIsNotNone(next_task)
                self.assertEqual(next_task.task_id, 2)

            finally:
                second_server.stop()
                second_thread.join(timeout=5)
                second_client.close()

            self.assertFalse(second_thread.is_alive())

            # Verify that the completed result survived server shutdown.
            from src.task_store import TaskStore

            store = TaskStore(db_path)

            try:
                rows = store.load_tasks()

                task_1 = next(
                    row for row in rows
                    if row["task_id"] == 1
                )

                self.assertEqual(task_1["status"], "COMPLETED")
                self.assertEqual(task_1["result"], 42)
                self.assertEqual(task_1["attempt"], 2)

            finally:
                store.close()
if __name__ == "__main__":
    unittest.main()
