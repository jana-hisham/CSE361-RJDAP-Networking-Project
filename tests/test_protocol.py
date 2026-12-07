
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from protocol import (HEADER, MAX_PACKET_SIZE, VERSION, MessageType as M, Packet,
                      decode_packet, encode_packet, MAX_FRAGMENT_DATA, fragment, reassemble)


def sample(kind):
    return {
        M.WORKER_JOIN: Packet(M.WORKER_JOIN),
        M.JOIN_ACCEPT: Packet(M.JOIN_ACCEPT, worker_id=3),
        M.HEARTBEAT: Packet(M.HEARTBEAT, worker_id=3),
        M.TASK_DISPATCH: Packet(M.TASK_DISPATCH, 7, 3, 2, (100, 200)),
        M.TASK_RESULT: Packet(M.TASK_RESULT, 7, 3, 2, (123456789012,)),
        M.ACK_RESULT: Packet(M.ACK_RESULT, 7, 3, 2),
        M.TASK_FRAGMENT: Packet(M.TASK_FRAGMENT, 7, 3, 2, (1, 1, b'x')),
    }[kind]


class RoundTripTests(unittest.TestCase):
    def test_every_message_type_round_trips(self):
        for kind in M:
            with self.subTest(kind=kind.name):
                pkt = sample(kind)
                self.assertEqual(decode_packet(encode_packet(pkt)), pkt)

    def test_header_is_16_bytes_network_order(self):
        data = encode_packet(sample(M.WORKER_JOIN))
        self.assertEqual(HEADER.size, 16)
        self.assertEqual(len(data), 16)                 # JOIN has an empty payload
        self.assertEqual(data[0], VERSION)
        self.assertEqual(data[1], int(M.WORKER_JOIN))
        task = encode_packet(sample(M.TASK_DISPATCH))
        self.assertEqual(task[2:6], (7).to_bytes(4, "big"))   # task_id, big-endian

    def test_payload_sizes(self):
        self.assertEqual(len(encode_packet(sample(M.TASK_DISPATCH))), 16 + 8)
        self.assertEqual(len(encode_packet(sample(M.TASK_RESULT))), 16 + 8)

    def test_negative_and_large_values(self):
        pkt = Packet(M.TASK_DISPATCH, 1, 1, 1, (-5, 2**31 - 1))
        self.assertEqual(decode_packet(encode_packet(pkt)).values, (-5, 2**31 - 1))

    def test_all_packets_fit_the_512_byte_limit(self):
        for kind in M:
            self.assertLessEqual(len(encode_packet(sample(kind))), MAX_PACKET_SIZE)


class RejectionTests(unittest.TestCase):
    def test_bad_version(self):
        data = bytearray(encode_packet(sample(M.TASK_RESULT)))
        data[0] = VERSION + 1
        with self.assertRaises(ValueError):
            decode_packet(bytes(data))

    def test_unknown_message_type(self):
        data = bytearray(encode_packet(sample(M.TASK_RESULT)))
        data[1] = 99
        with self.assertRaises(ValueError):
            decode_packet(bytes(data))

    def test_corrupted_payload_fails_checksum(self):
        data = bytearray(encode_packet(sample(M.TASK_RESULT)))
        data[-1] ^= 0xFF
        with self.assertRaisesRegex(ValueError, "checksum"):
            decode_packet(bytes(data))

    def test_truncated_and_empty_packets(self):
        data = encode_packet(sample(M.TASK_RESULT))
        for bad in (b"", data[:5], data[:-1]):
            with self.subTest(length=len(bad)):
                with self.assertRaises(ValueError):
                    decode_packet(bad)

    def test_trailing_garbage_is_rejected(self):
        with self.assertRaises(ValueError):
            decode_packet(encode_packet(sample(M.TASK_RESULT)) + b"\x00")

    def test_oversized_packet_is_rejected(self):
        with self.assertRaises(ValueError):
            decode_packet(b"\x00" * (MAX_PACKET_SIZE + 1))

    def test_id_rules_on_encode(self):
        invalid = [
            Packet(M.WORKER_JOIN, worker_id=1),            # JOIN must have all-zero ids
            Packet(M.JOIN_ACCEPT, worker_id=0),            # must carry the assigned id
            Packet(M.HEARTBEAT, task_id=1, worker_id=1),   # heartbeat has no task
            Packet(M.TASK_DISPATCH, 0, 1, 1, (1, 2)),      # task_id must be > 0
            Packet(M.TASK_RESULT, 1, 0, 1, (1,)),          # worker_id must be > 0
            Packet(M.ACK_RESULT, 1, 1, 0),                 # attempt must be > 0
        ]
        for pkt in invalid:
            with self.subTest(pkt=pkt):
                with self.assertRaises(ValueError):
                    encode_packet(pkt)

    def test_id_rules_on_decode(self):
        # a valid-looking packet whose header ids were tampered with (CRC only covers payload,
        # but decode must still enforce the per-type ID rules)
        data = bytearray(encode_packet(sample(M.ACK_RESULT)))
        data[2:6] = (0).to_bytes(4, "big")                 # task_id -> 0
        with self.assertRaises(ValueError):
            decode_packet(bytes(data))

    def test_wrong_number_of_values(self):
        with self.assertRaises(Exception):
            encode_packet(Packet(M.TASK_DISPATCH, 1, 1, 1, (1,)))


class FragmentationTests(unittest.TestCase):
    def setUp(self):
        self.dispatch = Packet(M.TASK_DISPATCH, 1, 2, 1, (3, 4))
        self.payload = bytes(range(250)) * 4
        self.datagrams = fragment(self.dispatch, payload=self.payload)
        self.fragments = [decode_packet(data) for data in self.datagrams]

    def test_existing_dispatch_keeps_its_encoding(self):
        self.assertEqual(fragment(self.dispatch), [encode_packet(self.dispatch)])
        self.assertEqual(len(self.datagrams), 3)
        self.assertEqual(len(encode_packet(self.dispatch)), 24)
        self.assertEqual(decode_packet(encode_packet(self.dispatch)), self.dispatch)

    def test_sizes_and_exact_chunk_boundary(self):
        self.assertEqual([len(data) for data in self.datagrams], [512, 512, 36])
        for size, expected_count in [(1, 1), (MAX_FRAGMENT_DATA, 1), (MAX_FRAGMENT_DATA + 1, 2)]:
            with self.subTest(size=size):
                payload = bytes(size)
                data = fragment(self.dispatch, payload=payload)
                self.assertEqual(len(data), expected_count)
                self.assertEqual(reassemble(map(decode_packet, data)), payload)

    def test_out_of_order_with_duplicates(self):
        first, second, third = self.fragments
        self.assertEqual(reassemble([third, first, third, second]), self.payload)

    def test_missing_fragment(self):
        self.assertIsNone(reassemble(self.fragments[1:]))
        self.assertIsNone(reassemble([]))

    def test_corrupted_metadata_and_data(self):
        for offset in (16, 20):
            with self.subTest(offset=offset):
                corrupted = bytearray(self.datagrams[0])
                corrupted[offset] ^= 1
                with self.assertRaisesRegex(ValueError, "checksum"):
                    decode_packet(bytes(corrupted))

    def test_mixed_attempts(self):
        first = self.fragments[0]
        second_attempt = Packet(first.kind, first.task_id, first.worker_id, 2, first.values)
        with self.assertRaises(ValueError):
            reassemble([first, second_attempt])

    def test_conflicting_duplicates(self):
        first = self.fragments[0]
        index, count, chunk = first.values
        conflicting = Packet(first.kind, first.task_id, first.worker_id, first.attempt,
                             (index, count, bytes(len(chunk))))
        with self.assertRaises(ValueError):
            reassemble([first, conflicting])

    def test_invalid_fragment_number(self):
        invalid = Packet(M.TASK_FRAGMENT, 1, 2, 1, (0, 1, b"x"))
        with self.assertRaises(ValueError):
            encode_packet(invalid)


if __name__ == "__main__":
    unittest.main()
