from collections.abc import Iterable
from dataclasses import dataclass
from enum import IntEnum
from struct import Struct
from zlib import crc32

VERSION = 1
MAX_PACKET_SIZE = 512
HEADER = Struct("!BBIHHHI")
FRAGMENT_HEADER = Struct("!HH")
MAX_PAYLOAD_SIZE = MAX_PACKET_SIZE - HEADER.size
MAX_FRAGMENT_DATA = MAX_PAYLOAD_SIZE - FRAGMENT_HEADER.size
MAX_FRAGMENT_COUNT = 65535


class MessageType(IntEnum):
    WORKER_JOIN = 1
    HEARTBEAT = 2
    TASK_DISPATCH = 3
    TASK_RESULT = 4
    ACK_RESULT = 5
    JOIN_ACCEPT = 6
    TASK_FRAGMENT = 7


PAYLOAD_FORMATS = {
    MessageType.WORKER_JOIN: Struct("!"),
    MessageType.HEARTBEAT: Struct("!"),
    MessageType.TASK_DISPATCH: Struct("!ii"),
    MessageType.TASK_RESULT: Struct("!q"),
    MessageType.ACK_RESULT: Struct("!"),
    MessageType.JOIN_ACCEPT: Struct("!"),
}


@dataclass(frozen=True)
class Packet:
    kind: MessageType
    task_id: int = 0
    worker_id: int = 0
    attempt: int = 0
    values: tuple = ()


def validate_ids(packet: Packet) -> None:
    if packet.kind == MessageType.WORKER_JOIN:
        valid = packet.task_id == packet.worker_id == packet.attempt == 0
    elif packet.kind in (MessageType.JOIN_ACCEPT, MessageType.HEARTBEAT):
        valid = packet.task_id == packet.attempt == 0 and packet.worker_id > 0
    else:
        valid = packet.task_id > 0 and packet.worker_id > 0 and packet.attempt > 0
    if not valid:
        raise ValueError("Invalid IDs for this message type")



def validate_fragment(index: int, count: int, chunk: bytes) -> None:
    if not 1 <= index <= count <= MAX_FRAGMENT_COUNT:
        raise ValueError("Invalid fragment number or count")
    if not 1 <= len(chunk) <= MAX_FRAGMENT_DATA:
        raise ValueError("Invalid fragment data size")


def encode_packet(packet: Packet) -> bytes:
    kind = MessageType(packet.kind)
    validate_ids(packet)
    if kind == MessageType.TASK_FRAGMENT:
        index, count, chunk = packet.values
        validate_fragment(index, count, chunk)
        payload = FRAGMENT_HEADER.pack(index, count) + chunk
    else:
        payload = PAYLOAD_FORMATS[kind].pack(*packet.values)
    if HEADER.size + len(payload) > MAX_PACKET_SIZE:
        raise ValueError("Packet exceeds 512 bytes")
    return HEADER.pack(
        VERSION, kind, packet.task_id, packet.worker_id, packet.attempt,
        len(payload), crc32(payload),
    ) + payload


def decode_packet(data: bytes) -> Packet:
    if not HEADER.size <= len(data) <= MAX_PACKET_SIZE:
        raise ValueError("Invalid packet size")
    version, code, task_id, worker_id, attempt, length, checksum = HEADER.unpack_from(data)
    if version != VERSION:
        raise ValueError("Unsupported protocol version")
    kind = MessageType(code)
    payload = data[HEADER.size:]
    if len(payload) != length:
        raise ValueError("Invalid payload length")
    if crc32(payload) != checksum:
        raise ValueError("Payload checksum mismatch")
    if kind == MessageType.TASK_FRAGMENT:
        if length <= FRAGMENT_HEADER.size:
            raise ValueError("Invalid fragment payload length")
        index, count = FRAGMENT_HEADER.unpack_from(payload)
        chunk = payload[FRAGMENT_HEADER.size:]
        validate_fragment(index, count, chunk)
        values = (index, count, chunk)
    else:
        payload_format = PAYLOAD_FORMATS[kind]
        if length != payload_format.size:
            raise ValueError("Invalid payload length")
        values = payload_format.unpack(payload)
    packet = Packet(kind, task_id, worker_id, attempt, values)
    validate_ids(packet)
    return packet

def fragment(dispatch: Packet, *, payload: bytes | None = None,
             chunk_size: int = MAX_FRAGMENT_DATA) -> list[bytes]:
    # NEW: chunk_size = max data bytes per fragment.
    # Why: our payload is only 8 bytes, so with the fixed 492-byte limit it
    # would always fit in one fragment. A smaller value forces a real split.
    # The default keeps the old behaviour for existing callers and tests.
    """Encode a dispatch as datagrams. An explicit payload uses fragment framing.

    With no explicit payload, use the existing two-integer dispatch format.
    An explicit payload is opaque application data returned by reassemble().
    """
    if dispatch.kind != MessageType.TASK_DISPATCH:
        raise ValueError("Only task dispatches can be fragmented")
    if payload is None:
        return [encode_packet(dispatch)]

    # NEW: reject invalid sizes.
    # Why: 0 would divide by zero, and more than 492 would exceed the
    # 512-byte packet limit.
    if not 1 <= chunk_size <= MAX_FRAGMENT_DATA:
        raise ValueError("Invalid fragment chunk size")

    # CHANGED: MAX_FRAGMENT_DATA -> chunk_size (ceiling division).
    # Example: 8 bytes with chunk_size=4 gives 2 fragments.
    count = (len(payload) + chunk_size - 1) // chunk_size
    if not 1 <= count <= MAX_FRAGMENT_COUNT:
        raise ValueError("Invalid payload size for fragmentation")

    datagrams = []
    # CHANGED: the step and the slice use chunk_size too.
    # Why: they must match `count`, otherwise the fragment numbers are wrong.
    for index, offset in enumerate(range(0, len(payload), chunk_size), start=1):
        chunk = payload[offset:offset + chunk_size]
        packet = Packet(
            MessageType.TASK_FRAGMENT, dispatch.task_id, dispatch.worker_id,
            dispatch.attempt, (index, count, chunk),
        )
        datagrams.append(encode_packet(packet))
    return datagrams


def reassemble(fragments: Iterable[Packet]) -> bytes | None:
    """Join decoded fragments from one dispatch attempt, or return None if incomplete."""
    identity = None
    chunks = {}
    for packet in fragments:
        if packet.kind != MessageType.TASK_FRAGMENT:
            raise ValueError("Expected task fragments")
        validate_ids(packet)
        index, count, chunk = packet.values
        validate_fragment(index, count, chunk)
        fragment_identity = (packet.task_id, packet.worker_id, packet.attempt, count)
        if identity is None:
            identity = fragment_identity
        elif identity != fragment_identity:
            raise ValueError("Fragments belong to different dispatches or disagree on count")
        if chunks.setdefault(index, chunk) != chunk:
            raise ValueError("Conflicting data for the same fragment number")

    if identity is None or len(chunks) != identity[-1]:
        return None
    return b"".join(chunks[index] for index in range(1, identity[-1] + 1))
