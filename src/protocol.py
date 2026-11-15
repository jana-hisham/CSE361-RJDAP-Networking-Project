
from dataclasses import dataclass
from enum import IntEnum
from struct import Struct
from zlib import crc32

VERSION = 1
MAX_PACKET_SIZE = 512
HEADER = Struct("!BBIHHHI")


class MessageType(IntEnum):
    WORKER_JOIN = 1
    HEARTBEAT = 2
    TASK_DISPATCH = 3
    TASK_RESULT = 4
    ACK_RESULT = 5
    JOIN_ACCEPT = 6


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


def encode_packet(packet: Packet) -> bytes:
    kind = MessageType(packet.kind)
    validate_ids(packet)
    payload = PAYLOAD_FORMATS[kind].pack(*packet.values)

    if HEADER.size + len(payload) > MAX_PACKET_SIZE:
        raise ValueError("Packet exceeds 512 bytes")

    return HEADER.pack(
        VERSION, kind, packet.task_id, packet.worker_id,
        packet.attempt, len(payload), crc32(payload),
    ) + payload


def decode_packet(data: bytes) -> Packet:
    if not HEADER.size <= len(data) <= MAX_PACKET_SIZE:
        raise ValueError("Invalid packet size")

    version, code, task_id, worker_id, attempt, length, checksum = HEADER.unpack_from(data)

    if version != VERSION:
        raise ValueError("Unsupported protocol version")

    kind = MessageType(code)
    payload = data[HEADER.size:]
    payload_format = PAYLOAD_FORMATS[kind]

    if len(payload) != length or length != payload_format.size:
        raise ValueError("Invalid payload length")

    if crc32(payload) != checksum:
        raise ValueError("Payload checksum mismatch")

    packet = Packet(kind, task_id, worker_id, attempt, payload_format.unpack(payload))
    validate_ids(packet)

    return packet
