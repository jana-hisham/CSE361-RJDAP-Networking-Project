import socket
import argparse
import time
import threading
import uuid
import struct

from protocol import Packet, MessageType, encode_packet, decode_packet, reassemble
from eventlog import EventLog



# Calculate the assigned task
def execute_task(start, end):
    result = 0

    for number in range(start, end):
        result = (result * 31 + number) % 1000000007

    return result


# Encode, send, and log packets
def send_packet(worker_socket, server_address, packet):
    message = encode_packet(packet)
    worker_socket.sendto(message, server_address)

    log.tx(
        packet.kind.name,
        len(message),
        packet.task_id,
        packet.worker_id,
        packet.attempt
    )


# Send a heartbeat
def send_heartbeat(worker_socket, server_address, worker_id):
    packet = Packet(
        kind=MessageType.HEARTBEAT,
        worker_id=worker_id
    )

    send_packet(worker_socket, server_address, packet)
    print(f"Worker {worker_id}: Heartbeat sent!")


# Run heartbeats separately from task processing
def heartbeat_loop():
    while not stop_heartbeat.wait(heartbeat_interval):
        try:
            send_heartbeat(worker_socket, server_address, worker_id)
        except OSError as error:
            print("Heartbeat error:", error)
            break


# Terminal arguments
parser = argparse.ArgumentParser()
parser.add_argument("--server", default="127.0.0.1:9000")
parser.add_argument("--tasks", type=int, default=1000)
parser.add_argument("--log-dir", default="results/worker_test")
parser.add_argument("--id", type=int, default=0)   # log-file label only
args = parser.parse_args()



worker_id = 0
server_ip, server_port = args.server.split(":")
server_address = (socket.gethostbyname(server_ip), int(server_port))


# Logger
log = EventLog(
    f"{args.log_dir}/worker_{uuid.uuid4().hex[:8]}_events.csv"
)
log.log("WORKER_START", worker_id=worker_id)


# UDP socket
worker_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
worker_socket.settimeout(0.1)

print(f"Worker {worker_id} started!")
print(f"Server address: {args.server}")


# Register with the server
join_packet = Packet(kind=MessageType.WORKER_JOIN)
send_packet(worker_socket, server_address, join_packet)

print("WORKER_JOIN sent!")

joined = False
last_join = time.monotonic()

heartbeat_interval = 0.4

retry_interval = 0.5
max_retry_interval = 4.0
max_result_retries = 8

pending_results = {}
pending_fragments = {}
completed_calculations = {}


# Heartbeat thread (prepared, not started yet)
stop_heartbeat = threading.Event()
heartbeat_thread = threading.Thread(target=heartbeat_loop)
join_retry_interval = 1.0

try:
    while True:
        now = time.monotonic()

        # Retry registration periodically, even after joining.
        # This allows the worker to register again if the server restarts.
        if now - last_join >= join_retry_interval:
            send_packet(worker_socket, server_address, join_packet)
            last_join = now
        # Retry results with exponential backoff
        for key, entry in list(pending_results.items()):
            packet = entry["packet"]
            sent_at = entry["sent_at"]
            retries = entry["retries"]

            delay = min(retry_interval * (2 ** retries), max_retry_interval)

            if now - sent_at >= delay:
                if retries >= max_result_retries:
                    log.log(
                        "RESULT_GIVEUP",
                        packet.task_id,
                        worker_id,
                        packet.attempt
                    )
                    del pending_results[key]
                    print(f"Giving up result for Task {key[0]}")
                    continue

                send_packet(worker_socket, server_address, packet)

                entry["sent_at"] = now
                entry["retries"] += 1

                print(f"Retrying result for Task {key[0]} "
                    f"(retry {entry['retries']}/{max_result_retries})")

        # Receive a UDP packet
        try:
            data, address = worker_socket.recvfrom(512)
        except socket.timeout:
            continue

        if address != server_address:
            continue

        # Decode and log
        try:
            packet = decode_packet(data)

            log.rx(
                packet.kind.name,
                len(data),
                packet.task_id,
                packet.worker_id,
                packet.attempt
            )

        except ValueError as error:
            print("Invalid packet:", error)
            log.log("INVALID_PACKET", info=str(error))
            continue
        # Receive and reassemble task fragments
        if packet.kind == MessageType.TASK_FRAGMENT:
            if not joined or packet.worker_id != worker_id:
                continue

            key = (packet.task_id, packet.worker_id, packet.attempt)
            index, count, chunk = packet.values

            fragments = pending_fragments.setdefault(key, {})

            # Reject conflicting fragments
            if fragments:
                existing_count = next(iter(fragments.values())).values[1]
                if existing_count != count:
                    del pending_fragments[key]
                    continue

            if index in fragments and fragments[index] != packet:
                del pending_fragments[key]
                continue

            fragments[index] = packet

            # Wait until all fragments arrive
            if len(fragments) < count:
                continue

            try:
                # Combine fragments into the original task data
                payload = reassemble(fragments.values())

                if payload is None or len(payload) != 8:
                    raise ValueError("Invalid reassembled task payload")

                start, end = struct.unpack("!ii", payload)

            except ValueError as error:
                log.log("INVALID_PACKET", info=str(error))
                del pending_fragments[key]
                continue

            del pending_fragments[key]

            # Convert back into a normal task dispatch
            packet = Packet(
                kind=MessageType.TASK_DISPATCH,
                task_id=packet.task_id,
                worker_id=packet.worker_id,
                attempt=packet.attempt,
                values=(start, end)
            )
        # Server accepts registration
        if packet.kind == MessageType.JOIN_ACCEPT:
            if not joined:
                worker_id = packet.worker_id
                joined = True

                print("Joined server successfully!")
                log.log("WORKER_JOINED", worker_id=worker_id)

                # Start heartbeat thread once.
                heartbeat_thread.start()

            else:
                old_worker_id = worker_id
                new_worker_id = packet.worker_id

                # Update only if the server assigned a different ID.
                if old_worker_id != new_worker_id:
                    worker_id = new_worker_id

                    print(
                        f"Worker ID updated: "
                        f"{old_worker_id} -> {worker_id}"
                    )
                    log.log("WORKER_ID_UPDATED", worker_id=worker_id)

                    # Update pending results to use the new worker ID.
                    for key, entry in pending_results.items():
                        old_packet = entry["packet"]

                        entry["packet"] = Packet(
                            kind=MessageType.TASK_RESULT,
                            task_id=old_packet.task_id,
                            worker_id=worker_id,
                            attempt=old_packet.attempt,
                            values=old_packet.values
                        )
        # Receive and execute task
        elif packet.kind == MessageType.TASK_DISPATCH and joined:
            if packet.worker_id != worker_id:
                continue

            key = (packet.task_id, packet.attempt)

            if key in completed_calculations:
                result = completed_calculations[key]
            else:
                start, end = packet.values
                execution_started = time.perf_counter()
                result = execute_task(start, end)
                duration_ms = (time.perf_counter() - execution_started) * 1000
                completed_calculations[key] = result
                log.log("EXEC_DURATION_MS", packet.task_id, worker_id,
                        packet.attempt, f"{duration_ms:.6f}")

                log.log(
                    "EXEC",
                    packet.task_id,
                    worker_id,
                    packet.attempt,
                    str(result)
                )

            print(f"Task {packet.task_id} result: {result}")

            # Send the calculated result
            result_packet = Packet(
                kind=MessageType.TASK_RESULT,
                task_id=packet.task_id,
                worker_id=worker_id,
                attempt=packet.attempt,
                values=(result,)
            )

            send_packet(worker_socket, server_address, result_packet)
            log.log(
                "RESULT_SENT",
                packet.task_id,
                worker_id,
                packet.attempt
            )
            pending_results[key] = {
                "packet": result_packet,
                "sent_at": time.monotonic(),
                "retries": 0,
            }
            

        # Receive acknowledgment
        elif packet.kind == MessageType.ACK_RESULT and joined:
            if packet.worker_id != worker_id:
                continue

            key = (packet.task_id, packet.attempt)

            if key in pending_results:
                del pending_results[key]

                print(f"Task {packet.task_id} acknowledged!")

                log.log(
                    "RESULT_ACKED",
                    packet.task_id,
                    worker_id,
                    packet.attempt
                )


except KeyboardInterrupt:
    print("Worker stopped.")

except ConnectionResetError:
    print("Server is no longer available. Worker stopping.")

finally:
    # Stop the heartbeat thread
    stop_heartbeat.set()

    if heartbeat_thread.is_alive():
        heartbeat_thread.join()

    log.log("WORKER_EXIT", worker_id=worker_id)
    worker_socket.close()
    log.close()
