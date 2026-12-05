
import random
import socket
import threading


class LossyProxy:
    def __init__(self, server_addr, loss_up=0.0, loss_down=0.0,
                 delay_up_ms=0, delay_down_ms=0, seed=42):
        self.server_addr = server_addr
        self.loss = {"up": loss_up, "down": loss_down}
        self.delay = {"up": delay_up_ms / 1000, "down": delay_down_ms / 1000}
        self.rng = random.Random(seed)
        self.lock = threading.Lock()
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.settimeout(0.1)
        self.port = self.sock.getsockname()[1]
        self.upstreams = {}      # worker addr -> socket facing the server
        self.dropped = {"up": 0, "down": 0}
        self.forwarded = {"up": 0, "down": 0}
        self._stop = threading.Event()
        self._threads = [threading.Thread(target=self._from_workers, daemon=True)]
        for t in self._threads:
            t.start()

    def _impair(self, direction, fn):
        with self.lock:
            if self.rng.random() < self.loss[direction]:
                self.dropped[direction] += 1
                return
            self.forwarded[direction] += 1
        d = self.delay[direction]
        if d > 0:
            t = threading.Timer(d, fn)
            t.daemon = True
            t.start()
        else:
            fn()

    def _from_workers(self):
        while not self._stop.is_set():
            try:
                data, waddr = self.sock.recvfrom(2048)
            except socket.timeout:
                continue
            except ConnectionResetError:
                continue
            except OSError:
                break
            up = self.upstreams.get(waddr)
            if up is None:
                up = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                up.bind(("127.0.0.1", 0))
                up.settimeout(0.1)
                self.upstreams[waddr] = up
                t = threading.Thread(target=self._from_server, args=(up, waddr), daemon=True)
                self._threads.append(t)
                t.start()
            self._impair("up", lambda d=data, u=up: self._safe_send(u, d, self.server_addr))

    def _from_server(self, up, waddr):
        while not self._stop.is_set():
            try:
                data, _ = up.recvfrom(2048)
            except socket.timeout:
                continue
            except ConnectionResetError:
                continue
            except OSError:
                break
            self._impair("down", lambda d=data: self._safe_send(self.sock, d, waddr))

    @staticmethod
    def _safe_send(sock, data, addr):
        try:
            sock.sendto(data, addr)
        except OSError:
            pass

    def close(self):
        self._stop.set()
        for t in self._threads:
            t.join(timeout=1)
        for s in list(self.upstreams.values()) + [self.sock]:
            s.close()