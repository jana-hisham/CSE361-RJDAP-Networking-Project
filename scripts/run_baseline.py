#!/usr/bin/env python3
"""Run four real workers and analyze a fresh baseline run.

python scripts/run_baseline.py --run 2
sudo python scripts/run_baseline.py --run 2 --pcap  # Linux tcpdump
Paths are resolved from the repository root, regardless of the current folder.
"""
import argparse
from contextlib import ExitStack
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]


def stop_process(proc, capture=False):
    if proc.poll() is None:
        if capture and sys.platform != "win32":
            proc.send_signal(signal.SIGINT)
        else:
            proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--scenario", default="baseline", help="output label; does not apply network impairments")
    ap.add_argument("--run", type=int, default=1)
    ap.add_argument("--tasks", type=int, default=1000)
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--seed", type=int, default=42, help="accepted for compatibility; task generation is deterministic")
    ap.add_argument("--timeout", type=float, default=300)
    ap.add_argument("--pcap", action="store_true")
    a = ap.parse_args()
    if a.tasks < 1 or a.run < 1 or a.timeout <= 0 or not 1 <= a.port <= 65535:
        ap.error("tasks, run and timeout must be positive; port must be 1..65535")
    if not a.scenario or Path(a.scenario).name != a.scenario or a.scenario in (".", ".."):
        ap.error("scenario must be a single directory name")

    out = ROOT / "results" / a.scenario / f"run{a.run}"
    try:
        out.mkdir(parents=True, exist_ok=False)
    except FileExistsError:
        ap.error(f"run directory already exists: {out}. Choose a new --run number.")

    workers = []
    srv = cap = None
    failure = None
    with ExitStack() as files:
        def launch(script, arguments, output):
            stream = files.enter_context(open(out / output, "w", encoding="utf-8"))
            return subprocess.Popen([sys.executable, "-u", str(ROOT / script), *arguments],
                                    stdout=stream, stderr=subprocess.STDOUT, cwd=ROOT)
        try:
            if a.pcap:
                if shutil.which("tcpdump"):
                    cap = subprocess.Popen(["tcpdump", "-i", "lo", "-w", str(out / "capture.pcap"),
                                            "udp", "port", str(a.port)])
                    time.sleep(1)
                    if cap.poll() is not None:
                        raise RuntimeError("tcpdump failed to start")
                else:
                    raise RuntimeError("tcpdump not found; omit --pcap or capture manually with Wireshark")
            srv = launch("src/server.py", ["--host", "127.0.0.1", "--port", str(a.port),
                         "--tasks", str(a.tasks), "--seed", str(a.seed),
                         "--min-workers", "4", "--log-dir", str(out)], "server.out")
            deadline = time.monotonic() + a.timeout
            # The server writes RUN_START after binding and initializing its log.
            while True:
                if srv.poll() is not None:
                    raise RuntimeError(f"server exited during startup ({srv.returncode}); see server.out")
                log_path = out / "server_events.csv"
                if log_path.exists() and "RUN_START" in log_path.read_text():
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError("server startup timed out")
                time.sleep(0.05)
            for i in range(1, 5):
                workers.append(launch("src/worker.py", ["--server", f"127.0.0.1:{a.port}",
                                      "--log-dir", str(out)], f"worker{i}.out"))
            while srv.poll() is None:
                if any(w.poll() is not None for w in workers):
                    raise RuntimeError("a worker exited before the server finished; see worker*.out")
                if cap is not None and cap.poll() is not None:
                    raise RuntimeError("tcpdump stopped before the run finished")
                if time.monotonic() >= deadline:
                    raise RuntimeError("server did not finish before timeout")
                time.sleep(0.05)
            if srv.returncode:
                raise RuntimeError(f"server failed ({srv.returncode}); see server.out")
        except (OSError, RuntimeError, KeyboardInterrupt) as error:
            failure = str(error) or "run interrupted"
        finally:
            if srv is not None:
                stop_process(srv)
            for worker in workers:
                stop_process(worker)
            if cap is not None:
                stop_process(cap, capture=True)

    if failure:
        report = f"VERDICT: FAIL\n{failure}\nLogs: {out}\n"
        (out / "metrics.txt").write_text(report, encoding="utf-8")
        print(report)
        return 1
    result = subprocess.run([sys.executable, str(ROOT / "src/analyze.py"), str(out),
                            "--expected", str(a.tasks), "--scenario", a.scenario,
                            "--run", str(a.run)], cwd=ROOT, capture_output=True, text=True)
    report = result.stdout + result.stderr
    (out / "metrics.txt").write_text(report, encoding="utf-8")
    print(report)
    return result.returncode


if __name__ == "__main__":
    sys.exit(main())
