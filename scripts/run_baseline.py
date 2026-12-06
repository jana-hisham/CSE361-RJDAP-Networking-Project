#!/usr/bin/env python3
# scripts/run_baseline.py   usage: python scripts/run_baseline.py --run 1 --pcap
import argparse, signal, shutil, subprocess, sys, time
from pathlib import Path

ap = argparse.ArgumentParser()
ap.add_argument("--scenario", default="baseline")
ap.add_argument("--run", type=int, default=1)
ap.add_argument("--tasks", type=int, default=1000)
ap.add_argument("--port", type=int, default=9000)
ap.add_argument("--seed", type=int, default=42)
ap.add_argument("--timeout", type=int, default=300)
ap.add_argument("--pcap", action="store_true")
a = ap.parse_args()

out = Path("results") / a.scenario / f"run{a.run}"
out.mkdir(parents=True, exist_ok=True)
py = sys.executable

cap = None
if a.pcap and shutil.which("tcpdump"):        # Linux; on Windows use Wireshark
    cap = subprocess.Popen(["tcpdump", "-i", "lo", "-w", str(out/"capture.pcap"),
                            "udp", "port", str(a.port)])
    time.sleep(1)

srv = subprocess.Popen(
    [py, "src/server.py", "--port", str(a.port), "--tasks", str(a.tasks),
     "--seed", str(a.seed), "--min-workers", "4", "--log-dir", str(out)],
    stdout=open(out/"server.out", "w"), stderr=subprocess.STDOUT)
time.sleep(1)

workers = [subprocess.Popen(
    [py, "src/worker.py", "--server", f"127.0.0.1:{a.port}",
    "--log-dir", str(out)],
    stdout=open(out/f"worker{i}.out", "w"), stderr=subprocess.STDOUT)
    for i in range(1, 5)]

try:
    srv.wait(timeout=a.timeout)
except subprocess.TimeoutExpired:
    print("TIMEOUT: server did not finish"); srv.kill()
finally:
    for w in workers: w.terminate()
    time.sleep(1)
    if cap: cap.send_signal(signal.SIGINT); cap.wait()

subprocess.run([py, "src/analyze.py", str(out)])