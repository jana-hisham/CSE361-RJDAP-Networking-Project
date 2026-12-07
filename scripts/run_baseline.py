#!/usr/bin/env python3
"""run_baseline.py - cross-platform scenario runner. Run from ANY folder.
  python scripts/run_baseline.py --run 1                    # real server/worker
  python scripts/run_baseline.py --run 1 --stub --tasks 40  # test with stubs
"""
import argparse, shutil, signal, subprocess, sys, time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

ap = argparse.ArgumentParser()
ap.add_argument("--scenario", default="baseline")
ap.add_argument("--run", type=int, default=1)
ap.add_argument("--tasks", type=int, default=1000)
ap.add_argument("--port", type=int, default=9000)
ap.add_argument("--seed", type=int, default=42)
ap.add_argument("--timeout", type=int, default=300)
ap.add_argument("--pcap", action="store_true")
ap.add_argument("--stub", action="store_true", help="use fake server/worker")
a = ap.parse_args()

out = ROOT / "results" / a.scenario / f"run{a.run}"
out.mkdir(parents=True, exist_ok=True)
py = sys.executable
srv_script = ROOT / ("tests/stubs/stub_server.py" if a.stub else "src/server.py")
wrk_script = ROOT / ("tests/stubs/stub_worker.py" if a.stub else "src/worker.py")

cap = None
if a.pcap:
    if shutil.which("tcpdump"):
        cap = subprocess.Popen(["tcpdump", "-i", "lo", "-w", str(out / "capture.pcap"),
                                "udp", "port", str(a.port)])
        time.sleep(1)
    else:
        print("tcpdump not found - capture with Wireshark manually (udp.port==%d)" % a.port)

srv_cmd = [py, str(srv_script), "--port", str(a.port), "--tasks", str(a.tasks),
           "--seed", str(a.seed), "--log-dir", str(out)]
if not a.stub:
    srv_cmd += ["--min-workers", "4"]      # wait for all 4 workers before dispatching
srv = subprocess.Popen(srv_cmd, stdout=open(out / "server.out", "w"),
                       stderr=subprocess.STDOUT, cwd=ROOT)
time.sleep(1)

def worker_cmd(i):
    cmd = [py, str(wrk_script), "--server", f"127.0.0.1:{a.port}", "--log-dir", str(out)]
    if a.stub:                              # stub workers need an id and the task count
        cmd += ["--tasks", str(a.tasks)]
    return cmd + ["--id", str(i)]

workers = [subprocess.Popen(worker_cmd(i), stdout=open(out / f"worker{i}.out", "w"),
                            stderr=subprocess.STDOUT, cwd=ROOT) for i in range(1, 5)]

try:
    srv.wait(timeout=a.timeout)
except subprocess.TimeoutExpired:
    print("TIMEOUT: server did not finish"); srv.kill()
finally:
    time.sleep(1)
    for w in workers:
        w.terminate()
    if cap:
        cap.send_signal(signal.SIGINT); cap.wait()

r = subprocess.run([py, str(ROOT / "src/analyze.py"), str(out), "--expected", str(a.tasks),
                    "--scenario", a.scenario, "--run", str(a.run)], cwd=ROOT,
                   capture_output=True, text=True)
(out / "metrics.txt").write_text(r.stdout + r.stderr)
print(r.stdout, r.stderr)
sys.exit(r.returncode)
