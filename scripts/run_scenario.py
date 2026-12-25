#!/usr/bin/env python3
"""run_scenario.py - wraps scripts/run_baseline.py (left unchanged) to add:
   netem on/off around a run, a mid-run worker crash, and repeated runs.

  python scripts/run_scenario.py baseline --runs 5
  python scripts/run_scenario.py crash    --runs 5
  python scripts/run_scenario.py loss10   --runs 5      (Linux, root)
  python scripts/run_scenario.py delay150 --runs 5      (Linux, root)
  python scripts/run_scenario.py loss5 --runs 5         (any loss<N> / delay<N> works)
Extra arguments after -- are passed straight to run_baseline.py:
  python scripts/run_scenario.py baseline --runs 1 -- --tasks 200 --timeout 60
Results: results/<scenario>/run<N>/ ; seed for run N = --seed + N ; pcap for runs 1-2.
"""
import argparse, os, re, shutil, signal, subprocess, sys, threading, time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def find_workers():
    """PIDs of running worker processes (Linux /proc)."""
    if not os.path.isdir("/proc"):
        return []
    pids = []
    for d in os.listdir("/proc"):
        if d.isdigit():
            try:
                cmd = open(f"/proc/{d}/cmdline", "rb").read().split(b"\0")
            except OSError:
                continue
            if any(c.endswith(b"worker.py") for c in cmd):
                pids.append(int(d))
    return sorted(pids)


def crash_worker(out, delay):
    """Wait for the workers to appear, wait `delay` s, then SIGKILL one (hard crash)."""
    deadline = time.time() + 30
    while time.time() < deadline and len(find_workers()) < 4:
        time.sleep(0.05)
    time.sleep(delay)
    pids = find_workers()
    if not pids:
        print("[crash] no worker running - nothing killed")
        return
    victim = pids[0]
    os.kill(victim, signal.SIGKILL)
    msg = f"killed worker pid={victim} at t={time.time():.6f} ({delay}s after workers started)"
    print("[crash]", msg)
    Path(out).mkdir(parents=True, exist_ok=True)
    (Path(out) / "crash.txt").write_text(msg + "\n")


def cleanup_leftovers():
    for pat in ("server.py", "worker.py"):
        try:
            subprocess.run(["pkill", "-f", pat], stderr=subprocess.DEVNULL)
        except FileNotFoundError:
            pass


def run_one(a, r, extra):
    out = ROOT / "results" / a.scenario / f"run{r}"
    cmd = [sys.executable, str(ROOT / "scripts/run_baseline.py"),
           "--scenario", a.scenario, "--run", str(r), "--seed", str(a.seed + r),
           "--port", str(a.port)]
    if r <= a.pcap_runs:
        cmd.append("--pcap")
    cmd += extra

    use_netem = re.fullmatch(r"(loss|delay)\d+", a.scenario) is not None
    shutil.rmtree(out, ignore_errors=True)      # never mix files from an older run
    cleanup_leftovers()
    if use_netem:
        subprocess.run(["bash", str(ROOT / "scripts/netem_apply.sh"), a.scenario,
                        "lo", str(a.port)], check=True)
    try:
        if a.scenario == "crash":
            threading.Thread(target=crash_worker, args=(out, a.crash_after), daemon=True).start()
        print(f"\n=== {a.scenario} run {r} (seed {a.seed + r}) ===", flush=True)
        return subprocess.run(cmd, cwd=ROOT).returncode
    finally:
        if use_netem:                       # ALWAYS remove the network rule
            subprocess.run(["bash", str(ROOT / "scripts/netem_clear.sh")])
        cleanup_leftovers()


if __name__ == "__main__":
    argv = sys.argv[1:]
    extra = []
    if "--" in argv:
        i = argv.index("--"); extra = argv[i + 1:]; argv = argv[:i]
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario", help="baseline | crash | loss<N> | delay<N>  (e.g. loss10, delay150)")
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--first-run", type=int, default=1)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--pcap-runs", type=int, default=2, help="capture pcap for runs 1..N")
    ap.add_argument("--crash-after", type=float, default=1.0,
                    help="crash scenario: seconds after workers start")
    a = ap.parse_args(argv)

    codes = [run_one(a, r, extra) for r in range(a.first_run, a.first_run + a.runs)]
    print("\nexit codes:", codes, "(0 = PASS)")
    summ = ROOT / "results" / "summary.csv"
    if summ.exists():
        print(summ.read_text())
    sys.exit(0 if all(c == 0 for c in codes) else 1)