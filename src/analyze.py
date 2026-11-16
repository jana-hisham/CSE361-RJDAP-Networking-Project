#!/usr/bin/env python3
"""analyze.py - turns one run directory into metrics + PASS/FAIL (Part 5).
usage: python src/analyze.py results/baseline/run1 [--expected 1000] [--scenario baseline --run 1]
"""
import argparse, csv, glob, os, sys
import pandas as pd


def analyze(d, expected_tasks=1000):
    srv = pd.read_csv(os.path.join(d, "server_events.csv"))
    m = {}
    disp = srv[srv.event == "DISPATCH"]
    acc = srv[srv.event == "RESULT_ACCEPTED"]
    m["total_completion_time_s"] = (acc.ts.max() - disp.ts.min()) if len(acc) and len(disp) else float("nan")
    m["reassigned_task_count"] = int((srv.event == "REASSIGN").sum())
    m["duplicate_results_dropped"] = int((srv.event == "RESULT_DUP_DROPPED").sum())
    m["workers_declared_dead"] = int((srv.event == "WORKER_DEAD").sum())

    per_task = acc.groupby("task_id").size()
    m["tasks_completed"] = int(len(per_task))
    m["tasks_counted_more_than_once"] = int((per_task > 1).sum())

    # worker side: duplicate executions + idle time
    idle, execs = {}, []
    for f in sorted(glob.glob(os.path.join(d, "worker*_events.csv"))):
        w = pd.read_csv(f)
        if w.empty:
            continue
        e = w[w.event == "EXEC"]
        execs.append(e)
        joined = w[w.event == "WORKER_JOINED"].worker_id.dropna()
        ids = w.worker_id.dropna()
        ids = ids[ids > 0]
        if joined.empty and ids.empty:
            continue  # This process never registered with the server.
        wid = int(joined.iloc[-1] if not joined.empty else ids.iloc[-1])
        life = w.ts.max() - w.ts.min()
        durations = w[w.event == "EXEC_DURATION_MS"]
        # Older logs contain results, not execution durations: idle time is unknown.
        if len(durations) != len(e):
            idle[wid] = None
        else:
            busy_ms = pd.to_numeric(durations["info"], errors="raise").sum()
            idle[wid] = float(round(max(0, life * 1000 - busy_ms), 1))
    m["worker_idle_time_ms"] = idle
    if execs:
        ex = pd.concat(execs).groupby("task_id").size()
        m["duplicate_executions"] = int((ex > 1).sum())
    else:
        m["duplicate_executions"] = 0

    m["PASS_all_complete"] = m["tasks_completed"] == expected_tasks
    m["PASS_exactly_once"] = m["tasks_counted_more_than_once"] == 0
    return m


def append_summary(path, scenario, run, m):
    new = not os.path.exists(path)
    with open(path, "a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["scenario", "run", "completion_s", "reassigned",
                        "dups_dropped", "dup_exec", "completed", "pass"])
        w.writerow([scenario, run, round(m["total_completion_time_s"], 3),
                    m["reassigned_task_count"], m["duplicate_results_dropped"],
                    m["duplicate_executions"], m["tasks_completed"],
                    m["PASS_all_complete"] and m["PASS_exactly_once"]])


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("dir")
    ap.add_argument("--expected", type=int, default=1000)
    ap.add_argument("--scenario", default=None)
    ap.add_argument("--run", type=int, default=0)
    a = ap.parse_args()
    m = analyze(a.dir, a.expected)
    for k, v in m.items():
        print(f"{k}: {v}")
    if a.scenario:
        append_summary(os.path.join("results", "summary.csv"), a.scenario, a.run, m)
    ok = m["PASS_all_complete"] and m["PASS_exactly_once"]
    print("VERDICT:", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)
