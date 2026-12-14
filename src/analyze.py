#!/usr/bin/env python3
"""analyze.py - one run directory -> metrics + PASS/FAIL (Part 5)."""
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

    idle, execs, tx_results = {}, [], []
    for f in sorted(glob.glob(os.path.join(d, "worker*_events.csv"))):
        label = os.path.basename(f).replace("_events.csv", "")
        w = pd.read_csv(f)
        if w.empty:
            continue
        joined = w[w.event == "WORKER_JOINED"]
        ids = pd.to_numeric(joined["worker_id"], errors="coerce").dropna()
        ids = ids[ids > 0]
        if ids.empty:
            all_ids = pd.to_numeric(w["worker_id"], errors="coerce").dropna()
            ids = all_ids[all_ids > 0]
        key = int(ids.iloc[-1]) if not ids.empty else label

        e = w[w.event == "EXEC"]
        execs.append(e)
        dur = w[w.event == "EXEC_DURATION_MS"]
        if len(dur):
            busy_s = pd.to_numeric(dur["info"], errors="coerce").sum() / 1000.0
            life = m["total_completion_time_s"]
            idle[key] = float(round((life - busy_s) * 1000, 1))
        else:
            idle[key] = None
        tx_results.append(w[(w.event == "PKT_TX") &
                            (w["info"].astype(str).str.contains("type=TASK_RESULT"))])
    m["worker_idle_time_ms"] = idle
    m["duplicate_executions"] = 0
    if execs:
        ex = pd.concat(execs).groupby("task_id").size()
        m["duplicate_executions"] = int((ex > 1).sum())

    m["result_retransmissions"] = 0
    m["max_result_sends_per_task"] = 0
    if tx_results:
        sends = pd.concat(tx_results).groupby("task_id").size()
        if len(sends):
            m["result_retransmissions"] = int((sends - 1).clip(lower=0).sum())
            m["max_result_sends_per_task"] = int(sends.max())

    m["PASS_all_complete"] = m["tasks_completed"] == expected_tasks
    m["PASS_exactly_once"] = m["tasks_counted_more_than_once"] == 0
    return m


def append_summary(path, scenario, run, m):
    new = not os.path.exists(path)
    with open(path, "a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["scenario", "run", "completion_s", "reassigned", "dups_dropped",
                        "dup_exec", "result_retx", "completed", "pass"])
        w.writerow([scenario, run, round(m["total_completion_time_s"], 3),
                    m["reassigned_task_count"], m["duplicate_results_dropped"],
                    m["duplicate_executions"], m["result_retransmissions"],
                    m["tasks_completed"], m["PASS_all_complete"] and m["PASS_exactly_once"]])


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
