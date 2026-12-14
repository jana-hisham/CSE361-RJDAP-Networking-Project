#!/usr/bin/env python3
"""aggregate.py - reads every results/<scenario>/run<N>/ folder, applies the acceptance
checks for that scenario, and writes:
   results/runs.csv   one row per run (metrics + checks)
   results/stats.csv  min / median / max per scenario and metric
Reads the raw logs (not summary.csv), so stale or duplicate summary rows cannot matter.
usage: python scripts/aggregate.py [--results results] [--expected 1000]
"""
import argparse, re, sys
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from analyze import analyze

MAX_SENDS_CAP = 10     # "about 8 retries" + first send: more than this = retrying forever
METRICS = ["completion_s", "reassigned", "dups_dropped", "dup_exec",
           "result_retx", "max_sends", "idle_mean_ms"]


def checks(scenario, m, expected):
    c = {"all_tasks_completed": m["tasks_completed"] == expected,
         "exactly_once": m["tasks_counted_more_than_once"] == 0}
    if scenario == "baseline":
        c["zero_reassignments"] = m["reassigned_task_count"] == 0
        c["zero_duplicate_executions"] = m["duplicate_executions"] == 0
    elif scenario == "crash":
        c["reassigned_after_crash"] = m["reassigned_task_count"] >= 1
    elif scenario.startswith("loss") and int(scenario[4:] or 0) >= 10:
        c["dedup_triggered"] = m["duplicate_results_dropped"] > 0
    elif scenario.startswith("delay"):
        c["bounded_retransmissions"] = m["max_result_sends_per_task"] <= MAX_SENDS_CAP
    return c


def collect(results, expected):
    rows = []
    for sdir in sorted(p for p in results.iterdir() if p.is_dir() and p.name != "plots"):
        runs = sorted(sdir.glob("run*"), key=lambda p: int(re.sub(r"\D", "", p.name) or 0))
        for rdir in runs:
            if not (rdir / "server_events.csv").exists():
                continue
            try:
                m = analyze(str(rdir), expected)
            except Exception as e:                      # empty / broken run
                print(f"skipping {rdir}: {e}")
                continue
            c = checks(sdir.name, m, expected)
            idle_all = m["worker_idle_time_ms"]
            idle = [v for v in idle_all.values() if v is not None]
            rows.append(dict(
                scenario=sdir.name, run=int(re.sub(r"\D", "", rdir.name) or 0),
                completion_s=round(m["total_completion_time_s"], 3),
                reassigned=m["reassigned_task_count"],
                dups_dropped=m["duplicate_results_dropped"],
                dup_exec=m["duplicate_executions"],
                result_retx=m["result_retransmissions"],
                max_sends=m["max_result_sends_per_task"],
                workers_dead=m["workers_declared_dead"],
                completed=m["tasks_completed"],
                idle_mean_ms=round(sum(idle) / len(idle), 1) if idle else 0.0,
                n_worker_logs=len(idle_all),
                checks_passed=all(c.values()),
                failed_checks=";".join(k for k, v in c.items() if not v)))
    return pd.DataFrame(rows)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default=str(ROOT / "results"))
    ap.add_argument("--expected", type=int, default=1000)
    a = ap.parse_args()
    res = Path(a.results)
    df = collect(res, a.expected)
    if df.empty:
        raise SystemExit("no runs found under " + str(res))
    df.to_csv(res / "runs.csv", index=False)

    stats = []
    for scen, g in df.groupby("scenario"):
        for met in METRICS:
            stats.append(dict(scenario=scen, metric=met, runs=len(g), min=g[met].min(),
                              median=g[met].median(), max=g[met].max()))
    pd.DataFrame(stats).to_csv(res / "stats.csv", index=False)

    print("\n=== median (min - max) per scenario ===")
    for scen, g in df.groupby("scenario"):
        print(f"\n{scen}  ({len(g)} runs)")
        for met in METRICS:
            print(f"  {met:14s} {g[met].median():>10.1f}  ({g[met].min():.1f} - {g[met].max():.1f})")

    print("\n=== acceptance checks ===")
    for scen, g in df.groupby("scenario"):
        ok = int(g.checks_passed.sum())
        bad = sorted({x for f in g.failed_checks.fillna("") for x in f.split(";") if x})
        print(f"{scen:12s} {ok}/{len(g)} runs pass" + (f"   FAILED: {', '.join(bad)}" if bad else ""))
    odd = df[df.n_worker_logs != 4]
    if len(odd):
        print("\nWARNING: runs with a worker-log count other than 4 (old files mixed in?):")
        print(odd[["scenario", "run", "n_worker_logs"]].to_string(index=False))
    print(f"\nwrote {res/'runs.csv'} and {res/'stats.csv'}")