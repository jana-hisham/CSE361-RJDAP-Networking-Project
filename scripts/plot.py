#!/usr/bin/env python3
"""plot.py - reads results/stats.csv (and results/runs.csv) and generates
reproducible Phase 2/3 PNG charts under results/plots/ (Part 5).

usage: python scripts/plot.py [--results results]
"""
import argparse
import re
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
SCENARIO_ORDER = ["baseline", "crash", "loss10", "delay150"]


def ordered_scenarios(scenarios):
    present = list(dict.fromkeys(scenarios))
    ordered = [s for s in SCENARIO_ORDER if s in present]
    extras = sorted(s for s in present if s not in ordered)
    return ordered + extras


def get_series(stats, scenarios, metric):
    sub = stats[stats["metric"] == metric].set_index("scenario")
    med, low, high = [], [], []
    for s in scenarios:
        if s in sub.index:
            row = sub.loc[s]
            m = float(row["median"])
            med.append(m)
            low.append(max(0.0, m - float(row["min"])))
            high.append(max(0.0, float(row["max"]) - m))
        else:
            med.append(0.0)
            low.append(0.0)
            high.append(0.0)
    return med, [low, high]


def bar_with_minmax(scenarios, med, yerr, ylabel, title, out_path, color="#2b6cb0"):
    fig, ax = plt.subplots(figsize=(7.5, 4.5))
    x = range(len(scenarios))
    bars = ax.bar(x, med, yerr=yerr, capsize=5, color=color, edgecolor="black", alpha=0.88)
    ax.set_xticks(list(x))
    ax.set_xticklabels(scenarios)
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    for bar, val in zip(bars, med):
        ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height(),
                f"{val:.2f}" if val < 100 else f"{val:.0f}",
                ha="center", va="bottom", fontsize=9)
    fig.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def grouped_bar(scenarios, series_list, ylabel, title, out_path):
    fig, ax = plt.subplots(figsize=(8, 4.5))
    n = len(series_list)
    width = 0.72 / n
    xs = list(range(len(scenarios)))
    for idx, (label, med, yerr, color) in enumerate(series_list):
        offset = (idx - (n - 1) / 2) * width
        pos = [x + offset for x in xs]
        bars = ax.bar(pos, med, width=width, yerr=yerr, capsize=4,
                      label=label, color=color, edgecolor="black", alpha=0.88)
        for bar, val in zip(bars, med):
            ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height(),
                    f"{val:.0f}", ha="center", va="bottom", fontsize=8)
    ax.set_xticks(xs)
    ax.set_xticklabels(scenarios)
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.legend()
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    fig.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def plot_loss_sweep(stats, out_path):
    loss_points = []
    if "baseline" in stats["scenario"].values:
        loss_points.append((0, "baseline"))
    for s in sorted(stats["scenario"].unique()):
        m = re.fullmatch(r"loss(\d+)", s)
        if m:
            loss_points.append((int(m.group(1)), s))
    loss_points.sort()
    if len(loss_points) < 2:
        return False

    pcts = [p for p, _ in loss_points]
    names = [n for _, n in loss_points]
    reass_med, reass_err = get_series(stats, names, "reassigned")
    dup_med, dup_err = get_series(stats, names, "dups_dropped")

    fig, ax = plt.subplots(figsize=(7.5, 4.5))
    ax.errorbar(pcts, reass_med, yerr=reass_err, marker="o", capsize=5,
                label="Reassigned tasks", color="#dd6b20", linewidth=2)
    ax.errorbar(pcts, dup_med, yerr=dup_err, marker="s", capsize=5,
                label="Duplicate results dropped", color="#3182ce", linewidth=2)
    ax.set_xlabel("Simulated Packet Loss (%)")
    ax.set_ylabel("Count (median with min-max)")
    ax.set_title("Network Loss vs. Reassignments & Duplicate Suppression")
    ax.set_xticks(pcts)
    ax.legend()
    ax.grid(True, linestyle="--", alpha=0.4)
    fig.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)
    return True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default=str(ROOT / "results"))
    args = ap.parse_args()

    res = Path(args.results)
    stats_path = res / "stats.csv"
    if not stats_path.exists():
        raise SystemExit(f"{stats_path} not found - run scripts/aggregate.py first")

    stats = pd.read_csv(stats_path)
    if stats.empty:
        raise SystemExit(f"{stats_path} is empty")

    plots_dir = res / "plots"
    plots_dir.mkdir(parents=True, exist_ok=True)
    scenarios = ordered_scenarios(stats["scenario"].tolist())

    generated = []

    med, yerr = get_series(stats, scenarios, "completion_s")
    p = plots_dir / "completion_time_by_scenario.png"
    bar_with_minmax(
        scenarios, med, yerr,
        ylabel="Total Completion Time (s)",
        title="RJDAP Completion Time by Scenario (median, min-max)",
        out_path=p, color="#2b6cb0",
    )
    generated.append(p)

    r_med, r_err = get_series(stats, scenarios, "reassigned")
    d_med, d_err = get_series(stats, scenarios, "dups_dropped")
    p = plots_dir / "reassignments_and_duplicates.png"
    grouped_bar(
        scenarios,
        [("Reassigned tasks", r_med, r_err, "#dd6b20"),
         ("Duplicate results dropped", d_med, d_err, "#3182ce")],
        ylabel="Count (median, min-max)",
        title="Reassignments and Duplicate Suppression by Scenario",
        out_path=p,
    )
    generated.append(p)

    med, yerr = get_series(stats, scenarios, "idle_mean_ms")
    p = plots_dir / "worker_idle_time.png"
    bar_with_minmax(
        scenarios, med, yerr,
        ylabel="Mean Worker Idle Time (ms)",
        title="Worker Idle Time by Scenario (median, min-max)",
        out_path=p, color="#38a169",
    )
    generated.append(p)

    rx_med, rx_err = get_series(stats, scenarios, "result_retx")
    ms_med, ms_err = get_series(stats, scenarios, "max_sends")
    p = plots_dir / "retransmissions_by_scenario.png"
    grouped_bar(
        scenarios,
        [("Total result retransmissions", rx_med, rx_err, "#805ad5"),
         ("Max sends per task", ms_med, ms_err, "#e53e3e")],
        ylabel="Count (median, min-max)",
        title="Result Retransmissions and Max Sends per Task",
        out_path=p,
    )
    generated.append(p)

    sweep_path = plots_dir / "loss_vs_reassignments.png"
    if plot_loss_sweep(stats, sweep_path):
        generated.append(sweep_path)

    for g in generated:
        print(f"wrote {g}")


if __name__ == "__main__":
    main()
