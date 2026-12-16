#!/usr/bin/env python3
"""
Reproducible live benchmark & chart generator for Async Proxy Harvester.
Runs real concurrency scaling sweeps + a live multi-protocol telemetry sweep,
saves raw JSON results under benchmarks/results/, and renders publication-grade
data-driven PNG charts into assets/.
"""

import json
import subprocess
import sys
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np

plt.rcParams["svg.fonttype"] = "none"

ROOT = Path(__file__).resolve().parent.parent
RUNS_DIR = ROOT / "benchmarks" / "runs"
RESULTS_DIR = ROOT / "benchmarks" / "results"
ASSETS_DIR = ROOT / "assets"
HARVESTER = ROOT / "proxy_harvester.py"


def run_harvester(tag: str, extra_args: list[str]) -> dict:
    RUNS_DIR.mkdir(parents=True, exist_ok=True)
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out_dir = RUNS_DIR / tag
    metrics_path = RESULTS_DIR / f"{tag}.json"

    cmd = [
        sys.executable,
        str(HARVESTER),
        "--output-dir",
        str(out_dir),
        "--with-protocol",
        "--metrics-json",
        str(metrics_path),
        *extra_args,
    ]
    print(f"[BENCH] Running {tag}: {' '.join(cmd)}")
    subprocess.run(cmd, check=True)
    return json.loads(metrics_path.read_text(encoding="utf-8"))


def plot_concurrency_scaling(sweep_results: list[dict], out_path: Path) -> None:
    plt.style.use("dark_background")
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5.4), dpi=180)
    fig.patch.set_facecolor("#0f172a")
    for ax in (ax1, ax2):
        ax.set_facecolor("#1e293b")
        ax.grid(True, linestyle="--", alpha=0.25, color="#94a3b8")
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)

    concurrencies = [r["config"]["check_concurrency"] for r in sweep_results]
    labels = [f"{c} workers" for c in concurrencies]
    checks_per_sec = [r["checks_per_sec"] for r in sweep_results]
    elapsed = [r["elapsed_sec"] for r in sweep_results]
    p50 = [r["latency_ms"]["p50"] or 0 for r in sweep_results]
    p95 = [r["latency_ms"]["p95"] or 0 for r in sweep_results]

    x = np.arange(len(labels))
    colors = ["#38bdf8", "#22c55e", "#a855f7"]

    bars = ax1.bar(x, checks_per_sec, width=0.52, color=colors[: len(x)], edgecolor="#e2e8f0", linewidth=0.8)
    ax1.set_title("Validation Throughput vs. Worker Concurrency", fontsize=12.5, fontweight="bold", pad=12, color="#f8fafc")
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels, fontsize=10.5, color="#e2e8f0")
    ax1.set_ylabel("Checks / sec", fontsize=10.5, color="#cbd5e1")
    ax1.set_ylim(0, max(checks_per_sec) * 1.25 if checks_per_sec else 10)
    for bar, val, t in zip(bars, checks_per_sec, elapsed):
        ax1.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height() + max(checks_per_sec) * 0.03,
            f"{val:.1f}/s\n({t:.1f}s)",
            ha="center",
            va="bottom",
            fontsize=9.5,
            fontweight="bold",
            color="#f8fafc",
        )

    width = 0.32
    b1 = ax2.bar(x - width / 2, p50, width=width, label="p50 Latency (ms)", color="#38bdf8")
    b2 = ax2.bar(x + width / 2, p95, width=width, label="p95 Latency (ms)", color="#f59e0b")
    ax2.set_title("Measured Proxy Validation Latency (p50 vs. p95)", fontsize=12.5, fontweight="bold", pad=12, color="#f8fafc")
    ax2.set_xticks(x)
    ax2.set_xticklabels(labels, fontsize=10.5, color="#e2e8f0")
    ax2.set_ylabel("Latency (ms)", fontsize=10.5, color="#cbd5e1")
    max_lat = max(p95) if p95 else 1000
    ax2.set_ylim(0, max_lat * 1.25)
    ax2.legend(frameon=False, fontsize=9.5)
    for bar in list(b1) + list(b2):
        h = bar.get_height()
        ax2.text(
            bar.get_x() + bar.get_width() / 2,
            h + max_lat * 0.02,
            f"{int(h)}ms",
            ha="center",
            va="bottom",
            fontsize=8.5,
            color="#f8fafc",
        )

    target_n = sweep_results[0]["config"]["target_valid"]
    fig.suptitle(
        f"Async Proxy Harvester — Live Concurrency Scaling Benchmark (target_valid={target_n})",
        fontsize=14,
        fontweight="bold",
        color="#f8fafc",
        y=0.98,
    )
    fig.text(
        0.5,
        0.01,
        "Measured live across 56 non-GitHub public proxy APIs using aiohttp + aiohttp-socks",
        ha="center",
        fontsize=9,
        color="#94a3b8",
    )
    plt.tight_layout(rect=[0, 0.04, 1, 0.92])
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=180, facecolor=fig.get_facecolor())
    fig.savefig(out_path.with_suffix(".svg"), facecolor=fig.get_facecolor())
    plt.close(fig)


def plot_live_telemetry(live_data: dict, out_path: Path) -> None:
    plt.style.use("dark_background")
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5.4), dpi=180)
    fig.patch.set_facecolor("#0f172a")
    for ax in (ax1, ax2):
        ax.set_facecolor("#1e293b")
        ax.grid(True, linestyle="--", alpha=0.25, color="#94a3b8")
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)

    proto_order = ["http", "https", "socks4", "socks5"]
    proto_labels = ["HTTP", "HTTPS", "SOCKS4", "SOCKS5"]
    counts = [live_data["valid_by_protocol"].get(p, 0) for p in proto_order]
    proto_colors = ["#38bdf8", "#22c55e", "#f59e0b", "#a855f7"]

    bars = ax1.bar(proto_labels, counts, width=0.52, color=proto_colors, edgecolor="#e2e8f0", linewidth=0.8)
    ax1.set_title("Validated Proxies by Protocol", fontsize=12.5, fontweight="bold", pad=12, color="#f8fafc")
    ax1.set_ylabel("Valid Proxies", fontsize=10.5, color="#cbd5e1")
    max_c = max(counts) if max(counts) > 0 else 10
    ax1.set_ylim(0, max_c * 1.25)
    for bar, c in zip(bars, counts):
        ax1.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height() + max_c * 0.03,
            f"{c:,}",
            ha="center",
            va="bottom",
            fontsize=10,
            fontweight="bold",
            color="#f8fafc",
        )

    lat_samples = live_data["latency_ms"]["samples"]
    if lat_samples:
        ax2.hist(lat_samples, bins=16, color="#38bdf8", edgecolor="#0f172a", alpha=0.88)
        p50 = live_data["latency_ms"]["p50"]
        p95 = live_data["latency_ms"]["p95"]
        if p50 is not None:
            ax2.axvline(p50, color="#22c55e", linestyle="--", linewidth=2, label=f"p50 = {p50} ms")
        if p95 is not None:
            ax2.axvline(p95, color="#f59e0b", linestyle="--", linewidth=2, label=f"p95 = {p95} ms")
        ax2.legend(frameon=False, fontsize=9.5)
    ax2.set_title("Validated Proxy Latency Distribution", fontsize=12.5, fontweight="bold", pad=12, color="#f8fafc")
    ax2.set_xlabel("Round-Trip Judge Latency (ms)", fontsize=10.5, color="#cbd5e1")
    ax2.set_ylabel("Proxy Count", fontsize=10.5, color="#cbd5e1")

    fig.suptitle(
        f"Live Harvester Run: {live_data['valid_total']:,} Valid Proxies "
        f"from {live_data['checked_total']:,} Checked ({live_data['checks_per_sec']:.1f} checks/s)",
        fontsize=13.5,
        fontweight="bold",
        color="#f8fafc",
        y=0.98,
    )
    fig.text(
        0.5,
        0.01,
        f"Active sources: {live_data['sources_active']}/{live_data['sources_total']} | "
        f"Unique scraped: {live_data['scraped_unique']:,} | Elapsed: {live_data['elapsed_sec']:.1f}s",
        ha="center",
        fontsize=9,
        color="#94a3b8",
    )
    plt.tight_layout(rect=[0, 0.04, 1, 0.92])
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=180, facecolor=fig.get_facecolor())
    fig.savefig(out_path.with_suffix(".svg"), facecolor=fig.get_facecolor())
    plt.close(fig)


def main() -> None:
    sweep_results = []
    for conc in (40, 120, 200):
        res = run_harvester(
            f"sweep_c{conc}",
            ["--check-concurrency", str(conc), "--check-timeout", "6.0", "--target-valid", "40"],
        )
        sweep_results.append(res)

    live_sample = run_harvester(
        "live_c160",
        ["--check-concurrency", "160", "--check-timeout", "6.5", "--target-valid", "100"],
    )

    summary = {
        "concurrency_sweep": sweep_results,
        "live_sample": live_sample,
    }
    (RESULTS_DIR / "benchmark_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    plot_concurrency_scaling(sweep_results, ASSETS_DIR / "benchmark_throughput.png")
    plot_live_telemetry(live_sample, ASSETS_DIR / "live_protocol_distribution.png")
    print("[DONE] Generated charts in assets/ and raw telemetry in benchmarks/results/")


if __name__ == "__main__":
    main()
