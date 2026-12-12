"""Evaluasi statistik multi-replikasi (Tahap 6) dengan Pandas dan Matplotlib."""

import argparse
import glob
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd


def load_stage6_summaries(raw_logs_dir: str) -> pd.DataFrame:
    """Muat seluruh hasil summary replikasi Tahap 6 (stage6_*_summary.csv)."""
    pattern = os.path.join(raw_logs_dir, "stage6_*_summary.csv")
    files = sorted(glob.glob(pattern))
    if not files:
        raise FileNotFoundError(f"Tidak ditemukan file stage6_*_summary.csv di {raw_logs_dir}")

    df = pd.concat([pd.read_csv(f) for f in files], ignore_index=True)
    if "central_cpu_util_pct" not in df.columns:
        df["central_cpu_util_pct"] = (df["central_cpu_time_s"] / df["duration_s"]) * 100.0
    return df.sort_values(["mode", "experiment_name"]).reset_index(drop=True)


def compute_summary_stats(df: pd.DataFrame) -> pd.DataFrame:
    """Hitung rata-rata dan standar deviasi per arsitektur dari seluruh replikasi."""
    metrics = [
        "total_raw_msgs",
        "total_central_msgs_in",
        "msg_reduction_pct",
        "total_raw_bytes",
        "total_central_bytes_in",
        "byte_reduction_pct",
        "avg_edge_proc_ms",
        "avg_central_proc_ms",
        "avg_last_raw_latency_ms",
        "avg_win_end_latency_ms",
        "throughput_raw_msgs_s",
        "central_cpu_time_s",
        "central_cpu_util_pct",
    ]
    rows = []
    for mode in ("centralized", "distributed"):
        sub = df[df["mode"] == mode]
        if sub.empty:
            continue
        row: dict[str, object] = {"mode": mode, "replications": int(len(sub))}
        for m in metrics:
            row[f"{m}_mean"] = round(float(sub[m].mean()), 4)
            row[f"{m}_std"] = round(float(sub[m].std(ddof=1)) if len(sub) > 1 else 0.0, 4)
        rows.append(row)
    return pd.DataFrame(rows)


def generate_stage6_charts(df: pd.DataFrame, stats_df: pd.DataFrame, results_dir: str) -> list[str]:
    """Buat 3 grafik perbandingan statistik (Mean ± Std Dev) pada resolusi 300 DPI."""
    os.makedirs(results_dir, exist_ok=True)
    saved: list[str] = []

    modes = ["centralized", "distributed"]
    labels = ["Centralized", "Distributed Edge"]
    colors = ["#d9534f", "#2b8cbe"]
    x = np.arange(len(modes))

    def _mean_std(col: str) -> tuple[list[float], list[float]]:
        means, stds = [], []
        for m in modes:
            sub = stats_df[stats_df["mode"] == m]
            means.append(float(sub[f"{col}_mean"].iloc[0]) if not sub.empty else 0.0)
            stds.append(float(sub[f"{col}_std"].iloc[0]) if not sub.empty else 0.0)
        return means, stds

    # Chart 1: End-to-End Latency & Central Processing Time
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.5))
    lat_m, lat_s = _mean_std("avg_last_raw_latency_ms")
    proc_m, proc_s = _mean_std("avg_central_proc_ms")

    axes[0].bar(x, lat_m, yerr=lat_s, capsize=6, color=colors, width=0.5)
    axes[0].set_title("End-to-End Latency (Mean ± Std)")
    axes[0].set_xticks(x)
    axes[0].set_xticklabels(labels)
    axes[0].set_ylabel("Latency (ms)")
    axes[0].grid(axis="y", linestyle="--", alpha=0.4)

    axes[1].bar(x, proc_m, yerr=proc_s, capsize=6, color=colors, width=0.5)
    axes[1].set_title("Central Server Processing Time (Mean ± Std)")
    axes[1].set_xticks(x)
    axes[1].set_xticklabels(labels)
    axes[1].set_ylabel("Processing Time (ms / window)")
    axes[1].grid(axis="y", linestyle="--", alpha=0.4)

    plt.tight_layout()
    p1 = os.path.join(results_dir, "stage6_chart_1_latency_processing.png")
    fig.savefig(p1, dpi=300)
    plt.close(fig)
    saved.append(p1)

    # Chart 2: Throughput & Central CPU Utilization
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.5))
    tp_m, tp_s = _mean_std("throughput_raw_msgs_s")
    cpu_m, cpu_s = _mean_std("central_cpu_util_pct")

    axes[0].bar(x, tp_m, yerr=tp_s, capsize=6, color=colors, width=0.5)
    axes[0].set_title("System Throughput (Mean ± Std)")
    axes[0].set_xticks(x)
    axes[0].set_xticklabels(labels)
    axes[0].set_ylabel("Throughput (raw msg/s)")
    axes[0].grid(axis="y", linestyle="--", alpha=0.4)

    axes[1].bar(x, cpu_m, yerr=cpu_s, capsize=6, color=colors, width=0.5)
    axes[1].set_title("Central Server CPU Utilization (Mean ± Std)")
    axes[1].set_xticks(x)
    axes[1].set_xticklabels(labels)
    axes[1].set_ylabel("CPU Utilization (% of 1 core)")
    axes[1].grid(axis="y", linestyle="--", alpha=0.4)

    plt.tight_layout()
    p2 = os.path.join(results_dir, "stage6_chart_2_throughput_cpu.png")
    fig.savefig(p2, dpi=300)
    plt.close(fig)
    saved.append(p2)

    # Chart 3: Data Reduction (Messages & Bytes to Central Server)
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.5))
    msg_m, msg_s = _mean_std("total_central_msgs_in")
    byte_m, byte_s = _mean_std("total_central_bytes_in")
    kb_m = [v / 1024.0 for v in byte_m]
    kb_s = [v / 1024.0 for v in byte_s]
    msg_red_m, _ = _mean_std("msg_reduction_pct")
    byte_red_m, _ = _mean_std("byte_reduction_pct")

    b1 = axes[0].bar(x, msg_m, yerr=msg_s, capsize=6, color=colors, width=0.5)
    axes[0].text(b1[1].get_x() + b1[1].get_width() / 2, msg_m[1], f"-{msg_red_m[1]:.1f}%", ha="center", va="bottom", fontweight="bold")
    axes[0].set_title("Pesan Diterima Central Server")
    axes[0].set_xticks(x)
    axes[0].set_xticklabels(labels)
    axes[0].set_ylabel("Jumlah Pesan")
    axes[0].grid(axis="y", linestyle="--", alpha=0.4)

    b2 = axes[1].bar(x, kb_m, yerr=kb_s, capsize=6, color=colors, width=0.5)
    axes[1].text(b2[1].get_x() + b2[1].get_width() / 2, kb_m[1], f"-{byte_red_m[1]:.1f}%", ha="center", va="bottom", fontweight="bold")
    axes[1].set_title("Volume Data ke Central Server")
    axes[1].set_xticks(x)
    axes[1].set_xticklabels(labels)
    axes[1].set_ylabel("Volume Data (KB)")
    axes[1].grid(axis="y", linestyle="--", alpha=0.4)

    plt.tight_layout()
    p3 = os.path.join(results_dir, "stage6_chart_3_data_reduction.png")
    fig.savefig(p3, dpi=300)
    plt.close(fig)
    saved.append(p3)

    # Chart 4: Dashboard Ringkas 2x2 untuk Slide Presentasi
    fig, axes = plt.subplots(2, 2, figsize=(11, 8))
    kb_m = [v / 1024.0 for v in byte_m]
    kb_s = [v / 1024.0 for v in byte_s]

    axes[0, 0].bar(x, kb_m, yerr=kb_s, capsize=6, color=colors, width=0.5)
    axes[0, 0].text(
        x[1],
        kb_m[1],
        f"-{byte_red_m[1]:.1f}%",
        ha="center",
        va="bottom",
        fontsize=9,
        fontweight="bold",
    )
    axes[0, 0].set_title("Volume Data ke Central Server (KB)")
    axes[0, 0].set_xticks(x)
    axes[0, 0].set_xticklabels(labels)
    axes[0, 0].set_ylabel("KB")
    axes[0, 0].grid(axis="y", linestyle="--", alpha=0.4)

    axes[0, 1].bar(x, proc_m, yerr=proc_s, capsize=6, color=colors, width=0.5)
    axes[0, 1].set_title("Central Processing Time (ms / window)")
    axes[0, 1].set_xticks(x)
    axes[0, 1].set_xticklabels(labels)
    axes[0, 1].set_ylabel("ms")
    axes[0, 1].grid(axis="y", linestyle="--", alpha=0.4)

    axes[1, 0].bar(x, cpu_m, yerr=cpu_s, capsize=6, color=colors, width=0.5)
    axes[1, 0].set_title("Central Server CPU Utilization (%)")
    axes[1, 0].set_xticks(x)
    axes[1, 0].set_xticklabels(labels)
    axes[1, 0].set_ylabel("% of 1 core")
    axes[1, 0].grid(axis="y", linestyle="--", alpha=0.4)

    win_lat_m, win_lat_s = _mean_std("avg_win_end_latency_ms")
    axes[1, 1].bar(
        x[0], win_lat_m[0], yerr=win_lat_s[0], capsize=6, color=colors[0], width=0.5, label="Centralized Processing"
    )
    axes[1, 1].bar(
        x[1], win_lat_m[1], yerr=win_lat_s[1], capsize=6, color=colors[1], width=0.5, label="Distributed Edge Processing"
    )
    axes[1, 1].set_title("Window-End Latency (window_end_latency_ms)")
    axes[1, 1].set_xticks(x)
    axes[1, 1].set_xticklabels(labels)
    axes[1, 1].set_ylabel("Latency (ms)")
    axes[1, 1].legend(fontsize=8, loc="upper left")
    axes[1, 1].grid(axis="y", linestyle="--", alpha=0.4)

    fig.suptitle(
        "Perbandingan Centralized vs Distributed Edge (N=5 Replikasi, Mean ± Std)",
        fontsize=12,
        fontweight="bold",
    )
    plt.tight_layout()
    p4 = os.path.join(results_dir, "stage6_summary_dashboard.png")
    fig.savefig(p4, dpi=300)
    plt.close(fig)
    saved.append(p4)

    return saved


def evaluate_stage6(raw_logs_dir: str, results_dir: str) -> tuple[pd.DataFrame, pd.DataFrame, str, str, list[str]]:
    df = load_stage6_summaries(raw_logs_dir)
    stats_df = compute_summary_stats(df)
    os.makedirs(results_dir, exist_ok=True)
    reps_path = os.path.join(results_dir, "stage6_replications.csv")
    stats_path = os.path.join(results_dir, "stage6_summary_stats.csv")
    df.to_csv(reps_path, index=False)
    stats_df.to_csv(stats_path, index=False)
    charts = generate_stage6_charts(df, stats_df, results_dir)
    return df, stats_df, reps_path, stats_path, charts


def main() -> None:
    parser = argparse.ArgumentParser(description="Evaluasi statistik eksperimen Tahap 6")
    parser.add_argument("--raw-logs", default="data/raw_logs", help="Direktori CSV log")
    parser.add_argument("--results", default="data/results", help="Direktori hasil evaluasi")
    args = parser.parse_args()

    df, stats_df, reps_path, stats_path, charts = evaluate_stage6(args.raw_logs, args.results)

    print("\n=== DATA PER REPLIKASI (AKTUAL) ===")
    rep_cols = [
        "experiment_name",
        "mode",
        "total_raw_msgs",
        "total_central_msgs_in",
        "msg_reduction_pct",
        "byte_reduction_pct",
        "avg_central_proc_ms",
        "avg_last_raw_latency_ms",
        "throughput_raw_msgs_s",
        "central_cpu_util_pct",
    ]
    print(df[rep_cols].to_string(index=False))

    print("\n=== RINGKASAN STATISTIK (MEAN & STD) ===")
    print(stats_df.to_string(index=False))
    print(f"\nCSV Replikasi : {reps_path}")
    print(f"CSV Statistik : {stats_path}")
    for c in charts:
        print(f"Grafik        : {c}")


if __name__ == "__main__":
    main()
