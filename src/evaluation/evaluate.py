"""Modul evaluasi metrik eksperimen dan visualisasi grafik Matplotlib."""

import argparse
import glob
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

SCENARIO_ORDER = {"low": 0, "medium": 1, "high": 2}


def load_experiment_summaries(raw_logs_dir: str) -> pd.DataFrame:
    """Muat seluruh file *_summary.csv dari folder log dan urutkan berdasarkan skenario & mode."""
    pattern = os.path.join(raw_logs_dir, "*_summary.csv")
    files = sorted(glob.glob(pattern))
    if not files:
        raise FileNotFoundError(f"Tidak ditemukan file *_summary.csv di {raw_logs_dir}")

    frames = [pd.read_csv(f) for f in files]
    df = pd.concat(frames, ignore_index=True)

    # Abaikan run uji cepat (*_test) jika hasil benchmark (low/medium/high) tersedia
    benchmark_rows = df[df["experiment_name"].str.contains("^(?:low|medium|high)_", regex=True, na=False)]
    if not benchmark_rows.empty:
        df = benchmark_rows.copy()

    df["scenario"] = df["experiment_name"].apply(lambda x: str(x).rsplit("_", 1)[0])
    df["scenario_rank"] = df["scenario"].map(lambda s: SCENARIO_ORDER.get(s, 99))
    df = df.sort_values(["scenario_rank", "scenario", "mode"]).drop(columns=["scenario_rank"])
    return df.reset_index(drop=True)


def _grouped_bar_values(df: pd.DataFrame, scenarios: list[str], col: str, mode: str) -> list[float]:
    vals = []
    for sc in scenarios:
        sub = df[(df["scenario"] == sc) & (df["mode"] == mode)]
        vals.append(float(sub[col].iloc[0]) if not sub.empty else 0.0)
    return vals


def generate_charts(df: pd.DataFrame, results_dir: str) -> list[str]:
    """Buat 3 grafik perbandingan Centralized vs Distributed dalam resolusi 300 DPI."""
    os.makedirs(results_dir, exist_ok=True)
    scenarios = list(dict.fromkeys(df["scenario"].tolist()))
    x = np.arange(len(scenarios))
    width = 0.35
    saved_paths: list[str] = []

    # 1. Grafik Beban Komunikasi Central Server & Data Reduction
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.8))
    cent_msgs = _grouped_bar_values(df, scenarios, "total_central_msgs_in", "centralized")
    dist_msgs = _grouped_bar_values(df, scenarios, "total_central_msgs_in", "distributed")
    cent_kb = [v / 1024.0 for v in _grouped_bar_values(df, scenarios, "total_central_bytes_in", "centralized")]
    dist_kb = [v / 1024.0 for v in _grouped_bar_values(df, scenarios, "total_central_bytes_in", "distributed")]
    byte_red = _grouped_bar_values(df, scenarios, "byte_reduction_pct", "distributed")

    axes[0].bar(x - width / 2, cent_msgs, width, label="Centralized", color="#d9534f")
    axes[0].bar(x + width / 2, dist_msgs, width, label="Distributed Edge", color="#2b8cbe")
    axes[0].set_title("Jumlah Pesan Diterima Central Server")
    axes[0].set_xticks(x)
    axes[0].set_xticklabels([s.upper() for s in scenarios])
    axes[0].set_ylabel("Total Pesan")
    axes[0].legend()
    axes[0].grid(axis="y", linestyle="--", alpha=0.4)

    axes[1].bar(x - width / 2, cent_kb, width, label="Centralized", color="#d9534f")
    bars_d = axes[1].bar(x + width / 2, dist_kb, width, label="Distributed Edge", color="#2b8cbe")
    for idx, bar in enumerate(bars_d):
        axes[1].text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height(),
            f"-{byte_red[idx]:.1f}%",
            ha="center",
            va="bottom",
            fontsize=8,
            fontweight="bold",
        )
    axes[1].set_title("Volume Data ke Central Server & Data Reduction")
    axes[1].set_xticks(x)
    axes[1].set_xticklabels([s.upper() for s in scenarios])
    axes[1].set_ylabel("Total Data (KB)")
    axes[1].legend()
    axes[1].grid(axis="y", linestyle="--", alpha=0.4)

    plt.tight_layout()
    p1 = os.path.join(results_dir, "chart_1_data_reduction.png")
    fig.savefig(p1, dpi=300)
    plt.close(fig)
    saved_paths.append(p1)

    # 2. Grafik Processing Time & CPU Time di Central Server
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.8))
    cent_proc = _grouped_bar_values(df, scenarios, "avg_central_proc_ms", "centralized")
    dist_proc = _grouped_bar_values(df, scenarios, "avg_central_proc_ms", "distributed")
    cent_cpu = _grouped_bar_values(df, scenarios, "central_cpu_time_s", "centralized")
    dist_cpu = _grouped_bar_values(df, scenarios, "central_cpu_time_s", "distributed")

    axes[0].bar(x - width / 2, cent_proc, width, label="Centralized", color="#d9534f")
    axes[0].bar(x + width / 2, dist_proc, width, label="Distributed Edge", color="#2b8cbe")
    axes[0].set_title("Rata-rata Processing Time Central Server")
    axes[0].set_xticks(x)
    axes[0].set_xticklabels([s.upper() for s in scenarios])
    axes[0].set_ylabel("Processing Time (ms / window)")
    axes[0].legend()
    axes[0].grid(axis="y", linestyle="--", alpha=0.4)

    axes[1].bar(x - width / 2, cent_cpu, width, label="Centralized", color="#d9534f")
    axes[1].bar(x + width / 2, dist_cpu, width, label="Distributed Edge", color="#2b8cbe")
    axes[1].set_title("Total CPU Time Central Server")
    axes[1].set_xticks(x)
    axes[1].set_xticklabels([s.upper() for s in scenarios])
    axes[1].set_ylabel("CPU Time (detik)")
    axes[1].legend()
    axes[1].grid(axis="y", linestyle="--", alpha=0.4)

    plt.tight_layout()
    p2 = os.path.join(results_dir, "chart_2_processing_cpu.png")
    fig.savefig(p2, dpi=300)
    plt.close(fig)
    saved_paths.append(p2)

    # 3. Grafik End-to-End Latency & Throughput
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.8))
    cent_lat = _grouped_bar_values(df, scenarios, "avg_last_raw_latency_ms", "centralized")
    dist_lat = _grouped_bar_values(df, scenarios, "avg_last_raw_latency_ms", "distributed")
    cent_tp = _grouped_bar_values(df, scenarios, "throughput_raw_msgs_s", "centralized")
    dist_tp = _grouped_bar_values(df, scenarios, "throughput_raw_msgs_s", "distributed")

    axes[0].bar(x - width / 2, cent_lat, width, label="Centralized", color="#d9534f")
    axes[0].bar(x + width / 2, dist_lat, width, label="Distributed Edge", color="#2b8cbe")
    axes[0].set_title("Latensi (Last Raw Reading -> Central Done)")
    axes[0].set_xticks(x)
    axes[0].set_xticklabels([s.upper() for s in scenarios])
    axes[0].set_ylabel("Latency (ms)")
    axes[0].legend()
    axes[0].grid(axis="y", linestyle="--", alpha=0.4)

    axes[1].bar(x - width / 2, cent_tp, width, label="Centralized", color="#d9534f")
    axes[1].bar(x + width / 2, dist_tp, width, label="Distributed Edge", color="#2b8cbe")
    axes[1].set_title("Throughput Sistem (Raw Messages / detik)")
    axes[1].set_xticks(x)
    axes[1].set_xticklabels([s.upper() for s in scenarios])
    axes[1].set_ylabel("Throughput (msg/s)")
    axes[1].legend()
    axes[1].grid(axis="y", linestyle="--", alpha=0.4)

    plt.tight_layout()
    p3 = os.path.join(results_dir, "chart_3_latency_throughput.png")
    fig.savefig(p3, dpi=300)
    plt.close(fig)
    saved_paths.append(p3)

    return saved_paths


def evaluate(raw_logs_dir: str, results_dir: str) -> tuple[pd.DataFrame, str, list[str]]:
    """Muat log eksperimen, simpan tabel perbandingan CSV, dan buat grafik evaluasi."""
    df = load_experiment_summaries(raw_logs_dir)
    os.makedirs(results_dir, exist_ok=True)
    table_path = os.path.join(results_dir, "comparison_table.csv")
    df.to_csv(table_path, index=False)
    charts = generate_charts(df, results_dir)
    return df, table_path, charts


def main() -> None:
    parser = argparse.ArgumentParser(description="Evaluasi hasil eksperimen IoT Edge vs Centralized")
    parser.add_argument("--raw-logs", default="data/raw_logs", help="Direktori CSV log eksperimen")
    parser.add_argument("--results", default="data/results", help="Direktori output tabel dan grafik")
    args = parser.parse_args()

    df, table_path, charts = evaluate(args.raw_logs, args.results)

    display_cols = [
        "scenario",
        "mode",
        "total_raw_msgs",
        "total_central_msgs_in",
        "msg_reduction_pct",
        "byte_reduction_pct",
        "avg_edge_proc_ms",
        "avg_central_proc_ms",
        "avg_last_raw_latency_ms",
        "throughput_raw_msgs_s",
        "central_cpu_time_s",
    ]
    print("\n=== TABEL PERBANDINGAN HASIL EKSPERIMEN ===")
    print(df[display_cols].to_string(index=False))
    print(f"\nTabel CSV tersimpan di : {table_path}")
    for c in charts:
        print(f"Grafik tersimpan di    : {c}")


if __name__ == "__main__":
    main()
