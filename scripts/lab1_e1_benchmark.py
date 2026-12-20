"""LAB 1 — Mở rộng E1: So sánh song song local[1] và local[2].

Chạy từng cấu hình trong tiến trình JVM độc lập để đảm bảo công bằng về
khởi động và RAM; giữ cố định dữ liệu (20 triệu dòng), phép tính và các
tham số Spark khác; thực hiện 1 lượt warm-up và 5 lượt đo mỗi cấu hình.
"""
import argparse
import json
import os
import platform
import statistics
import subprocess
import sys
import time
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import psutil

ROOT = Path(__file__).resolve().parents[1]
N_ROWS = 20_000_000
N_RUNS = 5


def process_tree_stats(proc: psutil.Process) -> tuple[float, int]:
    """Trả về (tổng CPU time user+system giây, tổng RSS bytes) của tiến trình và tiến trình con (JVM)."""
    cpu_time = 0.0
    rss_bytes = 0
    procs = [proc]
    try:
        procs.extend(proc.children(recursive=True))
    except psutil.Error:
        pass
    for p in procs:
        try:
            ct = p.cpu_times()
            cpu_time += ct.user + ct.system
            rss_bytes += p.memory_info().rss
        except psutil.Error:
            pass
    return cpu_time, rss_bytes


def run_worker(master: str):
    from pyspark.sql import SparkSession, functions as F

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    proc = psutil.Process(os.getpid())
    t0 = time.perf_counter()
    spark = (
        SparkSession.builder.appName(f"ADM-Lab1-E1-{master}")
        .master(master)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    startup_s = time.perf_counter() - t0

    def workload():
        df = (
            spark.range(0, N_ROWS)
            .withColumn("group_id", (F.col("id") % 20))
            .withColumn("val_a", F.sin(F.col("id").cast("double") * 0.001) * 100.0)
            .withColumn("val_b", F.cos(F.col("id").cast("double") * 0.002) * 50.0)
            .withColumn("score", F.col("val_a") * F.col("val_a") + F.abs(F.col("val_b")))
        )
        in_parts = df.rdd.getNumPartitions()
        agg = (
            df.groupBy("group_id")
            .agg(
                F.count("*").alias("cnt"),
                F.avg("score").alias("avg_score"),
                F.stddev("score").alias("std_score"),
                F.max("score").alias("max_score"),
            )
            .orderBy("group_id")
        )
        rows = agg.collect()
        return in_parts, len(rows)

    try:
        # 1 warm-up run sau khi khởi động SparkSession
        in_parts, n_groups = workload()

        times = []
        cpu_pcts = []
        ram_mbs = []
        for _ in range(N_RUNS):
            cpu_before, _ = process_tree_stats(proc)
            t_start = time.perf_counter()
            workload()
            elapsed = time.perf_counter() - t_start
            cpu_after, rss_after = process_tree_stats(proc)
            cpu_pct = ((cpu_after - cpu_before) / elapsed) * 100.0 if elapsed > 0 else 0.0
            times.append(round(elapsed, 4))
            cpu_pcts.append(round(cpu_pct, 1))
            ram_mbs.append(round(rss_after / (1024 ** 2), 1))

        res = {
            "master": master,
            "rows": N_ROWS,
            "n_runs": N_RUNS,
            "startup_s": round(startup_s, 4),
            "input_partitions": in_parts,
            "shuffle_partitions_config": 4,
            "groups_returned": n_groups,
            "run_times_s": times,
            "median_s": round(statistics.median(times), 4),
            "mean_s": round(statistics.mean(times), 4),
            "min_s": round(min(times), 4),
            "max_s": round(max(times), 4),
            "stdev_s": round(statistics.stdev(times), 4),
            "median_process_cpu_pct": round(statistics.median(cpu_pcts), 1),
            "median_process_ram_mb": round(statistics.median(ram_mbs), 1),
        }
        print("__JSON_RESULT__" + json.dumps(res, ensure_ascii=False))
    finally:
        spark.stop()


def invoke_worker(master: str) -> dict:
    cmd = [sys.executable, str(Path(__file__).resolve()), "--worker", master]
    completed = subprocess.run(cmd, capture_output=True, text=True, check=True)
    for line in completed.stdout.splitlines():
        if line.startswith("__JSON_RESULT__"):
            return json.loads(line[len("__JSON_RESULT__"):])
    raise RuntimeError(f"Worker output missing JSON result:\n{completed.stdout}\n{completed.stderr}")


def plot_results(results: list[dict], fig_path: Path):
    masters = [r["master"] for r in results]
    medians = [r["median_s"] for r in results]
    mins = [r["median_s"] - r["min_s"] for r in results]
    maxs = [r["max_s"] - r["median_s"] for r in results]
    speedup = results[0]["median_s"] / results[1]["median_s"]
    efficiency = (speedup / 2.0) * 100.0

    plt.rcParams.update({
        "font.family": "DejaVu Sans",
        "axes.spines.top": False,
        "axes.spines.right": False,
    })

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.5, 4.5), dpi=220)
    colors = ["#2B6CB0", "#2F855A"]

    bars = ax1.bar(
        masters,
        medians,
        width=0.46,
        color=colors,
        edgecolor="#1A202C",
        linewidth=0.8,
        yerr=[mins, maxs],
        capsize=6,
        error_kw={"ecolor": "#2D3748", "lw": 1.2},
    )
    for idx, r in enumerate(results):
        xs = [idx + (j - 2) * 0.035 for j in range(len(r["run_times_s"]))]
        ax1.scatter(
            xs,
            r["run_times_s"],
            color="#1A202C",
            s=18,
            zorder=5,
            alpha=0.78,
            label="Từng lượt chạy (n=5)" if idx == 0 else None,
        )
    for bar, r in zip(bars, results):
        top_y = bar.get_height() + (r["max_s"] - r["median_s"])
        ax1.text(
            bar.get_x() + bar.get_width() / 2.0,
            top_y + max(medians) * 0.03,
            f"Median: {r['median_s']:.3f}s\nPart: {r['input_partitions']} | CPU: {r['median_process_cpu_pct']:.0f}%",
            ha="center",
            va="bottom",
            fontsize=8.5,
            fontweight="bold",
            color="#1A202C",
        )
    ax1.set_title("Thời gian thực thi sau khởi động (20 triệu dòng)", fontsize=10.5, fontweight="bold", pad=12)
    ax1.set_ylabel("Thời gian thực thi (giây)")
    ax1.set_ylim(0, max(r["max_s"] for r in results) * 1.32)
    ax1.grid(axis="y", linestyle="--", alpha=0.35)
    ax1.legend(loc="upper right", frameon=False, fontsize=8.5)

    labels = ["local[1]\n(Baseline)", "local[2]\n(Thực đo)", "Lý tưởng\n(2.00x)"]
    vals = [1.0, speedup, 2.0]
    bar_colors = ["#2B6CB0", "#2F855A", "#CBD5E0"]
    bars2 = ax2.bar(labels, vals, width=0.48, color=bar_colors, edgecolor="#1A202C", linewidth=0.8)
    ax2.axhline(2.0, color="#718096", linestyle=":", linewidth=1.1)
    for bar, v in zip(bars2, vals):
        ax2.text(
            bar.get_x() + bar.get_width() / 2.0,
            v + 0.06,
            f"{v:.2f}x",
            ha="center",
            va="bottom",
            fontsize=9.5,
            fontweight="bold",
        )
    ax2.set_title(f"Hệ số tăng tốc (Speedup) — Hiệu suất: {efficiency:.1f}%", fontsize=10.5, fontweight="bold", pad=12)
    ax2.set_ylabel("Tỉ lệ tăng tốc so với local[1] (lần)")
    ax2.set_ylim(0, 2.45)
    ax2.grid(axis="y", linestyle="--", alpha=0.35)

    fig.tight_layout(pad=1.6)
    fig_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(fig_path, dpi=220, bbox_inches="tight")
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--worker", type=str, default=None)
    args = parser.parse_args()
    if args.worker:
        run_worker(args.worker)
        return

    r1 = invoke_worker("local[1]")
    r2 = invoke_worker("local[2]")
    speedup = round(r1["median_s"] / r2["median_s"], 3)
    efficiency_pct = round((speedup / 2.0) * 100.0, 2)

    payload = {
        "experiment": "E1_parallel_local1_vs_local2",
        "system": {
            "os": f"{platform.system()} {platform.release()}",
            "machine": platform.machine(),
            "logical_cpus": psutil.cpu_count(logical=True),
            "total_ram_gb": round(psutil.virtual_memory().total / (1024 ** 3), 2),
        },
        "workload": {
            "rows": N_ROWS,
            "operations": "spark.range -> 4 withColumn (mod, sin, cos, score) -> groupBy(20) agg(count, avg, stddev, max) -> orderBy -> collect",
            "warmup_runs": 1,
            "measured_runs": N_RUNS,
            "shuffle_partitions": 4,
            "driver_memory": "2g",
            "isolation": "Separate JVM subprocess per master configuration",
        },
        "results": [r1, r2],
        "comparison": {
            "speedup_median": speedup,
            "parallel_efficiency_pct": efficiency_pct,
            "time_reduction_pct": round((1.0 - r2["median_s"] / r1["median_s"]) * 100.0, 2),
        },
    }

    out_json = ROOT / "reports" / "lab1" / "lab1_e1_benchmark.json"
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")

    fig_path = ROOT / "reports" / "lab1" / "figures" / "fig_e1_parallel_comparison.png"
    plot_results([r1, r2], fig_path)
    print(json.dumps(payload, indent=2, ensure_ascii=False))
    print(f"Saved chart to: {fig_path}")


if __name__ == "__main__":
    main()
