"""LAB 1 — Mở rộng E2: Truy vấn tự thiết kế trên Bike Sharing + Kiểm chứng độc lập.

Truy vấn PySpark: lọc ngày làm việc (workingday == 1) có thời tiết thuận lợi/bình thường
(weathersit <= 2), nhóm theo giờ (hr), tổng hợp count/avg/stddev/sum/max và sắp xếp giảm dần
theo avg_cnt. Sau đó kiểm chứng độc lập bằng thư viện chuẩn Python `csv` (không dùng Spark/pandas).
"""
import csv
import json
import math
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import functions as F

from common import ROOT, spark_session

DATA_PATH = ROOT / "data" / "raw" / "hour.csv"


def run_spark_query() -> list[dict]:
    spark = spark_session("ADM-Lab1-E2-CustomQuery")
    try:
        df = spark.read.csv(str(DATA_PATH), header=True, inferSchema=True)
        agg_df = (
            df.filter((F.col("workingday") == 1) & (F.col("weathersit") <= 2))
            .groupBy("hr")
            .agg(
                F.count("*").alias("n_hours"),
                F.round(F.avg("cnt"), 2).alias("avg_cnt"),
                F.round(F.stddev("cnt"), 2).alias("std_cnt"),
                F.round(F.avg("registered"), 2).alias("avg_registered"),
                F.round(F.avg("casual"), 2).alias("avg_casual"),
                F.sum("cnt").alias("total_cnt"),
                F.max("cnt").alias("max_cnt"),
            )
            .withColumn(
                "registered_pct",
                F.round(F.col("avg_registered") / F.col("avg_cnt") * 100.0, 2),
            )
            .orderBy(F.desc("avg_cnt"), F.asc("hr"))
        )

        print("=== TOP 10 KHUNG GIỜ CAO ĐIỂM NGÀY LÀM VIỆC (workingday=1, weathersit<=2) ===")
        agg_df.show(10, truncate=False)

        rows = [
            {
                "hr": int(r["hr"]),
                "n_hours": int(r["n_hours"]),
                "avg_cnt": float(r["avg_cnt"]),
                "std_cnt": float(r["std_cnt"]),
                "avg_registered": float(r["avg_registered"]),
                "avg_casual": float(r["avg_casual"]),
                "total_cnt": int(r["total_cnt"]),
                "max_cnt": int(r["max_cnt"]),
                "registered_pct": float(r["registered_pct"]),
            }
            for r in agg_df.collect()
        ]
        return rows
    finally:
        spark.stop()


def verify_pure_python(spark_rows: list[dict]) -> dict:
    """Đọc trực tiếp CSV bằng thư viện chuẩn Python (không dùng Spark/pandas) để kiểm chứng."""
    buckets_cnt = defaultdict(list)
    buckets_reg = defaultdict(list)
    buckets_cas = defaultdict(list)

    with DATA_PATH.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for rec in reader:
            if int(rec["workingday"]) == 1 and int(rec["weathersit"]) <= 2:
                hr = int(rec["hr"])
                buckets_cnt[hr].append(int(rec["cnt"]))
                buckets_reg[hr].append(int(rec["registered"]))
                buckets_cas[hr].append(int(rec["casual"]))

    py_by_hr = {}
    for hr, vals in buckets_cnt.items():
        n = len(vals)
        mean_cnt = sum(vals) / n
        var_sample = sum((x - mean_cnt) ** 2 for x in vals) / (n - 1)
        std_cnt = math.sqrt(var_sample)
        mean_reg = sum(buckets_reg[hr]) / n
        mean_cas = sum(buckets_cas[hr]) / n
        py_by_hr[hr] = {
            "hr": hr,
            "n_hours": n,
            "avg_cnt": round(mean_cnt, 2),
            "std_cnt": round(std_cnt, 2),
            "avg_registered": round(mean_reg, 2),
            "avg_casual": round(mean_cas, 2),
            "total_cnt": sum(vals),
            "max_cnt": max(vals),
        }

    # Kiểm chứng toàn bộ 24 khung giờ
    max_abs_diff = 0.0
    for sr in spark_rows:
        pr = py_by_hr[sr["hr"]]
        assert sr["n_hours"] == pr["n_hours"]
        assert sr["total_cnt"] == pr["total_cnt"]
        assert sr["max_cnt"] == pr["max_cnt"]
        for key in ("avg_cnt", "std_cnt", "avg_registered", "avg_casual"):
            diff = abs(sr[key] - pr[key])
            max_abs_diff = max(max_abs_diff, diff)
            assert diff <= 0.01 + 1e-9, f"Mismatch at hr={sr['hr']} {key}: {sr[key]} vs {pr[key]}"

    # Chọn 4 mốc tiêu biểu để trình bày chi tiết: cao điểm sáng (8h), trưa (12h), cao điểm chiều (17h), thấp điểm đêm (3h)
    spot_hours = [spark_rows[0]["hr"], 8, 12, spark_rows[-1]["hr"]]
    # Giữ thứ tự duy nhất
    seen = set()
    unique_spots = []
    for h in spot_hours:
        if h not in seen:
            seen.add(h)
            unique_spots.append(h)

    spark_map = {r["hr"]: r for r in spark_rows}
    spot_checks = []
    for h in unique_spots:
        sr = spark_map[h]
        pr = py_by_hr[h]
        spot_checks.append({
            "hr": h,
            "spark_n_hours": sr["n_hours"],
            "python_n_hours": pr["n_hours"],
            "spark_avg_cnt": sr["avg_cnt"],
            "python_avg_cnt": pr["avg_cnt"],
            "abs_diff_avg_cnt": round(abs(sr["avg_cnt"] - pr["avg_cnt"]), 6),
            "spark_total_cnt": sr["total_cnt"],
            "python_total_cnt": pr["total_cnt"],
            "match": sr["n_hours"] == pr["n_hours"]
            and sr["total_cnt"] == pr["total_cnt"]
            and abs(sr["avg_cnt"] - pr["avg_cnt"]) <= 0.01,
        })

    return {
        "method": "Independent pure-Python csv.DictReader verification (no Spark, no pandas)",
        "all_24_hours_verified": True,
        "max_abs_diff_across_all_hours": round(max_abs_diff, 6),
        "spot_checks": spot_checks,
    }


def plot_hourly_profile(spark_rows: list[dict], fig_path: Path):
    by_hr = sorted(spark_rows, key=lambda r: r["hr"])
    hrs = [r["hr"] for r in by_hr]
    avg_cnt = [r["avg_cnt"] for r in by_hr]
    avg_reg = [r["avg_registered"] for r in by_hr]
    avg_cas = [r["avg_casual"] for r in by_hr]
    top_row = spark_rows[0]

    plt.rcParams.update({
        "font.family": "DejaVu Sans",
        "axes.spines.top": False,
        "axes.spines.right": False,
    })

    fig, ax = plt.subplots(figsize=(10.2, 4.6), dpi=220)
    ax.bar(hrs, avg_reg, width=0.72, color="#2B6CB0", label="Khách đăng ký (avg_registered)", edgecolor="#1A365D", linewidth=0.5)
    ax.bar(hrs, avg_cas, bottom=avg_reg, width=0.72, color="#ED8936", label="Khách vãng lai (avg_casual)", edgecolor="#9C4221", linewidth=0.5)
    ax.plot(hrs, avg_cnt, color="#1A202C", marker="o", markersize=4.2, linewidth=1.6, label="Tổng trung bình (avg_cnt)")

    # Đánh dấu vùng giờ cao điểm đi làm (7-8h, 17-18h)
    ax.axvspan(6.5, 8.5, color="#BEE3F8", alpha=0.35, zorder=0, label="Khung giờ cao điểm (7–8h, 17–18h)")
    ax.axvspan(16.5, 18.5, color="#BEE3F8", alpha=0.35, zorder=0)

    ax.annotate(
        f"Đỉnh: {top_row['hr']}h ({top_row['avg_cnt']:.2f} lượt/giờ)",
        xy=(top_row["hr"], top_row["avg_cnt"]),
        xytext=(top_row["hr"] - 4.5 if top_row["hr"] > 12 else top_row["hr"] + 2.0, top_row["avg_cnt"] + 24),
        arrowprops={"arrowstyle": "->", "color": "#1A202C", "lw": 1.1},
        fontsize=9,
        fontweight="bold",
        color="#1A202C",
    )

    ax.set_title("Nhu cầu thuê xe đạp trung bình theo giờ vào ngày làm việc (weathersit ≤ 2)", fontsize=11, fontweight="bold", pad=12)
    ax.set_xlabel("Giờ trong ngày (hr)")
    ax.set_ylabel("Số lượt thuê trung bình (lượt/giờ)")
    ax.set_xticks(range(0, 24))
    ax.set_ylim(0, max(avg_cnt) * 1.24)
    ax.grid(axis="y", linestyle="--", alpha=0.35)
    ax.legend(loc="upper left", frameon=True, facecolor="white", framealpha=0.9, fontsize=8.5)

    fig.tight_layout()
    fig_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(fig_path, dpi=220, bbox_inches="tight")
    plt.close(fig)


def main():
    spark_rows = run_spark_query()
    verification = verify_pure_python(spark_rows)

    print("=== KIỂM CHỨNG ĐỘC LẬP BẰNG PURE PYTHON (csv.DictReader) ===")
    for sc in verification["spot_checks"]:
        print(
            f"hr={sc['hr']:02d} | n_hours: Spark={sc['spark_n_hours']} vs Py={sc['python_n_hours']} | "
            f"avg_cnt: Spark={sc['spark_avg_cnt']:.2f} vs Py={sc['python_avg_cnt']:.2f} "
            f"(diff={sc['abs_diff_avg_cnt']}) | total_cnt={sc['spark_total_cnt']} | MATCH={sc['match']}"
        )
    print(f"Toàn bộ 24 giờ khớp tuyệt đối (max_abs_diff = {verification['max_abs_diff_across_all_hours']})")

    payload = {
        "experiment": "E2_custom_query_workingday_hourly",
        "filter_condition": "workingday == 1 AND weathersit <= 2",
        "top5_hours_by_avg_cnt": spark_rows[:5],
        "bottom3_hours_by_avg_cnt": spark_rows[-3:],
        "all_hours_ordered_by_avg_cnt_desc": spark_rows,
        "independent_verification": verification,
    }

    out_json = ROOT / "reports" / "lab1" / "lab1_e2_query.json"
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")

    fig_path = ROOT / "reports" / "lab1" / "figures" / "fig_e2_hourly_workingday.png"
    plot_hourly_profile(spark_rows, fig_path)
    print(f"Saved JSON to: {out_json}")
    print(f"Saved chart to: {fig_path}")


if __name__ == "__main__":
    main()
