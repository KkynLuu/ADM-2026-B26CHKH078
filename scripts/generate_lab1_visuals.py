"""Sinh sơ đồ KDD + Pipeline 4 Lab và ảnh minh chứng terminal rõ nét cho báo cáo Lab 1."""
from pathlib import Path
import unicodedata
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

ROOT = Path(__file__).resolve().parents[1]
FIG_DIR = ROOT / "reports" / "lab1" / "figures"
EVID_DIR = ROOT / "reports" / "lab1" / "evidence"


def draw_kdd_pipeline():
    plt.rcParams.update({"font.family": "DejaVu Sans"})
    fig, ax = plt.subplots(figsize=(13.2, 6.2), dpi=240)
    ax.set_xlim(0, 13.2)
    ax.set_ylim(0, 6.2)
    ax.axis("off")

    # Title banner
    ax.text(
        6.6, 5.88,
        "KIẾN TRÚC PIPELINE KDD — 4 BÀI THỰC HÀNH APACHE SPARK LOCAL (BIKE SHARING)",
        ha="center", va="center", fontsize=12.6, fontweight="bold", color="#1A202C",
    )
    ax.text(
        6.6, 5.56,
        "Triển khai hoàn toàn cục bộ: Python 3.11 + OpenJDK 17 + PySpark 3.5.10 (local[2], không dùng Cloud / Docker)",
        ha="center", va="center", fontsize=9.3, color="#4A5568",
    )

    # Top ribbon: KDD stages
    kdd_stages = [
        (0.25, 4.72, 2.30, 0.52, "#EDF2F7", "#4A5568", "KDD 1: Selection\n& Data Understanding"),
        (2.80, 4.72, 2.35, 0.52, "#EBF8FF", "#2B6CB0", "KDD 2: Ingestion\n& Raw Storage"),
        (5.40, 4.72, 2.45, 0.52, "#E6FFFA", "#2C7A7B", "KDD 3: Preprocessing\n& Transformation"),
        (8.10, 4.72, 2.35, 0.52, "#FAF5FF", "#6B46C1", "KDD 4: Data Mining\n(ML / ANN Modeling)"),
        (10.70, 4.72, 2.25, 0.52, "#F0FFF4", "#2F855A", "KDD 5: Evaluation\n& Knowledge"),
    ]
    for x, y, w, h, fc, ec, text in kdd_stages:
        box = FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.05,rounding_size=0.08",
                             facecolor=fc, edgecolor=ec, linewidth=1.3)
        ax.add_patch(box)
        ax.text(x + w / 2, y + h / 2, text, ha="center", va="center",
                fontsize=8.3, fontweight="bold", color=ec)

    # Main 6-node horizontal pipeline: Input -> Spark -> Parquet -> Silver -> ML -> Metrics
    nodes = [
        (0.25, 2.32, 1.88, 1.92, "#F7FAFC", "#2D3748", "1. INPUT",
         "data/raw/hour.csv\n17.544 dòng, 17 cột\nSynthetic seed=2026\nPROVENANCE.md", "LAB 1"),
        (2.41, 2.32, 1.88, 1.92, "#EBF8FF", "#2B6CB0", "2. SPARK LOCAL",
         "PySpark 3.5.10\nmaster = local[2]\nSmoke test & EDA\nSchema / Describe", "LAB 1"),
        (4.57, 2.32, 1.88, 1.92, "#FEFCBF", "#B7791F", "3. BRONZE PARQUET",
         "Explicit Schema\nBatch Parquet &\nStructured Streaming\n(file source local)", "LAB 2"),
        (6.73, 2.32, 1.88, 1.92, "#E6FFFA", "#2C7A7B", "4. SILVER LAYER",
         "Làm sạch null/outlier\nKiểm tra chất lượng\nBiến đổi đặc trưng\nLoại cột Leakage", "LAB 3"),
        (8.89, 2.32, 1.88, 1.92, "#FAF5FF", "#6B46C1", "5. ML / ANN",
         "Temporal Split\n(2011 → 2012)\nLinear Reg, RF,\nMLP (CPU)", "LAB 4"),
        (11.05, 2.32, 1.90, 1.92, "#F0FFF4", "#2F855A", "6. METRICS",
         "RMSE, MAE, R²\nSo sánh Baseline\nPhân tích drift\nBáo cáo & Git", "LAB 4"),
    ]

    for x, y, w, h, fc, ec, title, body, lab_tag in nodes:
        box = FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.04,rounding_size=0.10",
                             facecolor=fc, edgecolor=ec, linewidth=1.6)
        ax.add_patch(box)
        # Centered title header
        ax.text(x + w / 2, y + h - 0.22, title, ha="center", va="center",
                fontsize=8.4, fontweight="bold", color=ec)
        ax.plot([x + 0.08, x + w - 0.08], [y + h - 0.40, y + h - 0.40], color=ec, lw=0.75, alpha=0.45)
        # Body text in middle
        ax.text(x + w / 2, y + 0.96, body, ha="center", va="center",
                fontsize=7.6, color="#1A202C", linespacing=1.40)
        # Clean Lab badge centered at bottom
        bw, bh = 0.78, 0.24
        badge = FancyBboxPatch((x + (w - bw) / 2, y + 0.11), bw, bh,
                               boxstyle="round,pad=0.02,rounding_size=0.06",
                               facecolor=ec, edgecolor="none")
        ax.add_patch(badge)
        ax.text(x + w / 2, y + 0.11 + bh / 2, lab_tag, ha="center", va="center",
                fontsize=7.3, fontweight="bold", color="white")

    # Arrows between pipeline nodes
    for i in range(len(nodes) - 1):
        x1 = nodes[i][0] + nodes[i][2] + 0.04
        x2 = nodes[i + 1][0] - 0.04
        arr = FancyArrowPatch((x1, 3.28), (x2, 3.28), arrowstyle="-|>",
                              mutation_scale=13, linewidth=1.6, color="#2D3748")
        ax.add_patch(arr)

    # Dashed vertical links from KDD ribbon down to pipeline
    for cx in [1.19, 3.35, 6.60, 9.83, 12.00]:
        ax.plot([cx, cx], [4.66, 4.30], linestyle="--", linewidth=1.0, color="#A0AEC0")

    # Bottom governance & guardrails boxes (clean wrapped lines, zero overflow)
    guards = [
        (0.25, 0.22, 4.08, 1.72, "#FFF5F5", "#C53030",
         "CẢNH BÁO RÒ RỈ DỮ LIỆU (DATA LEAKAGE)",
         "• Biến mục tiêu: cnt = casual + registered\n"
         "• CẤM đưa casual & registered cùng giờ\n"
         "  vào đặc trưng huấn luyện mô hình\n"
         "• Loại mã định danh instant; chỉ dùng\n"
         "  thời tiết có sẵn tại thời điểm dự báo"),
        (4.56, 0.22, 4.08, 1.72, "#EDF2F7", "#2B6CB0",
         "PHẠM VI LAB 1 & TÍNH TÁI LẬP",
         "• Lab 1 chỉ dừng ở cài đặt môi trường,\n"
         "  smoke test & khảo sát EDA sơ bộ\n"
         "• inferSchema=True chỉ dùng khảo sát;\n"
         "  Lab 2 quy định schema tường minh\n"
         "• Dữ liệu synthetic không suy rộng ra thực tế"),
        (8.87, 0.22, 4.08, 1.72, "#F0FFF4", "#2F855A",
         "QUẢN LÝ MÃ NGUỒN & MINH CHỨNG (GIT)",
         "• Một kho GitHub xuyên suốt:\n"
         "  ADM-2026-B26CHKH078 (tag lab01..lab04)\n"
         "• Lưu JSON, biểu đồ, ảnh chụp & PDF\n"
         "  trong thư mục reports/labN/\n"
         "• Không commit .venv/, .pixi/, lake/, models/"),
    ]
    for x, y, w, h, fc, ec, title, body in guards:
        box = FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.04,rounding_size=0.08",
                             facecolor=fc, edgecolor=ec, linewidth=1.2)
        ax.add_patch(box)
        ax.text(x + 0.14, y + h - 0.23, title, ha="left", va="center",
                fontsize=8.2, fontweight="bold", color=ec)
        ax.plot([x + 0.10, x + w - 0.10], [y + h - 0.40, y + h - 0.40], color=ec, lw=0.65, alpha=0.4)
        ax.text(x + 0.14, y + 0.64, body, ha="left", va="center",
                fontsize=7.6, color="#2D3748", linespacing=1.38)

    FIG_DIR.mkdir(parents=True, exist_ok=True)
    out = FIG_DIR / "fig_kdd_pipeline_4labs.png"
    fig.savefig(out, dpi=240, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print(f"Saved KDD diagram: {out}")


def render_terminal_capture(title: str, command: str, body_text: str, out_path: Path, max_cols: int = 128):
    """Tạo ảnh chụp màn hình terminal nền tối độ phân giải cao từ nhật ký thực thi thực tế."""
    raw_lines = [f"$ {command}", ""] + body_text.rstrip("\n").splitlines()
    lines = [unicodedata.normalize("NFC", ln.replace("\r", "").replace("/Users/kkyn/", "~/")) for ln in raw_lines]
    wrapped = []
    for ln in lines:
        if len(ln) <= max_cols:
            wrapped.append(ln)
        else:
            wrapped.append(ln[:max_cols - 3] + "...")

    n_lines = len(wrapped)
    max_len = max((len(l) for l in wrapped), default=60)
    fig_w = max(8.8, min(14.2, max_len * 0.095 + 0.9))
    fig_h = max(3.0, n_lines * 0.238 + 0.95)

    fig = plt.figure(figsize=(fig_w, fig_h), dpi=220, facecolor="#1E222A")
    ax = fig.add_axes([0, 0, 1, 1], facecolor="#1E222A")
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.axis("off")

    # macOS-style title bar
    bar_h = 0.38 / fig_h
    ax.add_patch(plt.Rectangle((0, 1 - bar_h), 1, bar_h, facecolor="#2C313C", edgecolor="none"))
    for idx, col in enumerate(["#FF5F56", "#FFBD2E", "#27C93F"]):
        ax.plot(0.022 + idx * 0.022, 1 - bar_h / 2, marker="o", markersize=6.5, color=col)
    ax.text(0.5, 1 - bar_h / 2, title, ha="center", va="center",
            fontsize=9.2, fontweight="bold", color="#D8DEE9", family="DejaVu Sans")

    y_top = 1.0 - bar_h - (0.20 / fig_h)
    line_step = 0.238 / fig_h
    for i, ln in enumerate(wrapped):
        y = y_top - i * line_step
        color = "#E5E9F0"
        weight = "normal"
        if ln.startswith("$ "):
            color = "#88C0D0"
            weight = "bold"
        elif "WARN " in ln:
            color = "#EBCB8B"
        elif ln.startswith("===") or ln.startswith("Number of ") or "MATCH=True" in ln or "Toàn bộ 24 giờ" in ln:
            color = "#A3BE8C"
            weight = "bold"
        ax.text(
            0.018, y, ln,
            ha="left", va="top",
            fontsize=8.2,
            family="Courier New",
            color=color,
            fontweight=weight,
            parse_math=False,
        )

    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=220, facecolor="#1E222A")
    plt.close(fig)
    print(f"Saved terminal capture: {out_path}")


def main():
    draw_kdd_pipeline()

    env_txt = (EVID_DIR / "01_env_and_dir.txt").read_text(encoding="utf-8")
    render_terminal_capture(
        "Terminal — Kiểm tra Java 17, Python 3.11, PySpark 3.5.10, JAVA_HOME và thư mục dự án",
        "pixi run bash (kiểm tra phiên bản & thư mục ADM-2026)",
        env_txt,
        EVID_DIR / "img_01_env_versions.png",
    )

    s5_txt = (EVID_DIR / "02_smoke_5groups.txt").read_text(encoding="utf-8")
    render_terminal_capture(
        "Terminal — Chạy scripts/lab1_smoke.py (mặc định: 5 nhóm × 2.000 dòng)",
        "pixi run python scripts/lab1_smoke.py",
        s5_txt,
        EVID_DIR / "img_02_smoke_5groups.png",
    )

    s10_txt = (EVID_DIR / "03_smoke_10groups.txt").read_text(encoding="utf-8")
    render_terminal_capture(
        "Terminal — Kiểm chứng thay đổi cá nhân: 10 nhóm × 1.000 dòng",
        "pixi run python scripts/lab1_smoke.py  # (id % 10, assert 10 groups × 1000)",
        s10_txt,
        EVID_DIR / "img_03_smoke_10groups.png",
    )

    exp_txt = (EVID_DIR / "05_lab1_explore.txt").read_text(encoding="utf-8")
    render_terminal_capture(
        "Terminal — Chạy scripts/lab1_explore.py (Khảo sát Bike Sharing: Schema, Show, Count, Describe)",
        "pixi run python scripts/lab1_explore.py",
        exp_txt,
        EVID_DIR / "img_04_explore_bikesharing.png",
        max_cols=140,
    )

    e2_txt = (EVID_DIR / "07_lab1_e2_query.txt").read_text(encoding="utf-8")
    render_terminal_capture(
        "Terminal — Mở rộng E2: Truy vấn Bike Sharing & Kiểm chứng độc lập Pure Python",
        "pixi run python scripts/lab1_e2_query.py",
        e2_txt,
        EVID_DIR / "img_05_e2_query_verify.png",
        max_cols=135,
    )


if __name__ == "__main__":
    main()
