# ADM-2026-B26CHKH078 — Advanced Data Mining Local Spark Labs (PTIT)

- **Học viên:** Lưu Trọng Nguyên (`B26CHKH078`)
- **GitHub:** https://github.com/KkynLuu/ADM-2026-B26CHKH078

Kho mã nguồn xuyên suốt 4 bài thực hành môn **Khai phá dữ liệu nâng cao** (Học phần Thạc sĩ — PTIT), triển khai hoàn toàn trên máy cá nhân bằng **Apache Spark chế độ `local[2]`** (không dùng Cloud, không dùng Docker/Kafka/Hadoop cluster).

---

## 1. Môi trường và phiên bản đã kiểm chứng (Lab 1)

| Thành phần | Phiên bản / Cấu hình thực tế |
|---|---|
| Hệ điều hành | macOS 27.3 (Darwin 27.3.0, `arm64`) |
| Phần cứng | Apple M5 Pro (15 nhân CPU), 24 GB RAM |
| Trình quản lý môi trường | `pixi 0.75.0` (cô lập Python 3.11 + OpenJDK 17 cục bộ) |
| Python | `3.11.18` |
| Java (JDK) | `OpenJDK 17.0.21.1 LTS` (Zulu17.70+201-CA) |
| PySpark | `3.5.10` (`master = local[2]`, `driver.memory = 2g`) |
| Thư viện khoa học dữ liệu | `numpy==1.26.4`, `pandas==2.2.3`, `scikit-learn==1.5.2`, `matplotlib`, `psutil` |
| Thời gian cài đặt môi trường | 32 giây (từ `pixi install`) |

---

## 2. Hướng dẫn cài đặt và chạy tái lập

### Cách 1 (Khuyến nghị — dùng `pixi`, tự động cô lập Python 3.11 + OpenJDK 17)
```bash
pixi install
pixi run python --version
pixi run java -version
pixi run python scripts/lab1_smoke.py
pixi run python scripts/lab1_explore.py
pixi run python scripts/lab1_e1_benchmark.py
pixi run python scripts/lab1_e2_query.py
```

### Cách 2 (Chuẩn Python `venv` + `requirements.txt` trên Linux/macOS)
> Yêu cầu cài sẵn Python 3.11, OpenJDK 17 và trỏ `JAVA_HOME` tới thư mục JDK 17.
```bash
python3.11 -m venv .venv
.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python scripts/lab1_smoke.py
.venv/bin/python scripts/lab1_explore.py
```

*(Trên Windows PowerShell, thay `.venv/bin/python` bằng `.\.venv\Scripts\python.exe` và dùng `\` cho đường dẫn.)*

---

## 3. Dữ liệu đầu vào, nguồn và giấy phép

- **Nguồn dữ liệu sử dụng nhất quán cho cả 4 Lab:** **Phương án A — Dữ liệu Synthetic** tại `data/raw/hour.csv` (`17.544` dòng, `17` cột, `seed = 2026`, sinh bằng `scripts/generate_data.py`).
- **Tham chiếu lược đồ gốc:** Fanaee-T, H. (2013). *Bike Sharing* [Dataset]. UCI Machine Learning Repository. DOI: `10.24432/C5W894` (License: CC BY 4.0).
- Chi tiết đầy đủ về nguồn gốc, ngày kiểm tra, quyền truy cập và giới hạn diễn giải xem tại [`data/PROVENANCE.md`](data/PROVENANCE.md).

---

## 4. Tóm tắt kết quả Lab 1

### 4.1. Phần cơ bản (Baseline)
- **Smoke test mặc định (`scripts/lab1_smoke.py`)**: `master = local[2]`, `rows = 10.000`, `partitions = 2`, 5 nhóm (`group_id` 0–4) × `2.000` bản ghi/nhóm. Kết quả lưu tại `reports/lab1_environment.json` và bản sao `reports/lab1/lab1_environment.json`.
- **Thay đổi cá nhân có kiểm chứng**: đổi số nhóm từ `5` thành `10` (`id % 10`) và cập nhật kiểm tra `assert` thành `10 × 1.000`; chạy kiểm chứng thành công (lưu tại `reports/lab1/lab1_environment_10groups.json`), sau đó khôi phục mã mặc định.
- **Khảo sát Bike Sharing (`scripts/lab1_explore.py`)**: xác nhận **17.544 dòng × 17 cột** (`inferSchema=True`), thống kê mô tả 4 biến chính:
  - `temp`: mean `0.4992`, std `0.2210`, min `0.0192`, max `0.9951`
  - `hum`: mean `0.5994`, std `0.1483`, min `0.0000`, max `1.0000`
  - `windspeed`: mean `0.2504`, std `0.0897`, min `0.0000`, max `0.5956`
  - `cnt` (biến mục tiêu): mean `143.0926`, std `77.1616`, min `1`, max `388`

### 4.2. Phần mở rộng (E1 & E2)
- **E1 — So sánh song song `local[1]` vs `local[2]` (`scripts/lab1_e1_benchmark.py`)**:
  - Workload 20.000.000 dòng, 1 lượt warm-up + 5 lượt đo trong tiến trình JVM độc lập.
  - `local[1]`: median `0.4071s`, `1` input partition, CPU tiến trình `168.5%`, RAM `617.1 MB`.
  - `local[2]`: median `0.3056s`, `2` input partitions, CPU tiến trình `278.4%`, RAM `718.4 MB`.
  - **Tăng tốc (Speedup):** `1.332x` (giảm `24.93%` thời gian), hiệu suất song song `66.6%` (không đạt `2.0x` do phần tuần tự theo định luật Amdahl, chi phí shuffle `groupBy`/`orderBy`, và chia sẻ JVM heap/GC).
- **E2 — Truy vấn tự thiết kế Bike Sharing (`scripts/lab1_e2_query.py`)**:
  - Lọc ngày làm việc có thời tiết thuận lợi/bình thường (`workingday == 1 AND weathersit <= 2`), nhóm theo `hr`, tổng hợp `count/avg/stddev/sum/max`, sắp xếp giảm dần theo `avg_cnt`.
  - Khung giờ cao điểm: **17h** (`262.26` lượt/giờ), **18h** (`261.64`), **7h** (`260.65`), **8h** (`259.12`); thấp điểm nhất lúc **5h** (`74.21`).
  - **Kiểm chứng độc lập** bằng Pure Python (`csv.DictReader`, không dùng Spark/pandas): khớp tuyệt đối **24/24 giờ** (`max_abs_diff = 0.0`).

---

## 5. Hạn chế và lưu ý

1. Chế độ `local[2]` chỉ chạy đa luồng trong **một tiến trình JVM đơn lẻ**, không mô phỏng truyền dữ liệu qua mạng (network shuffle) hay chịu lỗi nút (node fault tolerance) của cụm phân tán nhiều máy.
2. Dữ liệu sử dụng là dữ liệu **synthetic**, chỉ phục vụ rèn luyện quy trình KDD và kỹ thuật Spark; không dùng để kết luận về hành vi di chuyển thực tế.
3. `inferSchema=True` trong `lab1_explore.py` chỉ dùng cho khảo sát ban đầu; Lab 2 sẽ khai báo lược đồ tường minh (`StructType`).

---

## 6. Phân tách đóng góp mã nguồn và minh bạch sử dụng AI

| Tệp / Thành phần | Nguồn gốc | Vai trò |
|---|---|---|
| `scripts/common.py`, `scripts/generate_data.py`, `scripts/lab1_smoke.py`, `scripts/lab2_*.py`, `scripts/lab3_*.py`, `scripts/lab4_*.py`, `requirements.txt` | **Mã có sẵn (Starter)** | Khung tham chiếu của giảng viên; `lab1_smoke.py` đã thử nghiệm đổi 5→10 nhóm rồi khôi phục mặc định |
| `scripts/lab1_explore.py` | **Tự viết theo hướng dẫn Lab 1** | Khảo sát schema, 10 dòng đầu, kích thước và `describe()` của Bike Sharing |
| `scripts/lab1_e1_benchmark.py`, `scripts/lab1_e2_query.py`, `scripts/generate_lab1_visuals.py`, `pixi.toml` | **Tự thiết kế + AI hỗ trợ triển khai & kiểm chứng** | Thực nghiệm mở rộng E1/E2, kiểm chứng độc lập, vẽ biểu đồ, sơ đồ KDD và cấu hình môi trường tái lập |
| `data/PROVENANCE.md`, `README.md`, `reports/lab1/ADM_B26CHKH078_Lab01.pdf` | **Học viên biên soạn & rà soát, AI hỗ trợ định dạng** | Tài liệu hóa nguồn dữ liệu, hướng dẫn tái lập và báo cáo kỹ thuật Lab 1 |

---

## 7. Cấu trúc thư mục nộp bài Lab 1

```text
ADM-2026/
├── .gitignore
├── README.md
├── SUBMISSION_GUIDE.md
├── pixi.toml
├── pixi.lock
├── requirements.txt
├── data/
│   ├── PROVENANCE.md
│   └── raw/hour.csv
├── scripts/
│   ├── common.py
│   ├── generate_data.py
│   ├── lab1_smoke.py
│   ├── lab1_explore.py
│   ├── lab1_e1_benchmark.py
│   ├── lab1_e2_query.py
│   ├── generate_lab1_visuals.py
│   └── (lab2..lab4 starter scripts)
└── reports/
    ├── lab1_environment.json
    └── lab1/
        ├── ADM_B26CHKH078_Lab01.tex
        ├── ADM_B26CHKH078_Lab01.pdf
        ├── lab1_environment.json
        ├── lab1_environment_10groups.json
        ├── lab1_e1_benchmark.json
        ├── lab1_e2_query.json
        ├── figures/
        │   ├── fig_kdd_pipeline_4labs.png
        │   ├── fig_e1_parallel_comparison.png
        │   └── fig_e2_hourly_workingday.png
        └── evidence/
            ├── 01_env_and_dir.txt .. 07_lab1_e2_query.txt
            └── img_01_env_versions.png .. img_05_e2_query_verify.png
```
