# Data Provenance — Bike Sharing Dataset (ADM 2026)

## 1. Nguồn dữ liệu đã chọn (áp dụng nhất quán cho cả 4 Lab)
- **Phương án chọn:** **Phương án A — Dữ liệu mô phỏng (Synthetic)** có sẵn trong gói `ADM_Local_Spark_Starter.zip`.
- **Đường dẫn tệp:** `data/raw/hour.csv`
- **Tập lệnh sinh dữ liệu:** `scripts/generate_data.py` (hạt giống cố định `seed = 2026`, chạy hoàn toàn offline).
- **Ngày tạo tệp gốc (trong gói Starter):** `2026-12-06`
- **Ngày kiểm tra và xác nhận cho Lab 1:** `2026-12-20`
- **Kích thước & cấu trúc:** `1.260.317 bytes` (~1,20 MB), **17.544 dòng dữ liệu** (`17.545` dòng tính cả header), **17 cột** theo giờ liên tục từ `2011-01-01 00:00` đến `2012-12-31 23:00` (2 năm, trong đó 2012 là năm nhuận: `(365 + 366) × 24 = 17.544` giờ).
- **Thay đổi đã thực hiện đối với tệp dữ liệu gốc:** **Không có** (giữ nguyên tệp `data/raw/hour.csv` ban đầu từ Starter; không chạy `--force` ghi đè).

## 2. Giấy phép và nguồn tham chiếu lược đồ (Schema Reference)
- Lược đồ 17 cột được thiết kế tương thích với bộ dữ liệu gốc **UCI Bike Sharing Dataset**:
  - **Trích dẫn:** Fanaee-T, H. (2013). *Bike Sharing* [Dataset]. UCI Machine Learning Repository. DOI: `10.24432/C5W894`.
  - **URL:** https://archive.ics.uci.edu/dataset/275/bike-sharing-dataset
  - **Giấy phép bộ dữ liệu gốc UCI:** Creative Commons Attribution 4.0 International (**CC BY 4.0**).
- Dữ liệu synthetic trong gói Starter được phát hành phục vụ mục đích học tập, thực hành kỹ thuật học phần *Khai phá dữ liệu nâng cao* (PTIT 2026) và có quyền lưu trữ công khai trên kho GitHub phục vụ nộp bài.

## 3. Lưu ý phương pháp luận và giới hạn diễn giải
1. **Không phải dữ liệu quan sát thực tế:** `data/raw/hour.csv` (Phương án A) là dữ liệu mô phỏng theo quy tắc toán học + nhiễu Gaussian trong `scripts/generate_data.py`. Không suy rộng kết quả phân tích/mô hình hóa từ tập dữ liệu này thành kết luận về hành vi người dùng thực tế.
2. **Sự khác biệt với UCI thật:** Dữ liệu synthetic đủ 17.544 giờ liên tục (không bị khuyết giờ như UCI thật 17.379 dòng), tỉ lệ `casual/cnt` trên ngày làm việc được sinh gần cố định quanh 20% (`registered ≈ 80%`), và mã hóa mùa (`season`) quy ước theo tháng dương lịch (`1: 12,1,2`; `2: 3,4,5`; `3: 6,7,8`; `4: 9,10,11`).
3. **Cảnh báo rò rỉ dữ liệu (Data Leakage):** Biến mục tiêu `cnt = casual + registered`. Không được sử dụng `casual` và `registered` tại cùng thời điểm dự báo làm đặc trưng đầu vào cho mô hình học máy ở Lab 3–4; `instant` chỉ là mã định danh tuần tự.
4. **Lưu ý cho Lab 2:** Thư mục `lake/scale_demo` (nếu sinh ra ở Lab 2) chỉ là bản nhân bản 10 lần để kiểm thử kỹ thuật, không phải 175.440 quan sát độc lập.
