# E06 — Kết quả Benchmark PySpark vs Polars

- **Thời điểm chạy:** 2026-11-22T19:26:31+07:00
- **Nhãn dữ liệu:** `synthetic_benchmark` (dữ liệu mô phỏng mở rộng quy mô, không phải dữ liệu thật của shop)
- **Cấu hình máy:** OS `Windows 11` | Python `3.12.10` | CPU `Intel64 Family 6 Model 165 Stepping 2, GenuineIntel` (12 logical cores) | RAM `15.64 GB`
- **Thời gian khởi động Spark JVM (1 lần):** `0.155s`
- **Lệnh tái lập:** `python data_engineering/src/e06_benchmark.py --scales 1000 3000`

## Bảng số liệu thực đo

| Quy mô (reviews) | Dung lượng (MB) | Polars (s) | Polars Peak RAM (MB) | Spark Compute (s) | Spark + JVM (s) | Spark Tree RAM (MB) | Nhanh hơn (local) | Parity vs Oracle |
|---:|---:|---:|---:|---:|---:|---:|:---:|:---:|
| 1,000 | 0.57 | 0.067 | 1135.58 | 16.26 | 16.415 | 1198.45 | Polars | EXACT_MATCH |
| 3,000 | 1.72 | 0.108 | 1200.69 | 15.991 | 16.146 | 1230.46 | Polars | EXACT_MATCH |

## Nhận xét trung thực

- **Tính đúng đắn (Parity vs Oracle):** Khớp tuyệt đối 100% (EXACT_MATCH) trên mọi quy mô.
- **Nhận xét tốc độ & tài nguyên trung thực:** Trên cấu hình máy đơn (single-node) với các quy mô thử nghiệm hiện tại, **Polars chạy nhanh hơn PySpark** (do Polars xử lý trực tiếp trên RAM bằng Rust không tốn chi phí khởi tạo JVM, shuffle và ghi/đọc 3 tầng Parquet Bronze/Silver/Gold ra đĩa như PySpark).
- **Lý do kiến trúc vẫn dùng PySpark cho pipeline chính:** PySpark hỗ trợ đọc trực tiếp Kafka batch/streaming, chuẩn hóa Lakehouse (Bronze/Silver/Gold Parquet), ghi PostgreSQL qua JDBC và mở rộng ngang (scale-out) sang cụm nhiều máy khi dữ liệu vượt quá dung lượng RAM một máy — còn Polars đóng vai trò Oracle kiểm chuẩn siêu nhanh cho bài kiểm thử cục bộ.
