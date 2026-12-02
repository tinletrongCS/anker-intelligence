# SCRIPT THUYẾT TRÌNH & BÁO CÁO — DATA INGESTION & DATA CLEANING PIPELINE

> **Đề tài:** Hệ thống phân tích phản hồi khách hàng và cảnh báo sớm vấn đề chất lượng sản phẩm  
> **Phạm vi trình bày:** Data Extraction (Streaming), Data Contract, Kafka KRaft Ingestion, Data Cleaning, PostgreSQL Persistence, Fault-Injection & Latency Benchmark.

---

## 1. Tổng quan bài toán & Phạm vi phụ trách
- Mục tiêu: Xây dựng đường ống thu thập, làm sạch và chuẩn hóa phản hồi khách hàng (reviews) theo luồng để cung cấp dữ liệu tin cậy cho mô hình phát hiện lỗi chất lượng và cảnh báo sớm.
- Phạm vi cá nhân: Phụ trách trọn bộ phần **Data Engineering** (Streaming Extraction → Data Contract → Kafka KRaft → Cleaning Consumer → PostgreSQL → Test lỗi & Đo độ trễ).
- Đầu ra bàn giao: Kho dữ liệu sạch trên **PostgreSQL** (`silver_vw_prod_cleaned_reviews`, `de_lakehouse.bronze_dim_products`) và luồng sự kiện sạch trên **Kafka** (`amazon.reviews.cleaned`) cho nhóm Model & BI.

---

## 2. Thu thập dữ liệu Streaming & Initial Profiling (Tầng Bronze)
- Nguồn dữ liệu: Tập **Amazon Reviews 2023** (`McAuley-Lab/Amazon-Reviews-2023`, ngành `Cell_Phones_and_Accessories`) trên Hugging Face Hub.
- Kỹ thuật tải: Stream trực tiếp (`streaming=True`, tự động fallback sang `HfFileSystem` khi gặp lỗi ép kiểu `ArrowNotImplementedError` của PyArrow) → **không tải file gốc hàng chục GB về ổ cứng**, RAM $O(1)$.
- Kết quả lọc (dùng regex biên từ `\b...\b` & ưu tiên cụm từ đặc trưng):
  - Quét **1.288.490** metadata → lọc **895 sản phẩm** thuộc **5 thương hiệu** (`Anker`, `Baseus`, `UGREEN`, `Logitech`, `SoundPEATS`) và **5 ngành hàng** (Củ sạc, Pin dự phòng, Cáp sạc, Hub/Dock, Tai nghe không dây).
  - Quét **12.245.675** reviews → thu **200.000 raw reviews** (giai đoạn `2006–2023`, trung bình `223,46` reviews/sản phẩm).
- Giữ nguyên 100% dữ liệu bẩn ở tầng Bronze (`data/raw/*.jsonl`) để xuất báo cáo `initial_data_profiling.md` trước khi làm sạch.

---

## 3. Data Contract v1.0 & 6 phát hiện "Data dơ" thực tế
Từ báo cáo Initial Profiling, nhóm xây dựng **Data Contract v1.0** thống nhất schema, topics và luật xử lý cho 6 vấn đề thực tế:
- **Trùng lặp kỹ thuật (`1.188` dòng thừa = `0,59%`):** Trùng khóa `(user_id, asin, timestamp)` đến từng mili-giây → khử trùng bằng khóa tất định `review_id = SHA-256(user_id|asin|raw_timestamp_ms)`.
- **Rác HTML trong nội dung:** Tồn tại `<br />`, `&#34;` → giải mã `html.unescape()` và xóa toàn bộ thẻ HTML.
- **Trống nội dung `text` (`43` dòng = `0,02%`):** Giữ lại để không lệch tỷ lệ rating, gắn cờ `is_empty_text = TRUE` và **fallback** lấy `review_title_clean` cho cột `full_text_for_nlp`.
- **Nhiễu phụ kiện bên thứ 3 (`Hermitshell`, `khanka`, `co2CREA`, `TNSO`...):** Gắn `is_official_store = FALSE`, phân lại nhóm `ACCESSORY_CASE` và tự động lọc bỏ ở tầng View bàn giao `silver_vw_prod_cleaned_reviews`.
- **Thiếu dữ liệu tự nhiên:** `price` null `61,34%` (giữ `NULL` + cờ `has_price`), `images` rỗng `97,44%` (rút gọn thành `has_images` & `image_count`).
- **Định nghĩa review tiêu cực:** Chốt ngưỡng **1–3 sao (`15,02%` = 30.039 reviews)** vì nhiều review 3 sao phản ánh rõ lỗi kỹ thuật (sạc chậm, chai pin).

---

## 4. Kiến trúc Hạ tầng (Docker Compose)
- Đóng gói hoàn toàn bằng **Docker Compose** (chạy 1 lệnh `docker compose up -d`):
  - **Apache Kafka 3.8 (KRaft mode):** Không cần Zookeeper, nhẹ và ổn định; tắt `auto.create.topics`, tự khởi tạo đúng **3 topics** (`amazon.reviews.raw` 6 partitions, `amazon.reviews.cleaned` 6 partitions, `amazon.reviews.dlq` 3 partitions).
  - **Partition Key = `parent_asin`:** Đảm bảo mọi review của cùng 1 sản phẩm đi đúng 1 partition theo thứ tự, dễ scale song song nhiều Consumer.
  - **PostgreSQL 16 (Star Schema):** Lưu bảng `de_lakehouse.bronze_dim_products` (895 SP), `silver_fact_cleaned_reviews` (khóa ngoại `parent_asin`), `ops_dead_letter_events` (audit lỗi), View `silver_vw_prod_cleaned_reviews` và View đo độ trễ `vw_ingestion_latency_summary`.
  - **Kafka UI (`localhost:8080`):** Trực quan hóa topic, message và consumer lag khi demo.

---

## 5. Cơ chế Data Ingestion — Phương án A (Backfill + Scheduled Replay)
- Thay vì crawl live (ít review/30 phút, dễ chết CAPTCHA khi demo), hệ thống áp dụng chuẩn **Event-Time Stream Replay** trên tập 200.000 reviews đã sắp xếp theo `timestamp`:
  - **Pha 1 — `backfill` (85% cũ hơn = 170.000 reviews):** Nạp nhanh vào PostgreSQL trong **~38 giây** để dựng **Baseline lịch sử** cho mô hình phát hiện bất thường.
  - **Pha 2 — `replay` (15% mới nhất = 30.000 reviews):** Đẩy theo từng micro-batch định kỳ (cấu hình `--interval-sec 1800` = 30 phút vận hành, hoặc `10–15s` khi demo) để chứng minh hệ thống **cập nhật liên tục và kích hoạt cảnh báo sớm**.
  - **Pha 3 — `stress` & `fault` (Cô lập kiểm thử):** Toàn bộ dữ liệu test gắn `is_test = TRUE`, `batch_id = test_...` và thêm tiền tố `TEST_` vào `user_id` để không bao giờ đụng khóa chính dữ liệu thật.

---

## 6. Data Cleaning Consumer & Cơ chế đảm bảo độ tin cậy
- **Broadcast Cache trong RAM:** Nạp 895 dòng `de_lakehouse.bronze_dim_products` (~200 KB) vào `dict` trên RAM giúp join `parent_asin` trong $O(1)$ thay vì query DB 200.000 lần.
- **Khử trùng lặp 2 lớp:** Lọc trùng ngay trong micro-batch Python (500 dòng/lần) + `ON CONFLICT (review_id) DO UPDATE` trên PostgreSQL theo luật **tie-breaking** (ưu tiên `verified_purchase=TRUE` → có `text` → dài hơn → `helpful_vote` cao hơn → mới hơn).
- **Manual Offset Commit (`enable.auto.commit=False`):** Chỉ commit Kafka offset **sau khi** PostgreSQL commit thành công → đạt **Effectively Exactly-Once** (tắt nóng consumer bật lại không mất dòng, không trùng dòng).
- **Dual-Sink (Ghi song song 2 đích):** Dữ liệu sạch ghi vào `silver_fact_cleaned_reviews` (phục vụ SQL/BI) + `amazon.reviews.cleaned` (phục vụ real-time streaming).
- **Non-blocking DLQ:** Gặp 11 dạng lỗi nặng (JSON vỡ, thiếu khóa, `rating` ngoài 1–5, `timestamp` lỗi, `parent_asin` lạ) → tách sang `amazon.reviews.dlq` + `ops_dead_letter_events`, không làm sập hay tắc luồng chính.

---

## 7. Kết quả Kiểm thử, Đo độ trễ & Bàn giao
- **Bộ kiểm thử tự động (`benchmark_and_fault_test.py`):** Đạt **7/7 PASS**:
  - DLQ bắt trọn **11/11** bản ghi lỗi nặng (0 lỗi lọt vào bảng sạch).
  - Idempotency & Tie-breaking: 3 bản ghi trùng gộp đúng còn 1 dòng tối ưu; gỡ sạch HTML; fallback `text=""` hoạt động chính xác.
  - Cô lập test tuyệt đối: **0 dòng test** rò rỉ sang `silver_vw_prod_cleaned_reviews`.
- **Hiệu năng & Độ trễ thực đo (lô Stress 5.000 events & Backfill 170.000 events):**
  - Tốc độ Producer: **~15.083 msg/s** | Tốc độ End-to-End (Kafka → Clean → PostgreSQL): **2.425 – 4.470 rows/s**.
  - Độ trễ E2E: **`P50 = 569,75 ms`**, **`P95 = 1.982,41 ms`**, **`P99 = 1.985,17 ms`** (dưới 2 giây).
- **Kết quả bàn giao cuối cùng trong `silver_vw_prod_cleaned_reviews`:** **162.918** reviews sạch 100% chính hãng (gồm **22.124** reviews tiêu cực 1–3 sao) trên đủ 5 thương hiệu, sẵn sàng cho nhóm Model & BI sử dụng ngay.
