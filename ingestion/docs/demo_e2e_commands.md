# HƯỚNG DẪN CHẠY DEMO END-TO-END (COPY-PASTE RUNBOOK)

> **Thư mục làm việc:** `C:\bachkhoa\261\Bigdata`  
> **Cổng kết nối mặc định:** Kafka KRaft `localhost:9092` | Kafka UI `http://localhost:8080` | PostgreSQL `127.0.0.1:5433` (`bigdata_user` / `bigdata_pass` / `amazon_reviews_db`)

---

## 0. Chuẩn bị trước buổi Demo (chạy trước 5 phút)

1. Mở **Docker Desktop** và đảm bảo trạng thái `Running`.
2. Bật toàn bộ hạ tầng (Kafka KRaft + Kafka Init + Kafka UI + PostgreSQL):
   ```powershell
   docker compose up -d
   docker compose up kafka-init
   ```
3. Kiểm tra nhanh các container đều xanh (`Up` / `healthy`):
   ```powershell
   docker compose ps
   ```
4. Mở sẵn **Kafka UI** trên trình duyệt: `http://localhost:8080` (vào sẵn tab **Topics** để trình chiếu `reviews.raw.v1`, `reviews.cleaned.v1`, `pipeline.dlq.v1`).

---

## Kịch bản Demo E2E trước giảng viên (5–7 phút)

### Bước 1 — Trình bày dữ liệu Bronze & Báo cáo Initial Profiling (đã stream sẵn từ Hugging Face)
> *Không cần chạy lại bước stream 44 phút trên lớp — mở thẳng 2 file kết quả để chứng minh dữ liệu gốc & 6 dạng data dơ thực tế:*

- Mở `reports/initial_data_profiling.md` (1.288.490 meta → 895 SP; 12.245.675 reviews → 200.000 raw reviews; 1.188 trùng lặp; 61.34% thiếu `price`; 43 dòng trống `text`; nhiễu phụ kiện bên thứ 3).
- Nếu giảng viên muốn xem lệnh chạy smoke test nhanh (~1 phút):
  ```powershell
  python src/extract_and_profile.py `
    --target-reviews 2000 `
    --max-products 500 `
    --max-scan-meta 50000 `
    --max-scan-reviews 100000 `
    --output-dir .
  ```

---

### Bước 2 — Nạp & chuẩn hóa bảng Master `de_lakehouse.bronze_dim_products` (Idempotent Upsert)
Chạy ở **Terminal 1**:
```powershell
python src/load_products_meta.py
```
**Kết quả kỳ vọng:** In bảng tóm tắt `895` sản phẩm; brand chỉ theo `store` (lọc ~160+ SP title-match Anker giả); Anker trong phạm vi → 5 `category_id` taxonomy v2; đồng thời ghi `output_csv/parent_asin_category_map.csv` cho DE.

---

### Bước 3 — Khởi chạy Cleaning Consumer (Streaming Listener)
Giữ **Terminal 1** chạy liên tục Cleaning Consumer:
```powershell
python src/cleaning_consumer.py
```
**Kết quả kỳ vọng:** Hiện dòng `Cleaning Consumer đã sẵn sàng | topic=reviews.raw.v1 | group=amazon-reviews-cleaner-v3`.

---

### Bước 4 — Demo cập nhật dữ liệu động (Dynamic Scheduled Replay — Phương án A)
Mở **Terminal 2** (để 2 cửa sổ cạnh nhau để giảng viên thấy Terminal 1 nhận và ghi vào DB ngay lập tức):

- **Demo trực tiếp cập nhật định kỳ (mỗi 10 giây đẩy 1 micro-batch 300 reviews mới từ 15% tập replay):**
  ```powershell
  python src/kafka_producer.py --mode replay --batch-size 300 --interval-sec 10 --max-batches 3
  ```
- *(Chế độ chạy chuẩn 30 phút/lần theo yêu cầu team — chỉ cần đổi `--interval-sec 1800`):*
  ```powershell
  python src/kafka_producer.py --mode replay --batch-size 1000 --interval-sec 1800
  ```
- *(Nếu cần nạp lại toàn bộ 85% Backfill 170.000 reviews — mất ~38 giây):*
  ```powershell
  python src/kafka_producer.py --mode backfill
  ```

**Quan sát khi demo:**
- **Terminal 1:** Log `Flushed batch | raw=300 | cleaned=... | dlq=0 | dedup_in_batch=...` nhảy ngay sau mỗi đợt.
- **Kafka UI (`http://localhost:8080`):** Số lượng message ở `reviews.raw.v1` và `reviews.cleaned.v1` tăng đồng bộ, Consumer Lag về `0`.

---

### Bước 5 — Demo Test lỗi (Fault-Injection), DLQ & Đo độ trễ (`P50 / P95 / P99`)
*(Nếu Terminal 1 đang chạy `cleaning_consumer.py`, **không** cần cờ `--auto-consumer`. Nếu đã tắt Terminal 1 thì thêm `--auto-consumer`.)*

Chạy ở **Terminal 2**:
```powershell
python src/benchmark_and_fault_test.py --stress-count 5000
```
*(Hoặc chạy độc lập 1 lệnh khi chưa bật Terminal 1):*
```powershell
python src/benchmark_and_fault_test.py --stress-count 5000 --auto-consumer
```

**Kết quả kỳ vọng:**
- In bảng **`OVERALL: PASS`** với **7/7 checks** xanh:
  - `11/11` bản ghi lỗi nặng vào `ops_dead_letter_events` + `pipeline.dlq.v1`
  - `3` bản ghi trùng khóa gộp còn `1` dòng thắng theo tie-breaking
  - Gỡ sạch HTML (`<br />`, `&#34;`) & fallback `title` khi `text=""`
  - `0` dòng test lọt vào View production `silver_vw_prod_cleaned_reviews`
  - Đo được throughput (~2.400+ rows/s) và độ trễ `P50 / P95 / P99`
- Tự cập nhật báo cáo tại `reports/ingestion_benchmark_report.md`.

---

### Bước 6 — Xuất CSV bàn giao cho `anker-intelligence` (DE)
Sau khi consumer đã nạp xong backfill/replay:
```powershell
python src/export_clean_csv.py
```
**Output:**
- `output_csv/prod_cleaned_reviews.csv` — Anker official, 5 ngành, text đã bỏ star-title / nhiễu / PII, dedupe xuyên listing
- `output_csv/dim_products.csv`
- `output_csv/parent_asin_category_map.csv` — `parent_asin,category_id`

DE nạp tiếp:
```powershell
python data_engineer/src/bronze_silver_kafka_pg.py `
  --dim-csv output_csv/dim_products.csv `
  --reviews-csv output_csv/prod_cleaned_reviews.csv `
  --asin-map-csv output_csv/parent_asin_category_map.csv
```

---

### Bước 7 — Truy vấn PostgreSQL chứng minh kết quả trực tiếp

1. **Xem dữ liệu sạch bàn giao (Anker + taxonomy v2, đã dedupe):**
   ```powershell
   docker exec -it bigdata-postgres psql -U bigdata_user -d amazon_reviews_db -c "
   SELECT category_id,
          COUNT(*) AS prod_reviews,
          SUM(CASE WHEN is_negative_review THEN 1 ELSE 0 END) AS negative_reviews
   FROM silver_vw_prod_cleaned_reviews
   GROUP BY category_id
   ORDER BY prod_reviews DESC;
   "
   ```

2. **Xem bằng chứng DLQ bắt đủ các loại mã lỗi (`ops_dead_letter_events`):**
   ```powershell
   docker exec -it bigdata-postgres psql -U bigdata_user -d amazon_reviews_db -c "
   SELECT error_code, COUNT(*) AS total_errors
   FROM ops_dead_letter_events
   GROUP BY error_code
   ORDER BY total_errors DESC;
   "
   ```

3. **Xem bảng tổng hợp độ trễ Ingestion theo từng `batch_id` (`vw_ingestion_latency_summary`):**
   ```powershell
   docker exec -it bigdata-postgres psql -U bigdata_user -d amazon_reviews_db -c "
   SELECT batch_id, is_test, total_rows, avg_cleaning_latency_ms, p50_e2e_latency_ms, p95_e2e_latency_ms, p99_e2e_latency_ms
   FROM vw_ingestion_latency_summary
   ORDER BY first_ingest_utc DESC
   LIMIT 10;
   "
   ```

---

## Dọn dẹp & Xử lý sự cố nhanh

### 1. Xóa sạch dữ liệu Test (`is_test = TRUE`) sau khi demo xong (giữ nguyên dữ liệu Production)
```powershell
docker exec -it bigdata-postgres psql -U bigdata_user -d amazon_reviews_db -c "
DELETE FROM silver_fact_cleaned_reviews WHERE is_test = TRUE AND batch_id LIKE 'test_%';
DELETE FROM ops_dead_letter_events WHERE is_test = TRUE;
"
```

### 2. Reset trắng toàn bộ Kafka & PostgreSQL (nếu muốn chạy lại từ đầu hoàn toàn)
```powershell
docker compose down -v
docker compose up -d
docker compose up kafka-init
python src/load_products_meta.py
```

### 3. Tắt hạ tầng sau khi xong (giữ nguyên dữ liệu trong volume)
```powershell
docker compose down
```
