# GIẢI THÍCH TOÀN BỘ LUỒNG PIPELINE (STEP-BY-STEP) & ĐIỂM HIGHLIGHT CẦN NHỚ KHI BẢO VỆ

> **Vai trò của bạn trong đồ án:** Data Engineering — Data Extraction (Streaming), Data Contract, Kafka KRaft Ingestion, Data Cleaning & Normalization, PostgreSQL Persistence, Fault-Injection & Latency Benchmarking.  
> **Đề tài:** *"Hệ thống phân tích phản hồi khách hàng và cảnh báo sớm vấn đề chất lượng sản phẩm"*.

---

## 1. Sơ đồ kiến trúc tổng thể (End-to-End Flow)

```mermaid
flowchart LR
    HF["Hugging Face Hub\nAmazon-Reviews-2023\n(Streaming O(1) RAM)"] -->|"extract_and_profile.py"| BRONZE["Bronze Layer\nfiltered_products_meta.jsonl (895)\nraw_reviews_sample.jsonl (200k)"]

    BRONZE -->|"load_products_meta.py\n(Upsert)"| PG_DIM[("PostgreSQL\ndim_products")]

    BRONZE -->|"kafka_producer.py\nBackfill 85% / Replay 15%\nStress / Fault"| K_RAW["Kafka KRaft Topic\namazon.reviews.raw\n(6 partitions, key=parent_asin)"]

    K_RAW -->|"cleaning_consumer.py\nValidate + Clean + Dedup\n+ Join Cache"| SPLIT{"Hợp lệ?"}

    SPLIT -->|"Hợp lệ"| K_CLEAN["Kafka Topic\namazon.reviews.cleaned\n(6 partitions)"]
    SPLIT -->|"Hợp lệ\n(Batch Upsert Idempotent)"| PG_FACT[("PostgreSQL\nfact_cleaned_reviews")]

    SPLIT -->|"Lỗi nặng\n(Hard Reject)"| K_DLQ["Kafka Topic\namazon.reviews.dlq\n(3 partitions)"]
    SPLIT -->|"Lỗi nặng\n(Audit Log)"| PG_DLQ[("PostgreSQL\nops_dead_letter_events")]

    PG_FACT -->|"WHERE is_test=FALSE\nAND is_official_store=TRUE"| PG_VIEW["Production View\nvw_prod_cleaned_reviews\n(Bàn giao Model & BI)"]
    PG_FACT -->|"PERCENTILE_CONT"| PG_LAT["Ops View\nvw_ingestion_latency_summary\n(Đo p50 / p95 / p99)"]
```

---

## 2. Giải thích từng bước (Làm gì? Tại sao lại thiết kế như vậy?)

### Bước 0 — Stream Extraction & Initial Profiling (`src/extract_and_profile.py`)
- **Làm gì:**
  - Giai đoạn 1: Stream toàn bộ **1.288.490** bản ghi metadata (`raw_meta_Cell_Phones_and_Accessories`), lọc 5 thương hiệu (`Anker`, `Baseus`, `UGREEN`, `Logitech`, `SoundPEATS`) và 5 ngành hàng (Củ sạc nhanh, Cáp sạc, Pin dự phòng, Hub/Dock, Tai nghe không dây) → thu được **895 sản phẩm**.
  - Giai đoạn 2: Dùng tập `parent_asin` lọc được để stream **12.245.675** reviews (`raw_review_Cell_Phones_and_Accessories`) đến khi đủ **200.000 raw reviews**, **giữ nguyên dữ liệu bẩn gốc** và chỉ gắn thêm `extracted_at`.
  - Giai đoạn 3: Đọc lại 2 file JSONL theo dạng streaming để xuất `reports/initial_data_profiling.md` & `.json`.
- **Tại sao làm vậy?**
  - Dùng `streaming=True` + tự động fallback sang `HfFileSystem` đọc từng dòng JSONL trực tiếp từ Hugging Face Hub → **không cần tải file gốc hàng chục GB về ổ cứng**, tránh hoàn toàn lỗi `pyarrow.lib.ArrowNotImplementedError` của dataset Amazon-Reviews-2023.
  - Dùng regex có biên từ (`\b...\b`) để tránh khớp nhầm chuỗi con (ví dụ `"banker"` khớp nhầm `"anker"`) và ưu tiên cụm từ đặc trưng (vd: `"Portable Charger"` vào *Pin dự phòng* thay vì *Củ sạc*).
  - **Không làm sạch ngay ở bước Extract** để tách biệt đúng tầng **Bronze (Raw)** và **Silver (Cleaned)** — giúp chứng minh được thực trạng dữ liệu bẩn trước và sau khi làm sạch.

---

### Bước 1 — Data Contract v1.0 (`docs/data_contract.md`)
- **Làm gì:** Định nghĩa "bản hợp đồng" rõ ràng giữa bên Data Engineering (bạn) và bên Model/BI (team) về: schema raw/cleaned, kiểu dữ liệu, 3 Kafka topics, bảng PostgreSQL, luật làm sạch/DLQ và quy ước cô lập test.
- **Tại sao làm vậy?**
  - Mọi luật làm sạch đều **bám sát dữ liệu thật từ Initial Profiling** thay vì nói lý thuyết chung chung:
    1. **1.188 bản ghi trùng lặp (`0.59%`)** → sinh khóa tất định `review_id = SHA-256(user_id|asin|raw_timestamp_ms)`.
    2. **Rác HTML thực tế (`<br />`, `&#34;`)** → dùng `html.unescape()` + xóa thẻ HTML.
    3. **43 review trống `text` (`0.02%`)** → giữ lại (để không lệch tỷ lệ rating), gắn `is_empty_text=TRUE`, fallback `full_text_for_nlp = review_title_clean`.
    4. **Nhiễu phụ kiện bên thứ 3 (`Hermitshell`, `khanka`, `co2CREA`, `TNSO`...)** → gắn `is_official_store=FALSE` & `product_category='ACCESSORY_CASE'`, lọc sạch ở tầng View `silver_vw_prod_cleaned_reviews`.
    5. **61.34% sản phẩm thiếu `price`** → không drop sản phẩm, giữ `price=NULL` + `has_price=FALSE`.
    6. **Review tiêu cực = 1–3 sao (`15.02%`)** → vì soi mẫu thật thấy review 3 sao vẫn mô tả rõ lỗi kỹ thuật (sạc chậm hơn quảng cáo, pin nhanh chai).

---

### Bước 2 — Hạ tầng Docker Compose (`docker-compose.yml`, `sql/init_schema.sql`)
- **Làm gì:** Đóng gói 4 container chạy 1 lệnh: `kafka` (KRaft), `kafka-init`, `kafka-ui`, `postgres` (PostgreSQL 16).
- **Tại sao làm vậy?**
  - **Kafka KRaft (không dùng Zookeeper):** Chuẩn kiến trúc Kafka hiện đại (từ Kafka 3.3+), nhẹ RAM hơn, khởi động nhanh hơn, giảm 1 thành phần dễ lỗi khi demo.
  - **Tắt `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`** và dùng `kafka-init` tạo sẵn 3 topics → ép hệ thống tuân thủ đúng số partition & nén (`lz4` / `gzip`) theo Data Contract.
  - **Chọn `parent_asin` làm Partition Key (6 partitions):** Mọi review của cùng 1 sản phẩm luôn rơi vào đúng 1 partition theo đúng thứ tự → cực tốt cho việc mở rộng nhiều consumer chạy song song và tổng hợp cảnh báo sớm theo từng sản phẩm.
  - **Đổi cổng PostgreSQL Docker sang `5433:5432`:** Tránh xung đột với PostgreSQL cài sẵn trên Windows đang chiếm cổng `5432`.

---

### Bước 3 — Nạp Master Metadata (`src/load_products_meta.py`)
- **Làm gì:** Làm sạch 895 sản phẩm từ `filtered_products_meta.jsonl` và upsert vào bảng `de_lakehouse.bronze_dim_products`.
- **Tại sao làm vậy?**
  - Tách riêng bảng Dimension (`de_lakehouse.bronze_dim_products` — 895 dòng, ít đổi) với bảng Fact (`silver_fact_cleaned_reviews` — 200k dòng, tăng liên tục) theo chuẩn **Star Schema**.
  - Dùng `ON CONFLICT (parent_asin) DO UPDATE` để chạy lại bao nhiêu lần cũng **idempotent** (không lỗi trùng khóa).

---

### Bước 4 — Multi-Mode Kafka Producer (`src/kafka_producer.py`)
- **Làm gì:** Đẩy sự kiện từ `raw_reviews_sample.jsonl` vào `amazon.reviews.raw` kèm metadata kỹ thuật (`event_id`, `ingest_timestamp`, `batch_id`, `is_test`) theo **4 chế độ**:
  - `backfill`: 85% dữ liệu cũ hơn (**170.000 reviews**) → dựng Baseline lịch sử.
  - `replay`: 15% dữ liệu mới nhất (**30.000 reviews**) → đẩy theo micro-batch định kỳ (`--interval-sec 1800` = 30 phút vận hành, hoặc `10–15s` khi demo).\
  Chạy demo trực tiếp trước giảng viên (không thể ngồi chờ 30 phút): đổi thành --interval-sec 10 (mỗi 10 giây bắn 1 đợt mới) → giảng viên thấy rõ dữ liệu mới chảy liên tục qua Kafka → Consumer làm sạch → PostgreSQL tăng dòng thực tế!Chạy demo trực tiếp trước giảng viên (không thể ngồi chờ 30 phút): đổi thành --interval-sec 10 (mỗi 10 giây bắn 1 đợt mới) → giảng viên thấy rõ dữ liệu mới chảy liên tục qua Kafka → Consumer làm sạch → PostgreSQL tăng dòng thực tế! //loc them
  - `stress`: Bơm lô test tải (`is_test=TRUE`, `batch_id=test_perf_...`) đo throughput & độ trễ.
  - `fault`: Tiêm 16 sự kiện kiểm thử (`is_test=TRUE`, `batch_id=test_fault_...`): 11 lỗi nặng + 3 trùng lặp + 1 HTML bẩn + 1 text rỗng.
- **Tại sao làm vậy (Phương án A — Backfill + Event-Time Stream Replay)?**
  - Tránh rủi ro chết CAPTCHA/chặn IP khi demo bằng crawler web trực tiếp.
  - Vừa chứng minh được **Volume** (200k reviews từ 12.2M gốc) và **Baseline** cho model, vừa chứng minh được **Velocity & Dynamic Update** (cập nhật định kỳ 30 phút/lần hoặc real-time) để kích hoạt cảnh báo sớm.
  - Ở chế độ `stress`/`fault`, tự gắn prefix `TEST_` vào `user_id` để khóa chính `review_id` **không bao giờ đè lên dữ liệu thật**.

---

### Bước 5 — Cleaning Consumer & Idempotent PG Sink (`src/cleaning_consumer.py`)
- **Làm gì:** Đọc `amazon.reviews.raw` → Validate → Clean → Dedup → Ghi `silver_fact_cleaned_reviews` + `amazon.reviews.cleaned`; lỗi thì tách sang `amazon.reviews.dlq` + `ops_dead_letter_events`.
- **Tại sao làm vậy?**
  - **Cache `de_lakehouse.bronze_dim_products` (895 dòng) trong RAM:** Join `parent_asin` trong $O(1)$ mà không phải query PostgreSQL 200.000 lần → đẩy tốc độ xử lý lên **~2.400 – 4.470 rows/s**.
  - **Khử trùng lặp 2 lớp (In-Batch + DB Upsert):** Khử trùng lặp ngay trong Python batch trước khi gọi `execute_values` (tránh lỗi `ON CONFLICT DO UPDATE cannot affect row a second time` của PostgreSQL), kết hợp `ON CONFLICT (review_id) DO UPDATE WHERE ...` áp dụng đúng **luật tie-breaking** (ưu tiên `verified_purchase=TRUE` → có text → text dài hơn → `helpful_vote` cao hơn → mới hơn).
  - **Manual Offset Commit (`enable.auto.commit=False`):** Chỉ commit Kafka offset **SAU KHI** PostgreSQL `conn.commit()` thành công → đảm bảo **At-Least-Once + Idempotent Sink = Effectively Exactly-Once** (tắt nóng consumer giữa chừng rồi bật lại không mất dữ liệu, không nhân đôi dòng).
  - **Non-blocking DLQ:** Gặp JSON vỡ, `rating=9`, `parent_asin` lạ... vẫn không crash consumer mà cô lập sang DLQ + commit offset để luồng chính chạy tiếp.

---

### Bước 6 — Automated Fault-Injection & Latency Benchmark (`src/benchmark_and_fault_test.py`)
- **Làm gì:** Chạy tự động cả bài test lỗi (16 kịch bản) lẫn bài test tải (5.000 bản ghi), kiểm tra 7 assertion bằng SQL thật trên PostgreSQL và xuất báo cáo `reports/ingestion_benchmark_report.md`.
- **Tại sao làm vậy?**
  - Có **bằng chứng định lượng (PASS/FAIL + con số thực đo)** để đưa vào báo cáo thay vì chỉ nói "em đã test rồi".
  - Chứng minh khả năng **cô lập dữ liệu test** (`silver_vw_prod_cleaned_reviews` = `0` dòng rò rỉ) và đo chính xác độ trễ qua 3 mốc thời gian: `ingest_timestamp` → `cleaned_timestamp` → `db_written_at`.

---

## 3. Những con số & điểm "ăn tiền" BẮT BUỘC NHỚ khi thuyết trình

1. **Quy mô dữ liệu thực tế:**
   - Quét streaming **1.288.490** metadata → lọc **895** sản phẩm (5 hãng: `Anker`, `Baseus`, `UGREEN`, `Logitech`, `SoundPEATS`; 5 ngành hàng).
   - Quét streaming **12.245.675** reviews → thu **200.000** raw reviews (2006–2023, 17 năm).
   - Sau Backfill 85% (170.000 raw) & làm sạch → **162.918 reviews sạch chính hãng** trong `silver_vw_prod_cleaned_reviews` (**22.124** reviews tiêu cực 1–3 sao).
2. **6 loại "data dơ" phát hiện thật & đã xử lý sạch:**
   - `1.188` bản ghi trùng lặp (`0.59%`), rác HTML (`<br />`, `&#34;`), `43` bản ghi trống `text`, `61.34%` sản phẩm thiếu `price`, `97.44%` thiếu `images`, và ~6.000 review nhiễu từ vỏ hộp/phụ kiện bên thứ 3 (`Hermitshell`, `khanka`, `co2CREA`...).
3. **Hiệu năng & Độ tin cậy thực đo (từ `ingestion_benchmark_report.md`):**
   - **7/7** bài kiểm thử **PASS** (11/11 lỗi vào DLQ, 3 bản ghi trùng gộp còn 1 theo đúng tie-breaking, 0 dòng test rò rỉ vào View production).
   - Producer: **`15.083 msg/s`** | Pipeline E2E (Kafka → Clean → PG): **`2.425 rows/s`** (stress 5k) và **`~4.470 rows/s`** (backfill 170k chỉ mất **38 giây**).
   - Độ trễ E2E: **`P50 = 569.75 ms`**, **`P95 = 1.982 ms`**, **`P99 = 1.985 ms`** (dưới 2 giây ngay cả khi burst 15.000 msg/s).

---

## 4. Câu hỏi giảng viên hay hỏi & Cách trả lời ngắn gọn (Q&A Cheat Sheet)

| Câu hỏi giảng viên có thể hỏi | Cách trả lời ghi điểm ngay |
|---|---|
| **"Tại sao không dùng crawler cào trực tiếp Shopee/Amazon mỗi 30 phút?"** | *"Cào live chỉ ra 0–2 review/30 phút (Small Data), không đủ Baseline để phát hiện bất thường và rất dễ bị chặn CAPTCHA khi demo. Nhóm dùng kiến trúc chuẩn **Backfill (85%) + Event-Time Stream Replay (15%)** qua Kafka KRaft để vừa có lịch sử dày, vừa demo được cập nhật định kỳ (30 phút/lần hoặc 15 giây/lần), vừa đo được tải & độ trễ thực tế."* |
| **"Nếu Consumer bị crash giữa chừng khi đang ghi DB thì có mất hoặc trùng dữ liệu không?"** | *"Không ạ. Consumer tắt `auto.commit` và chỉ commit Kafka offset **sau khi** PostgreSQL commit thành công. Nếu crash trước khi commit offset, Kafka sẽ gửi lại (at-least-once), và PostgreSQL dùng khóa tất định `review_id = SHA-256(user_id\|asin\|raw_timestamp_ms)` kèm `ON CONFLICT DO UPDATE` nên ghi lại bao nhiêu lần cũng **idempotent**, không bao giờ bị trùng."* |
| **"Nếu có 1 bản ghi JSON bị lỗi cú pháp hoặc sai schema thì pipeline có bị treo không?"** | *"Không ạ. Cleaning Consumer bắt lỗi từng bản ghi, đóng gói vào DLQ Envelope kèm `error_code` rồi đẩy sang topic `amazon.reviews.dlq` và bảng `ops_dead_letter_events`, sau đó vẫn commit offset bình thường để luồng chính chạy tiếp không bị tắc."* |
| **"Chạy test lỗi và benchmark độ trễ ngay trên hệ thống thật có làm hỏng số liệu của team Model/BI không?"** | *"Không ạ. Toàn bộ dữ liệu test bắt buộc gắn `is_test = TRUE`, `batch_id = test_...`, và prefix `TEST_` vào `user_id` nên không đụng khóa chính dữ liệu thật. Team Model và BI chỉ đọc qua View `silver_vw_prod_cleaned_reviews` (`WHERE is_test = FALSE AND is_official_store = TRUE`), đã kiểm chứng 0 dòng rò rỉ."* |
| **"Tại sao dùng `parent_asin` làm Partition Key của Kafka?"** | *"Để tất cả review của cùng 1 sản phẩm luôn rơi vào cùng 1 partition và giữ đúng thứ tự, giúp scale ngang nhiều Consumer song song mà không bị tranh chấp khóa trên cùng 1 sản phẩm và tối ưu cho bước gom nhóm cảnh báo sớm theo sản phẩm."* |
