# DATA CONTRACT — HỆ THỐNG PHÂN TÍCH PHẢN HỒI KHÁCH HÀNG & CẢNH BÁO SỚM VẤN ĐỀ CHẤT LƯỢNG SẢN PHẨM

> **Trạng thái tài liệu:** `FINAL v1.0 (CONFIRMED — Phương án A: Historical Backfill + Event-Time Stream Replay)`  
> **Phạm vi sở hữu (Owner):** Data Engineering — Data Ingestion (Kafka KRaft), Data Cleaning & Normalization, PostgreSQL Persistence, Fault-Injection & Latency Benchmarking.  
> **Đối tượng sử dụng (Consumers):** Nhóm Data Science / ML (NLP Aspect/Issue Extraction, Anomaly Detection / Early Warning) & Nhóm BI/Dashboard.  
> **Ngày chốt bản v1.0:** `2026-11-21`  
> **Căn cứ đối chiếu thực tế:** `reports/initial_data_profiling.json`, `reports/initial_data_profiling.md`, `data/raw/raw_reviews_sample.jsonl`, `data/raw/filtered_products_meta.jsonl`.

---

## 1. Tổng quan nguồn & phạm vi dữ liệu

### 1.1 Nguồn gốc & Quy mô thu thập thực tế (Bronze Layer)
- **Dataset gốc:** `McAuley-Lab/Amazon-Reviews-2023` (Hugging Face Hub), cấu hình nhóm ngành `Cell_Phones_and_Accessories`.
  - Metadata: `raw_meta_Cell_Phones_and_Accessories` — đã quét toàn bộ **1.288.490** bản ghi, lọc được **895 sản phẩm** mục tiêu (`data/raw/filtered_products_meta.jsonl`).
  - Reviews: `raw_review_Cell_Phones_and_Accessories` — đã quét **12.245.675** bản ghi, thu thập đủ **200.000 raw reviews** (`data/raw/raw_reviews_sample.jsonl`, tỷ lệ hit `1.63%`, trung bình `223.46` reviews/sản phẩm).
- **Khoảng thời gian dữ liệu (Time Span):**
  - `min_timestamp`: `1160040523000` (`2006-10-05T09:28:43+00:00`)
  - `max_timestamp`: `1683330100826` (`2023-05-05T23:41:40.826000+00:00`)
  - Độ rộng chuỗi thời gian: **~17 năm** (0 bản ghi thiếu/lỗi timestamp).

### 1.2 Phạm vi 5 Thương hiệu & 5 Nhóm ngành hàng (Số liệu thực tế)

| Thương hiệu (`matched_brand`) | Số sản phẩm | Tỷ lệ SP | Số Reviews | Tỷ lệ Reviews |
|---|---:|---:|---:|---:|
| `Anker` | 561 | 62.68% | 191,828 | 95.91% |
| `Baseus` | 153 | 17.09% | 3,859 | 1.93% |
| `UGREEN` | 115 | 12.85% | 3,280 | 1.64% |
| `Logitech` | 58 | 6.48% | 767 | 0.38% |
| `SoundPEATS` | 8 | 0.89% | 266 | 0.13% |
| **Tổng cộng** | **895** | **100.00%** | **200,000** | **100.00%** |

| Nhóm ngành hàng (`product_category`) | Số sản phẩm | Số Reviews | Tỷ lệ Reviews |
|---|---:|---:|---:|
| Củ sạc nhanh (`Fast Charger`) | 426 | 108,256 | 54.13% |
| Pin sạc dự phòng (`Power Bank`) | 280 | 78,506 | 39.25% |
| Cáp sạc & truyền dữ liệu (`Charging & Data Cable`) | 67 | 9,342 | 4.67% |
| Tai nghe không dây (`Wireless Audio`) | 100 | 3,423 | 1.71% |
| Hub chuyển đổi & Dock (`USB-C Hub & Dock`) | 22 | 473 | 0.24% |

### 1.3 Các phát hiện chất lượng dữ liệu thực tế từ Profiling & Soi mẫu JSONL
1. **Phân phối điểm đánh giá (`rating`):** `1★: 14,908 (7.45%)`, `2★: 6,682 (3.34%)`, `3★: 8,449 (4.22%)`, `4★: 19,372 (9.69%)`, `5★: 150,589 (75.29%)`. Nhóm 1–3 sao chiếm **30.039 reviews (15.02%)**, nhóm 1–2 sao chiếm **21.590 reviews (10.79%)**.
2. **Bản ghi nghi ngờ trùng lặp:** Phát hiện **1.188 dòng thừa (`0.59%`)** trên **1.085 khóa** `(user_id, asin, timestamp)` (tổng `2.273` dòng liên quan).
3. **Độ đầy đủ (Completeness):**
   - **Tập Reviews:** `rating`, `title`, `asin`, `parent_asin`, `user_id`, `timestamp`, `helpful_vote`, `verified_purchase` đầy đủ **100.00%**. Riêng `text` có **43 bản ghi chuỗi rỗng `""` (`0.02%`)**; `images` là mảng rỗng `[]` ở **194.873 bản ghi (`97.44%`)** (chỉ `5.127` reviews = `2.56%` có ảnh đính kèm).
   - **Tập Metadata:** `price` bị `null` ở **549/895 sản phẩm (`61.34%`)**; `categories` rỗng `[]` ở **75 sản phẩm (`8.38%`)**; `store` bị `null` ở **1 sản phẩm (`0.11%`)**.
4. **Nhiễu HTML trong văn bản thực tế:** Soi mẫu `raw_reviews_sample.jsonl` cho thấy `text` chứa thẻ HTML và HTML entities (ví dụ: `<br /><br />`, `&#34;` thay cho dấu `"`).
5. **Nhiễu phụ kiện bên thứ 3 & phân loại nhầm trong Metadata:**
   - Top raw `store` xuất hiện các hãng bán hộp đựng/bao da bên thứ 3 như `Hermitshell` (34 SP, 1.315 reviews), `khanka` (17 SP, 958 reviews), `co2CREA` (8 SP, 689 reviews), `caseling` (2 SP, 318 reviews), `GWCASE`, `TNSO`... do tiêu đề chứa cụm *"Case Compatible with Anker..."*. (Riêng `ROAV` là thương hiệu con của Anker).
   - Một số ốp điện thoại có cụm `Support Wireless Charging` (như `B073S4S2VV`, `store: TNSO`) bị gắn nhầm vào `Tai nghe không dây (Wireless Audio)`.

### 1.4 Chiến lược vận hành Ingestion (Phương án A — Backfill + Dynamic Stream Replay)
Để vừa đảm bảo **Baseline lịch sử đủ dày** cho mô hình phát hiện bất thường, vừa chứng minh được **tính cập nhật định kỳ / luồng thời gian thực (Velocity)** mà không phụ thuộc vào crawler bên ngoài:
- **Pha 1 — Historical Backfill (~85% tập dữ liệu, theo thứ tự thời gian cũ hơn):** Đẩy nhanh qua Kafka KRaft (`--mode backfill`, `batch_id = prod_backfill_...`) → Cleaning → PostgreSQL để tạo sẵn dữ liệu nền.
- **Pha 2 — Dynamic Scheduled / Continuous Replay (~15% tập dữ liệu mới nhất):** Sắp xếp tăng dần theo `timestamp` và đẩy vào Kafka theo từng micro-batch định kỳ (`--mode replay`, cấu hình linh hoạt `--interval-sec 1800` = 30 phút cho chuẩn vận hành hoặc `--interval-sec 30` khi đứng demo trực tiếp) → cập nhật liên tục vào PostgreSQL để kích hoạt cảnh báo sớm.
- **Pha 3 — Fault-Injection & Stress Benchmark:** Đẩy dữ liệu kiểm thử (`--mode fault` / `--mode stress`, `is_test = true`, `batch_id = test_...`) nhằm kiểm chứng DLQ, idempotency và đo độ trễ `p50 / p95 / p99`.

---

## 2. Hợp đồng Schema & Kiểu dữ liệu (Raw Event vs. Cleaned Review)

### 2.1 Raw Review Event Schema (Đầu vào Kafka `reviews.raw.v1`)
Bản ghi đẩy vào topic raw giữ nguyên cấu trúc từ `raw_reviews_sample.jsonl` và **bắt buộc bọc thêm metadata kỹ thuật ingestion**:

| Tên trường | Kiểu JSON | Bắt buộc | Nguồn / Ý nghĩa |
|---|---|---|---|
| `event_id` | `string` (UUID v4) | **NOT NULL** | Định danh duy nhất của mỗi lần phát sự kiện (traceability & DLQ). |
| `ingest_timestamp` | `string` (UTC ISO-8601) | **NOT NULL** | Thời điểm Producer đẩy message vào Kafka (dùng đo độ trễ E2E). |
| `batch_id` | `string` | **NOT NULL** | Mã lô chạy (`prod_YYYYMMDD_HHMMSS` hoặc `test_<scenario>_...`). |
| `is_test` | `boolean` | **NOT NULL** | Cờ cô lập dữ liệu test lỗi / test tải (`false` cho dữ liệu chính). |
| `extracted_at` | `string` (UTC ISO-8601) | NULLABLE | Thời điểm trích xuất từ Hugging Face ở bước Bronze. |
| `rating` | `number` (`float`) | **NOT NULL** | Điểm đánh giá gốc từ Amazon (`1.0` – `5.0`). |
| `title` | `string` | NULLABLE | Tiêu đề review gốc. |
| `text` | `string` | NULLABLE | Nội dung review gốc (có thể rỗng `""` hoặc chứa HTML). |
| `images` | `array<object>` | NULLABLE | Danh sách object ảnh (`small_image_url`, `medium_image_url`, `large_image_url`, `attachment_type`); thường là `[]`. |
| `asin` | `string` | **NOT NULL** | Mã SKU con (Child ASIN, vd: `B07WYCJLS7`). |
| `parent_asin` | `string` | **NOT NULL** | Mã sản phẩm cha để join với Metadata (vd: `B0BW8D4VC2`). |
| `user_id` | `string` | **NOT NULL** | Mã định danh người đánh giá trên Amazon. |
| `timestamp` | `integer` (`int64`) | **NOT NULL** | Unix epoch **milliseconds** (13 chữ số, vd: `1673301265927`). |
| `helpful_vote` | `integer` | NULLABLE | Số lượt bình chọn hữu ích (mặc định `0` nếu null). |
| `verified_purchase` | `boolean` | NULLABLE | Đánh dấu đã mua hàng xác thực trên Amazon. |

### 2.2 Cleaned Review Schema (Đầu ra Kafka `reviews.cleaned.v1` & PostgreSQL `silver_fact_cleaned_reviews`)

| Tên trường | Kiểu chuẩn (PG / JSON) | Bắt buộc | Quy tắc chuẩn hóa & Ý nghĩa nghiệp vụ |
|---|---|---|---|
| `review_id` | `VARCHAR(64)` / `string` | **NOT NULL (PK)** | Khóa định danh tất định: `SHA-256(user_id + "\|" + asin + "\|" + raw_timestamp_ms)`. Đảm bảo **idempotency** tuyệt đối. |
| `event_id` | `UUID` / `string` | **NOT NULL** | Lưu vết `event_id` mới nhất đã cập nhật bản ghi này. |
| `asin` | `VARCHAR(20)` / `string` | **NOT NULL** | Trim + uppercase (`B07WYCJLS7`). |
| `parent_asin` | `VARCHAR(20)` / `string` | **NOT NULL (FK)** | Trim + uppercase; nối với bảng `de_lakehouse.bronze_dim_products`. |
| `user_id` | `VARCHAR(64)` / `string` | **NOT NULL** | Trim; giữ nguyên định danh gốc. |
| `brand_normalized` | `VARCHAR(32)` / `string` | **NOT NULL** | Chuẩn hóa về đúng 5 giá trị: `Anker`, `Baseus`, `UGREEN`, `Logitech`, `SoundPEATS` (hoặc `OTHER_THIRD_PARTY` nếu giữ phụ kiện bên thứ 3). |
| `raw_store` | `VARCHAR(128)` / `string` | NULLABLE | Giá trị `store` gốc từ metadata (để đối chiếu kiểm toán). |
| `is_official_store` | `BOOLEAN` / `boolean` | **NOT NULL** | `TRUE` nếu `raw_store` thuộc chính hãng/sub-brand (`Anker`, `ROAV`, `Baseus`, `UGREEN`, `Logitech`, `SoundPEATS`); `FALSE` với bên thứ 3 (`Hermitshell`, `khanka`...). |
| `product_category` | `VARCHAR(64)` / `string` | **NOT NULL** | 1 trong 5 nhóm chuẩn: `FAST_CHARGER`, `POWER_BANK`, `CHARGING_CABLE`, `USB_HUB_DOCK`, `WIRELESS_AUDIO` (hoặc `ACCESSORY_CASE` nếu phát hiện ốp/hộp đựng). |
| `rating` | `SMALLINT` / `integer` | **NOT NULL** | Ép từ float (`5.0`) sang nguyên `1..5`; kiểm tra `CHECK (rating BETWEEN 1 AND 5)`. |
| `is_negative_review` | `BOOLEAN` / `boolean` | **NOT NULL** | Cờ nhanh cho nhóm phân tích: `rating <= 3` *(đề xuất mặc định; cần xác nhận 1–2 hay 1–3 sao)*. |
| `review_title_clean` | `TEXT` / `string` | **NOT NULL** | `html.unescape()`, xóa thẻ HTML, chuẩn hóa khoảng trắng; rỗng → `""`. |
| `review_text_clean` | `TEXT` / `string` | **NOT NULL** | `html.unescape()`, đổi `<br />` → `\n`, xóa thẻ HTML còn lại, gom khoảng trắng thừa; rỗng → `""`. |
| `full_text_for_nlp` | `TEXT` / `string` | **NOT NULL** | Ghép `review_title_clean + ". " + review_text_clean` (nếu `text` rỗng thì fallback về `review_title_clean`). |
| `is_empty_text` | `BOOLEAN` / `boolean` | **NOT NULL** | `TRUE` nếu `review_text_clean == ""` (đánh dấu 43 bản ghi trống text). |
| `text_char_length` | `INTEGER` / `integer` | **NOT NULL** | Độ dài ký tự của `review_text_clean` (phục vụ lọc spam/review quá ngắn). |
| `has_images` | `BOOLEAN` / `boolean` | **NOT NULL** | `TRUE` nếu `image_count > 0` (`2.56%` tập dữ liệu — tín hiệu mạnh cho lỗi vật lý). |
| `image_count` | `SMALLINT` / `integer` | **NOT NULL** | `len(images)`, mặc định `0`. |
| `helpful_vote` | `INTEGER` / `integer` | **NOT NULL** | Mặc định `0`, kiểm tra `>= 0`. |
| `verified_purchase` | `BOOLEAN` / `boolean` | **NOT NULL** | Mặc định `FALSE` nếu null. |
| `raw_timestamp_ms` | `BIGINT` / `integer` | **NOT NULL** | Lưu nguyên Unix epoch ms để đối soát & khử trùng lặp chính xác. |
| `review_timestamp_utc` | `TIMESTAMPTZ` / `string` | **NOT NULL** | Chuyển đổi từ `raw_timestamp_ms / 1000.0` sang UTC (`YYYY-MM-DDTHH:MM:SS.sssZ`). |
| `review_date` | `DATE` / `string` | **NOT NULL** | Ngày UTC (`YYYY-MM-DD`) phục vụ gom nhóm theo ngày/tuần/tháng. |
| `ingest_timestamp` | `TIMESTAMPTZ` / `string` | **NOT NULL** | Kế thừa từ Raw Event (UTC). |
| `cleaned_timestamp` | `TIMESTAMPTZ` / `string` | **NOT NULL** | Thời điểm hoàn tất làm sạch tại Cleaning Service (UTC). |
| `db_written_at` | `TIMESTAMPTZ` / `string` | **NOT NULL** | Thời điểm ghi thành công vào PostgreSQL (`DEFAULT NOW()`), dùng tính E2E latency. |
| `batch_id` | `VARCHAR(64)` / `string` | **NOT NULL** | Mã lô chạy (`prod_...` hoặc `test_...`). |
| `is_test` | `BOOLEAN` / `boolean` | **NOT NULL** | `FALSE` mặc định; `TRUE` cho dữ liệu test lỗi / đo trễ. |

### 2.3 Product Metadata Reference (`de_lakehouse.bronze_dim_products`)
- Lưu 895 sản phẩm từ `filtered_products_meta.jsonl`: `parent_asin` (PK), `title`, `raw_store`, `brand_normalized`, `is_official_store`, `product_category`, `categories` (`JSONB`), `price` (`NUMERIC(10,2)` **NULLABLE** vì 61.34% null), `has_price` (`BOOLEAN`), `average_rating` (`NUMERIC(3,2)`), `rating_number` (`INTEGER`), `extracted_at` (`TIMESTAMPTZ`).

---

## 3. Luật Data Cleaning & Xử lý bản ghi lỗi (Quality & Dead-Letter Policy)

### 3.1 Quy tắc khử trùng lặp (Deduplication Policy)
- **Khóa định danh tự nhiên (Natural Dedup Key):** `(user_id, asin, raw_timestamp_ms)` → băm thành `review_id = SHA-256(user_id|asin|raw_timestamp_ms)`.
- **Mức độ ảnh hưởng thực tế:** Loại bỏ chính xác **1.188 bản ghi thừa (`0.59%`)** trên 200.000 reviews.
- **Tiêu chí giữ bản ghi khi trùng khóa (Tie-Breaking / Upsert Rule):**
  1. Ưu tiên bản ghi có `verified_purchase = TRUE`.
  2. Ưu tiên bản ghi có `is_empty_text = FALSE` (độ dài `text_char_length` lớn hơn).
  3. Ưu tiên bản ghi có `helpful_vote` cao hơn.
  4. Nếu vẫn bằng nhau: giữ bản ghi có `ingest_timestamp` mới nhất (hoặc `ON CONFLICT (review_id) DO NOTHING` nếu payload giống hệt nhau để tối ưu tốc độ ghi).

### 3.2 Quy tắc làm sạch dựa trên Profiling thực tế

| Vấn đề thực tế đã phát hiện | Tỷ lệ / Số lượng | Luật xử lý chuẩn hóa | Phân loại |
|---|---:|---|---|
| `text` là chuỗi rỗng `""` | 43 dòng (`0.02%`) | Giữ lại bản ghi, gắn `is_empty_text = TRUE`, gán `full_text_for_nlp = review_title_clean` *(để trống nếu title cũng bị loại)*. | Soft Flag |
| Title Amazon tự sinh lộ sao (~13%) | ~21k dòng | Bỏ title nếu là sao dạng chữ (`Five Stars`), số (`5 stars!`), hoặc ký tự (`*****` / `★★★`), kể cả đuôi dấu câu/emoji. | Transform |
| Title trùng / tiền tố cắt `...` của `text` | ~14k dòng | Bỏ title khỏi `full_text_for_nlp` (tránh lặp chữ). | Transform |
| Token rỗng `None` / `N/A` | ~61 dòng | Coi như chuỗi rỗng trước khi ghép NLP. | Transform |
| Thẻ `[[VIDEOID:...]]` / `[[ASIN:...]]`, URL, email, SĐT | vài trăm dòng | Xóa VIDEOID; `[[ASIN:X tên]]` → giữ `tên`; bỏ URL; che email/SĐT thành `[email]` / `[phone]`. | Transform |
| Review trùng xuyên listing (cùng user + text + ngày, khác `parent_asin`) | 131 nhóm / +165 dòng | Dedupe theo `(user_id, text chuẩn hóa, review_date)` + unique partial index `cross_listing_key`. | Transform |
| HTML tags (`<br />`) & entities (`&#34;`) trong `text`/`title` | Phổ biến trên tập mẫu | Decode `html.unescape()`, thay `<br\s*/?>` bằng `\n`, strip toàn bộ thẻ HTML, gom nhiều khoảng trắng liên tiếp. | Transform |
| `rating` kiểu float (`5.0`) hoặc ngoài `[1, 5]` | 0 lỗi trên 200k raw, có thể xuất hiện khi test lỗi | Nếu `1 <= rating <= 5` và là số nguyên (`.0`): ép `SMALLINT`. Nếu `null`, không phải số, hoặc ngoài `[1, 5]`: **Reject → DLQ**. | Hard Reject |
| `timestamp` epoch ms | 0 lỗi trên 200k raw | Chấp nhận epoch ms hợp lệ trong khoảng `[2000-01-01, NOW() + 1 day]`. Nếu `null`, âm, không parse được, hoặc vượt tương lai: **Reject → DLQ**. | Hard Reject |
| `images` mảng rỗng `[]` | 194.873 dòng (`97.44%`) | Không lưu mảng URL thô vào bảng chính (giảm dung lượng PG); chỉ lưu `image_count` & `has_images`. | Transform |
| `price` bị `null` trong Metadata | 549/895 SP (`61.34%`) | **Không drop sản phẩm**, giữ `price = NULL` và gắn `has_price = FALSE`. | Soft Flag |
| `store` bên thứ 3 (`Hermitshell`, `khanka`, `co2CREA`, `GWCASE`, `TNSO`...) | ~65+ SP / ~1.3k+ reviews từng bị gắn nhầm Anker | **Chỉ tin `store`** (Anker/ROAV/Soundcore); title kiểu *"Compatible with Anker"* → `OTHER_THIRD_PARTY`, `is_official_store=FALSE`. View bàn giao chỉ giữ Anker official + 5 `category_id` taxonomy v2. | Soft Flag / Filter |
| Bucket cũ `FAST_CHARGER` lẫn wireless + cable | ~26k wireless + ~10k cable | Gán `category_id` ∈ {`wired_charger`,`wireless_charger`,`power_bank`,`cable`,`phone_case`}; xuất `output_csv/parent_asin_category_map.csv` để DE không tự đoán. | Transform |
| `parent_asin` không tồn tại trong `de_lakehouse.bronze_dim_products` | 0 trên 200k raw, có thể xảy ra khi test lỗi | Đẩy sang **DLQ** với mã `ERR_ORPHAN_PARENT_ASIN` để không vi phạm Foreign Key PostgreSQL. | Hard Reject |

### 3.3 Cơ chế Quarantine / Dead-Letter (Không làm gián đoạn luồng chính)
Bất kỳ message nào vi phạm luật **Hard Reject** sẽ **không** làm crash consumer và **không** được ghi vào `silver_fact_cleaned_reviews`. Thay vào đó, Cleaning Service:
1. Bọc nguyên payload gốc vào **DLQ Envelope** kèm mã lỗi chuẩn hóa:
   - `ERR_JSON_PARSE`: Message không phải JSON hợp lệ.
   - `ERR_MISSING_REQUIRED_FIELD`: Thiếu 1 trong các trường bắt buộc (`event_id`, `user_id`, `asin`, `parent_asin`, `rating`, `timestamp`).
   - `ERR_INVALID_RATING`: `rating` sai kiểu hoặc ngoài `[1, 5]`.
   - `ERR_INVALID_TIMESTAMP`: `timestamp` sai kiểu hoặc ngoài khoảng thời gian hợp lệ.
   - `ERR_ORPHAN_PARENT_ASIN`: `parent_asin` không khớp bảng `de_lakehouse.bronze_dim_products`.
   - `ERR_DB_WRITE_FAILED`: Lỗi ghi PostgreSQL sau khi đã hết số lần retry (mặc định 3 lần với exponential backoff).
2. Đẩy sự kiện lỗi vào Kafka topic `pipeline.dlq.v1` (và ghi log structured JSON + tùy chọn ghi bảng `ops_dead_letter_events` trong PostgreSQL).
3. Commit offset của Kafka consumer để luồng chính tiếp tục xử lý không bị tắc nghẽn (*non-blocking pipeline*).

---

## 4. Hợp đồng Kafka KRaft & PostgreSQL

### 4.1 Kiến trúc Kafka KRaft Topics

| Topic Name | Mục đích | Partitions (đề xuất) | Partition Key | Retention | Compression |
|---|---|---:|---|---|---|
| `reviews.raw.v1` | Hứng sự kiện raw review (khớp anker-intelligence R1) | `6` | `parent_asin` | 7 ngày | `lz4` hoặc `snappy` |
| `reviews.cleaned.v1` | Bản ghi DI đã làm sạch & chuẩn hóa (trước DE silver) | `6` | `parent_asin` | 7 ngày | `lz4` hoặc `snappy` |
| `pipeline.dlq.v1` | Bản ghi lỗi / quarantine (khớp anker-intelligence DLQ) | `3` | `event_id` | 30 ngày | `gzip` |
| `absa.requests.live.v1` / `absa.requests.bulk.v1` | Hàng đợi request AI (R1 router → R3) | `3` | `review_key` | 7 ngày | `lz4` |
| `absa.results.v1` | Kết quả ABSA từ AI worker | `3` | `review_key` | 7 ngày | `lz4` |
| `silver.anker.reviews.clean.v1` / `filtered.v1` | Silver DE sau lọc Anker + taxonomy v2 | `3` | `review_key` | 7 ngày | `lz4` |

> **Lý do chọn `parent_asin` làm Partition Key (raw/cleaned):** Đảm bảo mọi review của cùng một sản phẩm luôn đi vào cùng một partition theo đúng thứ tự xử lý — tối ưu cho cả việc kiểm tra trùng lặp lẫn tính toán cửa sổ thời gian (sliding window) cảnh báo sớm theo từng sản phẩm ở các bước sau.

#### Mẫu JSON Message trên `pipeline.dlq.v1`
```json
{
  "dlq_id": "550e8400-e29b-41d4-a716-446655440000",
  "event_id": "c7b8f9a1-2e4d-4c1a-9b3a-1f2e3d4c5b6a",
  "source_topic": "reviews.raw.v1",
  "source_partition": 2,
  "source_offset": 104521,
  "error_code": "ERR_INVALID_RATING",
  "error_message": "rating=9.0 is outside valid range [1, 5]",
  "failed_at_utc": "2026-11-20T08:15:30.123456+00:00",
  "batch_id": "test_fault_20261120_01",
  "is_test": true,
  "raw_payload": "{...}"
}
```

### 4.2 Hợp đồng Bảng PostgreSQL (Idempotent Design & Điểm nối với Model)

```sql
-- 1. Bảng Master sản phẩm (từ filtered_products_meta.jsonl)
CREATE TABLE IF NOT EXISTS de_lakehouse.bronze_dim_products (
    parent_asin        VARCHAR(20) PRIMARY KEY,
    title              TEXT NOT NULL,
    raw_store          VARCHAR(128),
    brand_normalized   VARCHAR(32) NOT NULL,
    is_official_store  BOOLEAN NOT NULL DEFAULT TRUE,
    product_category   VARCHAR(64) NOT NULL,
    categories_json    JSONB,
    price              NUMERIC(10, 2),
    has_price          BOOLEAN NOT NULL DEFAULT FALSE,
    average_rating     NUMERIC(3, 2),
    rating_number      INTEGER,
    extracted_at       TIMESTAMPTZ,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Bảng Review sạch (Core Silver Table — đảm bảo Idempotency qua PK & Unique Key)
CREATE TABLE IF NOT EXISTS silver_fact_cleaned_reviews (
    review_id            VARCHAR(64) PRIMARY KEY,       -- SHA-256(user_id|asin|raw_timestamp_ms)
    event_id             UUID NOT NULL,
    asin                 VARCHAR(20) NOT NULL,
    parent_asin          VARCHAR(20) NOT NULL REFERENCES de_lakehouse.bronze_dim_products(parent_asin),
    user_id              VARCHAR(64) NOT NULL,
    brand_normalized     VARCHAR(32) NOT NULL,
    is_official_store    BOOLEAN NOT NULL DEFAULT TRUE,
    product_category     VARCHAR(64) NOT NULL,
    rating               SMALLINT NOT NULL CHECK (rating BETWEEN 1 AND 5),
    is_negative_review   BOOLEAN NOT NULL,
    review_title_clean   TEXT NOT NULL DEFAULT '',
    review_text_clean    TEXT NOT NULL DEFAULT '',
    full_text_for_nlp    TEXT NOT NULL DEFAULT '',
    is_empty_text        BOOLEAN NOT NULL DEFAULT FALSE,
    text_char_length     INTEGER NOT NULL DEFAULT 0,
    has_images           BOOLEAN NOT NULL DEFAULT FALSE,
    image_count          SMALLINT NOT NULL DEFAULT 0,
    helpful_vote         INTEGER NOT NULL DEFAULT 0 CHECK (helpful_vote >= 0),
    verified_purchase    BOOLEAN NOT NULL DEFAULT FALSE,
    raw_timestamp_ms     BIGINT NOT NULL,
    review_timestamp_utc TIMESTAMPTZ NOT NULL,
    review_date          DATE NOT NULL,
    ingest_timestamp     TIMESTAMPTZ NOT NULL,
    cleaned_timestamp    TIMESTAMPTZ NOT NULL,
    db_written_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    batch_id             VARCHAR(64) NOT NULL,
    is_test              BOOLEAN NOT NULL DEFAULT FALSE,

    CONSTRAINT uq_review_natural_key UNIQUE (user_id, asin, raw_timestamp_ms)
);

CREATE INDEX IF NOT EXISTS idx_reviews_prod_time
    ON silver_fact_cleaned_reviews (parent_asin, review_timestamp_utc)
    WHERE is_test = FALSE;

CREATE INDEX IF NOT EXISTS idx_reviews_brand_cat_time
    ON silver_fact_cleaned_reviews (brand_normalized, product_category, review_date)
    WHERE is_test = FALSE;

CREATE INDEX IF NOT EXISTS idx_reviews_batch_test
    ON silver_fact_cleaned_reviews (is_test, batch_id);

-- 3. View sản xuất (Production View) — Nhóm Model & BI chỉ đọc từ View này
-- Tự động loại bỏ dữ liệu test (is_test = TRUE) và phụ kiện bên thứ 3 (is_official_store = FALSE)
CREATE OR REPLACE VIEW silver_vw_prod_cleaned_reviews AS
SELECT *
FROM silver_fact_cleaned_reviews
WHERE is_test = FALSE
  AND is_official_store = TRUE;

-- 4. Bảng Audit Dead-Letter (Tùy chọn bổ sung song song Kafka DLQ)
CREATE TABLE IF NOT EXISTS ops_dead_letter_events (
    dlq_id           UUID PRIMARY KEY,
    event_id         UUID,
    source_topic     VARCHAR(128) NOT NULL,
    source_partition INTEGER,
    source_offset    BIGINT,
    error_code       VARCHAR(64) NOT NULL,
    error_message    TEXT NOT NULL,
    raw_payload      TEXT NOT NULL,
    batch_id         VARCHAR(64),
    is_test          BOOLEAN NOT NULL DEFAULT FALSE,
    failed_at_utc    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

### 4.3 Điểm nối (Integration Contract) với Bảng Kết quả Model & Cảnh báo sớm
Để nhóm Model/Analytics ghi kết quả vào PostgreSQL mà không sửa cấu trúc bảng `silver_fact_cleaned_reviews`, đề xuất 2 điểm nối chuẩn:
1. **Kết quả phân tích cấp độ Review** (ví dụ bảng `model_review_nlp_results`):
   - Khóa nối: `review_id VARCHAR(64) REFERENCES silver_fact_cleaned_reviews(review_id)`.
   - Các cột dự kiến của team Model: `sentiment_label`, `sentiment_score`, `issue_category` (quá nhiệt, sạc chậm, đứt cáp, lỗi cổng, chai pin...), `model_version`, `scored_at`.
2. **Kết quả cảnh báo sớm cấp độ Sản phẩm / Thời gian** (ví dụ bảng `model_early_warning_alerts`):
   - Khóa nối: `parent_asin VARCHAR(20) REFERENCES de_lakehouse.bronze_dim_products(parent_asin)` + cửa sổ thời gian `(window_start_date, window_end_date)`.
   - Các cột dự kiến: `negative_rate`, `baseline_rate`, `anomaly_score` (Z-score/EWMA), `severity_level` (`LOW`/`MEDIUM`/`HIGH`/`CRITICAL`), `top_issue_keywords`, `alert_created_at`.

### 4.4 Đảm bảo Idempotency khi chạy lại (Replay) hoặc Test lỗi
Mọi lệnh ghi vào PostgreSQL đều sử dụng `INSERT INTO silver_fact_cleaned_reviews (...) VALUES (...) ON CONFLICT (review_id) DO UPDATE SET ...` (áp dụng đúng luật tie-breaking ở Mục 3.1) hoặc `ON CONFLICT (review_id) DO NOTHING`. Nhờ đó, dù Kafka consumer bị kill đột ngột rồi replay lại offset (at-least-once delivery), số lượng bản ghi sạch trong DB vẫn **không bao giờ bị nhân đôi**.

---

## 5. Quy ước cô lập dữ liệu cho Test lỗi & Đo độ trễ (Isolation & Benchmarking)

Để việc chạy **Fault-Injection Test** (bơm bản ghi bẩn, ngắt broker/consumer giữa chừng) và **Latency / Throughput Benchmark** không làm sai lệch số liệu phân tích của team Model & BI:

1. **Đánh dấu bắt buộc ở tầng Event & DB:**
   - Mọi message sinh ra từ script test **bắt buộc** set `is_test = true`.
   - Quy ước đặt tên `batch_id`:
     - Dữ liệu thật: `prod_YYYYMMDD_HHMMSS`
     - Test lỗi dữ liệu / lỗi hệ thống: `test_fault_<case>_YYYYMMDD_HHMMSS` (vd: `test_fault_bad_rating_20261120_150000`)
     - Test tải & đo độ trễ: `test_perf_<rate>rps_YYYYMMDD_HHMMSS` (vd: `test_perf_1000rps_20261120_153000`)
2. **Cách ly truy vấn cho Downstream:**
   - Nhóm Model & Dashboard **bắt buộc** đọc qua View `silver_vw_prod_cleaned_reviews` (hoặc luôn có điều kiện `WHERE is_test = FALSE`).
   - Partial Index `WHERE is_test = FALSE` giúp truy vấn production không bị chậm dù bảng có chứa dữ liệu test.
3. **Công thức đo độ trễ Ingestion (End-to-End Latency Metrics):**
   - `cleaning_latency_ms = EXTRACT(EPOCH FROM (cleaned_timestamp - ingest_timestamp)) * 1000`
   - `e2e_ingestion_latency_ms = EXTRACT(EPOCH FROM (db_written_at - ingest_timestamp)) * 1000`
   - Thống kê báo cáo theo từng `batch_id` bằng `PERCENTILE_CONT(0.50 / 0.95 / 0.99)` trên nhóm `WHERE is_test = TRUE AND batch_id LIKE 'test_perf_%'`.
4. **Quy trình dọn dẹp sau khi test (Post-Test Cleanup):**
   - Sau khi xuất xong báo cáo benchmark/test lỗi, có thể dọn sạch DB bằng 1 câu lệnh an toàn:
     ```sql
     DELETE FROM silver_fact_cleaned_reviews WHERE is_test = TRUE AND batch_id LIKE 'test_%';
     DELETE FROM ops_dead_letter_events WHERE is_test = TRUE AND batch_id LIKE 'test_%';
     ```

---

## 6. Bảng Quyết định đã chốt (Approved Decisions — v1.0)

Bản Data Contract **v1.0** đã chốt thống nhất theo **Phương án A (Historical Backfill + Dynamic Stream Replay)** và 6 quyết định kỹ thuật dưới đây để triển khai đồng bộ toàn bộ hạ tầng Ingestion & Cleaning:

| # | Hạng mục | Quyết định đã chốt (v1.0) |
|---:|---|---|
| 1 | **43 bản ghi `text` rỗng (`0.02%`)** | **Giữ lại** trong `silver_fact_cleaned_reviews`, gắn `is_empty_text = TRUE` và fallback `full_text_for_nlp = review_title_clean`. |
| 2 | **Ngưỡng review tiêu cực (`is_negative_review`)** | **1–3 sao (`rating <= 3`)** (`30.039` reviews = `15.02%`) để không bỏ sót phản ánh lỗi kỹ thuật ở mức 3 sao. |
| 3 | **Nhiễu phụ kiện bên thứ 3 (`Hermitshell`, `khanka`...)** | **Giữ lại** trong `silver_fact_cleaned_reviews` kèm cờ `is_official_store = FALSE` để bảo toàn audit; tự động lọc `is_official_store = TRUE` trong View `silver_vw_prod_cleaned_reviews`. |
| 4 | **Tên bảng & khóa nối với Model** | `de_lakehouse.bronze_dim_products` (`PK: parent_asin`), `silver_fact_cleaned_reviews` (`PK: review_id = SHA-256(user_id\|asin\|raw_timestamp_ms)`), `silver_vw_prod_cleaned_reviews`. |
| 5 | **Cô lập dữ liệu Test lỗi & Đo độ trễ** | Dùng **chung topic/bảng** kết hợp `is_test = TRUE` + tiền tố `batch_id = test_...` + View `silver_vw_prod_cleaned_reviews` (`WHERE is_test = FALSE AND is_official_store = TRUE`). |
| 6 | **Lưu trữ Dead-Letter (DLQ)** | **Dùng cả hai:** Đẩy ra Kafka topic `pipeline.dlq.v1` đồng thời ghi vào bảng `ops_dead_letter_events` trong PostgreSQL để phục vụ truy vấn/báo cáo kiểm thử lỗi. |
