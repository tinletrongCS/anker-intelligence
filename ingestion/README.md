# R1 · Data Ingestion — nối Bronze / Silver / Gold

Khớp contract [anker-intelligence](https://github.com/All-CO4033-261/anker-intelligence).

## Team hỏi: AI chưa lưu thì data đi đâu?

```text
raw_reviews_sample.jsonl
      │
      ▼
 bronze_ingest.py ──► Kafka reviews.raw.v1 + de_lakehouse.bronze_raw_reviews   ← Bronze (raw)
      │
      ▼
 Spark Silver / cleaning_consumer ──► silver_fact_cleaned_reviews (ops DI)
      │
      ├─► public.silver_reviews_clean     ← Silver #1 (LUÔN lưu review sạch)
      │         + Kafka silver.anker.reviews.clean.v1
      │
      ├─► absa.requests.bulk.v1 / live.v1       ← xếp hàng cho R3 (chỉ khi has_text)
      │
      └─► (filtered) silver_reviews_filtered

absa.results.v1  (R3 xong)
      │
      ▼
 absa_results_consumer   (POSTGRES_DSN = DB serving, cùng biến với R2 sync)
      │  map (review_key, content_hash) → public.review_revision
      └─► public.absa_prediction + public.absa_aspect   ← kết quả ABSA (backend + Gold đọc)

Gold (R2) = sync_silver_to_public_gold.py: silver_clean → public.review / review_revision,
            rồi --gold-only tính mart_* từ absa_prediction/absa_aspect
```

- **AI chưa chạy / chưa lưu:** review ở **Silver clean** và `public.review_revision`, chưa có `absa_prediction`.
- **AI xong:** sink upsert `absa_prediction` (lỗi không ghi đè ok, kết quả mới ghi đè lỗi cũ) + `absa_aspect`.
  Không lưu bản trùng ở `de_lakehouse` nữa.
- **Thứ tự:** R2 sync review/revision **trước** khi sink chạy. Kết quả chưa có revision bị bỏ qua và log
  `chưa có revision`; sau khi sync, chạy lại sink với `--group-id <mới>` để đọc lại `absa.results.v1` từ đầu
  (idempotent).
- **Không gửi text rỗng** lên `absa.requests.*` (đúng `absa_request_v1`).

## Bảng — tiền tố theo tầng

| Tầng | Bảng | Nội dung | Ai ghi |
|---|---|---|---|
| Bronze (`de_lakehouse`) | `de_lakehouse.bronze_raw_reviews` | review gốc như file nguồn (`payload` JSONB) + metadata; khóa `raw_hash` | `bronze_ingest.py` (cùng lúc đẩy `reviews.raw.v1`) |
| Bronze (`de_lakehouse`) | `de_lakehouse.bronze_dim_products` | danh mục sản phẩm | `load_products_meta.py` |
| Silver (`public`, local) | `silver_fact_cleaned_reviews` | review sạch (mọi brand), bảng vận hành DI | Spark Silver / `cleaning_consumer` |
| Silver (`public`, local) | `silver_reviews_clean` | Anker + 5 `category_id`, text sạch, `content_hash` | Spark Silver / `cleaning_consumer` |
| Silver (`public`, local) | `silver_reviews_filtered` | review hãng khác / ngoài 5 ngành | Spark Silver / `cleaning_consumer` |
| Silver (`public`, local) | view `silver_vw_prod_cleaned_reviews` | Anker official, bỏ trùng xuyên listing | `ensure_handoff_schema` |
| Gold (Neon) | `review`, `review_revision`, `absa_prediction`, `absa_aspect`, `mart_*`… | bảng serving dashboard | R2 sync; `absa_results_consumer` ghi `absa_*` |
| Ops | `ops_dead_letter_events`, view `vw_ingestion_latency_summary` | DLQ, đo độ trễ | consumer / benchmark |

`de_lakehouse` chỉ chứa Bronze. DB local cũ (tên `dim_products`, `fact_cleaned_reviews`, `de_lakehouse.silver_*`)
được `ensure_handoff_schema` tự đổi tên/chuyển schema ở lần chạy đầu, không mất dữ liệu.
`de_lakehouse.silver_reviews_absa` cũ thì xóa tay: `DROP TABLE IF EXISTS de_lakehouse.silver_reviews_absa;`

`content_hash = md5(full_text_for_nlp hoặc review_text_clean)` — hex thường, khớp README §9.

## Kafka (tên monorepo)

| Topic | Vai trò |
|---|---|
| `reviews.raw.v1` | Raw in |
| `reviews.cleaned.v1` | Cleaned stream DI |
| `pipeline.dlq.v1` | DLQ |
| `silver.anker.reviews.clean.v1` | Silver clean bus (DE đọc được) |
| `absa.requests.bulk.v1` / `live.v1` | Hàng đợi AI |
| `absa.results.v1` | Kết quả AI |

## Spark Job 1 — Structured Streaming (thay cleaning_consumer)

```text
reviews.raw.v1
  -> parse + validate        lỗi -> pipeline.dlq.v1
  -> clean                   HTML / star-title / URL / email / SĐT
  -> normalize               UTC, brand chính hãng theo store
  -> deduplicate             review_id + watermark(ingest_timestamp)
  -> category mapping        taxonomy v2 — 5 ngành
  -> revision detection      content_hash = md5(text)
  -> silver_reviews_clean + silver.anker.reviews.clean.v1
  -> absa.requests.*.v1 (chỉ khi has_text)
```

Giữ nguyên luật làm sạch: Spark UDF gọi `src/spark_cleaning.py`, dùng chung
`common_config.py` với consumer cũ. Watermark đặt trên `ingest_timestamp`
(không dùng timestamp review lịch sử 2006–2023, tránh rớt backfill).
`cleaning_consumer.py` giữ lại để rollback — không chạy 2 cái cùng lúc.

```powershell
cd ingestion

# Smoke test không cần Kafka/PG (Spark trên JSONL mẫu)
python tests/make_spark_smoke.py
python src/spark_job1_cleaning.py --source file `
  --input data/spark_smoke/raw.jsonl `
  --dim-csv output_csv/dim_products.csv `
  --sink file --output-dir data/spark_smoke_out

# Chạy thật: Kafka -> PG + Kafka (Structured Streaming, availableNow = hết rồi dừng)
python src/spark_job1_cleaning.py `
  --dim-csv output_csv/dim_products.csv `
  --trigger availableNow

# Chạy liên tục
python src/spark_job1_cleaning.py --dim-csv output_csv/dim_products.csv
```

> Windows: khuyến nghị Python 3.11 + `pyspark>=3.5,<4.0` (khớp DE).
> Python 3.13 + Spark 4.x có thể crash Python worker UDF trên Windows.

### Tách script Bronze / Silver

| Script | Vai trò | Kịch bản |
|---|---|---|
| `src/bronze_ingest.py` | Raw JSONL → **Bronze** (`reviews.raw.v1`) | `--mode backfill` = lịch sử 85%; `--mode replay` = streaming theo đợt (15% mới) |
| `src/silver_backfill.py` | **Bronze → Silver**, chạy 1 lần rồi dừng (`availableNow`) | Nạp lịch sử vào `public.silver_reviews_clean` |
| `src/silver_streaming.py` | **Bronze → Silver**, chạy liên tục (`processingTime`) | Dữ liệu mới chảy vào Silver theo micro-batch |

Cả 2 script Silver dùng chung engine `spark_job1_cleaning.py` + luật làm sạch
`common_config.py`/`spark_cleaning.py`. Lọc brand ở logic chính
(`is_silver_clean_eligible`): chỉ Anker chính hãng + đúng 5 ngành taxonomy v2
vào Silver clean; hãng thứ 3 → `silver_reviews_filtered`; lỗi → `pipeline.dlq.v1`.

```powershell
# 1) Bronze — lịch sử (85%, ~170k) / streaming theo đợt (15%)
python src/bronze_ingest.py --mode backfill --reviews-file ..\Bigdata\data\raw\raw_reviews_sample.jsonl
python src/bronze_ingest.py --mode replay --batch-size 500 --interval-sec 15 --max-batches 5

# 2a) Silver — lịch sử (chạy xong dừng)
python src/silver_backfill.py --dim-csv output_csv/dim_products.csv

# 2b) Silver — streaming liên tục (Ctrl+C để dừng)
python src/silver_streaming.py --dim-csv output_csv/dim_products.csv
```

> An toàn chạy lại: mọi ghi PG đều `ON CONFLICT DO UPDATE` theo
> `review_id`/`review_key`, không reset `analysis_status` — backfill lại
> không nhân bản, không phá Silver hiện có. Đã kiểm chứng 02/12/2026:
> backfill 170k → cleaned 168.326, Silver 157.286 → 157.416 dòng,
> filtered 11.318, DLQ không tăng, phát hiện 773 revision.
> Trên Windows chạy Spark qua Docker (`spark:3.5.7-python3`), xem
> `tests/run_silver_backfill_pg_docker.sh` và `tests/run_silver_streaming_smoke_docker.sh`.

## Chạy (đường cũ / các bước còn lại)

```powershell
cd ingestion

# Terminal 1 — raw in
python src/kafka_producer.py --mode backfill

# Terminal 2 — khi R3 đã đẩy absa.results.v1
python src/absa_results_consumer.py

# CSV bàn giao DE (vẫn dùng được)
python src/export_clean_csv.py
```

DE nạp CSV / sync Gold như README monorepo (`bronze_silver_kafka_pg.py`, `sync_silver_to_public_gold.py`).
