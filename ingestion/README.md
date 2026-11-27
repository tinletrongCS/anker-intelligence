# R1 · Data Ingestion — nối Bronze / Silver / Gold

Khớp contract [anker-intelligence](https://github.com/All-CO4033-261/anker-intelligence).

## Team hỏi: AI chưa lưu thì data đi đâu?

```text
reviews.raw.v1
      │
      ▼
 cleaning_consumer ──► fact_cleaned_reviews (ops DI)
      │
      ├─► de_lakehouse.silver_reviews_clean     ← Silver #1 (LUÔN lưu review sạch)
      │         + Kafka silver.anker.reviews.clean.v1
      │
      ├─► absa.requests.bulk.v1 / live.v1       ← xếp hàng cho R3 (chỉ khi has_text)
      │
      └─► (filtered) silver_reviews_filtered

absa.results.v1  (R3 xong)
      │
      ▼
 absa_results_consumer
      │
      └─► de_lakehouse.silver_reviews_absa      ← Silver #2 (kết quả ABSA)

Gold (R2) = silver_clean  LEFT JOIN  silver_absa
         = de_lakehouse.vw_silver_reviews_for_gold
         → public.review / mart_* (Supabase)
```

- **AI chưa chạy / chưa lưu:** review vẫn ở **Silver clean**; `analysis_status = pending`.
- **AI xong:** thêm dòng **Silver ABSA**; Gold join được sentiment/aspect.
- **Không gửi text rỗng** lên `absa.requests.*` (đúng `absa_request_v1`).

## Hai bảng Silver

| Bảng | Nội dung | Ai ghi |
|---|---|---|
| `de_lakehouse.silver_reviews_clean` | Anker + 5 `category_id`, text sạch, `content_hash` | R1 cleaning |
| `de_lakehouse.silver_reviews_absa` | `status`, `predictions[]` theo `(review_key, content_hash, prediction_set_id)` | R1 sink từ R3 |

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

## Chạy

```powershell
cd ingestion   # hoặc Bigdata root nếu chạy từ repo DI

# Terminal 1 — clean → silver_clean + absa requests
python src/cleaning_consumer.py

# Terminal 2 — raw in
python src/kafka_producer.py --mode backfill

# Terminal 3 — khi R3 đã đẩy absa.results.v1
python src/absa_results_consumer.py

# CSV bàn giao DE (vẫn dùng được)
python src/export_clean_csv.py
```

DE nạp CSV / sync Gold như README monorepo (`bronze_silver_kafka_pg.py`, `sync_silver_to_public_gold.py`).
