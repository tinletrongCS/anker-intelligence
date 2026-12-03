#!/usr/bin/env python3
"""
Script 1 — Nạp dữ liệu lên BRONZE
=================================
Bronze = dữ liệu thô, chưa làm sạch gì:
  - Kafka `reviews.raw.v1`: review gốc + metadata (event_id, ingest_timestamp, batch_id, is_test)
  - Postgres `de_lakehouse.bronze_raw_reviews`: cùng review gốc (payload JSONB), ghi cùng lúc với Kafka
    (tắt bằng --no-bronze-pg). raw_hash = sha256(nguyên dòng gốc), giống bản R2 trên Neon -> đẩy lại không
    nhân bản. Chỉ ghi review của sản phẩm có trong bronze_dim_products (trên Neon: 561 sản phẩm Anker).
    DB đích: --bronze-dsn / env BRONZE_DSN (vd. Neon); mặc định Postgres local.

Trạng thái 03/12/2026: Bronze trên Neon chỉ có BACKFILL (165.525 review, tới 22/08/2021).
15% replay (26.303 review Anker) chỉ được ghi khi chạy demo streaming:
       BRONZE_DSN=<neon> python src/bronze_ingest.py --mode replay --batch-size 500 --interval-sec 15
  - `de_lakehouse.bronze_dim_products`: danh mục sản phẩm, nạp riêng bằng load_products_meta.py.
Script này là entrypoint chính thức cho tầng Bronze, gọi lại `kafka_producer.py`.

Hai kịch bản chạy:
  1) Lịch sử (backfill): 85% review cũ nhất -> nạp 1 lần làm baseline.
       python src/bronze_ingest.py --mode backfill
       python src/bronze_ingest.py --mode backfill --limit 2000        # thử nhỏ
  2) Streaming (replay): 15% review mới nhất, bắn theo từng đợt micro-batch.
       python src/bronze_ingest.py --mode replay --batch-size 500 --interval-sec 15 --max-batches 5

Ngoài ra còn --mode stress / --mode fault cho kiểm thử (xem kafka_producer.py).

Sau khi Bronze có dữ liệu, chạy tiếp Script 2:
  - Lịch sử:  python src/silver_backfill.py
  - Streaming: python src/silver_streaming.py
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from kafka_producer import main as _producer_main  # noqa: E402


if __name__ == "__main__":
    sys.exit(_producer_main(sys.argv[1:]))
