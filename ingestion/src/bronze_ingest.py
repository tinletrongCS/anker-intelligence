#!/usr/bin/env python3
"""
Script 1 — Nạp dữ liệu lên BRONZE (Kafka topic `reviews.raw.v1`)
================================================================
Bronze của pipeline = topic raw trên Kafka: review thô được bọc metadata
(event_id, ingest_timestamp, batch_id, is_test) rồi đẩy vào `reviews.raw.v1`,
chưa làm sạch gì cả. Script này là entrypoint chính thức cho tầng Bronze,
gọi lại `kafka_producer.py` (giữ nguyên logic cũ, không sửa).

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
