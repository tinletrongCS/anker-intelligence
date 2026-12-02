#!/usr/bin/env python3
"""
Script 2b — BRONZE -> SILVER dạng STREAMING liên tục
====================================================
Đọc Bronze (Kafka `reviews.raw.v1`) bằng Spark Structured Streaming
(spark_job1_cleaning, trigger processingTime) và ghi Silver liên tục:
mỗi micro-batch validate -> DLQ, clean, normalize, dedupe review_id +
watermark, category mapping taxonomy v2, revision detection.

Lọc brand ở logic chính (common_config.is_silver_clean_eligible):
chỉ Anker chính hãng + đúng 5 ngành vào `de_lakehouse.silver_reviews_clean`;
hãng thứ 3 đi `silver_reviews_filtered`, lỗi đi `pipeline.dlq.v1`.
Ghi PG dạng ON CONFLICT DO UPDATE -> chạy lại/restart không nhân bản dòng.

Chạy thật (Kafka -> PG + Kafka, chạy mãi tới Ctrl+C):
  python src/silver_streaming.py --dim-csv output_csv/dim_products.csv

Chạy thử an toàn (topic smoke + ghi file, không đụng PG):
  python src/silver_streaming.py --input-topic spark.smoke.raw.v1 \
      --starting-offsets latest --sink file --output-dir data/silver_streaming_smoke

Dữ liệu lịch sử (chạy 1 lần rồi dừng) dùng script riêng: silver_backfill.py
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Optional, Sequence

sys.path.insert(0, str(Path(__file__).resolve().parent))

from spark_job1_cleaning import main as _job1_main  # noqa: E402


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Bronze -> Silver (streaming liên tục, processingTime).",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--input-topic", default="reviews.raw.v1")
    p.add_argument("--bootstrap-servers", default=None)
    p.add_argument("--starting-offsets", default="latest", choices=["earliest", "latest"],
                   help="latest = chỉ nghe dữ liệu mới từ lúc khởi động.")
    p.add_argument("--processing-time", default="10 seconds", help="Chu kỳ micro-batch.")
    p.add_argument("--max-offsets-per-trigger", type=int, default=None)
    p.add_argument("--dim-csv", type=Path, default=Path("output_csv/dim_products.csv"))
    p.add_argument("--meta-jsonl", type=Path, default=None)
    p.add_argument("--products-source", choices=["csv", "jsonl", "pg"], default=None)
    p.add_argument("--sink", choices=["pg-kafka", "file"], default="pg-kafka")
    p.add_argument("--output-dir", type=Path, default=Path("data/silver_streaming_out"))
    p.add_argument("--checkpoint-dir", type=Path, default=Path("checkpoints/silver_streaming"))
    p.add_argument("--watermark-delay", default="1 day")
    return p.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    a = parse_args(argv)
    job_argv: list[str] = [
        "--source", "kafka",
        "--trigger", "processingTime",
        "--processing-time", a.processing_time,
        "--input-topic", a.input_topic,
        "--sink", a.sink,
        "--output-dir", str(a.output_dir),
        "--checkpoint-dir", str(a.checkpoint_dir),
        "--watermark-delay", a.watermark_delay,
        "--app-name", "anker-silver-streaming",
        "--starting-offsets", a.starting_offsets,
    ]
    if a.bootstrap_servers:
        job_argv += ["--bootstrap-servers", a.bootstrap_servers]
    if a.max_offsets_per_trigger:
        job_argv += ["--max-offsets-per-trigger", str(a.max_offsets_per_trigger)]
    if a.meta_jsonl:
        job_argv += ["--meta-jsonl", str(a.meta_jsonl)]
    else:
        job_argv += ["--dim-csv", str(a.dim_csv)]
    if a.products_source:
        job_argv += ["--products-source", a.products_source]
    return _job1_main(job_argv)


if __name__ == "__main__":
    sys.exit(main())
