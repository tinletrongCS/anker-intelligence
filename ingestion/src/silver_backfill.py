#!/usr/bin/env python3
"""
Script 2a — BRONZE -> SILVER cho dữ liệu LỊCH SỬ (chạy 1 lần rồi dừng)
======================================================================
Đọc Bronze (Kafka `reviews.raw.v1` từ offset earliest, hoặc file JSONL raw)
qua Spark Job 1 (spark_job1_cleaning) với trigger availableNow:
validate -> DLQ, clean, normalize, dedupe review_id + watermark,
category mapping taxonomy v2, revision detection (content_hash md5).

Lọc brand nằm ở logic chính (common_config.is_silver_clean_eligible):
chỉ Anker chính hãng + đúng 5 ngành mới vào `public.silver_reviews_clean`;
hãng thứ 3 đi `silver_reviews_filtered`, lỗi đi `pipeline.dlq.v1`.

An toàn khi chạy lại: mọi ghi PG đều ON CONFLICT DO UPDATE theo
review_id/review_key và không reset analysis_status -> backfill lại không
nhân bản, không phá Silver hiện có.

Chạy thật (Kafka -> PG + Kafka):
  python src/silver_backfill.py --dim-csv output_csv/dim_products.csv

Chạy thử an toàn (không đụng PG/topic thật):
  python src/silver_backfill.py --input-topic spark.smoke.raw.v1 \
      --sink file --output-dir data/silver_backfill_smoke

Chạy từ Bronze trên Postgres (de_lakehouse.bronze_raw_reviews, vd. Neon) -> Silver cùng DB, thay toàn bộ:
  BRONZE_DSN=<neon> python src/silver_backfill.py --source bronze-pg --products-source pg --sink pg --replace

Chạy từ file raw (không cần Kafka):
  python src/silver_backfill.py --source file --input data/raw_wrapped.jsonl --sink file

Streaming liên tục dùng script riêng: silver_streaming.py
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
        description="Bronze -> Silver (lịch sử, availableNow, chạy xong dừng).",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--source", choices=["kafka", "file", "bronze-pg"], default="kafka")
    p.add_argument("--bronze-dsn", default=None, help="DB chứa de_lakehouse.bronze_* (mặc định env BRONZE_DSN).")
    p.add_argument("--silver-dsn", default=None, help="DB đích --sink pg (mặc định env SILVER_DSN, rồi bronze).")
    p.add_argument("--replace", action="store_true", help="--sink pg: thay toàn bộ Silver trong 1 transaction.")
    p.add_argument("--input", type=Path, default=None, help="JSONL raw khi --source file.")
    p.add_argument("--input-topic", default="reviews.raw.v1")
    p.add_argument("--bootstrap-servers", default=None)
    p.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"])
    p.add_argument("--max-offsets-per-trigger", type=int, default=None,
                   help="Giới hạn số message đọc (chạy thử từng phần).")
    p.add_argument("--dim-csv", type=Path, default=Path("output_csv/dim_products.csv"))
    p.add_argument("--meta-jsonl", type=Path, default=None)
    p.add_argument("--products-source", choices=["csv", "jsonl", "pg"], default=None)
    p.add_argument("--sink", choices=["pg-kafka", "pg", "file"], default="pg-kafka")
    p.add_argument("--output-dir", type=Path, default=Path("data/silver_backfill_out"))
    p.add_argument("--checkpoint-dir", type=Path, default=Path("checkpoints/silver_backfill"))
    p.add_argument("--watermark-delay", default="1 day")
    return p.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    a = parse_args(argv)
    job_argv: list[str] = [
        "--source", a.source,
        "--trigger", "availableNow",
        "--sink", a.sink,
        "--output-dir", str(a.output_dir),
        "--checkpoint-dir", str(a.checkpoint_dir),
        "--watermark-delay", a.watermark_delay,
        "--app-name", "anker-silver-backfill",
        "--starting-offsets", a.starting_offsets,
    ]
    if a.source == "kafka":
        job_argv += ["--input-topic", a.input_topic]
        if a.bootstrap_servers:
            job_argv += ["--bootstrap-servers", a.bootstrap_servers]
        if a.max_offsets_per_trigger:
            job_argv += ["--max-offsets-per-trigger", str(a.max_offsets_per_trigger)]
    elif a.source == "file":
        if not a.input:
            raise SystemExit("--source file cần --input <file JSONL raw>")
        job_argv += ["--input", str(a.input)]
    if a.bronze_dsn:
        job_argv += ["--bronze-dsn", a.bronze_dsn]
    if a.silver_dsn:
        job_argv += ["--silver-dsn", a.silver_dsn]
    if a.replace:
        job_argv.append("--replace")
    if a.meta_jsonl:
        job_argv += ["--meta-jsonl", str(a.meta_jsonl)]
    elif a.products_source != "pg":
        job_argv += ["--dim-csv", str(a.dim_csv)]
    if a.products_source:
        job_argv += ["--products-source", a.products_source]
    return _job1_main(job_argv)


if __name__ == "__main__":
    sys.exit(main())
