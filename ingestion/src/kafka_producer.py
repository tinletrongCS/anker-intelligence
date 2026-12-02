#!/usr/bin/env python3
"""
Step 4: Multi-Mode Kafka KRaft Producer (`amazon.reviews.raw`)
==============================================================
Đọc `data/raw/raw_reviews_sample.jsonl` và đẩy sự kiện vào Kafka topic
`reviews.raw.v1` (Partition Key = `parent_asin`) — khớp anker-intelligence R1.

Hỗ trợ 4 chế độ vận hành (Phương án A + Kiểm thử):
  1) --mode backfill : Đẩy nhanh ~85% dữ liệu lịch sử (cũ hơn) làm Baseline.
  2) --mode replay   : Đẩy ~15% dữ liệu mới nhất theo micro-batch định kỳ
                       (vd: --interval-sec 1800 = 30 phút, hoặc 30 giây khi demo).
  3) --mode stress   : Bơm lô dữ liệu test tải (is_test=True, batch_id=test_perf_...)
                       để đo throughput & độ trễ p50/p95/p99.
  4) --mode fault    : Tiêm (inject) bộ bản ghi bẩn/lỗi đa dạng (JSON vỡ, rating=9,
                       thiếu trường, timestamp âm, parent_asin lạ, trùng lặp 3x,
                       HTML bẩn + text rỗng) để kiểm chứng DLQ & Idempotency.

Lệnh chạy mẫu:
  # 1) Chạy thử backfill nhanh 2.000 reviews
  python src/kafka_producer.py --mode backfill --limit 2000

  # 2) Chạy backfill đầy đủ 85% (~170.000 reviews)
  python src/kafka_producer.py --mode backfill

  # 3) Demo cập nhật định kỳ (15% dữ liệu mới, mỗi 15 giây bắn 1 batch 500 reviews, 5 batch)
  python src/kafka_producer.py --mode replay --batch-size 500 --interval-sec 15 --max-batches 5

  # 4) Bơm bộ test lỗi (Fault-Injection)
  python src/kafka_producer.py --mode fault

  # 5) Bơm test tải đo độ trễ (5.000 reviews, tốc độ tối đa)
  python src/kafka_producer.py --mode stress --limit 5000 --rate 0
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import psycopg2
from confluent_kafka import KafkaException, Producer
from psycopg2.extras import Json, execute_values
from tqdm import tqdm

from common_config import (
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_RAW,
    PgConfig,
    ensure_bronze_raw_schema,
    setup_logger,
    utc_now_iso,
)


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Multi-mode Kafka KRaft Producer cho Amazon Reviews 2023.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--mode",
        type=str,
        required=True,
        choices=["backfill", "replay", "stress", "fault"],
        help="Chế độ chạy của Producer.",
    )
    parser.add_argument(
        "--reviews-file",
        type=Path,
        default=Path("data/raw/raw_reviews_sample.jsonl"),
        help="Đường dẫn file raw_reviews_sample.jsonl.",
    )
    parser.add_argument(
        "--bootstrap-servers",
        type=str,
        default=KAFKA_BOOTSTRAP_SERVERS,
        help="Địa chỉ Kafka broker.",
    )
    parser.add_argument(
        "--topic",
        type=str,
        default=TOPIC_RAW,
        help="Kafka topic đích.",
    )
    parser.add_argument(
        "--backfill-ratio",
        type=float,
        default=0.85,
        help="Tỷ lệ dữ liệu lịch sử dùng cho backfill (phần còn lại dùng cho replay).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Giới hạn số bản ghi đẩy (dùng cho smoke test backfill hoặc stress test).",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=500,
        help="Số reviews mỗi micro-batch ở chế độ --mode replay.",
    )
    parser.add_argument(
        "--interval-sec",
        type=float,
        default=30.0,
        help="Khoảng nghỉ (giây) giữa các micro-batch ở chế độ --mode replay (1800 = 30 phút).",
    )
    parser.add_argument(
        "--max-batches",
        type=int,
        default=None,
        help="Số micro-batch tối đa ở chế độ --mode replay (None = chạy hết tập replay).",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=0.0,
        help="Giới hạn tốc độ bắn (events/giây) ở chế độ stress/backfill (0 = tốc độ tối đa).",
    )
    parser.add_argument(
        "--batch-id",
        type=str,
        default=None,
        help="Ghi đè batch_id thủ công (nếu để trống sẽ tự sinh theo Data Contract v1.0).",
    )
    parser.add_argument(
        "--bronze-pg",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Ghi review gốc vào de_lakehouse.bronze_raw_reviews cùng lúc đẩy Kafka. "
        "Chỉ áp dụng cho backfill/replay; stress/fault là dữ liệu test nên không ghi.",
    )
    parser.add_argument(
        "--bronze-dsn",
        default=os.getenv("BRONZE_DSN"),
        help="DSN của DB chứa Bronze (vd. Neon). Mặc định POSTGRES_* local. "
        "Hiện tại Bronze chỉ có backfill; chạy --mode replay (demo streaming) để ghi tiếp 15%% review mới.",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
    )
    return parser.parse_args(argv)


def create_kafka_producer(bootstrap_servers: str) -> Producer:
    """Khởi tạo confluent_kafka.Producer tối ưu cho throughput & độ tin cậy."""
    conf = {
        "bootstrap.servers": bootstrap_servers,
        "acks": "all",
        "compression.type": "lz4",
        "linger.ms": 10,
        "batch.size": 65536,
        "queue.buffering.max.messages": 200000,
        "retries": 5,
    }
    return Producer(conf)


def load_sorted_reviews_with_hash(reviews_file: Path) -> List[Tuple[Dict[str, Any], str]]:
    """Đọc file raw, sắp xếp tăng dần theo timestamp; kèm raw_hash = sha256(nguyên dòng gốc).

    raw_hash khớp cách R2 tính trên Neon (de_lakehouse.bronze_raw_reviews), nên đẩy lại / replay không nhân bản.
    """
    if not reviews_file.exists():
        raise FileNotFoundError(f"Không tìm thấy file reviews: {reviews_file}")
    pairs: List[Tuple[Dict[str, Any], str]] = []
    with reviews_file.open("r", encoding="utf-8") as fin:
        for line in fin:
            line = line.rstrip("\r\n")
            if not line.strip():
                continue
            pairs.append((json.loads(line), hashlib.sha256(line.encode("utf-8")).hexdigest()))
    pairs.sort(key=lambda pr: int(pr[0].get("timestamp") or 0))
    return pairs


def load_sorted_reviews(reviews_file: Path) -> List[Dict[str, Any]]:
    """Đọc toàn bộ file raw_reviews_sample.jsonl và sắp xếp tăng dần theo timestamp."""
    return [rec for rec, _ in load_sorted_reviews_with_hash(reviews_file)]


def safe_produce(
    producer: Producer,
    topic: str,
    key: Optional[str],
    value_bytes: bytes,
    delivery_errors: List[str],
) -> None:
    """Đẩy 1 message vào Kafka, tự động poll khi hàng đợi cục bộ đầy."""
    key_bytes = key.encode("utf-8") if key is not None else None

    def _on_delivery(err: Any, _msg: Any) -> None:
        if err is not None:
            delivery_errors.append(str(err))

    while True:
        try:
            producer.produce(
                topic=topic,
                key=key_bytes,
                value=value_bytes,
                on_delivery=_on_delivery,
            )
            producer.poll(0)
            return
        except BufferError:
            producer.poll(0.1)


class BronzeRawWriter:
    """Ghi review gốc vào de_lakehouse.bronze_raw_reviews theo lô. Đẩy lại cùng file không nhân bản (raw_hash).

    Chỉ ghi review có parent_asin trong de_lakehouse.bronze_dim_products của DB đích (trên Neon = 561 sản phẩm
    Anker của R2), nên Bronze chỉ chứa review của sản phẩm đã có trong danh mục.
    """

    SQL = """
        INSERT INTO de_lakehouse.bronze_raw_reviews (
            raw_hash, event_id, parent_asin, asin, user_id, review_timestamp_ms,
            batch_id, is_test, ingest_timestamp, source_topic, payload
        ) VALUES %s
        ON CONFLICT (raw_hash) DO NOTHING
    """

    def __init__(self, conn: Any, source_topic: str, batch_rows: int = 1000):
        self.conn = conn
        self.source_topic = source_topic
        self.batch_rows = batch_rows
        self.rows: List[Tuple[Any, ...]] = []
        self.inserted = 0
        self.seen = 0
        self.skipped_no_product = 0
        with conn.cursor() as cur:
            cur.execute("SELECT parent_asin FROM de_lakehouse.bronze_dim_products")
            self.known_products = {row[0] for row in cur.fetchall()}
        if not self.known_products:
            raise RuntimeError("de_lakehouse.bronze_dim_products đang rỗng: nạp danh mục sản phẩm trước.")

    def add(self, raw_rec: Dict[str, Any], ev: Dict[str, Any], raw_hash: str) -> None:
        if raw_rec.get("parent_asin") not in self.known_products:
            self.skipped_no_product += 1
            return
        ts = raw_rec.get("timestamp")
        self.rows.append((
            raw_hash, ev["event_id"], raw_rec.get("parent_asin"), raw_rec.get("asin"),
            raw_rec.get("user_id"), int(ts) if isinstance(ts, (int, float)) else None,
            ev["batch_id"], ev["is_test"], ev["ingest_timestamp"], self.source_topic, Json(raw_rec),
        ))
        if len(self.rows) >= self.batch_rows:
            self.flush()

    def flush(self) -> None:
        if not self.rows:
            return
        with self.conn.cursor() as cur:
            execute_values(cur, self.SQL, self.rows, page_size=len(self.rows))
            self.inserted += cur.rowcount
        self.conn.commit()
        self.seen += len(self.rows)
        self.rows.clear()


def wrap_raw_event(
    raw_rec: Dict[str, Any],
    batch_id: str,
    is_test: bool,
    override_user_prefix: Optional[str] = None,
) -> Dict[str, Any]:
    """Bọc raw review với đầy đủ metadata kỹ thuật bắt buộc theo Data Contract v1.0."""
    event = dict(raw_rec)
    if override_user_prefix and event.get("user_id"):
        # Tránh đụng review_id (PK) của dữ liệu production khi chạy stress/fault test
        event["user_id"] = f"{override_user_prefix}_{event['user_id']}"
    event["event_id"] = str(uuid.uuid4())
    event["ingest_timestamp"] = utc_now_iso()
    event["batch_id"] = batch_id
    event["is_test"] = is_test
    return event


def build_fault_injection_payloads(
    sample_valid_record: Dict[str, Any],
    batch_id: str,
) -> List[Tuple[str, Optional[str], bytes]]:
    """
    Sinh bộ 15 sự kiện test lỗi đa dạng (Fault-Injection Suite) với is_test=True:
    - 10 bản ghi lỗi nặng (phải bị chặn vào DLQ)
    - 3 bản ghi trùng khóa y hệt nhau (kiểm chứng Idempotency -> chỉ tạo 1 dòng trong DB)
    - 2 bản ghi hợp lệ có dữ liệu bẩn mềm (HTML tags + text rỗng -> kiểm chứng Soft Cleaning)
    """
    payloads: List[Tuple[str, Optional[str], bytes]] = []
    valid_parent = str(sample_valid_record.get("parent_asin") or "B01414HRWE")
    valid_asin = str(sample_valid_record.get("asin") or "B00VH8ENXE")
    now_ms = int(time.time() * 1000) - 60_000

    # 1. JSON vỡ cú pháp (ERR_JSON_PARSE)
    payloads.append(
        ("ERR_JSON_PARSE", "fault_broken_json", b'{"event_id": "fault_broken_json", "is_test": true, "rating": 5.0, ')
    )

    # 2. Thiếu user_id (ERR_MISSING_REQUIRED_FIELD)
    ev = wrap_raw_event(sample_valid_record, batch_id, is_test=True)
    ev["user_id"] = None
    payloads.append(("ERR_MISSING_USER_ID", valid_parent, json.dumps(ev).encode("utf-8")))

    # 3. Thiếu asin (ERR_MISSING_REQUIRED_FIELD)
    ev = wrap_raw_event(sample_valid_record, batch_id, is_test=True)
    ev["asin"] = ""
    payloads.append(("ERR_MISSING_ASIN", valid_parent, json.dumps(ev).encode("utf-8")))

    # 4. Thiếu parent_asin (ERR_MISSING_REQUIRED_FIELD)
    ev = wrap_raw_event(sample_valid_record, batch_id, is_test=True)
    ev["parent_asin"] = None
    payloads.append(("ERR_MISSING_PARENT_ASIN", None, json.dumps(ev).encode("utf-8")))

    # 5-7. Rating ngoài [1, 5] hoặc sai kiểu (ERR_INVALID_RATING)
    for idx, bad_rating in enumerate([9.0, 0, "five_stars"], start=1):
        ev = wrap_raw_event(sample_valid_record, batch_id, is_test=True, override_user_prefix=f"TEST_BADR{idx}")
        ev["rating"] = bad_rating
        payloads.append((f"ERR_INVALID_RATING_{bad_rating}", valid_parent, json.dumps(ev).encode("utf-8")))

    # 8-10. Timestamp lỗi: âm, vượt tương lai, chuỗi rác (ERR_INVALID_TIMESTAMP)
    for idx, bad_ts in enumerate([-1000, 9_999_999_999_999, "not_a_timestamp"], start=1):
        ev = wrap_raw_event(sample_valid_record, batch_id, is_test=True, override_user_prefix=f"TEST_BADTS{idx}")
        ev["timestamp"] = bad_ts
        payloads.append((f"ERR_INVALID_TIMESTAMP_{bad_ts}", valid_parent, json.dumps(ev).encode("utf-8")))

    # 11. Orphan parent_asin không có trong de_lakehouse.bronze_dim_products (ERR_ORPHAN_PARENT_ASIN)
    ev = wrap_raw_event(sample_valid_record, batch_id, is_test=True, override_user_prefix="TEST_ORPHAN")
    ev["parent_asin"] = "B000ORPHAN9"
    payloads.append(("ERR_ORPHAN_PARENT_ASIN", "B000ORPHAN9", json.dumps(ev).encode("utf-8")))

    # 12-14. 3 bản ghi trùng lặp cùng khóa (user_id, asin, timestamp) -> chỉ được lưu 1 dòng trong DB
    dup_user = f"TEST_DUP_{batch_id}"
    for dup_i, (verified, helpful, txt) in enumerate(
        [
            (False, 0, "Duplicate copy 1 (unverified)"),
            (True, 5, "Duplicate copy 2 (verified, higher helpful_vote - SHOULD WIN)"),
            (False, 1, "Duplicate copy 3 (unverified)"),
        ],
        start=1,
    ):
        ev = {
            "event_id": str(uuid.uuid4()),
            "ingest_timestamp": utc_now_iso(),
            "batch_id": batch_id,
            "is_test": True,
            "extracted_at": utc_now_iso(),
            "rating": 2.0,
            "title": "Overheating issue",
            "text": txt,
            "images": [],
            "asin": valid_asin,
            "parent_asin": valid_parent,
            "user_id": dup_user,
            "timestamp": now_ms,
            "helpful_vote": helpful,
            "verified_purchase": verified,
        }
        payloads.append((f"VALID_DUPLICATE_#{dup_i}", valid_parent, json.dumps(ev).encode("utf-8")))

    # 15. Bản ghi hợp lệ có HTML bẩn + entities (kiểm chứng làm sạch HTML)
    ev_html = {
        "event_id": str(uuid.uuid4()),
        "ingest_timestamp": utc_now_iso(),
        "batch_id": batch_id,
        "is_test": True,
        "extracted_at": utc_now_iso(),
        "rating": 1.0,
        "title": "<b>Dangerous</b> &#34;Charger&#34;",
        "text": "Got super hot!<br /><br />Stopped charging after 3/4&#34; cable bent.",
        "images": [{"small_image_url": "https://example.com/img1.jpg"}],
        "asin": valid_asin,
        "parent_asin": valid_parent,
        "user_id": f"TEST_HTML_{batch_id}",
        "timestamp": now_ms + 1,
        "helpful_vote": 3,
        "verified_purchase": True,
    }
    payloads.append(("VALID_HTML_CLEANING", valid_parent, json.dumps(ev_html).encode("utf-8")))

    # 16. Bản ghi hợp lệ bị trống text (kiểm chứng is_empty_text=TRUE & fallback title)
    ev_empty = {
        "event_id": str(uuid.uuid4()),
        "ingest_timestamp": utc_now_iso(),
        "batch_id": batch_id,
        "is_test": True,
        "extracted_at": utc_now_iso(),
        "rating": 3.0,
        "title": "Charges slower than advertised",
        "text": "",
        "images": [],
        "asin": valid_asin,
        "parent_asin": valid_parent,
        "user_id": f"TEST_EMPTY_{batch_id}",
        "timestamp": now_ms + 2,
        "helpful_vote": 0,
        "verified_purchase": True,
    }
    payloads.append(("VALID_EMPTY_TEXT", valid_parent, json.dumps(ev_empty).encode("utf-8")))

    return payloads


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    logger = setup_logger("kafka_producer", log_level=args.log_level, log_file=Path("logs/kafka_producer.log"))

    ts_tag = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    producer = create_kafka_producer(args.bootstrap_servers)
    delivery_errors: List[str] = []
    bronze: Optional[BronzeRawWriter] = None
    pg_conn = None
    if args.bronze_pg and args.mode in ("backfill", "replay"):
        pg_conn = (psycopg2.connect(args.bronze_dsn) if args.bronze_dsn
                   else psycopg2.connect(**PgConfig().to_psycopg_kwargs()))
        ensure_bronze_raw_schema(pg_conn)
        bronze = BronzeRawWriter(pg_conn, args.topic)
        logger.info("Bronze PG bật: ghi review gốc vào de_lakehouse.bronze_raw_reviews (%s)",
                    "BRONZE_DSN" if args.bronze_dsn else "Postgres local")

    try:
        logger.info("Đang nạp & sắp xếp theo timestamp từ %s...", args.reviews_file)
        review_pairs = load_sorted_reviews_with_hash(args.reviews_file)
        all_reviews = [rec for rec, _ in review_pairs]
        raw_hash_of = {id(rec): h for rec, h in review_pairs}
        total_records = len(all_reviews)
        split_idx = int(total_records * args.backfill_ratio)
        logger.info(
            "Tổng reviews: %d | Backfill slice (%.0f%%): %d | Replay slice: %d",
            total_records,
            args.backfill_ratio * 100,
            split_idx,
            total_records - split_idx,
        )

        # ---------------------------------------------------------------------
        # MODE 1: BACKFILL (85% lịch sử -> Baseline)
        # ---------------------------------------------------------------------
        if args.mode == "backfill":
            batch_id = args.batch_id or f"prod_backfill_{ts_tag}"
            target_records = all_reviews[:split_idx]
            if args.limit is not None:
                target_records = target_records[: args.limit]

            logger.info("Bắt đầu BACKFILL %d reviews | batch_id=%s", len(target_records), batch_id)
            start = time.perf_counter()
            sleep_per_msg = (1.0 / args.rate) if args.rate > 0 else 0.0

            for rec in tqdm(target_records, desc="Producer | Backfill", unit=" msg", dynamic_ncols=True):
                ev = wrap_raw_event(rec, batch_id=batch_id, is_test=False)
                if bronze:
                    bronze.add(rec, ev, raw_hash_of[id(rec)])
                safe_produce(
                    producer,
                    args.topic,
                    key=str(ev.get("parent_asin") or ""),
                    value_bytes=json.dumps(ev, ensure_ascii=False).encode("utf-8"),
                    delivery_errors=delivery_errors,
                )
                if sleep_per_msg > 0:
                    time.sleep(sleep_per_msg)

            producer.flush(30)
            if bronze:
                bronze.flush()
            elapsed = time.perf_counter() - start
            logger.info(
                "Hoàn tất BACKFILL | sent=%d | errors=%d | elapsed=%.2fs | rate=%.1f msg/s | batch_id=%s",
                len(target_records),
                len(delivery_errors),
                elapsed,
                len(target_records) / max(elapsed, 0.001),
                batch_id,
            )

        # ---------------------------------------------------------------------
        # MODE 2: REPLAY (15% mới nhất -> Micro-batch định kỳ)
        # ---------------------------------------------------------------------
        elif args.mode == "replay":
            replay_records = all_reviews[split_idx:]
            if args.limit is not None:
                replay_records = replay_records[: args.limit]

            total_batches = (len(replay_records) + args.batch_size - 1) // args.batch_size
            if args.max_batches is not None:
                total_batches = min(total_batches, args.max_batches)

            logger.info(
                "Bắt đầu SCHEDULED REPLAY | batches=%d | batch_size=%d | interval=%.1fs",
                total_batches,
                args.batch_size,
                args.interval_sec,
            )
            sent_total = 0
            for b_idx in range(total_batches):
                chunk = replay_records[b_idx * args.batch_size : (b_idx + 1) * args.batch_size]
                if not chunk:
                    break
                batch_id = args.batch_id or f"prod_replay_{ts_tag}_b{b_idx + 1:03d}"
                b_start = time.perf_counter()

                for rec in chunk:
                    ev = wrap_raw_event(rec, batch_id=batch_id, is_test=False)
                    if bronze:
                        bronze.add(rec, ev, raw_hash_of[id(rec)])
                    safe_produce(
                        producer,
                        args.topic,
                        key=str(ev.get("parent_asin") or ""),
                        value_bytes=json.dumps(ev, ensure_ascii=False).encode("utf-8"),
                        delivery_errors=delivery_errors,
                    )
                producer.flush(30)
                if bronze:
                    bronze.flush()
                sent_total += len(chunk)
                min_ts = chunk[0].get("timestamp")
                max_ts = chunk[-1].get("timestamp")
                logger.info(
                    "Replay Batch %d/%d hoàn tất | batch_id=%s | sent=%d | event_ts=[%s..%s] | %.2fs",
                    b_idx + 1,
                    total_batches,
                    batch_id,
                    len(chunk),
                    min_ts,
                    max_ts,
                    time.perf_counter() - b_start,
                )
                if b_idx < total_batches - 1 and args.interval_sec > 0:
                    logger.info("Đang chờ %.1f giây trước micro-batch tiếp theo...", args.interval_sec)
                    time.sleep(args.interval_sec)

            logger.info("Hoàn tất REPLAY | total_sent=%d | errors=%d", sent_total, len(delivery_errors))

        # ---------------------------------------------------------------------
        # MODE 3: STRESS / LATENCY BENCHMARK (is_test=True, batch_id=test_perf_...)
        # ---------------------------------------------------------------------
        elif args.mode == "stress":
            limit = args.limit or 5_000
            rate_label = f"{int(args.rate)}rps" if args.rate > 0 else "maxrps"
            batch_id = args.batch_id or f"test_perf_{rate_label}_{ts_tag}"
            stress_records = all_reviews[:limit]

            logger.info(
                "Bắt đầu STRESS BENCHMARK | count=%d | rate=%s | is_test=True | batch_id=%s",
                len(stress_records),
                rate_label,
                batch_id,
            )
            start = time.perf_counter()
            sleep_per_msg = (1.0 / args.rate) if args.rate > 0 else 0.0

            for rec in tqdm(stress_records, desc="Producer | Stress", unit=" msg", dynamic_ncols=True):
                ev = wrap_raw_event(
                    rec,
                    batch_id=batch_id,
                    is_test=True,
                    override_user_prefix=f"TEST_{ts_tag}",
                )
                safe_produce(
                    producer,
                    args.topic,
                    key=str(ev.get("parent_asin") or ""),
                    value_bytes=json.dumps(ev, ensure_ascii=False).encode("utf-8"),
                    delivery_errors=delivery_errors,
                )
                if sleep_per_msg > 0:
                    time.sleep(sleep_per_msg)

            producer.flush(30)
            elapsed = time.perf_counter() - start
            logger.info(
                "Hoàn tất STRESS | sent=%d | errors=%d | elapsed=%.2fs | producer_rate=%.1f msg/s | batch_id=%s",
                len(stress_records),
                len(delivery_errors),
                elapsed,
                len(stress_records) / max(elapsed, 0.001),
                batch_id,
            )

        # ---------------------------------------------------------------------
        # MODE 4: FAULT INJECTION (is_test=True, batch_id=test_fault_...)
        # ---------------------------------------------------------------------
        elif args.mode == "fault":
            batch_id = args.batch_id or f"test_fault_{ts_tag}"
            payloads = build_fault_injection_payloads(all_reviews[0], batch_id=batch_id)

            logger.info("Bắt đầu FAULT INJECTION (%d kịch bản) | batch_id=%s", len(payloads), batch_id)
            for label, key, raw_bytes in payloads:
                safe_produce(producer, args.topic, key=key, value_bytes=raw_bytes, delivery_errors=delivery_errors)
                logger.info("  -> Đã bơm kịch bản: %-28s | key=%s", label, key)

            producer.flush(30)
            logger.info(
                "Hoàn tất FAULT INJECTION | sent=%d | delivery_errors=%d | batch_id=%s",
                len(payloads),
                len(delivery_errors),
                batch_id,
            )
            logger.info(
                "Kỳ vọng sau khi Consumer xử lý batch_id='%s': "
                "11 bản ghi vào DLQ (`ops_dead_letter_events`), "
                "3 bản ghi sạch vào `silver_fact_cleaned_reviews` (3 bản ghi trùng gộp còn 1 + 1 HTML + 1 empty_text).",
                batch_id,
            )

        if bronze:
            logger.info(
                "Bronze PG: %d review | dòng mới=%d | đã có từ lần đẩy trước=%d | bỏ qua (sản phẩm ngoài danh mục)=%d",
                bronze.seen, bronze.inserted, bronze.seen - bronze.inserted, bronze.skipped_no_product,
            )
        if delivery_errors:
            logger.error("Có %d lỗi gửi Kafka (mẫu đầu: %s)", len(delivery_errors), delivery_errors[0])
            return 1
        return 0

    except KeyboardInterrupt:
        logger.warning("Người dùng dừng Producer (KeyboardInterrupt). Đang flush buffer...")
        producer.flush(10)
        if bronze:
            bronze.flush()
        return 130
    except KafkaException:
        logger.exception("Lỗi kết nối Kafka KRaft tại %s.", args.bootstrap_servers)
        return 1
    except Exception:  # noqa: BLE001
        logger.exception("Lỗi không mong muốn trong Producer.")
        return 1
    finally:
        if pg_conn is not None:
            pg_conn.close()


if __name__ == "__main__":
    sys.exit(main())
