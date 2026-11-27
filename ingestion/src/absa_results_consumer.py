#!/usr/bin/env python3
"""
R1 pg-sink: `absa.results.v1` → Silver #2 (`de_lakehouse.silver_reviews_absa`)
=============================================================================
AI (R3) có thể chưa chạy / chưa lưu: review vẫn nằm ở Silver clean.
Khi có `absa_result_v1`, sink ghi vào Silver ABSA. Gold (R2) join:

  silver_reviews_clean  LEFT JOIN  silver_reviews_absa
  → pending khi chưa có ABSA, ok/error khi đã có.

Lệnh:
  python src/absa_results_consumer.py
  python src/absa_results_consumer.py --idle-exit-sec 10
"""

from __future__ import annotations

import argparse
import json
import signal
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

import psycopg2
from confluent_kafka import Consumer, KafkaError
from psycopg2.extras import Json, execute_values

from common_config import (
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_ABSA_RESULTS,
    PgConfig,
    ensure_handoff_schema,
    setup_logger,
)


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Sink absa.results.v1 vào de_lakehouse.silver_reviews_absa.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--bootstrap-servers", type=str, default=KAFKA_BOOTSTRAP_SERVERS)
    parser.add_argument("--group-id", type=str, default="absa-results-sink-v1")
    parser.add_argument("--batch-size", type=int, default=200)
    parser.add_argument("--flush-interval-sec", type=float, default=2.0)
    parser.add_argument("--idle-exit-sec", type=float, default=None)
    parser.add_argument("--log-level", type=str, default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    return parser.parse_args(argv)


def parse_absa_result(raw_bytes: bytes) -> Optional[Dict[str, Any]]:
    try:
        obj = json.loads(raw_bytes.decode("utf-8", errors="replace"))
    except json.JSONDecodeError:
        return None
    if not isinstance(obj, dict):
        return None
    # Chấp nhận thiếu schema_version (test sớm); chỉ từ chối version lạ.
    if obj.get("schema_version") not in (None, "absa_result_v1"):
        return None
    review_key = str(obj.get("review_key") or "").strip()
    content_hash = str(obj.get("content_hash") or "").strip()
    prediction_set_id = str(obj.get("prediction_set_id") or "").strip()
    status = str(obj.get("status") or "").strip()
    if not review_key or not content_hash or not prediction_set_id or status not in {
        "ok", "invalid_output", "model_error"
    }:
        return None
    predictions = obj.get("predictions") if isinstance(obj.get("predictions"), list) else []
    if status != "ok":
        predictions = []
    return {
        "review_key": review_key,
        "content_hash": content_hash,
        "prediction_set_id": prediction_set_id,
        "status": status,
        "error_message": obj.get("error_message"),
        "predictions": predictions,
        "predicted_at": obj.get("predicted_at"),
        "event_id": obj.get("event_id"),
    }


def flush_absa(conn: Any, rows: List[Dict[str, Any]]) -> int:
    if not rows:
        return 0
    # Lỗi không ghi đè kết quả ok (khớp README R1).
    sql = """
        INSERT INTO de_lakehouse.silver_reviews_absa (
            review_key, content_hash, prediction_set_id, status,
            error_message, predictions, predicted_at, event_id
        )
        VALUES %s
        ON CONFLICT (review_key, content_hash, prediction_set_id) DO UPDATE SET
            status = EXCLUDED.status,
            error_message = EXCLUDED.error_message,
            predictions = EXCLUDED.predictions,
            predicted_at = EXCLUDED.predicted_at,
            event_id = EXCLUDED.event_id,
            stored_at = NOW()
        WHERE de_lakehouse.silver_reviews_absa.status <> 'ok'
    """
    values = [
        (
            r["review_key"], r["content_hash"], r["prediction_set_id"], r["status"],
            r.get("error_message"), Json(r.get("predictions") or []),
            r.get("predicted_at"), r.get("event_id"),
        )
        for r in rows
    ]
    with conn.cursor() as cur:
        execute_values(cur, sql, values, page_size=200)
    conn.commit()
    return len(rows)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    logger = setup_logger("absa_results_consumer", log_level=args.log_level, log_file=Path("logs/absa_results_consumer.log"))
    stop = False

    def _stop(signum: int, _frame: Any) -> None:
        nonlocal stop
        logger.warning("Nhận tín hiệu %s — flush rồi thoát.", signum)
        stop = True

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    conn = psycopg2.connect(**PgConfig().to_psycopg_kwargs())
    ensure_handoff_schema(conn)

    consumer = Consumer(
        {
            "bootstrap.servers": args.bootstrap_servers,
            "group.id": args.group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TOPIC_ABSA_RESULTS])
    logger.info("ABSA results sink sẵn sàng | topic=%s | group=%s", TOPIC_ABSA_RESULTS, args.group_id)

    buffer: List[Dict[str, Any]] = []
    pending = 0
    total = 0
    last_flush = time.perf_counter()
    last_msg = time.perf_counter()

    try:
        while not stop:
            msg = consumer.poll(0.5)
            now = time.perf_counter()
            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        logger.error("Kafka error: %s", msg.error())
                    continue
                last_msg = now
                pending += 1
                parsed = parse_absa_result(msg.value() or b"")
                if parsed is None:
                    logger.warning("Bỏ qua payload ABSA không hợp lệ offset=%s", msg.offset())
                else:
                    buffer.append(parsed)

            if pending >= args.batch_size or (pending > 0 and (now - last_flush) >= args.flush_interval_sec):
                n = flush_absa(conn, buffer)
                consumer.commit(asynchronous=False)
                total += n
                logger.info("Flushed ABSA silver | batch=%d | TOTAL=%d", n, total)
                buffer.clear()
                pending = 0
                last_flush = time.perf_counter()

            if args.idle_exit_sec is not None and pending == 0:
                if (time.perf_counter() - last_msg) >= args.idle_exit_sec:
                    logger.info("Idle %.1fs — thoát.", args.idle_exit_sec)
                    break

        if pending > 0:
            n = flush_absa(conn, buffer)
            consumer.commit(asynchronous=False)
            total += n
            logger.info("Final ABSA flush | batch=%d | TOTAL=%d", n, total)
        return 0
    except Exception:  # noqa: BLE001
        logger.exception("ABSA sink lỗi.")
        conn.rollback()
        return 1
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
