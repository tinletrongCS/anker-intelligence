#!/usr/bin/env python3
"""
R1 pg-sink: `absa.results.v1` → `public.absa_prediction` + `public.absa_aspect`
==============================================================================
Ghi thẳng kết quả AI (R3) vào bảng serving mà backend và Gold (R2) đọc; không lưu bản trùng ở de_lakehouse.

- Map (review_key, content_hash) → public.review_revision.revision_id. Review phải được R2 sync
  (`sync_silver_to_public_gold.py`) trước, nếu chưa có revision thì kết quả bị bỏ qua và được log (unmatched);
  chạy lại bằng `--group-id <mới>` để đọc lại topic từ đầu sau khi sync.
- Kết quả lỗi (invalid_output/model_error) không ghi đè kết quả ok; kết quả mới ghi đè kết quả lỗi cũ.
- Chạy lại nhiều lần an toàn (upsert theo (revision_id, prediction_set_id)).
- DB đích: `--pg-dsn` / env POSTGRES_DSN (cùng biến với R2 sync), mặc định POSTGRES_* local.

Lệnh:
  POSTGRES_DSN=<neon/supabase dsn> python src/absa_results_consumer.py
  python src/absa_results_consumer.py --idle-exit-sec 10
"""

from __future__ import annotations

import argparse
import json
import os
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
    setup_logger,
)


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Sink absa.results.v1 vào public.absa_prediction + public.absa_aspect.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--bootstrap-servers", type=str, default=KAFKA_BOOTSTRAP_SERVERS)
    parser.add_argument(
        "--pg-dsn", type=str, default=os.getenv("POSTGRES_DSN"),
        help="DB chứa bảng public (review_revision, absa_prediction). Mặc định POSTGRES_* local.",
    )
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


# Một câu SQL cho cả batch: map revision, upsert absa_prediction (lỗi không ghi đè ok), thêm aspect của dòng ok.
# Dòng bị ghi đè luôn là dòng lỗi cũ, vốn không có aspect, nên không cần xóa aspect trước.
UPSERT_SQL = """
WITH src (review_key, content_hash, prediction_set_id, status, error_message, predictions, predicted_at) AS (
    VALUES %s
), matched AS (
    SELECT rr.revision_id, s.prediction_set_id, s.status, s.error_message, s.predictions,
           COALESCE(s.predicted_at::timestamptz, now()) AS predicted_at
    FROM src s
    JOIN public.review r           ON r.review_key = s.review_key
    JOIN public.review_revision rr ON rr.review_id = r.review_id AND rr.content_hash = s.content_hash
    JOIN public.prediction_set ps  ON ps.prediction_set_id = s.prediction_set_id
), up AS (
    INSERT INTO public.absa_prediction (revision_id, prediction_set_id, status, error_message, predicted_at)
    SELECT revision_id, prediction_set_id, status, error_message, predicted_at FROM matched
    ON CONFLICT (revision_id, prediction_set_id) DO UPDATE SET
        status = EXCLUDED.status,
        error_message = EXCLUDED.error_message,
        predicted_at = EXCLUDED.predicted_at,
        stored_at = now()
    WHERE {overwrite_condition}
    RETURNING prediction_id, revision_id, prediction_set_id
), asp AS (
    INSERT INTO public.absa_aspect (prediction_id, aspect_id, sentiment, evidence_text, evidence_grounded)
    SELECT up.prediction_id, p->>'aspect_id', p->>'sentiment', p->>'evidence_text',
           COALESCE((p->>'evidence_grounded')::boolean, false)
    FROM up
    JOIN matched m USING (revision_id, prediction_set_id)
    CROSS JOIN LATERAL jsonb_array_elements(m.predictions) p
    JOIN public.dim_aspect d ON d.aspect_id = p->>'aspect_id'
    WHERE m.status = 'ok' AND p->>'sentiment' IN ('positive', 'negative', 'neutral', 'mixed')
    ON CONFLICT DO NOTHING
    RETURNING 1
)
SELECT (SELECT count(*) FROM matched), (SELECT count(*) FROM up), (SELECT count(*) FROM asp)
"""


# Chạy lại toàn bộ (overwrite_ok): xóa aspect cũ của các prediction sắp bị ghi đè, trong cùng transaction.
DELETE_OLD_ASPECTS_SQL = """
WITH src (review_key, content_hash, prediction_set_id, status) AS (VALUES %s)
DELETE FROM public.absa_aspect a
USING public.absa_prediction p, public.review_revision rr, public.review r, src s
WHERE a.prediction_id = p.prediction_id
  AND p.revision_id = rr.revision_id AND rr.review_id = r.review_id
  AND r.review_key = s.review_key AND rr.content_hash = s.content_hash
  AND p.prediction_set_id = s.prediction_set_id
  AND s.status = 'ok'
"""


def dedupe_results(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Một khóa chỉ một dòng/batch (ON CONFLICT không cho đụng một dòng hai lần); ưu tiên ok, rồi bản mới nhất."""
    best: Dict[tuple, Dict[str, Any]] = {}
    for r in rows:
        key = (r["review_key"], r["content_hash"], r["prediction_set_id"])
        cur = best.get(key)
        if cur is None or (r["status"] == "ok") >= (cur["status"] == "ok"):
            best[key] = r
    return list(best.values())


def flush_absa(conn: Any, rows: List[Dict[str, Any]], overwrite_ok: bool = False) -> Dict[str, int]:
    """Ghi batch vào public.absa_prediction/absa_aspect. Trả về số dòng nhận, khớp revision, ghi, aspect.

    Mặc định kết quả mới chỉ ghi đè kết quả lỗi cũ. ``overwrite_ok=True`` (chạy lại toàn bộ): kết quả ``ok`` mới
    ghi đè cả kết quả ``ok`` cũ (aspect cũ bị thay); kết quả lỗi mới vẫn không bao giờ ghi đè ``ok``.
    """
    rows = dedupe_results(rows)
    if not rows:
        return {"received": 0, "matched": 0, "written": 0, "aspects": 0}
    values = [
        (
            r["review_key"], r["content_hash"], r["prediction_set_id"], r["status"],
            r.get("error_message"), Json(r.get("predictions") or []), r.get("predicted_at"),
        )
        for r in rows
    ]
    template = "(%s, %s, %s, %s, %s, %s::jsonb, %s)"
    condition = ("public.absa_prediction.status <> 'ok' OR EXCLUDED.status = 'ok'" if overwrite_ok
                 else "public.absa_prediction.status <> 'ok'")
    with conn.cursor() as cur:
        if overwrite_ok:
            execute_values(cur, DELETE_OLD_ASPECTS_SQL,
                           [(r["review_key"], r["content_hash"], r["prediction_set_id"], r["status"]) for r in rows],
                           page_size=len(rows))  # fmt: skip
        result = execute_values(cur, UPSERT_SQL.format(overwrite_condition=condition), values, template=template,
                                page_size=len(values), fetch=True)  # fmt: skip
    conn.commit()
    matched, written, aspects = result[0]
    return {"received": len(rows), "matched": matched, "written": written, "aspects": aspects}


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

    conn = psycopg2.connect(args.pg_dsn) if args.pg_dsn else psycopg2.connect(**PgConfig().to_psycopg_kwargs())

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
    unmatched_total = 0

    def _flush(label: str) -> None:
        nonlocal total, unmatched_total
        st = flush_absa(conn, buffer)
        total += st["written"]
        unmatched = st["received"] - st["matched"]
        unmatched_total += unmatched
        logger.info(
            "%s | nhận=%d | ghi absa_prediction=%d | aspect=%d | chưa có revision=%d | TOTAL ghi=%d",
            label, st["received"], st["written"], st["aspects"], unmatched, total,
        )
        if unmatched:
            logger.warning(
                "%d kết quả chưa có review_revision (R2 chưa sync). Sau khi sync, chạy lại với --group-id mới.",
                unmatched,
            )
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
                _flush("Flushed ABSA")
                consumer.commit(asynchronous=False)
                buffer.clear()
                pending = 0
                last_flush = time.perf_counter()

            if args.idle_exit_sec is not None and pending == 0:
                if (time.perf_counter() - last_msg) >= args.idle_exit_sec:
                    logger.info("Idle %.1fs — thoát.", args.idle_exit_sec)
                    break

        if pending > 0:
            _flush("Final ABSA flush")
            consumer.commit(asynchronous=False)
        if unmatched_total:
            logger.warning("Tổng %d kết quả bỏ qua vì chưa có revision.", unmatched_total)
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
