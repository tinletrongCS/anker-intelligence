#!/usr/bin/env python3
"""
Step 5: Kafka KRaft Cleaning Consumer & Idempotent PostgreSQL Sink
==================================================================
Đọc luồng sự kiện từ `reviews.raw.v1`, thực hiện:
  1. Kiểm tra hợp lệ theo Data Contract v1.0 (JSON parse, required fields,
     rating in [1..5], timestamp hợp lệ, parent_asin tồn tại trong de_lakehouse.bronze_dim_products).
  2. Bản ghi vi phạm (Hard Reject) -> bọc DLQ Envelope -> đẩy ra topic
     `pipeline.dlq.v1` & ghi bảng `ops_dead_letter_events` (không dừng luồng).
  3. Bản ghi hợp lệ -> làm sạch text (HTML, title lộ số sao chữ/số/ký tự, title
     trùng/tiền tố, thẻ VIDEOID/ASIN, URL, email/SĐT), chuẩn hóa UTC, tạo khóa
     `review_id = SHA-256(user_id|asin|raw_timestamp_ms)`, dedupe thêm theo
     `(user_id, text chuẩn hóa, review_date)` khi cùng nội dung đăng trên nhiều listing.
  4. Đẩy bản ghi sạch sang `reviews.cleaned.v1` và batch upsert idempotent
     vào `silver_fact_cleaned_reviews` (`ON CONFLICT (review_id) DO UPDATE`).
  5. Anker + taxonomy v2 → Silver clean (`public.silver_reviews_clean` +
     `silver.anker.reviews.clean.v1`); có text → `absa.requests.*.v1` (chờ AI).
     AI chưa chạy vẫn giữ ở Silver clean; ABSA vào Silver #2 khi có result.
  6. Chỉ commit Kafka offset SAU KHI PostgreSQL commit thành công (manual commit).

Lệnh chạy mẫu:
  # Chạy liên tục (mở 1 terminal riêng, nhấn Ctrl+C để dừng an toàn)
  python src/cleaning_consumer.py

  # Chạy tự động dừng sau 10 giây không có message mới (tiện cho script benchmark)
  python src/cleaning_consumer.py --idle-exit-sec 10
"""

from __future__ import annotations

import argparse
import json
import signal
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import psycopg2
from confluent_kafka import Consumer, KafkaError, Producer
from psycopg2 import IntegrityError
from psycopg2.extras import execute_values

from common_config import (
    KAFKA_BOOTSTRAP_SERVERS,
    MIN_VALID_TIMESTAMP_MS,
    TOPIC_CLEANED,
    TOPIC_DLQ,
    TOPIC_RAW,
    TOPIC_SILVER_CLEAN,
    TOPIC_SILVER_FILTERED,
    PgConfig,
    absa_request_topic_for_mode,
    build_absa_request,
    build_silver_clean_record,
    compose_nlp_text,
    compute_review_id,
    cross_listing_key,
    ensure_handoff_schema,
    is_silver_clean_eligible,
    setup_logger,
    utc_now_iso,
)


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Kafka KRaft Cleaning Consumer & PostgreSQL Idempotent Sink.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--bootstrap-servers",
        type=str,
        default=KAFKA_BOOTSTRAP_SERVERS,
        help="Địa chỉ Kafka broker.",
    )
    parser.add_argument(
        "--group-id",
        type=str,
        default="amazon-reviews-cleaner-v3",
        help="Kafka Consumer Group ID (v3 = star leak + anker-intelligence topics).",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=500,
        help="Số lượng bản ghi gom mỗi batch trước khi ghi PostgreSQL & commit offset.",
    )
    parser.add_argument(
        "--flush-interval-sec",
        type=float,
        default=2.0,
        help="Thời gian tối đa (giây) giữ buffer trước khi flush dù chưa đủ batch-size.",
    )
    parser.add_argument(
        "--idle-exit-sec",
        type=float,
        default=None,
        help="Tự động thoát sau N giây không có message mới (None = chạy liên tục).",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
    )
    return parser.parse_args(argv)


def load_products_cache(conn: Any) -> Dict[str, Dict[str, Any]]:
    """Nạp bảng `de_lakehouse.bronze_dim_products` vào RAM để join nhanh O(1) khi làm sạch luồng review."""
    cache: Dict[str, Dict[str, Any]] = {}
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT parent_asin, brand_normalized, is_official_store, product_category, category_id
            FROM de_lakehouse.bronze_dim_products
            """
        )
        for parent_asin, brand_norm, is_official, prod_cat, category_id in cur.fetchall():
            cache[parent_asin] = {
                "brand_normalized": brand_norm,
                "is_official_store": bool(is_official),
                "product_category": prod_cat,
                "category_id": category_id,
            }
    return cache


def _parse_uuid_or_none(val: Any) -> Optional[str]:
    if not val:
        return None
    try:
        return str(uuid.UUID(str(val)))
    except ValueError:
        return None


def _tie_break_rank(row: Dict[str, Any]) -> Tuple[int, int, int, int, str]:
    """
    Tiêu chí xếp hạng tie-breaking khi trùng `review_id` theo Data Contract v1.0 (Mục 3.1):
    1. verified_purchase = TRUE
    2. is_empty_text = FALSE
    3. text_char_length lớn hơn
    4. helpful_vote cao hơn
    5. ingest_timestamp mới nhất
    """
    return (
        1 if row["verified_purchase"] else 0,
        0 if row["is_empty_text"] else 1,
        int(row["text_char_length"]),
        int(row["helpful_vote"]),
        str(row["ingest_timestamp"]),
    )


def validate_and_clean_message(
    raw_bytes: bytes,
    source_topic: str,
    source_partition: int,
    source_offset: int,
    products_cache: Dict[str, Dict[str, Any]],
) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
    """
    Xác thực và làm sạch 1 Kafka message.
    Trả về `(cleaned_record, None)` nếu hợp lệ, hoặc `(None, dlq_record)` nếu lỗi.
    """
    raw_text = raw_bytes.decode("utf-8", errors="replace")

    def _make_dlq(
        error_code: str,
        error_message: str,
        rec_obj: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        ev_id = _parse_uuid_or_none(rec_obj.get("event_id")) if isinstance(rec_obj, dict) else None
        batch_id = str(rec_obj.get("batch_id")) if isinstance(rec_obj, dict) and rec_obj.get("batch_id") else None
        is_test = bool(rec_obj.get("is_test")) if isinstance(rec_obj, dict) else (
            bool(batch_id and batch_id.startswith("test_")) or ("fault_" in raw_text)
        )
        return {
            "dlq_id": str(uuid.uuid4()),
            "event_id": ev_id,
            "source_topic": source_topic,
            "source_partition": source_partition,
            "source_offset": source_offset,
            "error_code": error_code,
            "error_message": error_message,
            "failed_at_utc": utc_now_iso(),
            "batch_id": batch_id,
            "is_test": is_test,
            "raw_payload": raw_text,
        }

    # 1. Parse JSON
    try:
        rec = json.loads(raw_text)
        if not isinstance(rec, dict):
            return None, _make_dlq("ERR_JSON_PARSE", "Payload JSON phải là object (dict).")
    except json.JSONDecodeError as exc:
        return None, _make_dlq("ERR_JSON_PARSE", f"JSONDecodeError: {exc}")

    # 2. Kiểm tra trường bắt buộc
    event_id = _parse_uuid_or_none(rec.get("event_id"))
    user_id = str(rec.get("user_id") or "").strip()
    asin = str(rec.get("asin") or "").strip().upper()
    parent_asin = str(rec.get("parent_asin") or "").strip().upper()
    rating_raw = rec.get("rating")
    ts_raw = rec.get("timestamp")

    missing: List[str] = []
    if not event_id:
        missing.append("event_id")
    if not user_id:
        missing.append("user_id")
    if not asin:
        missing.append("asin")
    if not parent_asin:
        missing.append("parent_asin")
    if rating_raw is None:
        missing.append("rating")
    if ts_raw is None:
        missing.append("timestamp")

    if missing:
        return None, _make_dlq(
            "ERR_MISSING_REQUIRED_FIELD",
            f"Thiếu hoặc sai định dạng trường bắt buộc: {', '.join(missing)}",
            rec,
        )

    # 3. Validate rating trong [1..5]
    if isinstance(rating_raw, bool) or not isinstance(rating_raw, (int, float)):
        return None, _make_dlq("ERR_INVALID_RATING", f"rating={rating_raw!r} không phải kiểu số.", rec)
    rating_float = float(rating_raw)
    if not (1.0 <= rating_float <= 5.0) or not rating_float.is_integer():
        return None, _make_dlq(
            "ERR_INVALID_RATING",
            f"rating={rating_raw!r} nằm ngoài khoảng nguyên hợp lệ [1, 5].",
            rec,
        )
    rating_int = int(rating_float)

    # 4. Validate timestamp (epoch milliseconds trong khoảng hợp lệ)
    if isinstance(ts_raw, bool) or not isinstance(ts_raw, (int, float)):
        return None, _make_dlq("ERR_INVALID_TIMESTAMP", f"timestamp={ts_raw!r} không phải kiểu số.", rec)
    raw_ts_ms = int(ts_raw)
    max_valid_ms = int((time.time() + 86_400) * 1000)
    if raw_ts_ms < MIN_VALID_TIMESTAMP_MS or raw_ts_ms > max_valid_ms:
        return None, _make_dlq(
            "ERR_INVALID_TIMESTAMP",
            f"timestamp={raw_ts_ms} nằm ngoài khoảng hợp lệ [{MIN_VALID_TIMESTAMP_MS}, {max_valid_ms}].",
            rec,
        )

    # 5. Kiểm tra khóa ngoại parent_asin trong de_lakehouse.bronze_dim_products
    prod_meta = products_cache.get(parent_asin)
    if prod_meta is None:
        return None, _make_dlq(
            "ERR_ORPHAN_PARENT_ASIN",
            f"parent_asin='{parent_asin}' không tồn tại trong bảng de_lakehouse.bronze_dim_products.",
            rec,
        )

    # 6. Làm sạch văn bản: bỏ title lộ sao / title trùng, xóa nhiễu và che PII
    title_clean, text_clean, full_text_for_nlp, is_empty_text = compose_nlp_text(
        rec.get("title"),
        rec.get("text"),
    )

    images_val = rec.get("images")
    image_count = len(images_val) if isinstance(images_val, list) else 0
    helpful_raw = rec.get("helpful_vote")
    try:
        helpful_vote = max(0, int(helpful_raw)) if helpful_raw is not None else 0
    except (ValueError, TypeError):
        helpful_vote = 0

    verified_purchase = bool(rec.get("verified_purchase"))
    review_dt_utc = datetime.fromtimestamp(raw_ts_ms / 1000.0, tz=timezone.utc)
    ingest_ts = str(rec.get("ingest_timestamp") or utc_now_iso())
    batch_id = str(rec.get("batch_id") or "prod_unknown")
    is_test = bool(rec.get("is_test", False))
    cleaned_ts = utc_now_iso()

    review_id = compute_review_id(user_id, asin, raw_ts_ms)
    review_date = review_dt_utc.date().isoformat()
    listing_key = None
    if not is_test:
        listing_key = cross_listing_key(user_id, text_clean or full_text_for_nlp, review_date)

    cleaned_record: Dict[str, Any] = {
        "review_id": review_id,
        "event_id": event_id,
        "asin": asin,
        "parent_asin": parent_asin,
        "user_id": user_id,
        "brand_normalized": prod_meta["brand_normalized"],
        "is_official_store": prod_meta["is_official_store"],
        "product_category": prod_meta["product_category"],
        "category_id": prod_meta.get("category_id"),
        "rating": rating_int,
        "is_negative_review": rating_int <= 3,  # Đã chốt v1.0: 1-3 sao
        "review_title_clean": title_clean,
        "review_text_clean": text_clean,
        "full_text_for_nlp": full_text_for_nlp,
        "is_empty_text": is_empty_text,
        "text_char_length": len(text_clean),
        "has_images": image_count > 0,
        "image_count": min(image_count, 32767),
        "helpful_vote": helpful_vote,
        "verified_purchase": verified_purchase,
        "raw_timestamp_ms": raw_ts_ms,
        "review_timestamp_utc": review_dt_utc.isoformat(),
        "review_date": review_date,
        "cross_listing_key": listing_key,
        "ingest_timestamp": ingest_ts,
        "cleaned_timestamp": cleaned_ts,
        "batch_id": batch_id,
        "is_test": is_test,
    }
    return cleaned_record, None


def collapse_cross_listing_buffer(
    conn: Any,
    cleaned_buffer: Dict[str, Dict[str, Any]],
) -> Tuple[Dict[str, Dict[str, Any]], int]:
    """
    Giữ một review cho mỗi (user_id, text chuẩn hóa, review_date).
    Bản ghi thua trong batch hoặc đang có trong DB bị bỏ; bản thắng thay bản cũ.
    """
    keyed: Dict[str, Dict[str, Any]] = {}
    passthrough: Dict[str, Dict[str, Any]] = {}
    dropped = 0
    for row in cleaned_buffer.values():
        key = row.get("cross_listing_key")
        if not key:
            passthrough[row["review_id"]] = row
            continue
        prev = keyed.get(key)
        if prev is None:
            keyed[key] = row
            continue
        dropped += 1
        if _tie_break_rank(row) >= _tie_break_rank(prev):
            keyed[key] = row

    if keyed:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT review_id, cross_listing_key,
                       verified_purchase, is_empty_text, text_char_length,
                       helpful_vote, ingest_timestamp
                FROM silver_fact_cleaned_reviews
                WHERE is_test = FALSE
                  AND cross_listing_key = ANY(%s)
                """,
                (list(keyed.keys()),),
            )
            delete_ids: List[str] = []
            for review_id, key, verified, empty, length, helpful, ingest in cur.fetchall():
                incoming = keyed.get(key)
                if incoming is None or incoming["review_id"] == review_id:
                    continue
                ingest_s = ingest.isoformat() if hasattr(ingest, "isoformat") else str(ingest)
                existing_rank = (
                    1 if verified else 0,
                    0 if empty else 1,
                    int(length or 0),
                    int(helpful or 0),
                    ingest_s,
                )
                if _tie_break_rank(incoming) >= existing_rank:
                    delete_ids.append(review_id)
                else:
                    keyed.pop(key, None)
                    dropped += 1
            if delete_ids:
                cur.execute(
                    "DELETE FROM silver_fact_cleaned_reviews WHERE review_id = ANY(%s)",
                    (delete_ids,),
                )

    merged = dict(passthrough)
    for row in keyed.values():
        merged[row["review_id"]] = row
    return merged, dropped


SILVER_CLEAN_COLUMNS = (
    "review_key", "event_id", "product_key", "parent_asin", "asin",
    "brand_normalized", "category_id", "raw_product_category", "product_title",
    "rating", "review_title_clean", "review_text_clean", "full_text_for_nlp",
    "content_hash", "has_text", "review_created_at", "fetched_at", "batch_id", "ingest_mode",
)
SILVER_FILTERED_COLUMNS = (
    "review_key", "event_id", "product_key", "parent_asin", "brand_normalized",
    "raw_product_category", "product_title", "filter_reason", "is_test", "batch_id",
)


def filtered_record(r: Dict[str, Any], reason: str = "non_anker_or_out_of_scope") -> Dict[str, Any]:
    """Dòng public.silver_reviews_filtered từ 1 cleaned record (consumer hoặc Spark)."""
    return {
        "review_key": r["review_id"],
        "event_id": r.get("event_id"),
        "product_key": f"amazon:{r['parent_asin']}" if r.get("parent_asin") else None,
        "parent_asin": r.get("parent_asin"),
        "brand_normalized": r.get("brand_normalized"),
        "raw_product_category": r.get("product_category"),
        "product_title": r.get("product_title"),
        "filter_reason": reason,
        "is_test": bool(r.get("is_test", False)),
        "batch_id": r.get("batch_id"),
    }


def upsert_silver_tables(cur: Any, silver_rows: List[Dict[str, Any]], filtered_rows: List[Dict[str, Any]]) -> None:
    """Upsert Silver clean/filtered (idempotent theo review_key). Dùng chung cho cleaning_consumer và Spark Job 1."""
    if silver_rows:
        execute_values(
            cur,
            f"""
            INSERT INTO public.silver_reviews_clean ({", ".join(SILVER_CLEAN_COLUMNS)})
            VALUES %s
            ON CONFLICT (review_key) DO UPDATE SET
                event_id = EXCLUDED.event_id,
                category_id = EXCLUDED.category_id,
                raw_product_category = EXCLUDED.raw_product_category,
                product_title = EXCLUDED.product_title,
                review_title_clean = EXCLUDED.review_title_clean,
                review_text_clean = EXCLUDED.review_text_clean,
                full_text_for_nlp = EXCLUDED.full_text_for_nlp,
                content_hash = EXCLUDED.content_hash,
                has_text = EXCLUDED.has_text,
                fetched_at = EXCLUDED.fetched_at,
                batch_id = EXCLUDED.batch_id,
                ingest_mode = EXCLUDED.ingest_mode,
                processed_at = NOW()
            """,
            [tuple(s.get(c) for c in SILVER_CLEAN_COLUMNS) for s in silver_rows],
            page_size=500,
        )
    if filtered_rows:
        execute_values(
            cur,
            f"""
            INSERT INTO public.silver_reviews_filtered ({", ".join(SILVER_FILTERED_COLUMNS)})
            VALUES %s
            ON CONFLICT (review_key) DO UPDATE SET
                filter_reason = EXCLUDED.filter_reason,
                product_title = EXCLUDED.product_title,
                processed_at = NOW()
            """,
            [tuple(f.get(c) for c in SILVER_FILTERED_COLUMNS) for f in filtered_rows],
            page_size=500,
        )


def flush_batch_to_pg_and_kafka(
    conn: Any,
    out_producer: Producer,
    cleaned_buffer: Dict[str, Dict[str, Any]],
    dlq_buffer: List[Dict[str, Any]],
) -> Tuple[int, int, int]:
    """
    Ghi đồng bộ 1 micro-batch vào PostgreSQL (idempotent) và đẩy ra Kafka
    (`reviews.cleaned.v1` + `pipeline.dlq.v1`).
    """
    cleaned_buffer, cross_dropped = collapse_cross_listing_buffer(conn, cleaned_buffer)
    cleaned_count = len(cleaned_buffer)
    dlq_count = len(dlq_buffer)

    upsert_reviews_sql = """
        INSERT INTO silver_fact_cleaned_reviews (
            review_id, event_id, asin, parent_asin, user_id,
            brand_normalized, is_official_store, product_category,
            rating, is_negative_review,
            review_title_clean, review_text_clean, full_text_for_nlp,
            is_empty_text, text_char_length,
            has_images, image_count, helpful_vote, verified_purchase,
            raw_timestamp_ms, review_timestamp_utc, review_date,
            ingest_timestamp, cleaned_timestamp, batch_id, is_test,
            category_id, cross_listing_key
        )
        VALUES %s
        ON CONFLICT (review_id) DO UPDATE SET
            event_id             = EXCLUDED.event_id,
            verified_purchase    = EXCLUDED.verified_purchase,
            helpful_vote         = EXCLUDED.helpful_vote,
            review_title_clean   = EXCLUDED.review_title_clean,
            review_text_clean    = EXCLUDED.review_text_clean,
            full_text_for_nlp    = EXCLUDED.full_text_for_nlp,
            is_empty_text        = EXCLUDED.is_empty_text,
            text_char_length     = EXCLUDED.text_char_length,
            category_id          = EXCLUDED.category_id,
            cross_listing_key    = EXCLUDED.cross_listing_key,
            ingest_timestamp     = EXCLUDED.ingest_timestamp,
            cleaned_timestamp    = EXCLUDED.cleaned_timestamp,
            db_written_at        = NOW(),
            batch_id             = EXCLUDED.batch_id
        WHERE (
            (EXCLUDED.verified_purchase::int, (NOT EXCLUDED.is_empty_text)::int, EXCLUDED.text_char_length, EXCLUDED.helpful_vote, EXCLUDED.ingest_timestamp)
            >=
            (silver_fact_cleaned_reviews.verified_purchase::int, (NOT silver_fact_cleaned_reviews.is_empty_text)::int, silver_fact_cleaned_reviews.text_char_length, silver_fact_cleaned_reviews.helpful_vote, silver_fact_cleaned_reviews.ingest_timestamp)
        );
    """

    insert_dlq_sql = """
        INSERT INTO ops_dead_letter_events (
            dlq_id, event_id, source_topic, source_partition, source_offset,
            error_code, error_message, raw_payload, batch_id, is_test, failed_at_utc
        )
        VALUES %s
        ON CONFLICT (dlq_id) DO NOTHING;
    """

    def _write_pg(buffer: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Ghi fact + Silver clean/filtered. Trả về danh sách silver_clean records."""
        silver_rows = [
            build_silver_clean_record(r)
            for r in buffer.values()
            if is_silver_clean_eligible(r)
        ]
        filtered_rows = [
            r for r in buffer.values()
            if (not r.get("is_test")) and (not is_silver_clean_eligible(r))
        ]
        with conn.cursor() as cur:
            if buffer:
                review_rows = [
                    (
                        r["review_id"], r["event_id"], r["asin"], r["parent_asin"], r["user_id"],
                        r["brand_normalized"], r["is_official_store"], r["product_category"],
                        r["rating"], r["is_negative_review"],
                        r["review_title_clean"], r["review_text_clean"], r["full_text_for_nlp"],
                        r["is_empty_text"], r["text_char_length"],
                        r["has_images"], r["image_count"], r["helpful_vote"], r["verified_purchase"],
                        r["raw_timestamp_ms"], r["review_timestamp_utc"], r["review_date"],
                        r["ingest_timestamp"], r["cleaned_timestamp"], r["batch_id"], r["is_test"],
                        r.get("category_id"), r.get("cross_listing_key"),
                    )
                    for r in buffer.values()
                ]
                execute_values(cur, upsert_reviews_sql, review_rows, page_size=500)

            if dlq_buffer:
                dlq_rows = [
                    (
                        d["dlq_id"], d["event_id"], d["source_topic"], d["source_partition"], d["source_offset"],
                        d["error_code"], d["error_message"], d["raw_payload"], d["batch_id"], d["is_test"],
                        d["failed_at_utc"],
                    )
                    for d in dlq_buffer
                ]
                execute_values(cur, insert_dlq_sql, dlq_rows, page_size=500)

            upsert_silver_tables(cur, silver_rows, [filtered_record(r) for r in filtered_rows])
        return silver_rows

    try:
        silver_rows = _write_pg(cleaned_buffer)
        conn.commit()
    except IntegrityError:
        conn.rollback()
        cleaned_buffer, extra_dropped = collapse_cross_listing_buffer(conn, cleaned_buffer)
        cross_dropped += extra_dropped
        silver_rows = _write_pg(cleaned_buffer)
        conn.commit()
        cleaned_count = len(cleaned_buffer)

    # Kafka: cleaned/dlq + silver_clean + absa.requests (AI chưa lưu vẫn giữ ở Silver clean)
    for rec in cleaned_buffer.values():
        out_producer.produce(
            topic=TOPIC_CLEANED,
            key=rec["parent_asin"].encode("utf-8"),
            value=json.dumps(rec, ensure_ascii=False).encode("utf-8"),
        )
    for dlq_rec in dlq_buffer:
        key_str = dlq_rec["event_id"] or dlq_rec["dlq_id"]
        out_producer.produce(
            topic=TOPIC_DLQ,
            key=key_str.encode("utf-8"),
            value=json.dumps(dlq_rec, ensure_ascii=False).encode("utf-8"),
        )
    for silver in silver_rows:
        out_producer.produce(
            topic=TOPIC_SILVER_CLEAN,
            key=str(silver["review_key"]).encode("utf-8"),
            value=json.dumps(
                {"layer": "silver_clean", **silver}, ensure_ascii=False, default=str
            ).encode("utf-8"),
        )
        absa_req = build_absa_request(silver)
        if absa_req is not None:
            req_topic = absa_request_topic_for_mode(str(silver.get("ingest_mode") or "backfill"))
            out_producer.produce(
                topic=req_topic,
                key=str(absa_req["review_key"]).encode("utf-8"),
                value=json.dumps(absa_req, ensure_ascii=False).encode("utf-8"),
            )
    for r in cleaned_buffer.values():
        if r.get("is_test") or is_silver_clean_eligible(r):
            continue
        out_producer.produce(
            topic=TOPIC_SILVER_FILTERED,
            key=str(r["review_id"]).encode("utf-8"),
            value=json.dumps(
                {
                    "layer": "silver_filtered",
                    "review_key": r["review_id"],
                    "event_id": r.get("event_id"),
                    "parent_asin": r.get("parent_asin"),
                    "brand_normalized": r.get("brand_normalized"),
                    "filter_reason": "non_anker_or_out_of_scope",
                    "batch_id": r.get("batch_id"),
                },
                ensure_ascii=False,
            ).encode("utf-8"),
        )
    out_producer.flush(15)

    return cleaned_count, dlq_count, cross_dropped


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    logger = setup_logger("cleaning_consumer", log_level=args.log_level, log_file=Path("logs/cleaning_consumer.log"))
    pg_cfg = PgConfig()

    stop_requested = False

    def _handle_signal(signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        logger.warning("Nhận tín hiệu dừng (%s). Sẽ flush batch đang chờ rồi thoát an toàn...", signum)
        stop_requested = True

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    logger.info("Đang kết nối PostgreSQL (%s:%d/%s)...", pg_cfg.host, pg_cfg.port, pg_cfg.dbname)
    conn = psycopg2.connect(**pg_cfg.to_psycopg_kwargs())
    ensure_handoff_schema(conn)
    products_cache = load_products_cache(conn)
    if not products_cache:
        logger.error("Bảng `de_lakehouse.bronze_dim_products` đang rỗng! Hãy chạy `python src/load_products_meta.py` trước.")
        conn.close()
        return 1
    logger.info("Đã nạp cache %d sản phẩm từ `de_lakehouse.bronze_dim_products`.", len(products_cache))

    consumer = Consumer(
        {
            "bootstrap.servers": args.bootstrap_servers,
            "group.id": args.group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "max.poll.interval.ms": 300_000,
        }
    )
    out_producer = Producer(
        {
            "bootstrap.servers": args.bootstrap_servers,
            "acks": "all",
            "compression.type": "lz4",
            "linger.ms": 5,
        }
    )

    consumer.subscribe([TOPIC_RAW])
    logger.info(
        "Cleaning Consumer đã sẵn sàng | topic=%s | group=%s | batch_size=%d | flush_interval=%.1fs",
        TOPIC_RAW,
        args.group_id,
        args.batch_size,
        args.flush_interval_sec,
    )

    cleaned_buffer: Dict[str, Dict[str, Any]] = {}
    dlq_buffer: List[Dict[str, Any]] = []
    pending_raw_count = 0
    in_batch_dedup_count = 0

    total_consumed = 0
    total_cleaned_flushed = 0
    total_dlq_flushed = 0
    total_dedup_in_batch = 0

    last_flush_time = time.perf_counter()
    last_message_time = time.perf_counter()
    start_time = time.perf_counter()

    try:
        while not stop_requested:
            msg = consumer.poll(timeout=0.5)
            now = time.perf_counter()

            if msg is not None:
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error("Kafka consumer error: %s", msg.error())
                    continue

                last_message_time = now
                total_consumed += 1
                pending_raw_count += 1

                cleaned, dlq = validate_and_clean_message(
                    raw_bytes=msg.value() or b"",
                    source_topic=msg.topic(),
                    source_partition=msg.partition(),
                    source_offset=msg.offset(),
                    products_cache=products_cache,
                )

                if dlq is not None:
                    dlq_buffer.append(dlq)
                    logger.debug("DLQ [%s]: %s", dlq["error_code"], dlq["error_message"])
                elif cleaned is not None:
                    rid = cleaned["review_id"]
                    if rid in cleaned_buffer:
                        in_batch_dedup_count += 1
                        if _tie_break_rank(cleaned) >= _tie_break_rank(cleaned_buffer[rid]):
                            cleaned_buffer[rid] = cleaned
                    else:
                        cleaned_buffer[rid] = cleaned

            should_flush = (
                pending_raw_count >= args.batch_size
                or (pending_raw_count > 0 and (now - last_flush_time) >= args.flush_interval_sec)
            )

            if should_flush:
                c_cnt, d_cnt, cross_cnt = flush_batch_to_pg_and_kafka(conn, out_producer, cleaned_buffer, dlq_buffer)
                consumer.commit(asynchronous=False)

                total_cleaned_flushed += c_cnt
                total_dlq_flushed += d_cnt
                total_dedup_in_batch += in_batch_dedup_count
                elapsed = max(time.perf_counter() - start_time, 0.001)

                logger.info(
                    "Flushed batch | raw=%d | cleaned=%d | dlq=%d | dedup_in_batch=%d | "
                    "cross_listing_dropped=%d | TOTAL consumed=%d | rate=%.1f msg/s",
                    pending_raw_count,
                    c_cnt,
                    d_cnt,
                    in_batch_dedup_count,
                    cross_cnt,
                    total_consumed,
                    total_consumed / elapsed,
                )

                cleaned_buffer.clear()
                dlq_buffer.clear()
                pending_raw_count = 0
                in_batch_dedup_count = 0
                last_flush_time = time.perf_counter()

            if args.idle_exit_sec is not None and pending_raw_count == 0:
                if (time.perf_counter() - last_message_time) >= args.idle_exit_sec:
                    logger.info(
                        "Không có message mới trong %.1fs (--idle-exit-sec). Đang thoát an toàn.",
                        args.idle_exit_sec,
                    )
                    break

        # Flush nốt phần dư nếu còn trước khi thoát
        if pending_raw_count > 0:
            c_cnt, d_cnt, cross_cnt = flush_batch_to_pg_and_kafka(conn, out_producer, cleaned_buffer, dlq_buffer)
            consumer.commit(asynchronous=False)
            total_cleaned_flushed += c_cnt
            total_dlq_flushed += d_cnt
            total_dedup_in_batch += in_batch_dedup_count
            logger.info("Final flush | cleaned=%d | dlq=%d | cross_listing_dropped=%d", c_cnt, d_cnt, cross_cnt)

        logger.info(
            "Consumer đã dừng | total_consumed=%d | total_cleaned_flushed=%d | total_dlq=%d | dedup_in_batch=%d",
            total_consumed,
            total_cleaned_flushed,
            total_dlq_flushed,
            total_dedup_in_batch,
        )
        return 0

    except Exception:  # noqa: BLE001
        logger.exception("Lỗi nghiêm trọng trong Cleaning Consumer.")
        conn.rollback()
        return 1
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
