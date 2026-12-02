#!/usr/bin/env python3
"""
Backfill: silver_vw_prod_cleaned_reviews → public.silver_reviews_clean (SQL-side).

  python src/promote_fact_to_silver.py
  python src/promote_fact_to_silver.py --publish-kafka
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any, Optional, Sequence

import psycopg2
from confluent_kafka import Producer
from psycopg2.extras import RealDictCursor

from common_config import (
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_ABSA_REQUESTS_BULK,
    TOPIC_SILVER_CLEAN,
    PgConfig,
    absa_request_topic_for_mode,
    build_absa_request,
    ensure_handoff_schema,
    setup_logger,
)


PROMOTE_SQL = """
INSERT INTO public.silver_reviews_clean (
    review_key, event_id, product_key, parent_asin, asin,
    brand_normalized, category_id, raw_product_category, product_title,
    rating, review_title_clean, review_text_clean, full_text_for_nlp,
    content_hash, has_text, review_created_at, fetched_at, batch_id, ingest_mode
)
SELECT
    r.review_id AS review_key,
    r.event_id::text,
    'amazon:' || r.parent_asin AS product_key,
    r.parent_asin,
    r.asin,
    'Anker' AS brand_normalized,
    p.category_id,
    COALESCE(p.category_id, r.product_category) AS raw_product_category,
    NULL AS product_title,
    r.rating,
    r.review_title_clean,
    r.review_text_clean,
    r.full_text_for_nlp,
    md5(
        convert_to(
            COALESCE(
                NULLIF(btrim(r.full_text_for_nlp), ''),
                NULLIF(btrim(r.review_text_clean), ''),
                ''
            ),
            'UTF8'
        )
    ) AS content_hash,
    (NOT r.is_empty_text) AND length(btrim(COALESCE(r.review_text_clean, ''))) > 0 AS has_text,
    r.review_timestamp_utc,
    COALESCE(r.cleaned_timestamp, r.ingest_timestamp) AS fetched_at,
    r.batch_id,
    CASE
        WHEN lower(COALESCE(r.batch_id, '')) LIKE '%replay%'
          OR lower(COALESCE(r.batch_id, '')) LIKE '%live%'
        THEN 'live'
        ELSE 'backfill'
    END AS ingest_mode
FROM silver_fact_cleaned_reviews r
JOIN de_lakehouse.bronze_dim_products p ON p.parent_asin = r.parent_asin
WHERE r.is_test = FALSE
  AND p.brand_normalized = 'Anker'
  AND p.is_official_store = TRUE
  AND p.category_id IN (
      'wired_charger', 'wireless_charger', 'power_bank', 'cable', 'phone_case'
  )
ON CONFLICT (review_key) DO UPDATE SET
    event_id = EXCLUDED.event_id,
    category_id = EXCLUDED.category_id,
    review_title_clean = EXCLUDED.review_title_clean,
    review_text_clean = EXCLUDED.review_text_clean,
    full_text_for_nlp = EXCLUDED.full_text_for_nlp,
    content_hash = EXCLUDED.content_hash,
    has_text = EXCLUDED.has_text,
    fetched_at = EXCLUDED.fetched_at,
    batch_id = EXCLUDED.batch_id,
    ingest_mode = EXCLUDED.ingest_mode,
    processed_at = NOW()
"""


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Promote production view rows into lakehouse Silver clean.")
    p.add_argument("--publish-kafka", action="store_true", help="Đẩy silver.clean + absa.requests (có thể lâu).")
    p.add_argument("--bootstrap-servers", default=KAFKA_BOOTSTRAP_SERVERS)
    p.add_argument("--kafka-limit", type=int, default=None, help="Giới hạn số message Kafka (smoke).")
    return p.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    logger = setup_logger("promote_fact_to_silver")
    conn = psycopg2.connect(**PgConfig().to_psycopg_kwargs())
    ensure_handoff_schema(conn)

    logger.info("Promoting silver_vw_prod_cleaned_reviews → silver_reviews_clean (SQL)...")
    with conn.cursor() as cur:
        cur.execute(PROMOTE_SQL)
        promoted = cur.rowcount
    conn.commit()
    logger.info("Upsert xong (rowcount≈%s).", promoted)

    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM public.silver_reviews_clean")
        total = int(cur.fetchone()[0])
        cur.execute(
            """
            SELECT CASE WHEN has_text THEN 'has_text (-> AI)' ELSE 'no_text' END, COUNT(*)
            FROM public.silver_reviews_clean
            GROUP BY 1 ORDER BY 2 DESC
            """
        )
        status_rows = cur.fetchall()

    print(f"\nSilver clean rows: {total:,}")
    print("Text status (kết quả AI nằm ở public.absa_prediction):")
    for status, cnt in status_rows:
        print(f"  - {str(status):<16} {int(cnt):>8,}")

    if args.publish_kafka:
        logger.info("Publishing Kafka silver_clean + absa.requests...")
        producer = Producer({"bootstrap.servers": args.bootstrap_servers, "acks": "all", "linger.ms": 20})
        sql = "SELECT * FROM public.silver_reviews_clean ORDER BY review_key"
        if args.kafka_limit:
            sql += f" LIMIT {int(args.kafka_limit)}"
        sent = 0
        absa_n = 0
        with conn.cursor(name="promo_kafka", cursor_factory=RealDictCursor) as cur:
            cur.itersize = 2000
            cur.execute(sql)
            for row in cur:
                s = dict(row)
                # RealDict may return datetime — json default=str
                producer.produce(
                    TOPIC_SILVER_CLEAN,
                    key=str(s["review_key"]).encode("utf-8"),
                    value=json.dumps({"layer": "silver_clean", **s}, ensure_ascii=False, default=str).encode("utf-8"),
                )
                req = build_absa_request(s)
                if req:
                    topic = absa_request_topic_for_mode(str(s.get("ingest_mode") or "backfill"))
                    producer.produce(
                        topic,
                        key=str(req["review_key"]).encode("utf-8"),
                        value=json.dumps(req, ensure_ascii=False).encode("utf-8"),
                    )
                    absa_n += 1
                sent += 1
                if sent % 5000 == 0:
                    producer.poll(0)
                    logger.info("Kafka progress %d...", sent)
        producer.flush(120)
        logger.info(
            "Published silver_clean=%d absa_requests=%d (bulk topic=%s)",
            sent, absa_n, TOPIC_ABSA_REQUESTS_BULK,
        )

    conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
