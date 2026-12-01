from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

import psycopg
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

VALID_CATEGORIES = {
    "wired_charger",
    "wireless_charger",
    "cable",
    "power_bank",
    "phone_case",
}

TOPIC_SILVER_CLEAN = "silver.anker.reviews.clean.v1"
TOPIC_SILVER_FILTERED = "silver.anker.reviews.filtered.v1"

RE_STAR_TITLE = re.compile(r"^(one|two|three|four|five)\s+stars?$", re.IGNORECASE)
RE_VIDEO_TAG = re.compile(r"\[\[VIDEOID:[^\]]*\]\]", re.IGNORECASE)
RE_ASIN_WITH_NAME = re.compile(r"\[\[ASIN:[^\s\]]+\s+([^\]]+)\]\]", re.IGNORECASE)
RE_ASIN_ONLY = re.compile(r"\[\[ASIN:[^\]]*\]\]", re.IGNORECASE)
RE_URL = re.compile(r"(?:https?://|www\.)\S+", re.IGNORECASE)
RE_EMAIL = re.compile(r"\b[\w.+-]+@[\w-]+\.[\w.-]+\b")
RE_PHONE = re.compile(r"(?<!\w)(?:\+?\d{1,3}[\s.-]?)?(?:\(\d{2,4}\)|\d{2,4})[\s.-]\d{3,4}[\s.-]\d{3,4}(?!\w)")
RE_MULTI_SPACE = re.compile(r"\s+")

EMPTY_PLACEHOLDERS = {"none", "n/a", "na", "null", "nan"}

WIRELESS_KEYWORDS = (
    "wireless", "maggo", "magsafe", "qi2", "qi ",
    "charging pad", "charging stand", "magnetic charger", "magnetic charging",
)
PHONE_CASE_KEYWORDS = (
    "iphone", "galaxy", "pixel", "phone case",
    "slim case", "magnetic case", "bumper", "protective case for",
)
NON_PHONE_CASE_KEYWORDS = (
    "travel case", "carrying case", "storage bag", "organizer",
    "earbud", "soundcore", "pouch", "sleeve for laptop", "macbook",
)
OUT_OF_SCOPE_CATEGORIES = {
    "WIRELESS_AUDIO", "EARPHONES", "HEADPHONES", "SPEAKER",
    "HUB", "DOCK", "USB_HUB", "DOCKING_STATION",
    "AUDIO", "WEBCAM", "PROJECTOR",
}


def parse_pg_bool(val: str | None) -> bool | None:
    if val is None or val == "":
        return None
    v = val.strip().lower()
    if v in ("t", "true", "1", "yes"):
        return True
    if v in ("f", "false", "0", "no"):
        return False
    return None


def parse_int(val: str | None) -> int | None:
    if val is None or val.strip() == "":
        return None
    return int(float(val))


def parse_float(val: str | None) -> float | None:
    if val is None or val.strip() == "":
        return None
    return float(val)


def sanitize_fragment(raw: str | None) -> str:
    if not raw:
        return ""
    s = raw.strip()
    if s.lower() in EMPTY_PLACEHOLDERS:
        return ""
    s = RE_VIDEO_TAG.sub(" ", s)
    s = RE_ASIN_WITH_NAME.sub(r" \1 ", s)
    s = RE_ASIN_ONLY.sub(" ", s)
    s = RE_URL.sub(" ", s)
    s = RE_EMAIL.sub("[EMAIL]", s)
    s = RE_PHONE.sub("[PHONE]", s)
    s = RE_MULTI_SPACE.sub(" ", s).strip()
    return "" if s.lower() in EMPTY_PLACEHOLDERS else s


def build_clean_nlp_text(rev_title: str | None, rev_text: str | None) -> tuple[str | None, str | None, str | None, str | None]:
    """Trả về (clean_title, clean_text, full_text_for_nlp, content_hash)."""
    title = sanitize_fragment(rev_title)
    text = sanitize_fragment(rev_text)

    # 1. Bỏ title leak sao ("Five Stars", "One Star", ...)
    if title and RE_STAR_TITLE.match(title):
        title = ""

    # 2. Bỏ title trùng hoặc là tiền tố cắt "..." của text
    if title and text:
        t_norm = title.rstrip(".… ").lower()
        x_norm = text.lower()
        if not t_norm or t_norm == x_norm or (len(t_norm) >= 4 and x_norm.startswith(t_norm)):
            title = ""

    if title and text:
        sep = " " if title[-1] in ".!?:;" else ". "
        full_text = f"{title}{sep}{text}".strip()
    else:
        full_text = (text or title).strip()

    if not full_text:
        return (title or None), (text or None), None, None

    content_hash = hashlib.md5(full_text.encode("utf-8")).hexdigest()
    return (title or None), (text or None), full_text, content_hash


def load_parent_asin_override(path: Path | None) -> dict[str, str]:
    if not path or not path.exists():
        return {}
    mapping: dict[str, str] = {}
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            asin = (row.get("parent_asin") or "").strip()
            cat = (row.get("category_id") or "").strip().lower()
            if asin and cat:
                mapping[asin] = cat
    return mapping


def map_category(
    parent_asin: str,
    raw_category: str | None,
    title: str | None,
    categories_json: str | None,
    asin_override: dict[str, str],
) -> tuple[str | None, str | None]:
    if parent_asin in asin_override:
        cat = asin_override[parent_asin]
        if cat in VALID_CATEGORIES:
            return cat, None
        return None, "out_of_scope_category"

    raw = (raw_category or "").strip().upper()
    text_blob = f"{title or ''} {categories_json or ''}".lower()

    if raw in OUT_OF_SCOPE_CATEGORIES or any(
        kw in text_blob
        for kw in ("usb-c hub", "usb hub", "docking station", "earbuds", "headphones", "bluetooth speaker")
    ):
        return None, "out_of_scope_category"

    if raw in ("POWER_BANK", "PORTABLE_CHARGER") or any(
        kw in text_blob for kw in ("power bank", "powercore", "portable charger")
    ):
        return "power_bank", None

    if raw in ("CHARGING_CABLE", "CABLE", "USB_CABLE") or (
        "cable" in text_blob and "charger" not in text_blob and "hub" not in text_blob
    ):
        return "cable", None

    if raw == "WIRELESS_CHARGER":
        return "wireless_charger", None

    if raw in ("FAST_CHARGER", "WALL_CHARGER", "CAR_CHARGER", "CHARGER", "WIRED_CHARGER"):
        if any(kw in text_blob for kw in WIRELESS_KEYWORDS):
            return "wireless_charger", None
        return "wired_charger", None

    if raw in ("PHONE_CASE", "ACCESSORY_CASE", "CASE"):
        if any(kw in text_blob for kw in NON_PHONE_CASE_KEYWORDS):
            return None, "out_of_scope_category"
        if raw == "PHONE_CASE" or any(kw in text_blob for kw in PHONE_CASE_KEYWORDS):
            return "phone_case", None
        return None, "unverified_accessory_case"

    return None, "out_of_scope_category"


def ensure_pg_schema(conn: psycopg.Connection) -> None:
    ddl = """
    CREATE SCHEMA IF NOT EXISTS de_lakehouse;

    CREATE TABLE IF NOT EXISTS de_lakehouse.bronze_dim_product (
        parent_asin        TEXT PRIMARY KEY,
        title              TEXT,
        raw_store          TEXT,
        brand_normalized   TEXT,
        is_official_store  BOOLEAN,
        product_category   TEXT,
        categories_json    TEXT,
        price              DOUBLE PRECISION,
        has_price          BOOLEAN,
        average_rating     DOUBLE PRECISION,
        rating_number      INTEGER,
        extracted_at       TIMESTAMPTZ,
        updated_at         TIMESTAMPTZ,
        bronze_loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS de_lakehouse.bronze_prod_clean_review (
        review_id            TEXT PRIMARY KEY,
        event_id             TEXT,
        asin                 TEXT,
        parent_asin          TEXT,
        user_id              TEXT,
        brand_normalized     TEXT,
        is_official_store    BOOLEAN,
        product_category     TEXT,
        rating               INTEGER,
        is_negative_review   BOOLEAN,
        review_title_clean   TEXT,
        review_text_clean    TEXT,
        full_text_for_nlp    TEXT,
        is_empty_text        BOOLEAN,
        text_char_length     INTEGER,
        has_images           BOOLEAN,
        image_count          INTEGER,
        helpful_vote         INTEGER,
        verified_purchase    BOOLEAN,
        raw_timestamp_ms     BIGINT,
        review_timestamp_utc TIMESTAMPTZ,
        review_date          DATE,
        ingest_timestamp     TIMESTAMPTZ,
        cleaned_timestamp    TIMESTAMPTZ,
        db_written_at        TIMESTAMPTZ,
        batch_id             TEXT,
        is_test              BOOLEAN,
        bronze_loaded_at     TIMESTAMPTZ NOT NULL DEFAULT now()
    );

    CREATE TABLE IF NOT EXISTS de_lakehouse.silver_reviews_clean (
        review_key           TEXT PRIMARY KEY,
        event_id             TEXT,
        product_key          TEXT NOT NULL,
        parent_asin          TEXT NOT NULL,
        asin                 TEXT,
        brand_normalized     TEXT NOT NULL,
        category_id          TEXT NOT NULL,
        raw_product_category TEXT,
        product_title        TEXT,
        rating               INTEGER,
        review_title_clean   TEXT,
        review_text_clean    TEXT,
        full_text_for_nlp    TEXT,
        content_hash         TEXT,
        has_text             BOOLEAN NOT NULL,
        review_created_at    TIMESTAMPTZ,
        fetched_at           TIMESTAMPTZ,
        batch_id             TEXT,
        processed_at         TIMESTAMPTZ NOT NULL DEFAULT now()
    );

    ALTER TABLE de_lakehouse.silver_reviews_clean
        ADD COLUMN IF NOT EXISTS content_hash TEXT;

    CREATE TABLE IF NOT EXISTS de_lakehouse.silver_reviews_filtered (
        review_key           TEXT PRIMARY KEY,
        event_id             TEXT,
        product_key          TEXT,
        parent_asin          TEXT,
        brand_normalized     TEXT,
        raw_product_category TEXT,
        product_title        TEXT,
        filter_reason        TEXT NOT NULL,
        is_test              BOOLEAN,
        batch_id             TEXT,
        processed_at         TIMESTAMPTZ NOT NULL DEFAULT now()
    );
    """
    with conn.cursor() as cur:
        cur.execute(ddl)
    conn.commit()


def ensure_kafka_topics(bootstrap_servers: str) -> None:
    admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)
    try:
        existing = set(admin.list_topics())
        to_create = [
            NewTopic(name=t, num_partitions=3, replication_factor=1)
            for t in (TOPIC_SILVER_CLEAN, TOPIC_SILVER_FILTERED)
            if t not in existing
        ]
        if to_create:
            try:
                admin.create_topics(new_topics=to_create, validate_only=False)
            except TopicAlreadyExistsError:
                pass
    finally:
        admin.close()


def load_bronze_to_postgres(
    conn: psycopg.Connection,
    dim_csv: Path,
    reviews_csv: Path,
) -> tuple[int, int]:
    csv.field_size_limit(min(sys.maxsize, 2**31 - 1))

    dim_rows = []
    with dim_csv.open("r", encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            if not (r.get("parent_asin") or "").strip():
                continue
            dim_rows.append((
                r["parent_asin"].strip(),
                r.get("title") or None,
                r.get("raw_store") or None,
                r.get("brand_normalized") or None,
                parse_pg_bool(r.get("is_official_store")),
                r.get("product_category") or None,
                r.get("categories_json") or None,
                parse_float(r.get("price")),
                parse_pg_bool(r.get("has_price")),
                parse_float(r.get("average_rating")),
                parse_int(r.get("rating_number")),
                r.get("extracted_at") or None,
                r.get("updated_at") or None,
            ))

    rev_rows = []
    with reviews_csv.open("r", encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            if not (r.get("review_id") or "").strip():
                continue
            rev_rows.append((
                r["review_id"].strip(),
                r.get("event_id") or None,
                r.get("asin") or None,
                (r.get("parent_asin") or "").strip() or None,
                r.get("user_id") or None,
                r.get("brand_normalized") or None,
                parse_pg_bool(r.get("is_official_store")),
                r.get("product_category") or None,
                parse_int(r.get("rating")),
                parse_pg_bool(r.get("is_negative_review")),
                r.get("review_title_clean") or None,
                r.get("review_text_clean") or None,
                r.get("full_text_for_nlp") or None,
                parse_pg_bool(r.get("is_empty_text")),
                parse_int(r.get("text_char_length")),
                parse_pg_bool(r.get("has_images")),
                parse_int(r.get("image_count")),
                parse_int(r.get("helpful_vote")),
                parse_pg_bool(r.get("verified_purchase")),
                parse_int(r.get("raw_timestamp_ms")),
                r.get("review_timestamp_utc") or None,
                r.get("review_date") or None,
                r.get("ingest_timestamp") or None,
                r.get("cleaned_timestamp") or None,
                r.get("db_written_at") or None,
                r.get("batch_id") or None,
                parse_pg_bool(r.get("is_test")),
            ))

    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO de_lakehouse.bronze_dim_product (
                parent_asin, title, raw_store, brand_normalized, is_official_store,
                product_category, categories_json, price, has_price,
                average_rating, rating_number, extracted_at, updated_at
            ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (parent_asin) DO UPDATE SET
                title = EXCLUDED.title,
                brand_normalized = EXCLUDED.brand_normalized,
                product_category = EXCLUDED.product_category,
                categories_json = EXCLUDED.categories_json,
                updated_at = EXCLUDED.updated_at,
                bronze_loaded_at = now()
            """,
            dim_rows,
        )
        cur.executemany(
            """
            INSERT INTO de_lakehouse.bronze_prod_clean_review (
                review_id, event_id, asin, parent_asin, user_id,
                brand_normalized, is_official_store, product_category,
                rating, is_negative_review, review_title_clean, review_text_clean,
                full_text_for_nlp, is_empty_text, text_char_length,
                has_images, image_count, helpful_vote, verified_purchase,
                raw_timestamp_ms, review_timestamp_utc, review_date,
                ingest_timestamp, cleaned_timestamp, db_written_at, batch_id, is_test
            ) VALUES (
                %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s
            )
            ON CONFLICT (review_id) DO UPDATE SET
                review_text_clean = EXCLUDED.review_text_clean,
                cleaned_timestamp = EXCLUDED.cleaned_timestamp,
                batch_id = EXCLUDED.batch_id,
                bronze_loaded_at = now()
            """,
            rev_rows,
        )
    conn.commit()
    return len(dim_rows), len(rev_rows)


def process_bronze_to_silver_and_kafka(
    conn: psycopg.Connection,
    bootstrap_servers: str | None,
    asin_override: dict[str, str],
) -> None:
    producer = None
    if bootstrap_servers:
        ensure_kafka_topics(bootstrap_servers)
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False, default=str).encode("utf-8"),
            acks="all",
        )

    clean_pg_rows: list[tuple[Any, ...]] = []
    filtered_pg_rows: list[tuple[Any, ...]] = []
    seen_cross_listing: set[tuple[str, str, str]] = set()
    stats_reason: dict[str, int] = {}
    stats_category: dict[str, int] = {}

    query = """
        SELECT
            r.review_id,
            r.event_id,
            r.asin,
            r.parent_asin,
            r.user_id,
            COALESCE(NULLIF(TRIM(r.brand_normalized), ''), p.brand_normalized) AS brand_normalized,
            COALESCE(NULLIF(TRIM(r.product_category), ''), p.product_category) AS raw_category,
            p.title AS product_title,
            p.categories_json,
            r.rating,
            r.review_title_clean,
            r.review_text_clean,
            r.review_timestamp_utc,
            r.review_date,
            COALESCE(r.cleaned_timestamp, r.ingest_timestamp) AS fetched_at,
            r.batch_id,
            COALESCE(r.is_test, false) AS is_test
        FROM de_lakehouse.bronze_prod_clean_review r
        LEFT JOIN de_lakehouse.bronze_dim_product p
            ON r.parent_asin = p.parent_asin
        ORDER BY r.review_timestamp_utc ASC NULLS LAST, r.review_id ASC
    """

    with conn.cursor() as cur:
        cur.execute(query)
        rows = cur.fetchall()

    for row in rows:
        (
            review_key, event_id, asin, parent_asin, user_id, brand, raw_cat,
            prod_title, cats_json, rating, rev_title, rev_text,
            created_at, review_date, fetched_at, batch_id, is_test,
        ) = row

        product_key = f"amazon:{parent_asin}" if parent_asin else None
        brand_clean = (brand or "").strip()

        filter_reason: str | None = None
        mapped_cat: str | None = None

        if is_test:
            filter_reason = "test_record"
        elif brand_clean.lower() != "anker":
            filter_reason = "non_anker_brand"
        elif not parent_asin:
            filter_reason = "missing_parent_asin"
        else:
            mapped_cat, filter_reason = map_category(
                parent_asin, raw_cat, prod_title, cats_json, asin_override
            )

        clean_title, clean_text, full_text, content_hash = build_clean_nlp_text(rev_title, rev_text)

        # Dedupe xuyên listing: cùng (user_id, text chuẩn hóa, review_date)
        if filter_reason is None and mapped_cat is not None and user_id and full_text and review_date:
            dedupe_key = (user_id.strip(), full_text.lower(), str(review_date))
            if dedupe_key in seen_cross_listing:
                filter_reason = "duplicate_cross_listing"
            else:
                seen_cross_listing.add(dedupe_key)

        if filter_reason is None and mapped_cat is not None:
            has_text = bool(full_text)
            clean_pg_rows.append((
                review_key, event_id, product_key, parent_asin, asin,
                "Anker", mapped_cat, raw_cat, prod_title, rating,
                clean_title, clean_text, full_text, content_hash, has_text,
                created_at, fetched_at, batch_id,
            ))
            if producer:
                payload = {
                    "layer": "silver_clean",
                    "review_key": review_key,
                    "event_id": event_id,
                    "product_key": product_key,
                    "parent_asin": parent_asin,
                    "brand_normalized": "Anker",
                    "category_id": mapped_cat,
                    "content_hash": content_hash,
                    "has_text": has_text,
                    "text": full_text,
                    "review_created_at": created_at,
                    "fetched_at": fetched_at,
                    "batch_id": batch_id,
                }
                producer.send(TOPIC_SILVER_CLEAN, key=review_key, value=payload)
            stats_category[mapped_cat] = stats_category.get(mapped_cat, 0) + 1
        else:
            reason = filter_reason or "unknown_filter_reason"
            filtered_pg_rows.append((
                review_key, event_id, product_key, parent_asin,
                brand_clean or None, raw_cat, prod_title, reason, is_test, batch_id,
            ))
            if producer:
                payload = {
                    "layer": "silver_filtered",
                    "review_key": review_key,
                    "filter_reason": reason,
                    "batch_id": batch_id,
                }
                producer.send(TOPIC_SILVER_FILTERED, key=review_key, value=payload)
            stats_reason[reason] = stats_reason.get(reason, 0) + 1

    with conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE de_lakehouse.silver_reviews_clean, de_lakehouse.silver_reviews_filtered;")
        if clean_pg_rows:
            cur.executemany(
                """
                INSERT INTO de_lakehouse.silver_reviews_clean (
                    review_key, event_id, product_key, parent_asin, asin,
                    brand_normalized, category_id, raw_product_category, product_title,
                    rating, review_title_clean, review_text_clean, full_text_for_nlp,
                    content_hash, has_text, review_created_at, fetched_at, batch_id
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                """,
                clean_pg_rows,
            )
        if filtered_pg_rows:
            cur.executemany(
                """
                INSERT INTO de_lakehouse.silver_reviews_filtered (
                    review_key, event_id, product_key, parent_asin,
                    brand_normalized, raw_product_category, product_title,
                    filter_reason, is_test, batch_id
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                """,
                filtered_pg_rows,
            )
    conn.commit()
    if producer:
        producer.flush()
        producer.close()

    total = len(rows)
    assert len(clean_pg_rows) + len(filtered_pg_rows) == total, "Bronze vs Silver count mismatch!"

    print("\n=== RECONCILIATION BRONZE -> SILVER ===")
    print(f"Total Bronze reviews : {total}")
    print(f"Silver Clean (Anker) : {len(clean_pg_rows)}")
    print(f"  By 5 category_id   : {stats_category}")
    print(f"Silver Filtered      : {len(filtered_pg_rows)}")
    print(f"  By filter_reason   : {stats_reason}")
    print("Reconciliation       : 100% MATCH (Clean + Filtered == Bronze)")


def main() -> None:
    parser = argparse.ArgumentParser(description="Load DI CSVs to PG Bronze, split clean Silver to PG (+ optional Kafka).")
    parser.add_argument("--dim-csv", required=True, type=Path)
    parser.add_argument("--reviews-csv", required=True, type=Path)
    parser.add_argument("--asin-map-csv", default=None, type=Path)
    parser.add_argument("--pg-dsn", default=os.getenv("POSTGRES_DSN", "postgresql://anker:anker@localhost:5436/anker_si"))
    parser.add_argument("--kafka-bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--skip-kafka", action="store_true", help="Chi ghi Silver vao PostgreSQL/Neon, khong day Kafka")
    args = parser.parse_args()

    asin_override = load_parent_asin_override(args.asin_map_csv)
    kafka_bs = None if args.skip_kafka else args.kafka_bootstrap
    with psycopg.connect(args.pg_dsn) as conn:
        ensure_pg_schema(conn)
        n_dim, n_rev = load_bronze_to_postgres(conn, args.dim_csv, args.reviews_csv)
        print(f"Loaded Bronze to PostgreSQL: {n_dim} dim_product, {n_rev} prod_clean_review")
        process_bronze_to_silver_and_kafka(conn, kafka_bs, asin_override)


if __name__ == "__main__":
    main()