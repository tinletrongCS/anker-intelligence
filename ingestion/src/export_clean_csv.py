#!/usr/bin/env python3
"""
Export Clean Production Output from PostgreSQL to CSV (`output_csv/`)
=====================================================================
Xuất 3 file CSV chuẩn UTF-8 để DE nạp Bronze mà không phải tự đoán ngành:
  - `output_csv/prod_cleaned_reviews.csv`
  - `output_csv/dim_products.csv`
  - `output_csv/parent_asin_category_map.csv`  (parent_asin, category_id)

File review được viết lại text bằng cùng luật cleaning (bỏ title lộ sao,
title trùng, URL, email/SĐT) nên CSV bàn giao sạch kể cả khi fact table
chưa replay xong.

Lệnh chạy:
    python src/export_clean_csv.py
"""

from __future__ import annotations

import argparse
import csv
import sys
from datetime import date, datetime
from pathlib import Path
from typing import Any, Optional, Sequence

import psycopg2

from common_config import PgConfig, compose_nlp_text, ensure_handoff_schema, setup_logger


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Xuất dữ liệu sạch từ PostgreSQL ra thư mục CSV chuẩn UTF-8.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path("output_csv"),
        help="Thư mục mới để lưu các file CSV output.",
    )
    return parser.parse_args(argv)


def export_query_to_csv(conn: Any, query: str, out_path: Path) -> int:
    """Dùng PostgreSQL COPY TO STDOUT ghi trực tiếp UTF-8 CSV siêu nhanh."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    copy_sql = f"COPY ({query}) TO STDOUT WITH (FORMAT CSV, HEADER TRUE, ENCODING 'UTF8')"
    with conn.cursor() as cur, out_path.open("wb") as fout:
        cur.copy_expert(copy_sql, fout)

    with conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) FROM ({query}) AS sub;")
        return int(cur.fetchone()[0])


def _csv_cell(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return str(value)


REVIEW_EXPORT_COLUMNS: tuple[str, ...] = (
    "review_id",
    "event_id",
    "asin",
    "parent_asin",
    "user_id",
    "brand_normalized",
    "is_official_store",
    "product_category",
    "rating",
    "is_negative_review",
    "review_title_clean",
    "review_text_clean",
    "full_text_for_nlp",
    "is_empty_text",
    "text_char_length",
    "has_images",
    "image_count",
    "helpful_vote",
    "verified_purchase",
    "raw_timestamp_ms",
    "review_timestamp_utc",
    "review_date",
    "ingest_timestamp",
    "cleaned_timestamp",
    "db_written_at",
    "batch_id",
    "is_test",
    "category_id",
)


def export_reviews_with_clean_text(conn: Any, out_path: Path) -> int:
    """
    Xuất view bàn giao và áp lại `compose_nlp_text` lên title/text.
    DE đọc `full_text_for_nlp` làm nội dung đưa vào model.

    Dùng named cursor để stream; hardcode cột vì psycopg2 có thể để
    `cur.description is None` ngay sau DECLARE CURSOR.
    """
    out_path.parent.mkdir(parents=True, exist_ok=True)
    columns = list(REVIEW_EXPORT_COLUMNS)
    index = {name: pos for pos, name in enumerate(columns)}
    col_sql = ", ".join(columns)
    query = f"""
        SELECT {col_sql}
        FROM silver_vw_prod_cleaned_reviews
        ORDER BY review_timestamp_utc ASC
    """
    written = 0
    with conn.cursor(name="export_reviews") as cur, out_path.open("w", encoding="utf-8", newline="") as fout:
        cur.itersize = 2000
        cur.execute(query)
        writer = csv.writer(fout, lineterminator="\n")
        writer.writerow(columns)
        for raw_row in cur:
            row = list(raw_row)
            title, text, full_text, is_empty = compose_nlp_text(
                row[index["review_title_clean"]],
                row[index["review_text_clean"]],
            )
            row[index["review_title_clean"]] = title
            row[index["review_text_clean"]] = text
            row[index["full_text_for_nlp"]] = full_text
            row[index["is_empty_text"]] = is_empty
            row[index["text_char_length"]] = len(text)
            writer.writerow([_csv_cell(value) for value in row])
            written += 1
    return written


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    logger = setup_logger("export_clean_csv")
    pg_cfg = PgConfig()

    out_dir: Path = args.out_dir
    reviews_csv = out_dir / "prod_cleaned_reviews.csv"
    products_csv = out_dir / "dim_products.csv"
    asin_map_csv = out_dir / "parent_asin_category_map.csv"

    logger.info("Đang kết nối PostgreSQL (%s:%d/%s)...", pg_cfg.host, pg_cfg.port, pg_cfg.dbname)
    category_counts: list[tuple[str, int]] = []
    try:
        conn = psycopg2.connect(**pg_cfg.to_psycopg_kwargs())
    except Exception:  # noqa: BLE001
        logger.exception(
            "Không thể kết nối PostgreSQL. Hãy đảm bảo đã chạy `docker compose up -d postgres`."
        )
        return 1

    try:
        ensure_handoff_schema(conn)
        prod_rows = export_query_to_csv(
            conn,
            "SELECT * FROM de_lakehouse.bronze_dim_products ORDER BY parent_asin ASC",
            products_csv,
        )
        map_rows = export_query_to_csv(
            conn,
            """
            SELECT parent_asin, category_id
            FROM de_lakehouse.bronze_dim_products
            WHERE brand_normalized = 'Anker'
              AND is_official_store = TRUE
              AND category_id IN (
                  'wired_charger', 'wireless_charger', 'power_bank', 'cable', 'phone_case'
              )
            ORDER BY parent_asin ASC
            """,
            asin_map_csv,
        )
        logger.info("Đang xuất reviews (stream + re-clean text)...")
        rev_rows = export_reviews_with_clean_text(conn, reviews_csv)
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT category_id, COUNT(*)
                FROM silver_vw_prod_cleaned_reviews
                GROUP BY category_id
                ORDER BY category_id
                """
            )
            category_counts = [(str(cat), int(cnt)) for cat, cnt in cur.fetchall()]
        conn.commit()
    except Exception:  # noqa: BLE001
        logger.exception("Export CSV thất bại.")
        conn.rollback()
        return 1
    finally:
        conn.close()

    rev_mb = reviews_csv.stat().st_size / (1024 * 1024)
    prod_mb = products_csv.stat().st_size / (1024 * 1024)
    map_mb = asin_map_csv.stat().st_size / (1024 * 1024)

    print("\n" + "=" * 72)
    print(f"EXPORT CSV THÀNH CÔNG VÀO THƯ MỤC: {out_dir.resolve()}")
    print("=" * 72)
    print(f"  1) {reviews_csv.name:<32} | {rev_rows:>8,} dòng | {rev_mb:>6.2f} MB")
    print(f"  2) {products_csv.name:<32} | {prod_rows:>8,} dòng | {prod_mb:>6.2f} MB")
    print(f"  3) {asin_map_csv.name:<32} | {map_rows:>8,} dòng | {map_mb:>6.2f} MB")
    if category_counts:
        print("\nReview Anker theo category_id:")
        for cat, cnt in category_counts:
            print(f"  - {cat:<20} {cnt:>8,}")
    print("\nDE nạp kèm mapping, không tự đoán FAST_CHARGER:")
    print("  python data_engineer/src/bronze_silver_kafka_pg.py \\")
    print("    --dim-csv output_csv/dim_products.csv \\")
    print("    --reviews-csv output_csv/prod_cleaned_reviews.csv \\")
    print("    --asin-map-csv output_csv/parent_asin_category_map.csv")
    print("=" * 72 + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
