#!/usr/bin/env python3
"""
Step 3: Load & Normalize Product Metadata into PostgreSQL (`de_lakehouse.bronze_dim_products`)
==========================================================================
Đọc file `data/raw/filtered_products_meta.jsonl` (895 sản phẩm), áp dụng luật
chuẩn hóa của Data Contract v1.0 (`is_official_store`, `product_category`,
`has_price`) và nạp idempotent (`ON CONFLICT DO UPDATE`) vào bảng `de_lakehouse.bronze_dim_products`.

Lệnh chạy mẫu:
    python src/load_products_meta.py --meta-file data/raw/filtered_products_meta.jsonl
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import psycopg2
from psycopg2.extras import Json, execute_values

from common_config import (
    V2_CATEGORY_IDS,
    PgConfig,
    ensure_handoff_schema,
    normalize_product_brand_and_category,
    parse_nullable_price,
    setup_logger,
)


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Nạp & chuẩn hóa bảng master `de_lakehouse.bronze_dim_products` trong PostgreSQL.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--meta-file",
        type=Path,
        default=Path("data/raw/filtered_products_meta.jsonl"),
        help="Đường dẫn tới file filtered_products_meta.jsonl.",
    )
    parser.add_argument(
        "--asin-map-csv",
        type=Path,
        default=Path("output_csv/parent_asin_category_map.csv"),
        help="CSV bàn giao DE/AI: parent_asin,category_id (Anker + 5 mã taxonomy v2).",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
    )
    return parser.parse_args(argv)


def write_anker_asin_category_map(rows: Sequence[Tuple[Any, ...]], out_path: Path) -> int:
    """Xuất parent_asin → category_id cho Anker trong đúng 5 ngành taxonomy v2."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    mapped = [
        (str(row[0]), str(row[12]))
        for row in rows
        if row[3] == "Anker" and row[4] is True and row[12] in V2_CATEGORY_IDS
    ]
    mapped.sort(key=lambda item: item[0])
    with out_path.open("w", encoding="utf-8", newline="") as fout:
        writer = csv.writer(fout, lineterminator="\n")
        writer.writerow(["parent_asin", "category_id"])
        writer.writerows(mapped)
    return len(mapped)


def load_and_upsert_products(
    meta_file: Path,
    pg_cfg: PgConfig,
    log_level: str = "INFO",
    asin_map_csv: Optional[Path] = None,
) -> int:
    logger = setup_logger("load_products_meta", log_level=log_level, log_file=Path("logs/load_products_meta.log"))

    if not meta_file.exists():
        logger.error("Không tìm thấy file metadata: %s", meta_file)
        return 1

    rows: List[Tuple[Any, ...]] = []
    seen_asins = set()
    brand_counter: Counter[str] = Counter()
    category_counter: Counter[str] = Counter()
    official_counter: Counter[bool] = Counter()
    price_counter: Counter[bool] = Counter()
    v2_counter: Counter[str] = Counter()

    with meta_file.open("r", encoding="utf-8") as fin:
        for line_num, line in enumerate(fin, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                rec: Dict[str, Any] = json.loads(line)
            except json.JSONDecodeError as exc:
                logger.warning("Bỏ qua dòng JSON lỗi #%d: %s", line_num, exc)
                continue

            parent_asin = str(rec.get("parent_asin") or "").strip().upper()
            if not parent_asin or parent_asin in seen_asins:
                continue
            seen_asins.add(parent_asin)

            title = str(rec.get("title") or "").strip()
            raw_store = str(rec.get("store")).strip() if rec.get("store") is not None else None
            categories = rec.get("categories") if isinstance(rec.get("categories"), list) else []

            brand_norm, is_official, prod_cat, category_id = normalize_product_brand_and_category(
                raw_store=raw_store,
                title=title,
                categories=categories,
                matched_brand=rec.get("matched_brand"),
                raw_product_category=rec.get("product_category"),
            )

            price_val = parse_nullable_price(rec.get("price"))
            has_price = price_val is not None
            avg_rating = rec.get("average_rating")
            rating_num = rec.get("rating_number")
            extracted_at = rec.get("extracted_at")

            rows.append(
                (
                    parent_asin,
                    title,
                    raw_store,
                    brand_norm,
                    is_official,
                    prod_cat,
                    Json(categories),
                    price_val,
                    has_price,
                    float(avg_rating) if avg_rating is not None else None,
                    int(rating_num) if rating_num is not None else None,
                    extracted_at,
                    category_id,
                )
            )

            brand_counter[brand_norm] += 1
            category_counter[prod_cat] += 1
            official_counter[is_official] += 1
            price_counter[has_price] += 1
            if category_id in V2_CATEGORY_IDS:
                v2_counter[str(category_id)] += 1

    if not rows:
        logger.error("Không có bản ghi sản phẩm hợp lệ nào để nạp.")
        return 1

    map_path = asin_map_csv or Path("output_csv/parent_asin_category_map.csv")
    map_count = write_anker_asin_category_map(rows, map_path)
    logger.info("Đã ghi %d dòng Anker taxonomy v2 → %s", map_count, map_path)

    upsert_sql = """
        INSERT INTO de_lakehouse.bronze_dim_products (
            parent_asin,
            title,
            raw_store,
            brand_normalized,
            is_official_store,
            product_category,
            categories_json,
            price,
            has_price,
            average_rating,
            rating_number,
            extracted_at,
            category_id
        )
        VALUES %s
        ON CONFLICT (parent_asin) DO UPDATE SET
            title             = EXCLUDED.title,
            raw_store         = EXCLUDED.raw_store,
            brand_normalized  = EXCLUDED.brand_normalized,
            is_official_store = EXCLUDED.is_official_store,
            product_category  = EXCLUDED.product_category,
            category_id       = EXCLUDED.category_id,
            categories_json   = EXCLUDED.categories_json,
            price             = EXCLUDED.price,
            has_price         = EXCLUDED.has_price,
            average_rating    = EXCLUDED.average_rating,
            rating_number     = EXCLUDED.rating_number,
            extracted_at      = EXCLUDED.extracted_at,
            updated_at        = NOW();
    """

    logger.info("Đang kết nối PostgreSQL (%s:%d/%s) để upsert %d sản phẩm...", pg_cfg.host, pg_cfg.port, pg_cfg.dbname, len(rows))
    try:
        with psycopg2.connect(**pg_cfg.to_psycopg_kwargs()) as conn:
            ensure_handoff_schema(conn)
            with conn.cursor() as cur:
                execute_values(cur, upsert_sql, rows, page_size=500)
            conn.commit()
    except Exception:  # noqa: BLE001
        logger.exception("Lỗi khi ghi bảng de_lakehouse.bronze_dim_products vào PostgreSQL.")
        return 1

    logger.info("Upsert thành công %d sản phẩm vào bảng `de_lakehouse.bronze_dim_products`.", len(rows))
    print("\n" + "=" * 70)
    print("DIM_PRODUCTS LOAD SUMMARY (Data Contract v1.0)")
    print("=" * 70)
    print(f"Tổng sản phẩm đã nạp      : {len(rows):,}")
    print(f"Gian hàng chính hãng      : {official_counter[True]:,} | Bên thứ 3 (is_official_store=FALSE): {official_counter[False]:,}")
    print(f"Có giá bán (has_price)    : {price_counter[True]:,} | Thiếu giá (price=NULL)              : {price_counter[False]:,}")
    print("\nPhân bố theo Brand:")
    for brand, cnt in brand_counter.most_common():
        print(f"  - {brand:<15}: {cnt:>5,}")
    print("\nPhân bố theo category_id (taxonomy v2; OUT_OF_SCOPE = ngoài 5 ngành):")
    for cat, cnt in category_counter.most_common():
        print(f"  - {cat:<20}: {cnt:>5,}")
    print("\nAnker bàn giao DE (parent_asin_category_map.csv):")
    for cat, cnt in v2_counter.most_common():
        print(f"  - {cat:<20}: {cnt:>5,}")
    print(f"  - {'TOTAL':<20}: {sum(v2_counter.values()):>5,}")
    print(f"File mapping          : {map_path}")
    print("=" * 70 + "\n")
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    return load_and_upsert_products(
        args.meta_file,
        PgConfig(),
        log_level=args.log_level,
        asin_map_csv=args.asin_map_csv,
    )


if __name__ == "__main__":
    sys.exit(main())
