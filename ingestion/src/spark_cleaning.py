#!/usr/bin/env python3
"""
Shared cleaning logic for Spark Job 1 (Structured Streaming).

Pure-Python (không import pyspark) để unit-test không cần Spark và để Spark UDF
gọi lại đúng luật của `cleaning_consumer.py` / `common_config.py`:

  parse + validate  -> DLQ (pipeline.dlq.v1)
  clean             -> HTML, star-title, VIDEOID/ASIN, URL, email/SĐT
  normalize         -> UTC, brand chính hãng theo `store`
  category mapping  -> taxonomy v2, đúng 5 ngành
  revision          -> content_hash = md5(full_text_for_nlp | review_text_clean)
"""

from __future__ import annotations

import csv
import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from common_config import (
    MIN_VALID_TIMESTAMP_MS,
    V2_CATEGORY_IDS,
    build_absa_request,
    build_silver_clean_record,
    compose_nlp_text,
    compute_content_hash,
    compute_review_id,
    cross_listing_key,
    is_silver_clean_eligible,
    normalize_product_brand_and_category,
    utc_now_iso,
)

ProductMeta = Dict[str, Any]


def _parse_uuid_or_none(val: Any) -> Optional[str]:
    if not val:
        return None
    try:
        return str(uuid.UUID(str(val)))
    except ValueError:
        return None


def _parse_categories(raw: Any) -> List[Any]:
    if isinstance(raw, list):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, list) else [raw]
        except json.JSONDecodeError:
            return [raw]
    return []


def make_product_meta(
    *,
    parent_asin: str,
    raw_store: Any = None,
    title: Any = None,
    categories: Any = None,
    raw_product_category: Any = None,
    stored_brand: Any = None,
    stored_is_official: Any = None,
    stored_category_id: Any = None,
    stored_product_category: Any = None,
) -> ProductMeta:
    """Chuẩn hoá 1 sản phẩm: brand theo store + category taxonomy v2.

    Nếu có store/title thì tính lại bằng luật chung (đây là bước
    'normalize brand + category mapping' của Spark Job 1); thiếu thì
    fallback về giá trị đã lưu trong de_lakehouse.bronze_dim_products.
    """
    cats = _parse_categories(categories)
    brand, is_official, product_category, category_id = normalize_product_brand_and_category(
        raw_store=raw_store,
        title=title,
        categories=cats,
        matched_brand=None,
        raw_product_category=raw_product_category,
    )
    if brand == "OTHER_THIRD_PARTY" and not str(raw_store or "").strip() and stored_brand:
        brand = str(stored_brand)
        is_official = bool(stored_is_official)
        category_id = str(stored_category_id) if stored_category_id else None
        product_category = str(stored_product_category or stored_category_id or "OUT_OF_SCOPE")
    return {
        "parent_asin": str(parent_asin).strip().upper(),
        "brand_normalized": brand,
        "is_official_store": bool(is_official),
        "product_category": product_category,
        "category_id": category_id,
        "product_title": str(title) if title is not None else None,
        "categories": cats,
        "raw_store": str(raw_store) if raw_store is not None else None,
    }


def load_products_from_dim_csv(path: Path) -> Dict[str, ProductMeta]:
    products: Dict[str, ProductMeta] = {}
    with path.open("r", encoding="utf-8-sig", newline="") as fin:
        for row in csv.DictReader(fin):
            parent = str(row.get("parent_asin") or "").strip().upper()
            if not parent or parent in products:
                continue
            products[parent] = make_product_meta(
                parent_asin=parent,
                raw_store=row.get("raw_store"),
                title=row.get("title"),
                categories=row.get("categories_json") or row.get("categories"),
                raw_product_category=row.get("product_category"),
                stored_brand=row.get("brand_normalized"),
                stored_is_official=row.get("is_official_store") in (True, "true", "True", "t", "1"),
                stored_category_id=row.get("category_id"),
                stored_product_category=row.get("product_category"),
            )
    return products


def load_products_from_meta_jsonl(path: Path) -> Dict[str, ProductMeta]:
    products: Dict[str, ProductMeta] = {}
    with path.open("r", encoding="utf-8") as fin:
        for line in fin:
            line = line.strip()
            if not line:
                continue
            rec = json.loads(line)
            parent = str(rec.get("parent_asin") or "").strip().upper()
            if not parent or parent in products:
                continue
            products[parent] = make_product_meta(
                parent_asin=parent,
                raw_store=rec.get("store"),
                title=rec.get("title"),
                categories=rec.get("categories"),
                raw_product_category=rec.get("product_category"),
            )
    return products


def load_products_from_pg(conn: Any) -> Dict[str, ProductMeta]:
    products: Dict[str, ProductMeta] = {}
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT parent_asin, title, raw_store, brand_normalized,
                   is_official_store, product_category, categories_json, category_id
            FROM de_lakehouse.bronze_dim_products
            """
        )
        for parent, title, raw_store, brand, is_official, prod_cat, cats_json, cat_id in cur.fetchall():
            parent_s = str(parent).strip().upper()
            products[parent_s] = make_product_meta(
                parent_asin=parent_s,
                raw_store=raw_store,
                title=title,
                categories=cats_json,
                raw_product_category=prod_cat,
                stored_brand=brand,
                stored_is_official=is_official,
                stored_category_id=cat_id,
                stored_product_category=prod_cat,
            )
    return products


def tie_break_rank(row: Dict[str, Any]) -> Tuple[int, int, int, int, str]:
    return (
        1 if row.get("verified_purchase") else 0,
        0 if row.get("is_empty_text") else 1,
        int(row.get("text_char_length") or 0),
        int(row.get("helpful_vote") or 0),
        str(row.get("ingest_timestamp") or ""),
    )


def process_raw_payload(
    raw_text: str,
    products: Dict[str, ProductMeta],
    *,
    source_topic: str = "reviews.raw.v1",
    source_partition: int = -1,
    source_offset: int = -1,
    now_ms: Optional[int] = None,
) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
    """Validate + clean 1 raw payload. Trả (cleaned, None) hoặc (None, dlq)."""

    def _dlq(code: str, msg: str, rec_obj: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        ev_id = _parse_uuid_or_none(rec_obj.get("event_id")) if isinstance(rec_obj, dict) else None
        batch_id = (
            str(rec_obj.get("batch_id"))
            if isinstance(rec_obj, dict) and rec_obj.get("batch_id")
            else None
        )
        is_test = bool(rec_obj.get("is_test")) if isinstance(rec_obj, dict) else (
            bool(batch_id and batch_id.startswith("test_")) or ("fault_" in raw_text)
        )
        return {
            "dlq_id": str(uuid.uuid4()),
            "event_id": ev_id,
            "source_topic": source_topic,
            "source_partition": source_partition,
            "source_offset": source_offset,
            "error_code": code,
            "error_message": msg,
            "failed_at_utc": utc_now_iso(),
            "batch_id": batch_id,
            "is_test": is_test,
            "raw_payload": raw_text,
        }

    try:
        rec = json.loads(raw_text)
        if not isinstance(rec, dict):
            return None, _dlq("ERR_JSON_PARSE", "Payload JSON phải là object (dict).")
    except json.JSONDecodeError as exc:
        return None, _dlq("ERR_JSON_PARSE", f"JSONDecodeError: {exc}")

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
        return None, _dlq(
            "ERR_MISSING_REQUIRED_FIELD",
            f"Thiếu hoặc sai định dạng trường bắt buộc: {', '.join(missing)}",
            rec,
        )

    if isinstance(rating_raw, bool) or not isinstance(rating_raw, (int, float)):
        return None, _dlq("ERR_INVALID_RATING", f"rating={rating_raw!r} không phải kiểu số.", rec)
    rating_float = float(rating_raw)
    if not (1.0 <= rating_float <= 5.0) or not rating_float.is_integer():
        return None, _dlq(
            "ERR_INVALID_RATING",
            f"rating={rating_raw!r} nằm ngoài khoảng nguyên hợp lệ [1, 5].",
            rec,
        )
    rating_int = int(rating_float)

    if isinstance(ts_raw, bool) or not isinstance(ts_raw, (int, float)):
        return None, _dlq("ERR_INVALID_TIMESTAMP", f"timestamp={ts_raw!r} không phải kiểu số.", rec)
    raw_ts_ms = int(ts_raw)
    max_valid_ms = int(now_ms if now_ms is not None else (time.time() + 86_400) * 1000)
    if raw_ts_ms < MIN_VALID_TIMESTAMP_MS or raw_ts_ms > max_valid_ms:
        return None, _dlq(
            "ERR_INVALID_TIMESTAMP",
            f"timestamp={raw_ts_ms} nằm ngoài khoảng hợp lệ [{MIN_VALID_TIMESTAMP_MS}, {max_valid_ms}].",
            rec,
        )

    prod = products.get(parent_asin)
    if prod is None:
        return None, _dlq(
            "ERR_ORPHAN_PARENT_ASIN",
            f"parent_asin='{parent_asin}' không tồn tại trong de_lakehouse.bronze_dim_products.",
            rec,
        )

    title_clean, text_clean, full_text, is_empty = compose_nlp_text(rec.get("title"), rec.get("text"))

    images_val = rec.get("images")
    image_count = len(images_val) if isinstance(images_val, list) else 0
    try:
        helpful_vote = max(0, int(rec.get("helpful_vote"))) if rec.get("helpful_vote") is not None else 0
    except (ValueError, TypeError):
        helpful_vote = 0

    review_dt = datetime.fromtimestamp(raw_ts_ms / 1000.0, tz=timezone.utc)
    review_date = review_dt.date().isoformat()
    is_test = bool(rec.get("is_test", False))
    ingest_ts = str(rec.get("ingest_timestamp") or utc_now_iso())

    cleaned: Dict[str, Any] = {
        "review_id": compute_review_id(user_id, asin, raw_ts_ms),
        "event_id": event_id,
        "asin": asin,
        "parent_asin": parent_asin,
        "user_id": user_id,
        "brand_normalized": prod["brand_normalized"],
        "is_official_store": prod["is_official_store"],
        "product_category": prod["product_category"],
        "category_id": prod.get("category_id"),
        "product_title": prod.get("product_title"),
        "rating": rating_int,
        "is_negative_review": rating_int <= 3,
        "review_title_clean": title_clean,
        "review_text_clean": text_clean,
        "full_text_for_nlp": full_text,
        "is_empty_text": is_empty,
        "text_char_length": len(text_clean),
        "has_images": image_count > 0,
        "image_count": min(image_count, 32767),
        "helpful_vote": helpful_vote,
        "verified_purchase": bool(rec.get("verified_purchase")),
        "raw_timestamp_ms": raw_ts_ms,
        "review_timestamp_utc": review_dt.isoformat(),
        "review_date": review_date,
        "cross_listing_key": (
            None if is_test else cross_listing_key(user_id, text_clean or full_text, review_date)
        ),
        "ingest_timestamp": ingest_ts,
        "cleaned_timestamp": utc_now_iso(),
        "batch_id": str(rec.get("batch_id") or "prod_unknown"),
        "is_test": is_test,
    }
    # Revision detection: cùng review_id + content_hash khác = revision mới.
    cleaned["content_hash"] = compute_content_hash(full_text, text_clean)
    cleaned["review_key"] = cleaned["review_id"]
    return cleaned, None


def silver_and_absa(cleaned: Dict[str, Any]) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]], Optional[str]]:
    """Từ cleaned record -> (silver_clean, absa_request, filter_reason)."""
    if cleaned.get("is_test"):
        return None, None, "test_record"
    if not is_silver_clean_eligible(cleaned):
        return None, None, "non_anker_or_out_of_scope"
    silver = build_silver_clean_record(cleaned)
    silver["product_title"] = cleaned.get("product_title")
    return silver, build_absa_request(silver), None


def dedupe_cleaned_rows(rows: List[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], int, int]:
    """Dedupe trong 1 micro-batch: review_id (tie-break) rồi cross-listing.

    Trả (rows_kept, dropped_review_id, dropped_cross_listing).
    """
    by_id: Dict[str, Dict[str, Any]] = {}
    dropped_id = 0
    for row in rows:
        rid = row["review_id"]
        prev = by_id.get(rid)
        if prev is None:
            by_id[rid] = row
            continue
        dropped_id += 1
        # Revision mới (hash khác, ingest mới hơn) thắng theo tie-break chung.
        if tie_break_rank(row) >= tie_break_rank(prev):
            by_id[rid] = row

    by_cross: Dict[str, Dict[str, Any]] = {}
    passthrough: List[Dict[str, Any]] = []
    dropped_cross = 0
    for row in by_id.values():
        key = row.get("cross_listing_key")
        if not key:
            passthrough.append(row)
            continue
        prev = by_cross.get(key)
        if prev is None:
            by_cross[key] = row
            continue
        dropped_cross += 1
        if tie_break_rank(row) >= tie_break_rank(prev):
            by_cross[key] = row
    return passthrough + list(by_cross.values()), dropped_id, dropped_cross
