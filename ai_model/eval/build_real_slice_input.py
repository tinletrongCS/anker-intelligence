"""Dựng input THẬT cho vertical slice, theo đúng shape payload silver.anker.reviews.clean.v1 của DE.

Nguồn (đều nằm ngoài git, không chép vào repo):
- Amazon: ``data/raw_mock_data/prod_cleaned_reviews.csv`` + ``dim_products.csv`` (output DI, review tiếng Anh).
  Chọn tất định ``--per-category`` review cho mỗi ngành, chỉ store "Anker". Category ánh xạ như
  ``map_category`` của DE cho các trường hợp không mơ hồ: POWER_BANK -> power_bank, CHARGING_CABLE -> cable,
  FAST_CHARGER thuộc "Wall Chargers"/"Automobile Chargers" -> wired_charger.
- Shopee: ``externals/shopee_anker_crawler/runs/*/..._reviews.jsonl`` (crawler bên ngoài, review tiếng Việt, chỉ đọc).
  Crawler đã có ``content_hash`` (sha256 của comment) nên bản ghi giữ field này (contract delta đề xuất).

Output mặc định: ``data/vertical_slice/real_silver_clean.jsonl`` (thư mục data/ bị .gitignore).

    python -m eval.build_real_slice_input
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
from pathlib import Path

AI_ROOT = Path(__file__).resolve().parents[1]
DI_DIR = AI_ROOT / "data" / "raw_mock_data"
CRAWLER_RUNS = AI_ROOT / "externals" / "shopee_anker_crawler" / "runs"
OUTPUT = AI_ROOT / "data" / "vertical_slice" / "real_silver_clean.jsonl"
SUPPORTED = {"wired_charger", "wireless_charger", "power_bank", "cable", "phone_case"}
WIRED_SUBCATEGORIES = ('"Wall Chargers"', '"Automobile Chargers"')


def _category(product: dict) -> str | None:
    raw = (product.get("product_category") or "").upper()
    cats = product.get("categories_json") or ""
    title = (product.get("title") or "").lower()
    if raw == "POWER_BANK":
        return "power_bank"
    if raw == "CHARGING_CABLE" and "hub" not in title:
        return "cable"
    if raw == "FAST_CHARGER" and any(s in cats for s in WIRED_SUBCATEGORIES) and "wireless" not in title:
        return "wired_charger"
    return None


def amazon_records(per_category: int, min_chars: int, max_chars: int) -> list[dict]:
    csv.field_size_limit(sys.maxsize)
    with (DI_DIR / "dim_products.csv").open(encoding="utf-8", newline="") as fh:
        products = {p["parent_asin"]: p for p in csv.DictReader(fh) if p.get("raw_store") == "Anker" and _category(p)}
    candidates: dict[str, list[tuple[str, dict]]] = {}
    with (DI_DIR / "prod_cleaned_reviews.csv").open(encoding="utf-8", newline="") as fh:
        for r in csv.DictReader(fh):
            product = products.get(r["parent_asin"])
            text = r["review_text_clean"] or ""
            if product is None or r.get("is_test") == "True" or not (min_chars <= len(text) <= max_chars):
                continue
            order = hashlib.sha256(r["review_id"].encode()).hexdigest()  # thứ tự tất định, không theo rating
            candidates.setdefault(_category(product), []).append((order, r | {"_title": product.get("title")}))
    out = []
    for category in sorted(candidates):
        for _, r in sorted(candidates[category])[:per_category]:
            out.append(
                {
                    "layer": "silver_clean",
                    "review_key": r["review_id"],
                    "event_id": r["event_id"],
                    "product_key": f"amazon:{r['parent_asin']}",
                    "parent_asin": r["parent_asin"],
                    "brand_normalized": "Anker",
                    "category_id": category,
                    "raw_product_category": r["product_category"],
                    "rating": int(r["rating"]),
                    "has_text": bool(r["review_text_clean"].strip()),
                    "review_title_clean": r["review_title_clean"] or None,
                    "review_text_clean": r["review_text_clean"],
                    "review_created_at": r["review_timestamp_utc"],
                    "fetched_at": r["cleaned_timestamp"] or r["ingest_timestamp"],
                    "batch_id": r["batch_id"],
                    "source": "amazon_di_csv",
                }
            )
    return out


def shopee_records(limit: int) -> list[dict]:
    out = []
    for path in sorted(CRAWLER_RUNS.glob("*/*reviews.jsonl")):
        for line in path.read_text(encoding="utf-8").splitlines():
            r = json.loads(line)
            if r.get("category_id") not in SUPPORTED or not (r.get("comment") or "").strip():
                continue
            out.append(
                {
                    "layer": "silver_clean",
                    "review_key": r["review_key"],
                    "event_id": None,
                    "product_key": f"shopee:{r['shop_id']}:{r['item_id']}",
                    "parent_asin": None,
                    "brand_normalized": "Anker",
                    "category_id": r["category_id"],
                    "raw_product_category": r.get("shop_category_name"),
                    "rating": r["rating"],
                    "has_text": True,
                    "review_title_clean": None,
                    "review_text_clean": r["comment"],
                    "review_created_at": r.get("review_created_at"),
                    "fetched_at": r.get("collected_at"),
                    "batch_id": f"crawler:{path.parent.name}",
                    "content_hash": r["content_hash"],
                    "source": "shopee_crawler",
                }
            )
    return out[:limit]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--per-category", type=int, default=4)
    parser.add_argument("--min-chars", type=int, default=60)
    parser.add_argument("--max-chars", type=int, default=400)
    parser.add_argument("--shopee-limit", type=int, default=8)
    parser.add_argument("--output", default=str(OUTPUT))
    args = parser.parse_args(argv)
    rows = amazon_records(args.per_category, args.min_chars, args.max_chars) + shopee_records(args.shopee_limit)
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")
    counts: dict[str, int] = {}
    for r in rows:
        counts[f"{r['source']}:{r['category_id']}"] = counts.get(f"{r['source']}:{r['category_id']}", 0) + 1
    print(json.dumps({"output": str(out), "records": len(rows), "by_source_category": counts}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
