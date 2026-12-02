#!/usr/bin/env python3
"""Sinh file raw mẫu cho smoke test Spark Job 1 (data/spark_smoke/raw.jsonl)."""

from __future__ import annotations

import csv
import json
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    rows = list(csv.DictReader((ROOT / "output_csv" / "dim_products.csv").open(encoding="utf-8-sig")))
    anker = [r for r in rows if r["brand_normalized"] == "Anker" and r.get("category_id")][0]

    def ev(**over):
        e = {
            "event_id": str(uuid.uuid4()),
            "ingest_timestamp": "2026-12-02T00:00:00+00:00",
            "batch_id": "prod_backfill_smoke",
            "is_test": False,
            "rating": 1.0,
            "title": "5 stars!",
            "text": "Got hot <br/> https://x.com a@b.com",
            "images": [],
            "asin": "B00SMOKE01",
            "parent_asin": anker["parent_asin"],
            "user_id": "smoke-user",
            "timestamp": 1_700_000_000_000,
            "helpful_vote": 1,
            "verified_purchase": True,
        }
        e.update(over)
        return e

    lines = [
        json.dumps(ev()),
        json.dumps(ev(helpful_vote=5)),  # dup review_id, helpful cao hơn -> thắng
        json.dumps(ev(rating=9.0, user_id="bad")),
        '{"broken": ',
        json.dumps(ev(parent_asin="B000ORPHAN", user_id="orphan")),
    ]
    out = ROOT / "data" / "spark_smoke" / "raw.jsonl"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("\n".join(lines), encoding="utf-8")
    print(f"parent={anker['parent_asin']} category={anker['category_id']} wrote={out} lines={len(lines)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
