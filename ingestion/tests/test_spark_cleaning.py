#!/usr/bin/env python3
"""Unit tests cho logic thuần của Spark Job 1 (không cần Spark/Kafka)."""

from __future__ import annotations

import hashlib
import json
import sys
import unittest
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from spark_cleaning import (  # noqa: E402
    dedupe_cleaned_rows,
    load_products_from_meta_jsonl,
    make_product_meta,
    process_raw_payload,
    silver_and_absa,
)


def _products():
    return {
        "B00PARENT1": make_product_meta(
            parent_asin="B00PARENT1",
            raw_store="Anker",
            title="Anker Nano Wall Charger 65W GaN",
            categories=["Cell Phones & Accessories", "Chargers"],
            raw_product_category="FAST_CHARGER",
        ),
        "B00CASE001": make_product_meta(
            parent_asin="B00CASE001",
            raw_store="Hermitshell",
            title="Travel Case Compatible with Anker PowerCore",
            categories=["Cases"],
            raw_product_category="FAST_CHARGER",
        ),
    }


def _event(**over):
    ev = {
        "event_id": str(uuid.uuid4()),
        "ingest_timestamp": "2026-01-01T00:00:00+00:00",
        "batch_id": "prod_backfill_test",
        "is_test": False,
        "rating": 1.0,
        "title": "Five Stars",
        "text": "Got hot! <br /> See https://x.com mail@test.com [[VIDEOID:abc]]",
        "images": [],
        "asin": "B00CHILD01",
        "parent_asin": "B00PARENT1",
        "user_id": "user-1",
        "timestamp": 1_700_000_000_000,
        "helpful_vote": 2,
        "verified_purchase": True,
    }
    ev.update(over)
    return json.dumps(ev)


class TestSparkCleaning(unittest.TestCase):
    def test_valid_clean_category_and_revision_hash(self):
        cleaned, dlq = process_raw_payload(_event(), _products())
        self.assertIsNone(dlq)
        assert cleaned is not None
        self.assertEqual(cleaned["review_title_clean"], "")  # star title dropped
        self.assertNotIn("http", cleaned["full_text_for_nlp"])
        self.assertIn("[email]", cleaned["full_text_for_nlp"])
        self.assertEqual(cleaned["brand_normalized"], "Anker")
        self.assertEqual(cleaned["category_id"], "wired_charger")
        expected = hashlib.md5(cleaned["full_text_for_nlp"].strip().encode("utf-8")).hexdigest()
        self.assertEqual(cleaned["content_hash"], expected)

        silver, absa_req, reason = silver_and_absa(cleaned)
        self.assertIsNone(reason)
        assert silver is not None and absa_req is not None
        self.assertEqual(silver["content_hash"], cleaned["content_hash"])
        self.assertEqual(absa_req["content_hash"], cleaned["content_hash"])

    def test_invalid_goes_dlq(self):
        for payload, code in [
            ('{"event_id": broken', "ERR_JSON_PARSE"),
            (_event(rating=9.0), "ERR_INVALID_RATING"),
            (_event(timestamp=-1), "ERR_INVALID_TIMESTAMP"),
            (_event(parent_asin="B000ORPHAN"), "ERR_ORPHAN_PARENT_ASIN"),
            (_event(user_id=""), "ERR_MISSING_REQUIRED_FIELD"),
        ]:
            cleaned, dlq = process_raw_payload(payload, _products())
            self.assertIsNone(cleaned, payload)
            assert dlq is not None
            self.assertEqual(dlq["error_code"], code)

    def test_third_party_filtered_not_silver(self):
        cleaned, dlq = process_raw_payload(_event(parent_asin="B00CASE001"), _products())
        self.assertIsNone(dlq)
        assert cleaned is not None
        self.assertEqual(cleaned["brand_normalized"], "OTHER_THIRD_PARTY")
        silver, absa_req, reason = silver_and_absa(cleaned)
        self.assertIsNone(silver)
        self.assertIsNone(absa_req)
        self.assertEqual(reason, "non_anker_or_out_of_scope")

    def test_revision_is_same_review_different_hash(self):
        a, _ = process_raw_payload(_event(text="Version one text"), _products())
        b, _ = process_raw_payload(_event(text="Version two changed"), _products())
        assert a is not None and b is not None
        self.assertEqual(a["review_id"], b["review_id"])
        self.assertNotEqual(a["content_hash"], b["content_hash"])

    def test_dedupe_review_and_cross_listing(self):
        a, _ = process_raw_payload(_event(), _products())
        dup, _ = process_raw_payload(_event(helpful_vote=9), _products())
        cross, _ = process_raw_payload(
            _event(asin="B00CHILD02", parent_asin="B00CASE001"), _products()
        )
        assert a is not None and dup is not None
        kept, d_id, d_cross = dedupe_cleaned_rows([a, dup])
        self.assertEqual(len(kept), 1)
        self.assertEqual(d_id, 1)
        self.assertEqual(kept[0]["helpful_vote"], 9)
        _ = cross

    def test_load_meta_jsonl_maps_taxonomy(self):
        import tempfile

        rows = [
            {
                "parent_asin": "B00WIRELES",
                "store": "Anker",
                "title": "Anker MagGo Wireless Charging Pad Qi2",
                "categories": ["Chargers"],
                "product_category": "FAST_CHARGER",
            }
        ]
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "meta.jsonl"
            p.write_text("\n".join(json.dumps(r) for r in rows), encoding="utf-8")
            products = load_products_from_meta_jsonl(p)
        self.assertEqual(products["B00WIRELES"]["category_id"], "wireless_charger")


if __name__ == "__main__":
    unittest.main()
