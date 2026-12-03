#!/usr/bin/env python3
"""Unit tests for NLP text cleaning + taxonomy v2 handoff helpers."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from common_config import (  # noqa: E402
    V2_CATEGORY_IDS,
    build_absa_request,
    build_silver_clean_record,
    compose_nlp_text,
    compute_content_hash,
    cross_listing_key,
    is_silver_clean_eligible,
    normalize_product_brand_and_category,
    sanitize_review_field,
    title_is_duplicate_or_prefix,
)


class TestComposeNlpText(unittest.TestCase):
    def test_drops_amazon_star_titles(self) -> None:
        for title in (
            "Five Stars",
            "one star",
            "THREE STARS",
            "Two Star",
            "5 stars",
            "5 stars!",
            "4 Stars.",
            "*****",
            "★★★★★",
            "⭐⭐⭐⭐⭐",
        ):
            kept, text, full, empty = compose_nlp_text(title, "Works well")
            self.assertEqual(kept, "", msg=f"title should drop: {title!r}")
            self.assertEqual(text, "Works well")
            self.assertEqual(full, "Works well")
            self.assertFalse(empty)

    def test_drops_duplicate_and_ellipsis_prefix_titles(self) -> None:
        kept, text, full, _ = compose_nlp_text("Hello world", "Hello world")
        self.assertEqual(kept, "")
        self.assertEqual(full, "Hello world")

        kept, text, full, _ = compose_nlp_text("Hello world...", "Hello world and more detail")
        self.assertEqual(kept, "")
        self.assertEqual(full, text)
        self.assertTrue(title_is_duplicate_or_prefix("Hello world…", "Hello world and more"))

    def test_keeps_meaningful_title(self) -> None:
        kept, text, full, _ = compose_nlp_text("Charges fast", "But gets warm after an hour.")
        self.assertEqual(kept, "Charges fast")
        self.assertEqual(full, "Charges fast. But gets warm after an hour.")

    def test_empty_tokens_and_noise(self) -> None:
        self.assertEqual(sanitize_review_field("None"), "")
        self.assertEqual(sanitize_review_field("N/A"), "")
        cleaned = sanitize_review_field(
            "See [[VIDEOID:abc]] and [[ASIN:B00TEST1234 Anker Cable]] "
            "https://example.com mail@test.com (555) 123-4567"
        )
        self.assertNotIn("VIDEOID", cleaned)
        self.assertNotIn("http", cleaned.lower())
        self.assertIn("Anker Cable", cleaned)
        self.assertIn("[email]", cleaned)
        self.assertIn("[phone]", cleaned)


class TestTaxonomyV2(unittest.TestCase):
    def test_rejects_title_matched_third_party_as_anker(self) -> None:
        brand, official, cat, cid = normalize_product_brand_and_category(
            raw_store="Hermitshell",
            title="Case Compatible with Anker PowerCore",
            categories=["Cases, Holsters & Sleeves"],
            matched_brand="Anker",
            raw_product_category="FAST_CHARGER",
        )
        self.assertEqual(brand, "OTHER_THIRD_PARTY")
        self.assertFalse(official)
        self.assertIsNone(cid)
        self.assertEqual(cat, "OUT_OF_SCOPE")

    def test_splits_fast_charger_bucket(self) -> None:
        cases = [
            ("Anker", "Anker MagGo Wireless Charging Pad Qi2", "wireless_charger"),
            ("Anker", "Anker Nano 65W Wall Charger GaN", "wired_charger"),
            ("Anker", "Anker PowerLine USB-C Cable", "cable"),
            ("Anker", "Anker PowerCore 20000 Portable Charger", "power_bank"),
            ("Anker", "Anker Magnetic Case for iPhone 15", "phone_case"),
        ]
        for store, title, expected in cases:
            brand, official, cat, cid = normalize_product_brand_and_category(
                store, title, [], None, "FAST_CHARGER"
            )
            self.assertEqual(brand, "Anker")
            self.assertTrue(official)
            self.assertEqual(cid, expected)
            self.assertEqual(cat, expected)
            self.assertIn(cid, V2_CATEGORY_IDS)

    def test_out_of_scope_audio_and_hub(self) -> None:
        for title in (
            "Soundcore Life P3 Wireless Earbuds",
            "Anker USB-C Hub Multiport Adapter",
            "Travel Case Fits Anker PowerCore",
        ):
            _, _, cat, cid = normalize_product_brand_and_category(
                "Anker", title, [], None, "WIRELESS_AUDIO"
            )
            self.assertIsNone(cid)
            self.assertEqual(cat, "OUT_OF_SCOPE")

    def test_roav_store_counts_as_anker(self) -> None:
        brand, official, _, cid = normalize_product_brand_and_category(
            "ROAV", "ROAV SmartCharge Car Charger", [], None, "FAST_CHARGER"
        )
        self.assertEqual(brand, "Anker")
        self.assertTrue(official)
        self.assertEqual(cid, "wired_charger")


class TestCrossListingDedupe(unittest.TestCase):
    def test_same_normalized_text_same_key(self) -> None:
        a = cross_listing_key("user-1", "Great  cable", "2021-05-01")
        b = cross_listing_key("user-1", "great cable", "2021-05-01")
        self.assertIsNotNone(a)
        self.assertEqual(a, b)

    def test_empty_text_skipped(self) -> None:
        self.assertIsNone(cross_listing_key("user-1", "   ", "2021-05-01"))


class TestSilverHandoff(unittest.TestCase):
    def test_content_hash_matches_readme_rule(self) -> None:
        h1 = compute_content_hash("  Hello cable  ", "")
        h2 = compute_content_hash("", "  Hello cable  ")
        self.assertEqual(h1, h2)
        self.assertEqual(len(h1), 32)
        self.assertEqual(h1, h1.lower())

    def test_absa_request_only_when_has_text(self) -> None:
        base = {
            "review_id": "abc123",
            "event_id": "11111111-1111-1111-1111-111111111111",
            "asin": "B00TEST",
            "parent_asin": "B00PARENT",
            "brand_normalized": "Anker",
            "is_official_store": True,
            "product_category": "wired_charger",
            "category_id": "wired_charger",
            "rating": 2,
            "review_title_clean": "Slow",
            "review_text_clean": "Charges slowly",
            "full_text_for_nlp": "Slow. Charges slowly",
            "is_empty_text": False,
            "review_timestamp_utc": "2020-01-01T00:00:00+00:00",
            "cleaned_timestamp": "2020-01-02T00:00:00+00:00",
            "ingest_timestamp": "2020-01-02T00:00:00+00:00",
            "batch_id": "prod_backfill_1",
            "is_test": False,
        }
        self.assertTrue(is_silver_clean_eligible(base))
        silver = build_silver_clean_record(base)
        req = build_absa_request(silver)
        self.assertIsNotNone(req)
        assert req is not None
        self.assertEqual(req["schema_version"], "absa_request_v1")
        self.assertEqual(req["review_key"], "abc123")
        self.assertEqual(req["category_id"], "wired_charger")
        self.assertEqual(req["content_hash"], silver["content_hash"])

        empty = dict(base)
        empty["review_text_clean"] = ""
        empty["full_text_for_nlp"] = ""
        empty["is_empty_text"] = True
        silver_empty = build_silver_clean_record(empty)
        self.assertIsNone(build_absa_request(silver_empty))

        quoted = dict(base)
        quoted["review_text_clean"] = 'Does "NOT" work with pixel'
        quoted["full_text_for_nlp"] = 'Bad. Does "NOT" work with pixel'
        silver_q = build_silver_clean_record(quoted)
        req_q = build_absa_request(silver_q)
        assert req_q is not None
        self.assertEqual(req_q["text"], 'Bad. Does "NOT" work with pixel')  # request mang text gốc; AI core lo dấu "
        self.assertIn('"NOT"', silver_q["full_text_for_nlp"])  # Silver giữ nguyên text gốc
        self.assertEqual(silver_q["content_hash"], compute_content_hash('Bad. Does "NOT" work with pixel'))

    def test_absa_request_for_title_only_review(self) -> None:
        """Thân review rỗng nhưng còn tiêu đề: has_text=False nhưng vẫn gửi AI (theo full_text_for_nlp)."""
        silver = {"review_key": "t1", "content_hash": "h", "category_id": "cable", "has_text": False,
                  "full_text_for_nlp": 'Great "cable"', "review_text_clean": ""}
        req = build_absa_request(silver)
        assert req is not None
        self.assertEqual(req["text"], 'Great "cable"')
        self.assertIsNone(build_absa_request({**silver, "full_text_for_nlp": "  ", "review_text_clean": ""}))


if __name__ == "__main__":
    unittest.main()
