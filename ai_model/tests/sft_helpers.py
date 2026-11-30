"""Synthetic fixtures for the AI-SFT-01 tests (no real review data)."""

from __future__ import annotations

import copy
import csv
import hashlib
import json
from pathlib import Path

import yaml

from eval.sft_dataset import DEFAULT_CONF, PREVIEW_COLUMNS, load_config, write_csv
from src.preprocess import prepare_text

REVIEW_HEADER = [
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
    "is_test",
]
PRODUCT_HEADER = ["parent_asin", "title", "raw_store", "brand_normalized", "product_category", "categories_json"]
CATEGORY_PRODUCTS = {
    "power_bank": ("POWER_BANK", "Anker PowerCore {n} portable charger"),
    "cable": ("CHARGING_CABLE", "Anker Powerline {n} USB C cable"),
    "wired_charger": ("FAST_CHARGER", "Anker {n} wall charger dual port"),
    "wireless_charger": ("FAST_CHARGER", "Anker {n} wireless charging pad"),
    "phone_case": ("ACCESSORY_CASE", "Anker {n} slim case for iPhone"),
}
FAMILIES_PER_CATEGORY = 6
REVIEWS_PER_FAMILY = 4


def word(i: int) -> str:
    return "w" + hashlib.sha256(str(i).encode()).hexdigest()[:6]


def unique_text(seed: int, n_words: int = 12) -> str:
    return "This item " + " ".join(word(seed * 100 + k) for k in range(n_words)) + "."


def write_source(tmp: Path) -> tuple[Path, Path]:
    products, reviews = [], []
    rid = 0
    for c_idx, (raw, title) in enumerate(CATEGORY_PRODUCTS.values()):
        for f in range(FAMILIES_PER_CATEGORY):
            asin = f"B{c_idx}{f:03d}"
            products.append([asin, title.format(n=f"model{c_idx}x{f}"), "Anker", "Anker", raw, "[]"])
            for _ in range(REVIEWS_PER_FAMILY):
                rid += 1
                text = unique_text(rid)
                reviews.append(_review(f"r{rid:05d}", asin, "Anker", raw, text, title="Five Stars"))
    # exclusion cases
    products.append(["BAUDIO", "Anker earbuds", "Anker", "Anker", "WIRELESS_AUDIO", "[]"])
    reviews.append(_review("x_oos", "BAUDIO", "Anker", "WIRELESS_AUDIO", unique_text(9001)))
    reviews.append(_review("x_brand", "B0000", "UGREEN", "POWER_BANK", unique_text(9002)))
    reviews.append(_review("x_empty", "B0000", "Anker", "POWER_BANK", ""))
    reviews.append(_review("x_short", "B0000", "Anker", "POWER_BANK", "Great."))
    reviews.append(
        _review("x_script", "B0000", "Anker", "POWER_BANK", "Sạc rất nhanh và pin rất trâu, rất hài lòng ạ ạ ạ")
    )
    reviews.append(_review("x_dup", "B1001", "Anker", "CHARGING_CABLE", unique_text(1)))  # same text as r00001
    p_path, r_path = tmp / "products.csv", tmp / "reviews.csv"
    with p_path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(PRODUCT_HEADER)
        w.writerows(products)
    with r_path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(REVIEW_HEADER)
        w.writerows(reviews)
    return p_path, r_path


def _review(rid: str, asin: str, brand: str, raw: str, text: str, title: str = "") -> list:
    return [
        rid,
        f"ev-{rid}",
        asin,
        asin,
        f"U{rid}",
        brand,
        "t",
        raw,
        "5",
        "f",
        title,
        text,
        f"{title}. {text}",
        "f" if text else "t",
        str(len(text)),
        "f",
    ]


def small_config(tmp: Path) -> tuple[dict, Path]:
    cfg, _ = load_config(DEFAULT_CONF)
    cfg = copy.deepcopy(cfg)
    p_path, r_path = write_source(tmp)
    cfg["dataset"].update(source_reviews=str(r_path), source_products=str(p_path), output_dir=str(tmp / "out"))
    cfg["split"].update(
        test_per_category=2,
        val_per_category=2,
        train_total=20,
        min_eval_families=2,
        eval_capacity_factor=1.0,
        max_family_share_eval=0.5,
        test_audit_per_category=1,
    )
    cfg["review_queue"].update(
        max_rows=4, test_audit_rows=2, train_uncertain_rows=2, train_uncertain_per_category_max=1, e0_candidate_pool=5
    )
    cfg["teacher"].update(batch_size=3, pilot_per_category=2)
    conf_path = tmp / "sft.yaml"
    conf_path.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    return cfg, conf_path


def write_preview(data_dir: Path, rows: list[tuple[str, str, str, str]]) -> None:
    """rows: (split, review_key, category_id, text)."""
    data_dir.mkdir(parents=True, exist_ok=True)
    out = []
    for split, key, cat, text in rows:
        out.append(
            {
                "split": split,
                "review_key": key,
                "parent_asin": "P" + key,
                "product_key": "amazon:P" + key,
                "category_id": cat,
                "review_text_clean": text,
                "model_text_sha256": hashlib.sha256(prepare_text(text, 1500).text.encode()).hexdigest(),
                "source": "amazon_historical",
            }
        )
    write_csv(data_dir / "candidate_preview.csv", out, PREVIEW_COLUMNS)


def write_jsonl(path: Path, rows: list[dict]) -> None:
    path.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")
