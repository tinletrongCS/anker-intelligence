import json
import random
from pathlib import Path

import pytest

from eval.sft_category_map import map_category
from eval.sft_dataset import (
    AI_ROOT,
    PREVIEW_COLUMNS,
    FeasibilityError,
    NearDupIndex,
    _train_quotas,
    ascii_letter_ratio,
    build,
    jaccard,
    membership_sha256_keys,
    normalize_for_dedup,
    parse_bool,
    read_preview,
    sha256_text,
    shingles,
)
from src.preprocess import prepare_text
from tests.sft_helpers import small_config

REAL_DIR = AI_ROOT / "data" / "absa_sft_v1"


@pytest.mark.parametrize(
    ("raw", "title", "expected"),
    [
        ("POWER_BANK", "Anker PowerCore 10000", ("power_bank", None)),
        ("FAST_CHARGER", "Anker 313 Wireless Charger Pad", ("wireless_charger", None)),
        ("FAST_CHARGER", "Anker Nano 20W USB C wall charger", ("wired_charger", None)),
        ("CHARGING_CABLE", "Anker Powerline USB C cable", ("cable", None)),
        ("ACCESSORY_CASE", "Anker slim case for iPhone 15", ("phone_case", None)),
        ("ACCESSORY_CASE", "Anker travel case for earbuds", (None, "out_of_scope_category")),
        ("ACCESSORY_CASE", "Anker protective sleeve", (None, "unverified_accessory_case")),
        ("WIRELESS_AUDIO", "Soundcore Life", (None, "out_of_scope_category")),
        ("USB_HUB_DOCK", "Anker 7-in-1 USB hub", (None, "out_of_scope_category")),
        ("POWER_BANK", "Anker power bank with USB hub", (None, "out_of_scope_category")),
    ],
)
def test_category_map_follows_de_semantics(raw, title, expected):
    assert map_category("B0", raw, title, "[]") == expected


def test_pure_helpers():
    assert parse_bool("t") and parse_bool("True") and not parse_bool("f") and not parse_bool("")
    with pytest.raises(ValueError):
        parse_bool("maybe")
    assert ascii_letter_ratio("Charges fast") == 1.0
    assert ascii_letter_ratio("Sạc rất nhanh") < 0.9
    assert normalize_for_dedup("Works  GREAT!!") == normalize_for_dedup("works great")


def test_near_dup_index_matches_brute_force():
    rng = random.Random(0)
    vocab = [f"t{i}" for i in range(40)]
    sets = [frozenset(rng.sample(vocab, rng.randint(1, 8))) for _ in range(300)]
    index = NearDupIndex(0.7)
    for i, s in enumerate(sets[:150]):
        index.add(str(i), s)
    for q in sets[150:]:
        brute = any(jaccard(q, s) >= 0.7 for s in sets[:150])
        assert (index.match(q) is not None) == brute


def test_shingles_long_vs_short():
    long = normalize_for_dedup("the cable charges my phone very fast every single day")
    assert all(isinstance(s, tuple) and len(s) == 3 for s in shingles(long, 8))
    assert shingles("great cable", 8) == frozenset({"great", "cable"})


def test_train_quotas_give_short_category_all_it_has():
    q = _train_quotas({"a": 10, "b": 100, "c": 100}, 90)
    assert q == {"a": 10, "b": 40, "c": 40}
    with pytest.raises(FeasibilityError):
        _train_quotas({"a": 1, "b": 1}, 10)


def test_build_synthetic_split_is_exact_deterministic_and_leak_free(tmp_path):
    cfg, _ = small_config(tmp_path)
    m1 = build(cfg, "x", write=True)
    m2 = build(cfg, "x", write=False)
    assert m1["membership_sha256"] == m2["membership_sha256"]
    assert m1["split_sizes"] == {"train": 20, "val": 10, "test": 10}
    assert m1["leak_audit"]["passed"] and m1["leak_audit"]["family_key_overlap"] == 0
    assert set(m1["families_by_split"]["train"]).isdisjoint(m1["families_by_split"]["test"])
    for reason in (
        "out_of_scope_category",
        "brand_not_in_scope",
        "empty_text",
        "too_short",
        "non_english_script",
        "duplicate_text",
    ):
        assert m1["funnel"][reason] >= 1, reason
    assert m1["test_audit"]["count"] == 5

    out = Path(cfg["dataset"]["output_dir"])
    rows = read_preview(out / "candidate_preview.csv")
    assert list(rows[0]) == PREVIEW_COLUMNS
    assert all(r["source"] == "amazon_historical" for r in rows)
    for r in rows:
        assert r["model_text_sha256"] == sha256_text(prepare_text(r["review_text_clean"], 1500).text)
        assert "Five Stars" not in r["review_text_clean"]  # synthetic title never enters model text
    assert not {"rating", "review_title_clean", "full_text_for_nlp", "user_id"} & set(rows[0])
    exclusions = [json.loads(x) for x in (out / "exclusions.jsonl").read_text().splitlines()]
    dup = next(e for e in exclusions if e["reason"] == "duplicate_text")
    assert dup["dup_of"]


def test_build_refuses_to_overwrite_different_membership(tmp_path):
    cfg, _ = small_config(tmp_path)
    build(cfg, "x", write=True)
    cfg["dataset"]["seed"] = 7
    with pytest.raises(FeasibilityError, match="refusing to overwrite"):
        build(cfg, "x", write=True)


def test_build_reports_infeasible_quota(tmp_path):
    cfg, _ = small_config(tmp_path)
    cfg["split"]["test_per_category"] = 50
    with pytest.raises(FeasibilityError):
        build(cfg, "x", write=False)


def test_missing_source_column_is_rejected(tmp_path):
    cfg, _ = small_config(tmp_path)
    src = Path(cfg["dataset"]["source_reviews"])
    src.write_text("review_id,parent_asin\nr1,B0\n", encoding="utf-8")
    with pytest.raises(ValueError, match="missing columns"):
        build(cfg, "x", write=False)


@pytest.mark.skipif(not (REAL_DIR / "split_manifest.json").exists(), reason="real dataset not built")
def test_real_dataset_invariants():
    manifest = json.loads((REAL_DIR / "split_manifest.json").read_text(encoding="utf-8"))
    rows = read_preview(REAL_DIR / "candidate_preview.csv")
    by = {s: [r for r in rows if r["split"] == s] for s in ("train", "val", "test")}
    assert {s: len(v) for s, v in by.items()} == {"train": 4000, "val": 500, "test": 500}
    assert len({r["review_key"] for r in rows}) == 5000
    for s, v in by.items():
        assert membership_sha256_keys(r["review_key"] for r in v) == manifest["membership_sha256"][s]
    asins = {s: {r["parent_asin"] for r in v} for s, v in by.items()}
    assert (
        asins["train"].isdisjoint(asins["val"])
        and asins["train"].isdisjoint(asins["test"])
        and asins["val"].isdisjoint(asins["test"])
    )
    assert manifest["leak_audit"]["passed"]
    test_keys = {r["review_key"] for r in by["test"]}
    assert len(manifest["test_audit"]["ids"]) == 60 and set(manifest["test_audit"]["ids"]) <= test_keys


@pytest.mark.parametrize(
    "text",
    [
        "Has worked fine, no complaints.",
        "Flat out answer, yes",
        "Quit working 2 months later",
        "Heavy duty cord, more durable",
        "Doesn't always stay connected.",
        "The battery will die if you leave it on the charger, so unplug it.",
        "Pros and con: great price, but the case is bulky.",
    ],
)
def test_language_filter_keeps_short_english(text):
    from eval.sft_dataset import is_non_english

    assert not is_non_english(text, 2)


@pytest.mark.parametrize(
    "text",
    [
        "Excelente adaptador , se nota solo en verlo la calidad que tiene",
        "tengo un iphone 7 y este cargador es impresionante! Anker muy buena marca y buenos productos",
        "Hace su trabajo muy bien",
        "Muy práctico Buena compra",
        "Carga rápida y segura",
        "Produit très bien, je recommande pour le prix",
        "Sac rat nhanh, san pham tot",
    ],
)
def test_language_filter_rejects_other_latin_languages(text):
    from eval.sft_dataset import is_non_english

    assert is_non_english(text, 2)


@pytest.mark.skipif(not (REAL_DIR / "split_manifest.json").exists(), reason="real dataset not built")
def test_real_dataset_has_no_flagged_foreign_text():
    from eval.sft_dataset import is_non_english

    rows = read_preview(REAL_DIR / "candidate_preview.csv")
    assert not [r["review_key"] for r in rows if is_non_english(r["review_text_clean"], 2)]


def test_category_precedence_override_then_de_then_keyword(tmp_path, monkeypatch):
    import eval.sft_dataset as sd

    p = tmp_path / "ov.csv"
    p.write_text("parent_asin,category_id,de_v2_category_id,reason,source\nB1,wireless_charger,cable,title,\n")
    monkeypatch.setattr(sd, "AI_ROOT", tmp_path)
    ov = sd.load_category_overrides("ov.csv")
    de = {"category_id": "cable", "product_category": "CHARGING_CABLE", "title": "x", "categories_json": "[]"}
    assert sd.product_category("B1", de, ov) == ("wireless_charger", None)
    assert sd.product_category("B2", de, ov) == ("cable", None)
    legacy = {k: v for k, v in de.items() if k != "category_id"}
    assert sd.product_category("B2", legacy, ov) == ("cable", None)
    p.write_text("parent_asin,category_id,de_v2_category_id,reason,source\nB1,charger,cable,t,\n")
    with pytest.raises(ValueError, match="invalid category"):
        sd.load_category_overrides("ov.csv")
