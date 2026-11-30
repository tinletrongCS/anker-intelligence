import csv
import json
import os

import pytest

from eval.review_queue import QUEUE_COLUMNS, export, import_reviews, uncertainty
from eval.teacher_label import Context, load_training_labels
from tests.sft_helpers import small_config, write_jsonl, write_preview

CATS = ("cable", "phone_case", "power_bank", "wired_charger", "wireless_charger")


def _teacher(key, split, cat, preds, status="accepted_teacher_pseudo"):
    return {
        "review_key": key,
        "split": split,
        "category_id": cat,
        "label_status": status if preds or status != "accepted_teacher_pseudo" else "accepted_empty",
        "predictions": preds,
        "reject_reason": None,
        "label_source": "teacher_pseudo",
    }


@pytest.fixture
def ctx(tmp_path):
    _, conf = small_config(tmp_path)
    data = tmp_path / "data"
    rows = []
    for cat in CATS:
        rows.append(
            ("train", f"tr_{cat}_a", cat, 'It doesn\'t charge fast, "really" — sạc chậm.\nSecond line, it smoked.')
        )
        rows.append(("train", f"tr_{cat}_b", cat, "Great product."))
        rows.append(("test", f"te_{cat}", cat, "Works fine, price is good."))
    write_preview(data, rows)
    manifest = {"test_audit": {"ids": ["te_cable", "te_power_bank"]}}
    (data / "split_manifest.json").write_text(json.dumps(manifest))
    write_jsonl(
        data / "train_teacher.jsonl",
        [
            _teacher(
                f"tr_{c}_a",
                "train",
                c,
                [{"aspect_id": "price_value", "sentiment": "mixed", "evidence_text": "really"}]
                if c != "phone_case"
                else [],
            )
            for c in CATS
        ]
        + [_teacher(f"tr_{c}_b", "train", c, []) for c in CATS],
    )
    write_jsonl(
        data / "test_teacher_proxy.jsonl",
        [
            _teacher(
                f"te_{c}",
                "test",
                c,
                [{"aspect_id": "price_value", "sentiment": "positive", "evidence_text": "price is good"}],
            )
            for c in CATS
        ],
    )
    write_jsonl(
        data / "zero_shot_test_frozen.jsonl",
        [{"review_key": f"te_{c}", "status": "ok", "predictions": []} for c in CATS],
    )
    return Context.load(conf, data)


def _label(aspect, sentiment, evidence):
    return json.dumps({"predictions": [{"aspect_id": aspect, "sentiment": sentiment, "evidence_text": evidence}]})


def _read(path):
    with path.open(encoding="utf-8-sig", newline="") as fh:
        return list(csv.DictReader(fh))


def _write(path, rows):
    with path.open("w", encoding="utf-8-sig", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=QUEUE_COLUMNS, quoting=csv.QUOTE_ALL)
        w.writeheader()
        w.writerows(rows)


def test_export_caps_rows_and_round_trips_utf8(ctx):
    result = export(ctx)
    rows = _read(ctx.data_dir / "review_queue.csv")
    assert list(rows[0]) == QUEUE_COLUMNS
    assert result["counts"] == {"test_audit": 2, "train_uncertain": 2}
    assert len(rows) <= ctx.cfg["review_queue"]["max_rows"]
    assert [r["review_key"] for r in rows[:2]] == ["te_cable", "te_power_bank"]
    by_key = {r["review_key"]: r for r in rows}
    for key, r in by_key.items():
        assert r["review_text_clean"] == ctx.rows[key]["review_text_clean"]  # newlines, quotes, unicode intact
    assert all(not r["review_decision"] and not r["reviewer_predictions_json"] for r in rows)
    assert "rating" not in " ".join(QUEUE_COLUMNS)
    assert (ctx.data_dir / "REVIEW_GUIDE.md").read_text().count("###") == 5


def test_uncertainty_signals():
    from collections import Counter

    teacher = {
        "label_status": "accepted_teacher_pseudo",
        "predictions": [
            {"aspect_id": "safety_hazard", "sentiment": "mixed", "evidence_text": "x"},
            {"aspect_id": "durability", "sentiment": "negative", "evidence_text": "y"},
            {"aspect_id": "price_value", "sentiment": "positive", "evidence_text": "z"},
        ],
    }
    e0 = {"status": "ok", "predictions": []}
    score, reasons = uncertainty(
        teacher, e0, "It did not work and smoked", Counter({"durability": 100, "price_value": 100}), 30
    )
    joined = ";".join(reasons)
    for signal in (
        "aspect_disagreement",
        "empty_vs_nonempty",
        "rare_aspect(safety_hazard)",
        "mixed_sentiment",
        "multi_aspect(3)",
        "safety",
        "negation",
    ):
        assert signal in joined
    assert score > 10


def test_import_accept_and_correct_isolates_test_labels(ctx):
    export(ctx)
    path = ctx.data_dir / "review_queue.csv"
    rows = _read(path)
    for r in rows:
        if r["review_key"] == "te_cable":
            r["review_decision"] = "accept"
        elif r["review_key"] == "te_power_bank":
            r["review_decision"] = "correct"
            r["reviewer_predictions_json"] = json.dumps(
                {
                    "predictions": [
                        {"aspect_id": "price_value", "sentiment": "positive", "evidence_text": "price is good"},
                        {"aspect_id": "durability", "sentiment": "positive", "evidence_text": "Works fine"},
                    ]
                }
            )
        elif r["split"] == "train":
            r["review_decision"] = "correct"
            r["reviewer_predictions_json"] = '{"predictions": []}'
    _write(path, rows)
    result = import_reviews(ctx, path)
    assert result["status"] == "IMPORTED", result
    locked = ctx.data_dir / "human_test_locked.jsonl"
    assert len(locked.read_text().splitlines()) == 2 and not os.access(locked, os.W_OK)
    labels = load_training_labels(ctx.data_dir)
    assert all(r["split"] == "train" for r in labels)
    assert not any(r["review_key"].startswith("te_") for r in labels)
    human = [r for r in labels if r["label_source"] == "human_reviewed"]
    assert len(human) == 2 and all(r["teacher_label"] for r in human)  # teacher label preserved
    assert import_reviews(ctx, path)["written"]["human_test_locked.jsonl"]["changed"] is False  # idempotent


@pytest.mark.parametrize(
    ("edit", "message"),
    [
        (
            lambda rows: rows[0].update(
                review_decision="correct",
                reviewer_predictions_json=_label("price_value", "positive", "cheap"),
            ),
            "evidence",
        ),
        (
            lambda rows: rows[0].update(
                review_decision="correct",
                reviewer_predictions_json=_label("battery_capacity", "positive", "Works fine"),
            ),
            "aspect_not_applicable",
        ),
        (
            lambda rows: rows[0].update(
                review_decision="correct",
                reviewer_predictions_json=_label("price_value", "great", "price is good"),
            ),
            "schema_error",
        ),
        (lambda rows: rows[0].update(review_decision="correct", reviewer_predictions_json="not json"), "invalid"),
        (lambda rows: rows[0].update(review_decision="maybe"), "review_decision"),
        (
            lambda rows: rows[0].update(category_id="cable" if rows[0]["category_id"] != "cable" else "power_bank"),
            "changed",
        ),
        (lambda rows: rows.pop(), "review_key set"),
        (lambda rows: rows[0].update(review_key="zzz"), "review_key set"),
    ],
)
def test_import_rejects_invalid_edits_and_writes_nothing(ctx, edit, message):
    export(ctx)
    path = ctx.data_dir / "review_queue.csv"
    rows = _read(path)
    edit(rows)
    _write(path, rows)
    result = import_reviews(ctx, path)
    assert result["status"] == "REJECTED"
    assert any(message in e for e in result["errors"]), result["errors"]
    assert not (ctx.data_dir / "human_test_locked.jsonl").exists()
    assert not (ctx.data_dir / "train_human.jsonl").exists()


def test_import_refuses_silent_overwrite(ctx):
    export(ctx)
    path = ctx.data_dir / "review_queue.csv"
    rows = _read(path)
    rows[0]["review_decision"] = "accept"
    _write(path, rows)
    assert import_reviews(ctx, path)["status"] == "IMPORTED"
    rows[0]["review_decision"] = "correct"
    rows[0]["reviewer_predictions_json"] = '{"predictions": []}'
    _write(path, rows)
    result = import_reviews(ctx, path)
    assert result["status"] == "REJECTED" and "--replace" in result["errors"][0]
    assert import_reviews(ctx, path, replace=True)["status"] == "IMPORTED"


def test_rereview_subset_merges_into_existing_human_labels(ctx):
    export(ctx)
    path = ctx.data_dir / "review_queue.csv"
    rows = _read(path)
    for r in rows:
        r["review_decision"] = "accept" if r["split"] == "test" else ""
    _write(path, rows)
    assert import_reviews(ctx, path)["status"] == "IMPORTED"
    keys = ["te_cable"]
    result = export(ctx, keys, "review_queue_patch")
    assert result["counts"] == {"test_audit": 1}
    sub = ctx.data_dir / "review_queue_patch.csv"
    srows = _read(sub)
    srows[0].update(review_decision="correct", reviewer_predictions_json='{"predictions": []}')
    _write(sub, srows)
    out = import_reviews(ctx, sub, replace=True, name="review_queue_patch")
    assert out["status"] == "IMPORTED", out
    locked = [json.loads(x) for x in (ctx.data_dir / "human_test_locked.jsonl").read_text().splitlines()]
    assert len(locked) == 2  # te_power_bank kept from the first import, te_cable replaced
    assert next(r for r in locked if r["review_key"] == "te_cable")["predictions"] == []
