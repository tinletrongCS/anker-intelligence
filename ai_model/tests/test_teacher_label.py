import json
import re

import pytest

from eval.teacher_label import (
    Context,
    category_block,
    collect,
    create_batches,
    export,
    latest_by_custom_id,
    load_training_labels,
    pilot_keys,
    status,
    validate_response,
)
from src.preprocess import prepare_text
from src.prompt import SYSTEM_PROMPT, build_user_prompt
from tests.sft_helpers import small_config, write_jsonl, write_preview

TEXT = "Charges fast, but the cable frayed after a month. Customer service sent a replacement."


@pytest.fixture
def ctx(tmp_path):
    _, conf = small_config(tmp_path)
    data = tmp_path / "data"
    rows = []
    for cat in ("cable", "phone_case", "power_bank", "wired_charger", "wireless_charger"):
        for i in range(4):
            rows.append(("train", f"tr_{cat}_{i}", cat, f"{TEXT} ({cat} {i})" if i % 2 else f"Nice {cat} {i}, works."))
        rows.append(("val", f"va_{cat}", cat, f"Okay {cat}."))
        rows.append(("test", f"te_{cat}", cat, f"Rating text should never appear {cat}."))
    write_preview(data, rows)
    return Context.load(conf, data)


def pred(aspect, sentiment, evidence):
    return {"aspect_id": aspect, "sentiment": sentiment, "evidence_text": evidence}


def test_validate_accepts_and_rejects_without_repair(taxonomy):
    ok = {
        "custom_id": "x",
        "predictions": [
            pred("charging_speed", "positive", "Charges fast"),
            pred("durability", "negative", "frayed after a month"),
        ],
    }
    assert validate_response(ok, TEXT, "cable", taxonomy)[0] == "accepted_teacher_pseudo"
    assert validate_response({"custom_id": "x", "predictions": []}, TEXT, "cable", taxonomy)[0] == "accepted_empty"
    cases = {
        "schema_error": {
            "custom_id": "x",
            "predictions": [pred("durability", "negative", "frayed") | {"confidence": 0.9}],
        },
        "unknown_aspect": {"custom_id": "x", "predictions": [pred("battery_life", "negative", "frayed")]},
        "aspect_not_applicable": {"custom_id": "x", "predictions": [pred("battery_capacity", "negative", "frayed")]},
        "schema_error ": {"custom_id": "x", "predictions": [pred("durability", "bad", "frayed")]},
        "duplicate_aspect": {
            "custom_id": "x",
            "predictions": [pred("durability", "negative", "frayed"), pred("durability", "negative", "after a month")],
        },
        "evidence_not_exact": {"custom_id": "x", "predictions": [pred("charging_speed", "positive", "charges FAST")]},
        "evidence_not_exact  ": {
            "custom_id": "x",
            "predictions": [pred("charging_speed", "positive", "super quick charging")],
        },
    }
    for expected, obj in cases.items():
        status_, reason, preds = validate_response(obj, TEXT, "cable", taxonomy)
        assert status_ == "rejected" and preds is None, expected
        assert reason.startswith(expected.strip().split(" ")[0]) or expected.strip() in reason, (expected, reason)
    assert validate_response(["not", "a", "dict"], TEXT, "cable", taxonomy)[0] == "rejected"


@pytest.mark.parametrize(
    ("category", "preds", "status_"),
    [
        # boundaries are the teacher's job; validation only enforces category applicability + exact evidence
        ("power_bank", [pred("safety_hazard", "negative", "smoked")], "accepted_teacher_pseudo"),
        ("phone_case", [pred("safety_hazard", "negative", "smoked")], "rejected"),  # not applicable to cases
        ("power_bank", [pred("recharge_time", "negative", "takes 10 hours to recharge")], "accepted_teacher_pseudo"),
        ("cable", [pred("recharge_time", "negative", "takes 10 hours to recharge")], "rejected"),
        ("wired_charger", [pred("customer_support", "positive", "seller replaced it")], "accepted_teacher_pseudo"),
        ("wired_charger", [pred("thermal_behavior", "mixed", "warm but never too hot")], "accepted_teacher_pseudo"),
    ],
)
def test_boundary_aspects_respect_category(taxonomy, category, preds, status_):
    text = "It smoked once. It takes 10 hours to recharge. The seller replaced it. It gets warm but never too hot."
    assert validate_response({"custom_id": "x", "predictions": preds}, text, category, taxonomy)[0] == status_


def test_teacher_prompt_is_the_student_prompt(ctx, taxonomy):
    block = category_block("cable", taxonomy)
    assert build_user_prompt(prepare_text("abc"), "cable", taxonomy).startswith(block)
    created = create_batches(ctx, pilot_keys(ctx), "pilot")
    prompt = (ctx.store.batch_dir / f"{created[0]}.prompt.md").read_text()
    assert SYSTEM_PROMPT in prompt and block in prompt
    req = [json.loads(x) for x in (ctx.store.batch_dir / f"{created[0]}.requests.jsonl").read_text().splitlines()]
    assert all(set(r) == {"custom_id", "text"} for r in req)  # no rating, title, user or split metadata
    assert all(re.fullmatch(r"[a-f0-9]{40}", r["custom_id"]) for r in req)


def test_pilot_is_train_only_and_idempotent(ctx):
    keys = pilot_keys(ctx)
    assert keys and all(ctx.rows[k]["split"] == "train" for k in keys)
    first = create_batches(ctx, keys, "pilot")
    assert first and create_batches(ctx, keys, "pilot") == []


def _respond(ctx, batch_id, make):
    b = ctx.store.registry()["batches"][batch_id]
    lines = [make(cid, key) for cid, key in zip(b["custom_ids"], b["review_keys"], strict=True)]
    (ctx.store.batch_dir / f"{batch_id}.responses.jsonl").write_text(
        "".join(json.dumps(x) + "\n" for x in lines if x is not None)
    )
    return b


def test_collect_out_of_order_missing_duplicates_and_resume(ctx):
    created = create_batches(
        ctx, [k for k, r in ctx.rows.items() if r["split"] == "train" and r["category_id"] == "cable"], "full"
    )
    batch_id = created[0]
    b = ctx.store.registry()["batches"][batch_id]
    cids = b["custom_ids"]
    lines = [{"custom_id": cids[-1], "predictions": []}, {"custom_id": "f" * 40, "predictions": []}]
    lines += [
        {"custom_id": cids[0], "predictions": []},
        {"custom_id": cids[0], "predictions": [pred("x", "positive", "y")]},
    ]
    (ctx.store.batch_dir / f"{batch_id}.responses.jsonl").write_text(
        "".join(json.dumps(x) + "\n" for x in reversed(lines)) + "not json\n"
    )
    summary = collect(ctx)
    latest = latest_by_custom_id(ctx.store.attempts())
    assert latest[cids[-1]]["status"] == "accepted_empty"
    # cids[0]: the reversed file puts the invalid duplicate first -> first one kept, rejected
    assert latest[cids[0]]["status"] == "rejected"
    missing = [c for c in cids if c not in (cids[0], cids[-1])]
    assert all(latest[c]["status"] == "runtime_error" for c in missing)
    anomalies = ctx.store.registry()["batches"][batch_id]["anomalies"]
    assert any("unknown custom_id" in a for a in anomalies) and any("duplicate" in a for a in anomalies)
    assert any("malformed_json" in a for a in anomalies)
    assert summary["batches_collected"] == 1
    # resume: accepted rows are never re-sent, failed ones are retried with attempt 2
    again = create_batches(
        ctx, [k for k, r in ctx.rows.items() if r["split"] == "train" and r["category_id"] == "cable"], "full"
    )
    rb = ctx.store.registry()["batches"][again[0]]
    assert cids[-1] not in rb["custom_ids"] and cids[0] in rb["custom_ids"]
    assert set(rb["attempts"].values()) == {2}
    # the second original batch (1 row) and the retry batch have no responses yet: nothing recorded
    assert collect(ctx)["batches_waiting"] == 2
    assert len(ctx.store.attempts()) == len(cids)


def test_retries_stop_at_max_attempts(ctx):
    keys = [k for k, r in ctx.rows.items() if r["split"] == "val" and r["category_id"] == "cable"]
    for _ in range(ctx.cfg["teacher"]["max_attempts"]):
        (batch_id,) = create_batches(ctx, keys, "full")
        _respond(ctx, batch_id, lambda cid, key: {"custom_id": cid, "predictions": [pred("nope", "positive", "Okay")]})
        collect(ctx)
    assert create_batches(ctx, keys, "full") == []
    assert status(ctx)["by_split"]["val"]["rejected"] == 1


def test_export_separates_splits_and_training_loader_refuses_eval(ctx):
    keys = list(ctx.rows)
    for batch_id in create_batches(ctx, keys, "full"):
        _respond(ctx, batch_id, lambda cid, key: {"custom_id": cid, "predictions": []})
    collect(ctx)
    digests = export(ctx)
    assert digests["train_teacher.jsonl"]["rows"] == 20 and digests["test_teacher_proxy.jsonl"]["rows"] == 5
    labels = load_training_labels(ctx.data_dir)
    assert len(labels) == 20 and {r["split"] for r in labels} == {"train"}
    # a test record smuggled into a train file is refused
    bad = json.loads((ctx.data_dir / "test_teacher_proxy.jsonl").read_text().splitlines()[0])
    write_jsonl(ctx.data_dir / "train_human.jsonl", [bad])
    with pytest.raises(ValueError, match="non-train"):
        load_training_labels(ctx.data_dir)


def test_context_rejects_edited_preview(ctx, tmp_path):
    path = ctx.data_dir / "candidate_preview.csv"
    path.write_text(path.read_text(encoding="utf-8-sig").replace("Okay cable.", "Okay cable!"), encoding="utf-8-sig")
    with pytest.raises(ValueError, match="model_text_sha256 mismatch"):
        Context.load(tmp_path / "sft.yaml", ctx.data_dir)


def test_custom_id_is_stable_and_config_bound(ctx):
    key = next(iter(ctx.rows))
    assert ctx.cid(key) == ctx.cid(key)
    assert len(ctx.cid(key)) == 40


def test_rebuild_cancel_and_skip_rows_no_longer_selected(ctx, tmp_path):
    from eval.teacher_label import cancel_unstarted

    keys = [k for k, r in ctx.rows.items() if r["category_id"] == "cable"]
    created = create_batches(ctx, keys, "full")
    answered, unstarted = created[0], created[1:]
    _respond(ctx, answered, lambda cid, key: {"custom_id": cid, "predictions": []})
    assert set(cancel_unstarted(ctx)) == set(unstarted)  # answered batch is left for collect
    # simulate a rebuild that drops one answered review
    b = ctx.store.registry()["batches"][answered]
    dropped = b["review_keys"][0]
    rows = [(r["split"], k, r["category_id"], r["review_text_clean"]) for k, r in ctx.rows.items() if k != dropped]
    write_preview(ctx.data_dir, rows)
    ctx2 = Context.load(tmp_path / "sft.yaml", ctx.data_dir)
    summary = collect(ctx2)
    assert summary["skipped_not_in_dataset"] == 1
    assert dropped not in {a["review_key"] for a in ctx2.store.attempts()}
    # cancelled reviews are pending again and get re-batched
    assert create_batches(ctx2, [k for k in ctx2.rows if ctx2.rows[k]["category_id"] == "cable"], "full")


def test_category_change_makes_old_label_stale(ctx, tmp_path):
    key = next(k for k, r in ctx.rows.items() if r["split"] == "train" and r["category_id"] == "cable")
    (batch_id,) = [b for b in create_batches(ctx, [key], "full")]
    _respond(ctx, batch_id, lambda cid, k: {"custom_id": cid, "predictions": []})
    collect(ctx)
    assert create_batches(ctx, [key], "full") == []  # accepted: not re-sent
    rows = [
        (r["split"], k, "power_bank" if k == key else r["category_id"], r["review_text_clean"])
        for k, r in ctx.rows.items()
    ]
    write_preview(ctx.data_dir, rows)
    ctx2 = Context.load(tmp_path / "sft.yaml", ctx.data_dir)
    (again,) = create_batches(ctx2, [key], "full")
    b = ctx2.store.registry()["batches"][again]
    assert b["category_id"] == "power_bank" and set(b["attempts"].values()) == {1}
