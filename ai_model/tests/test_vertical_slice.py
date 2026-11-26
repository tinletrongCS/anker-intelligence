"""Vertical slice cục bộ trên fixture SYNTHETIC: Silver clean -> request -> worker -> result/DLQ -> Silver-ready.

Model là backend GIẢ có kịch bản (theo text review). Test này chỉ kiểm transport, contract và join;
nó không nói gì về chất lượng ABSA.
"""

import hashlib
import json
import re
from datetime import UTC, datetime

import pytest

from eval.vertical_slice import (
    DEFAULT_INPUT,
    JsonlTransport,
    build_silver,
    read_jsonl,
    request_identity,
    silver_checks,
    to_request,
)
from src.core import AbsaCore
from src.llm_client import Completion
from src.worker import run_worker
from tests.conftest import AI_ROOT, TEST_CORE

NOW = datetime(2026, 11, 26, 3, 0, tzinfo=UTC)
PS = TEST_CORE.prediction_set_id
CASES = json.loads((AI_ROOT / "eval" / "fixtures" / "vertical_slice_cases.json").read_text(encoding="utf-8"))


def _p(aspect, sentiment, evidence):
    return {"aspect_id": aspect, "sentiment": sentiment, "evidence_text": evidence}


SCRIPT = {  # text review -> output của model giả
    "Củ sạc sạc rất nhanh, 30 phút được 60% pin.": [_p("charging_speed", "positive", "sạc rất nhanh")],
    "Dây dài vừa đủ nhưng sạc chậm và đầu cắm hơi lỏng.": [
        _p("cable_length", "positive", "Dây dài vừa đủ"),
        _p("charging_speed", "negative", "sạc chậm"),
    ],
    "Cáp dài 1,8m, mình dùng ở bàn làm việc.": [_p("cable_length", "neutral", "cáp dài 2m")],  # không grounded
    "Sạc nóng.": "not json",  # output hỏng -> invalid_output
    "Cáp dùng ổn.": [_p("durability", "positive", "Cáp dùng ổn")],
    "Cáp dùng ổn, nhưng sau 3 tháng đã bị sờn ở đầu cắm.": [_p("durability", "negative", "bị sờn ở đầu cắm")],
}


class ScriptedByText:
    def __init__(self):
        self.seen: list[str] = []

    def complete(self, messages, response_format, max_tokens):
        text = re.search(r"<review>\n(.*)\n</review>", messages[1]["content"], re.S).group(1)
        self.seen.append(messages[1]["content"])
        out = SCRIPT.get(text, [])
        content = out if isinstance(out, str) else json.dumps({"predictions": out}, ensure_ascii=False)
        return Completion(content, "stop", "FAKE", 0, 0, 0.0, 1)


@pytest.fixture(scope="module")
def silver_clean():
    return read_jsonl(DEFAULT_INPUT)


@pytest.fixture
def slice_run(tmp_path, taxonomy, silver_clean):
    requests = [r for r in (to_request(rec) for rec in silver_clean) if r is not None]
    backend = ScriptedByText()
    transport = JsonlTransport(requests, tmp_path)
    stats = run_worker(AbsaCore(taxonomy, backend, TEST_CORE, clock=lambda: NOW), transport)
    results, dlq = read_jsonl(tmp_path / "results.jsonl"), read_jsonl(tmp_path / "dlq.jsonl")
    reviews, aspects = build_silver(silver_clean, results, dlq, PS)
    return {
        "requests": requests,
        "backend": backend,
        "stats": stats,
        "results": results,
        "dlq": dlq,
        "reviews": {r["review_key"]: r for r in reviews},
        "review_rows": reviews,
        "aspects": aspects,
    }


def _aspects(run, key):
    return [a for a in run["aspects"] if a["review_key"] == key]


def test_fixture_is_labelled_synthetic_and_covers_routes(silver_clean):
    assert "SYNTHETIC" in CASES["_note"]
    assert {r["event_id"] for r in silver_clean} == set(CASES) - {"_note"}
    assert {r["category_id"] for r in silver_clean} >= {"wired_charger", "power_bank", "cable"}
    assert all(set(c) == {"purpose", "route"} for k, c in CASES.items() if k != "_note")  # không có nhãn gold


def test_router_stand_in_drops_rating_and_title(silver_clean):
    requests = [to_request(r) for r in silver_clean]
    by_event = {r["event_id"]: q for r, q in zip(silver_clean, requests, strict=True)}
    assert by_event["synthetic-ev-016"] is None  # không có text
    sent = [q for q in requests if q is not None]
    assert all(
        set(q) <= {"schema_version", "review_key", "content_hash", "category_id", "text", "event_id"} for q in sent
    )
    assert "Four Stars" not in json.dumps(sent)
    english = by_event["synthetic-ev-009"]
    assert english["content_hash"] == "sha256:delta-field-from-upstream-vs009"  # lấy từ upstream nếu có
    first = by_event["synthetic-ev-001"]
    assert first["content_hash"] == "sha256:" + hashlib.sha256(first["text"].encode()).hexdigest()


def test_worker_routes_each_message(slice_run):
    stats = slice_run["stats"]
    assert stats.consumed == stats.committed == 17 and stats.stopped_on_transient is None
    assert (stats.published_results, stats.published_dlq) == (16, 1)
    assert (
        slice_run["dlq"][0]["error_code"] == "invalid_request" and "category_id" in slice_run["dlq"][0]["error_message"]
    )
    assert all("rating" not in prompt and "Four Stars" not in prompt for prompt in slice_run["backend"].seen)


def test_two_aspects_give_one_review_row_and_two_aspect_rows(slice_run):
    row = slice_run["reviews"]["synthetic:vs_003"]
    assert row["status"] == "ok" and row["aspect_count"] == 2
    assert sorted(a["aspect_id"] for a in _aspects(slice_run, "synthetic:vs_003")) == ["cable_length", "charging_speed"]


def test_valid_empty_prediction_gives_review_row_without_aspects(slice_run):
    row = slice_run["reviews"]["synthetic:vs_006"]
    assert (row["status"], row["aspect_count"], row["error_message"]) == ("ok", 0, None)
    assert _aspects(slice_run, "synthetic:vs_006") == []


def test_duplicate_delivery_does_not_inflate(slice_run):
    assert sum(1 for r in slice_run["results"] if r["review_key"] == "synthetic:vs_001") == 2  # at-least-once
    assert sum(1 for r in slice_run["review_rows"] if r["review_key"] == "synthetic:vs_001") == 1
    assert len(_aspects(slice_run, "synthetic:vs_001")) == 1


def test_changed_content_is_new_revision(slice_run, silver_clean):
    edited = next(r for r in silver_clean if r["event_id"] == "synthetic-ev-014-edit")
    row = slice_run["reviews"]["synthetic:vs_014"]
    assert row["content_hash"] == request_identity(edited)[1]
    assert row["original_text"] == edited["review_text_clean"]
    assert [(a["aspect_id"], a["sentiment"]) for a in _aspects(slice_run, "synthetic:vs_014")] == [
        ("durability", "negative")
    ]
    # kết quả của revision cũ vẫn còn trong results nhưng không thuộc view hiện hành
    assert len({r["content_hash"] for r in slice_run["results"] if r["review_key"] == "synthetic:vs_014"}) == 2


def test_failures_and_unknown_category_never_enter_silver_as_success(slice_run):
    reviews = slice_run["reviews"]
    assert reviews["synthetic:vs_007"]["status"] == "invalid_output"
    assert reviews["synthetic:vs_015"]["status"] == "rejected"
    assert reviews["synthetic:vs_016"]["status"] == "not_applicable"
    for key in ("synthetic:vs_007", "synthetic:vs_015", "synthetic:vs_016"):
        assert reviews[key]["aspect_count"] == 0 and _aspects(slice_run, key) == []


def test_evidence_is_slice_of_model_visible_text(slice_run):
    for a in slice_run["aspects"]:
        assert a["evidence_in_original_text"] is a["evidence_grounded"]
    ungrounded = _aspects(slice_run, "synthetic:vs_005")
    assert [(a["evidence_text"], a["evidence_grounded"]) for a in ungrounded] == [("cáp dài 2m", False)]
    assert all(silver_checks(slice_run["review_rows"], slice_run["aspects"]).values())


def test_replay_and_late_error_do_not_change_silver(slice_run, silver_clean):
    late_error = {
        **next(r for r in slice_run["results"] if r["review_key"] == "synthetic:vs_001"),
        "status": "model_error",
        "error_message": "LLMRequestError: x",
        "predictions": [],
        "predicted_at": "2099-01-01T00:00:00Z",
    }
    again = build_silver(
        silver_clean + silver_clean,
        slice_run["results"] + slice_run["results"] + [late_error],
        slice_run["dlq"] * 2,
        PS,
    )
    assert again == (slice_run["review_rows"], slice_run["aspects"])


def test_results_of_other_prediction_set_are_ignored(slice_run, silver_clean):
    reviews, aspects = build_silver(silver_clean, slice_run["results"], slice_run["dlq"], "another_set")
    assert aspects == [] and {r["status"] for r in reviews} <= {"pending", "rejected", "not_applicable"}
