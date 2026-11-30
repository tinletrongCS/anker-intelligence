import json
import os
import stat

import pytest

from eval.bench_serving import RecordingBackend
from eval.zero_shot import phase_rows, publish, row_record, run_phase, summarize_phase, to_review_input
from src.core import AbsaCore
from src.llm_client import Completion, LLMTransientError
from src.preprocess import prepare_text
from src.prompt import build_messages
from tests.conftest import TEST_CORE
from tests.sft_helpers import write_preview


def _rows():
    rows = []
    for cat in ("cable", "phone_case", "power_bank", "wired_charger", "wireless_charger"):
        for i in range(6):
            rows.append(("train", f"tr_{cat}_{i}", cat, f"The {cat} number {i} charges fast but runs hot."))
        rows.append(("val", f"va_{cat}", cat, "Works fine."))
        rows.append(("test", f"te_{cat}", cat, "Broke after a week."))
    return rows


@pytest.fixture
def preview(tmp_path):
    from eval.sft_dataset import read_preview

    write_preview(tmp_path, _rows())
    return read_preview(tmp_path / "candidate_preview.csv")


class FakeBackend:
    def __init__(self, contents):
        self.contents = list(contents)
        self.messages = []

    def complete(self, messages, response_format, max_tokens):
        self.messages.append(messages)
        item = self.contents.pop(0)
        if isinstance(item, Exception):
            raise item
        return Completion(item, "stop", "qwen3.5-2b", 100, 20, 0.1, 1)


def test_smoke_uses_only_train_rows_four_per_category(preview):
    rows = phase_rows(preview, "smoke", 42)
    assert len(rows) == 20 and {r["split"] for r in rows} == {"train"}
    assert phase_rows(preview, "smoke", 42) == rows  # deterministic
    assert {r["split"] for r in phase_rows(preview, "test", 42)} == {"test"}


def test_review_input_has_no_rating_or_title_and_local_hash(preview):
    ri = to_review_input(preview[0])
    dumped = ri.model_dump()
    assert ri.content_hash.startswith("sha256:")
    assert not {"rating", "title", "review_title_clean"} & set(dumped)
    assert ri.text == preview[0]["review_text_clean"]


def test_prompt_parity_with_canonical_build_messages(preview, taxonomy):
    backend = FakeBackend(['{"predictions": []}'])
    core = AbsaCore(taxonomy, RecordingBackend(backend), TEST_CORE)
    core.analyze(to_review_input(preview[0]))
    expected = build_messages(prepare_text(preview[0]["review_text_clean"], 1500), preview[0]["category_id"], taxonomy)
    assert backend.messages[0] == expected


def test_run_phase_statuses_empty_vs_failure(tmp_path, preview, taxonomy):
    rows = [r for r in preview if r["category_id"] == "cable" and r["split"] == "train"][:3]
    ok = '{"predictions": [{"aspect_id": "charging_speed", "sentiment": "positive", "evidence_text": "charges fast"}]}'
    backend = FakeBackend([ok, '{"predictions": []}', LLMTransientError("down")])
    rec = RecordingBackend(backend)
    records, completed = run_phase(AbsaCore(taxonomy, rec, TEST_CORE), rec, rows, "smoke", tmp_path / "p.jsonl")
    assert completed
    assert [r["status"] for r in records] == ["ok", "ok", "runtime_error"]
    assert records[0]["predictions"][0]["evidence_grounded"] is True
    assert records[1]["is_empty"] is True and records[1]["predictions"] == []
    assert records[2]["is_empty"] is False and records[2]["predictions"] is None  # failure is not []
    s = summarize_phase(records, 1.0)
    assert s["status"] == {"ok": 2, "runtime_error": 1} and s["ok_empty"] == 1


def test_run_phase_stops_when_server_is_down(tmp_path, preview, taxonomy):
    rows = [r for r in preview if r["split"] == "train"][:10]
    backend = FakeBackend([LLMTransientError("down")] * 10)
    rec = RecordingBackend(backend)
    records, completed = run_phase(AbsaCore(taxonomy, rec, TEST_CORE), rec, rows, "val", tmp_path / "p.jsonl")
    assert not completed and len(records) == 5


def test_publish_freezes_test_output(tmp_path):
    src = tmp_path / "test.jsonl"
    src.write_text('{"a": 1}\n')
    dest = tmp_path / "zero_shot_test_frozen.jsonl"
    digest = publish(src, dest, freeze=True)
    assert len(digest) == 64
    assert not os.access(dest, os.W_OK) or not (dest.stat().st_mode & stat.S_IWUSR)
    with pytest.raises(FileExistsError):
        publish(src, dest, freeze=True)


def test_row_record_keeps_raw_response(preview):
    c = Completion('{"predictions": []}', "stop", "m", 1, 2, 0.5, 1)

    class R:
        status = type("S", (), {"value": "ok"})()
        predictions = ()
        error_message = None

    rec = row_record(preview[0], "val", [c], 0.5, result=R())
    assert rec["calls"][0]["raw_content"] == '{"predictions": []}'
    assert json.dumps(rec)


def test_merge_patch_replaces_only_patched_rows(tmp_path):
    from eval.zero_shot import merge_patch

    base = tmp_path / "zero_shot_test_frozen.jsonl"
    base.write_text("".join(json.dumps({"review_key": k, "v": "old"}) + "\n" for k in ("a", "b", "c")))
    merged = merge_patch(base, [{"review_key": "b", "v": "new"}, {"review_key": "d", "v": "new"}], {"a", "b", "d"})
    assert [(r["review_key"], r["v"]) for r in merged] == [("a", "old"), ("b", "new"), ("d", "new")]
    with pytest.raises(ValueError, match="covers"):
        merge_patch(base, [], {"a", "b", "d"})


def test_phase_rows_keys_for_eval_split(preview):
    keys = {r["review_key"] for r in preview if r["split"] == "val"}
    one = {sorted(keys)[0]}
    assert [r["review_key"] for r in phase_rows(preview, "val", 42, one)] == sorted(one)
    with pytest.raises(ValueError, match="no test rows"):
        phase_rows(preview, "test", 42, one)
