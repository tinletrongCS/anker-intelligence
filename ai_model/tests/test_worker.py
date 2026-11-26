"""Worker: request -> result | DLQ; publish trước rồi mới commit; lỗi tạm thời không publish, không commit."""

import json
from dataclasses import replace
from datetime import UTC, datetime

import pytest

from src.core import AbsaCore
from src.llm_client import Completion, LLMRequestError, LLMTransientError
from src.worker import DLQ_SCHEMA_VERSION, Message, handle_message, run_worker
from tests.conftest import TEST_CORE, model_json

NOW = datetime(2026, 11, 26, 3, 0, tzinfo=UTC)


class ScriptedBackend:
    def __init__(self, *outputs):
        self.outputs = list(outputs)
        self.calls = 0

    def complete(self, messages, response_format, max_tokens):
        self.calls += 1
        item = self.outputs.pop(0)
        if isinstance(item, Exception):
            raise item
        return Completion(item, "stop", "qwen3.5-2b", 300, 20, 0.4, 1)


class ListTransport:
    def __init__(self, messages, fail_publish=False):
        self.messages = list(messages)
        self.published: list = []
        self.committed: list = []
        self.fail_publish = fail_publish

    def poll(self):
        return self.messages.pop(0) if self.messages else None

    def publish(self, outcome):
        if self.fail_publish:
            raise OSError("broker down")
        self.published.append(outcome)

    def commit(self, message):
        self.committed.append(message.ref)


def msg(payload, key="__from_payload__", ref=0) -> Message:
    value = payload if isinstance(payload, bytes) else json.dumps(payload, ensure_ascii=False).encode()
    if key == "__from_payload__":
        key = payload.get("review_key") if isinstance(payload, dict) else None
    return Message(key=key, value=value, ref=ref)


def core(taxonomy, backend) -> AbsaCore:
    return AbsaCore(taxonomy, backend, TEST_CORE, clock=lambda: NOW)


def test_valid_request_publishes_result_then_commits(taxonomy, request_payload):
    backend = ScriptedBackend(model_json(("charging_speed", "positive", "Sạc nhanh")))
    transport = ListTransport([msg(request_payload, ref=7)])
    stats = run_worker(core(taxonomy, backend), transport)
    assert (stats.published_results, stats.published_dlq, stats.committed) == (1, 0, 1)
    assert transport.committed == [7]
    result = json.loads(transport.published[0].value)
    assert result["schema_version"] == "absa_result_v1" and result["status"] == "ok"
    assert (result["review_key"], result["content_hash"]) == (
        request_payload["review_key"],
        request_payload["content_hash"],
    )
    assert result["prediction_set_id"] == TEST_CORE.prediction_set_id
    assert "text" not in result  # kết quả không lặp lại review gốc


@pytest.mark.parametrize(
    ("mutate", "code"),
    [
        (lambda p: b"{not json", "invalid_json"),
        (lambda p: {**p, "category_id": "earphones"}, "invalid_request"),  # category ngoài taxonomy_v2
        (lambda p: {**p, "category_id": "wall_car_charger"}, "invalid_request"),
        (lambda p: {**p, "rating": 5}, "invalid_request"),  # rating không được vào AI
        (lambda p: {**p, "text": "   "}, "invalid_request"),
        (lambda p: {**p, "schema_version": "absa_request_v2"}, "invalid_request"),
        (lambda p: {**p, "prediction_set_id": "other_set"}, "prediction_set_mismatch"),
    ],
)
def test_bad_request_goes_to_dlq_not_to_results(taxonomy, request_payload, mutate, code):
    backend = ScriptedBackend()
    payload = mutate(dict(request_payload))
    outcome = handle_message(core(taxonomy, backend), msg(payload, key="source:shop:rv_123"), clock=lambda: NOW)
    assert outcome.kind == "dlq" and outcome.status == code
    record = json.loads(outcome.value)
    assert record["schema_version"] == DLQ_SCHEMA_VERSION and record["error_code"] == code
    assert record["error_message"] and record["original_value"]
    assert backend.calls == 0  # không gọi model


def test_message_key_must_match_review_key(taxonomy, request_payload):
    outcome = handle_message(core(taxonomy, ScriptedBackend()), msg(request_payload, key="other:key"))
    assert (outcome.kind, outcome.status) == ("dlq", "key_mismatch")


def test_model_failures_are_results_with_error_never_empty_success(taxonomy, request_payload):
    backend = ScriptedBackend("not json at all", LLMRequestError(400, "context too long"))
    transport = ListTransport([msg(request_payload, ref=1), msg(request_payload, ref=2)])
    run_worker(core(taxonomy, backend), transport)
    statuses = [json.loads(o.value) for o in transport.published]
    assert [s["status"] for s in statuses] == ["invalid_output", "model_error"]
    assert all(s["predictions"] == [] and s["error_message"] for s in statuses)
    assert transport.committed == [1, 2]


def test_transient_error_stops_without_publish_or_commit(taxonomy, request_payload):
    backend = ScriptedBackend(LLMTransientError("HTTP 503"))
    second = msg(request_payload, ref=2)
    transport = ListTransport([msg(request_payload, ref=1), second])
    stats = run_worker(core(taxonomy, backend), transport)
    assert stats.stopped_on_transient and "503" in stats.stopped_on_transient
    assert transport.published == [] and transport.committed == []
    assert transport.messages == [second]  # message sau chưa bị đọc


def test_publish_failure_is_not_committed(taxonomy, request_payload):
    backend = ScriptedBackend(model_json())
    transport = ListTransport([msg(request_payload)], fail_publish=True)
    with pytest.raises(OSError):
        run_worker(core(taxonomy, backend), transport)
    assert transport.committed == []


def test_max_messages_bounds_the_loop(taxonomy, request_payload):
    backend = ScriptedBackend(model_json(), model_json())
    transport = ListTransport([msg(request_payload, ref=i) for i in range(3)])
    stats = run_worker(core(taxonomy, backend), transport, max_messages=2)
    assert stats.consumed == 2 and transport.committed == [0, 1]


def test_valid_empty_prediction_is_ok(taxonomy, request_payload):
    core_ = AbsaCore(taxonomy, ScriptedBackend(model_json()), replace(TEST_CORE), clock=lambda: NOW)
    outcome = handle_message(core_, msg(request_payload))
    result = json.loads(outcome.value)
    assert (outcome.kind, result["status"], result["predictions"], result["error_message"]) == (
        "result",
        "ok",
        [],
        None,
    )
