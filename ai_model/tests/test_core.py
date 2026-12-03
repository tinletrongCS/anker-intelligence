"""Core API analyze(ReviewInput) -> AbsaResult với backend giả lập (không GPU, không Kafka, không DB)."""

import ast
import json
from dataclasses import replace
from datetime import UTC, datetime

import httpx
import pytest

from src.contracts import AbsaResult, PredictionStatus, ReviewInput
from src.core import AbsaCore, PredictionSetMismatchError
from src.llm_client import ChatClient, Completion, LLMRequestError, LLMResponseError, LLMTransientError
from tests.conftest import AI_ROOT, TEST_CORE, TEST_LLM, model_json

FIXED_NOW = datetime(2026, 11, 25, 3, 15, 3, tzinfo=UTC)
PS_ID = "qwen35_2b_p1_tx1"
CORE_CONFIG = replace(TEST_CORE, prediction_set_id=PS_ID)


class FakeBackend:
    """Trả lần lượt Completion hoặc ném exception; ghi lại max_tokens của từng lần gọi."""

    def __init__(self, *outputs):
        self.outputs = list(outputs)
        self.calls: list[dict] = []

    def complete(self, messages, response_format, max_tokens):
        self.calls.append({"messages": messages, "response_format": response_format, "max_tokens": max_tokens})
        item = self.outputs.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def done(content: str, finish_reason: str = "stop") -> Completion:
    return Completion(content, finish_reason, "qwen3.5-2b", 400, 30, 0.5, 1)


def make_core(taxonomy, backend) -> AbsaCore:
    return AbsaCore(taxonomy, backend, CORE_CONFIG, clock=lambda: FIXED_NOW)


@pytest.fixture
def review(request_payload) -> ReviewInput:
    return ReviewInput.model_validate(request_payload)


def test_successful_analysis(taxonomy, review):
    backend = FakeBackend(
        done(model_json(("charging_speed", "positive", "Sạc nhanh"), ("thermal_behavior", "negative", "nóng")))
    )
    result = make_core(taxonomy, backend).analyze(review)

    assert isinstance(result, AbsaResult)
    assert (result.review_key, result.content_hash) == (review.review_key, review.content_hash)
    assert result.prediction_set_id == PS_ID and result.predicted_at == FIXED_NOW
    assert result.status is PredictionStatus.ok
    assert [p.aspect_id for p in result.predictions] == ["charging_speed", "thermal_behavior"]
    assert all(p.evidence_grounded for p in result.predictions)
    # Kết quả phải serialize được thành message absa_result_v1
    assert AbsaResult.model_validate_json(result.model_dump_json()) == result
    assert len(backend.calls) == 1 and backend.calls[0]["max_tokens"] == 384


def test_semantic_invalid_output_is_not_retried(taxonomy, review):
    backend = FakeBackend(done(model_json(("protection", "positive", "Sạc nhanh"))))
    result = make_core(taxonomy, backend).analyze(review)
    assert result.status is PredictionStatus.invalid_output and result.predictions == []
    assert "aspect_not_applicable" in result.error_message
    assert len(backend.calls) == 1  # greedy là tất định: gọi lại vô nghĩa


def test_length_retries_once_with_larger_budget(taxonomy, review):
    backend = FakeBackend(
        done('{"predictions": [', "length"), done(model_json(("charging_speed", "positive", "Sạc nhanh")))
    )
    result = make_core(taxonomy, backend).analyze(review)
    assert result.status is PredictionStatus.ok
    assert [c["max_tokens"] for c in backend.calls] == [384, 768]


def test_length_twice_is_invalid_output(taxonomy, review):
    backend = FakeBackend(done("{", "length"), done("{", "length"))
    result = make_core(taxonomy, backend).analyze(review)
    assert result.status is PredictionStatus.invalid_output
    assert result.error_message.startswith("truncated_output")
    assert len(backend.calls) == 2


@pytest.mark.parametrize("error", [LLMRequestError(400, "prompt too long"), LLMResponseError("empty content")])
def test_non_retryable_serving_error_becomes_model_error(taxonomy, review, error):
    result = make_core(taxonomy, FakeBackend(error)).analyze(review)
    assert result.status is PredictionStatus.model_error
    assert result.predictions == [] and result.error_message


def test_transient_error_propagates_without_result(taxonomy, review):
    """Server sập: không tạo kết quả lỗi hàng loạt; worker giữ message để thử lại."""
    with pytest.raises(LLMTransientError):
        make_core(taxonomy, FakeBackend(LLMTransientError("HTTP 503"))).analyze(review)


def test_prediction_set_policy(taxonomy, request_payload):
    core = make_core(taxonomy, FakeBackend(done('{"predictions": []}')))
    same = ReviewInput.model_validate({**request_payload, "prediction_set_id": PS_ID})
    assert core.analyze(same).prediction_set_id == PS_ID

    other = ReviewInput.model_validate({**request_payload, "prediction_set_id": "ps_seed_v1"})
    with pytest.raises(PredictionSetMismatchError):
        core.analyze(other)


def test_prompt_uses_cleaned_text_and_category_schema(taxonomy, request_payload):
    review = ReviewInput.model_validate({**request_payload, "text": "  Sạc​   nhanh  ", "category_id": "cable"})
    backend = FakeBackend(done('{"predictions": []}'))
    make_core(taxonomy, backend).analyze(review)
    call = backend.calls[0]
    assert "<review>\nSạc nhanh\n</review>" in call["messages"][1]["content"]
    enum = call["response_format"]["json_schema"]["schema"]["properties"]["predictions"]["items"]["properties"]
    assert enum["aspect_id"]["enum"] == list(taxonomy.applicable_ids("cable"))


def test_end_to_end_through_http_client(taxonomy, review):
    """ChatClient thật + HTTP giả lập: kiểm tra phần nối giữa core và llm_client."""
    content = model_json(("thermal_behavior", "negative", "nóng"))
    body = {"choices": [{"message": {"content": content}, "finish_reason": "stop"}], "usage": {}}
    http = httpx.Client(
        base_url="http://vllm.test", transport=httpx.MockTransport(lambda r: httpx.Response(200, json=body))
    )
    client = ChatClient(TEST_LLM, http_client=http)
    result = AbsaCore(taxonomy, client, CORE_CONFIG).analyze(review)
    assert result.status is PredictionStatus.ok
    assert json.loads(result.model_dump_json())["predictions"][0]["evidence_text"] == "nóng"


FORBIDDEN_IMPORTS = {"vllm", "torch", "kafka", "confluent_kafka", "aiokafka", "psycopg", "psycopg2", "sqlalchemy"}


def test_core_has_no_runtime_kafka_or_database_dependency():
    for path in (AI_ROOT / "src").glob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            names = []
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
                names = [node.module]
            for name in names:
                assert name.split(".")[0] not in FORBIDDEN_IMPORTS, f"{path.name} import {name}"


def test_malformed_json_is_retried_once_then_succeeds(taxonomy, review):
    good = model_json(("charging_speed", "positive", "Sạc nhanh"))
    backend = FakeBackend(done('{"predictions": [{"aspect_id": "charging_speed", "sentiment": "posi'), done(good))
    result = make_core(taxonomy, backend).analyze(review)
    assert result.status is PredictionStatus.ok and len(backend.calls) == 2


def test_malformed_json_twice_stays_invalid_and_other_errors_are_not_retried(taxonomy, review):
    broken = done('{"predictions": [')
    backend = FakeBackend(broken, broken)
    result = make_core(taxonomy, backend).analyze(review)
    assert result.status is PredictionStatus.invalid_output and result.error_message.startswith("malformed_json")
    assert len(backend.calls) == 2  # 1 lần + 1 lần gọi lại
    backend = FakeBackend(done(model_json(("not_an_aspect", "positive", "Sạc nhanh"))))
    result = make_core(taxonomy, backend).analyze(review)
    assert result.status is PredictionStatus.invalid_output and len(backend.calls) == 1


def test_quote_safe_text_first_then_original_on_invalid_output(taxonomy, review):
    """Lần đầu gửi bản đổi " -> '; ra invalid_output thì gửi lại text gốc (vd. 'macbook 12"' là ký hiệu inch)."""
    inch = review.model_copy(update={"text": 'Charges iphone, but did not work with macbook 12"'})
    good = model_json(("charging_speed", "positive", "Charges iphone"))
    backend = FakeBackend(done("{", "length"), done("{", "length"), done(good))
    result = make_core(taxonomy, backend).analyze(inch)
    assert result.status is PredictionStatus.ok
    assert len(backend.calls) == 3  # bản an toàn: 384 + 768 token, rồi text gốc
    assert "12'" in backend.calls[0]["messages"][-1]["content"]
    assert '12"' in backend.calls[2]["messages"][-1]["content"]


def test_evidence_keeps_original_quotes(taxonomy, review):
    quoted = review.model_copy(update={"text": 'Box says "fast charging" and it really is'})
    backend = FakeBackend(done(model_json(("charging_speed", "positive", "says 'fast charging' and it"))))
    result = make_core(taxonomy, backend).analyze(quoted)
    assert result.status is PredictionStatus.ok and len(backend.calls) == 1
    evidence = result.predictions[0]
    assert evidence.evidence_text == 'says "fast charging" and it' and evidence.evidence_grounded


def test_text_without_quotes_is_sent_once(taxonomy, review):
    backend = FakeBackend(done(model_json(("not_an_aspect", "positive", "x"))))
    assert make_core(taxonomy, backend).analyze(review).status is PredictionStatus.invalid_output
    assert len(backend.calls) == 1
