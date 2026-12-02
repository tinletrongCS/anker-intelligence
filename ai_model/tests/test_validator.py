import json
import unicodedata

import pytest

from src.contracts import PredictionStatus, Sentiment
from src.validator import validate_model_output
from tests.conftest import model_json

REVIEW = "Sạc nhanh nhưng nóng. Giá hơi cao nhưng đáng tiền."


def _validate(content: str, taxonomy, raw: str = REVIEW, category: str = "wired_charger"):
    return validate_model_output(content, raw_text=raw, category=category, taxonomy=taxonomy)


def test_valid_output(taxonomy):
    outcome = _validate(
        model_json(("charging_speed", "positive", "Sạc nhanh"), ("thermal_behavior", "negative", "nóng")), taxonomy
    )
    assert outcome.status is PredictionStatus.ok and outcome.error_message is None
    assert [(p.aspect_id, p.sentiment, p.evidence_text, p.evidence_grounded) for p in outcome.predictions] == [
        ("charging_speed", Sentiment.positive, "Sạc nhanh", True),
        ("thermal_behavior", Sentiment.negative, "nóng", True),
    ]


def test_empty_predictions_mean_no_aspect_mentioned(taxonomy):
    outcome = _validate('{"predictions": []}', taxonomy, raw="Shop giao hàng nhanh")
    assert outcome.status is PredictionStatus.ok and outcome.predictions == ()


@pytest.mark.parametrize("content", ['{"predictions": [', "not json", "", '{"predictions": []} trailing'])
def test_malformed_json_is_invalid_output(taxonomy, content):
    outcome = _validate(content, taxonomy)
    assert outcome.status is PredictionStatus.invalid_output
    assert outcome.error_message.startswith("malformed_json")
    assert outcome.predictions == ()


@pytest.mark.parametrize(
    "content",
    [
        "[]",  # top-level không phải object
        '{"aspects": []}',  # sai tên field
        '{"predictions": [], "confidence": 0.9}',  # field thừa
        json.dumps({"predictions": [{"aspect_id": "charging_speed", "sentiment": "good", "evidence_text": "x"}]}),
        json.dumps({"predictions": [{"aspect_id": "charging_speed", "sentiment": "positive"}]}),
        json.dumps({"predictions": [{"aspect_id": 3, "sentiment": "positive", "evidence_text": "x"}]}),
    ],
)
def test_schema_violations_are_invalid_output(taxonomy, content):
    outcome = _validate(content, taxonomy)
    assert outcome.status is PredictionStatus.invalid_output
    assert outcome.error_message.startswith("schema_error")


def test_unknown_aspect_is_invalid(taxonomy):
    outcome = _validate(model_json(("packaging", "positive", "Sạc nhanh")), taxonomy)
    assert outcome.status is PredictionStatus.invalid_output
    assert outcome.error_message == "unknown_aspect: packaging"


def test_aspect_from_other_category_is_invalid(taxonomy):
    outcome = _validate(model_json(("protection", "positive", "Sạc nhanh")), taxonomy)
    assert outcome.status is PredictionStatus.invalid_output
    assert outcome.error_message.startswith("aspect_not_applicable: protection")


def test_duplicate_same_sentiment_is_deduplicated(taxonomy):
    outcome = _validate(
        model_json(("price_value", "positive", "không có trong review"), ("price_value", "positive", "đáng tiền")),
        taxonomy,
    )
    assert outcome.status is PredictionStatus.ok
    assert len(outcome.predictions) == 1
    assert outcome.predictions[0].evidence_text == "đáng tiền" and outcome.predictions[0].evidence_grounded


def test_duplicate_positive_and_negative_merge_into_mixed(taxonomy):
    # owner 2026-12-03: khen + chê cùng aspect = mixed (trước đây invalid_output, mất trắng cả review)
    outcome = _validate(
        model_json(("price_value", "negative", "Giá hơi cao"), ("price_value", "positive", "đáng tiền")), taxonomy
    )
    assert outcome.status is PredictionStatus.ok and len(outcome.predictions) == 1
    assert outcome.predictions[0].sentiment is Sentiment.mixed
    assert outcome.predictions[0].evidence_text == "Giá hơi cao" and outcome.predictions[0].evidence_grounded


@pytest.mark.parametrize(
    "first, second, merged",
    [("neutral", "positive", "positive"), ("negative", "neutral", "negative"), ("mixed", "positive", "mixed"),
     ("neutral", "mixed", "mixed")],
)  # fmt: skip
def test_duplicate_sentiments_merge_rule(taxonomy, first, second, merged):
    content = model_json(("price_value", first, "Giá hơi cao"), ("price_value", second, "đáng tiền"))
    outcome = _validate(content, taxonomy)
    assert outcome.status is PredictionStatus.ok
    assert [(p.aspect_id, p.sentiment.value) for p in outcome.predictions] == [("price_value", merged)]


def test_mixed_predicted_by_model_with_evidence_is_kept(taxonomy):
    outcome = _validate(model_json(("price_value", "mixed", "Giá hơi cao nhưng đáng tiền")), taxonomy)
    assert outcome.status is PredictionStatus.ok
    assert outcome.predictions[0].sentiment is Sentiment.mixed and outcome.predictions[0].evidence_grounded


@pytest.mark.parametrize("evidence", ["", "   "])
def test_mixed_without_evidence_is_invalid(taxonomy, evidence):
    outcome = _validate(model_json(("price_value", "mixed", evidence)), taxonomy)
    assert outcome.status is PredictionStatus.invalid_output
    assert outcome.error_message.startswith("empty_evidence")


def test_ungrounded_evidence_is_flagged_not_dropped(taxonomy):
    outcome = _validate(model_json(("thermal_behavior", "negative", "nóng kinh khủng")), taxonomy)
    assert outcome.status is PredictionStatus.ok
    prediction = outcome.predictions[0]
    assert prediction.evidence_grounded is False
    assert prediction.evidence_text == "nóng kinh khủng"


def test_evidence_is_checked_against_raw_text(taxonomy):
    raw = unicodedata.normalize("NFD", "Cục sạc NÓNG ran")
    outcome = _validate(model_json(("thermal_behavior", "negative", "nóng ran")), taxonomy, raw=raw)
    prediction = outcome.predictions[0]
    assert prediction.evidence_grounded is True
    assert prediction.evidence_text in raw  # lát cắt nguyên văn của raw, không phải text đã chuẩn hóa
