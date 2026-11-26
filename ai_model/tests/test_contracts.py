"""Contract request/result và đối chiếu enum với migration thật của backend."""

import re
from datetime import UTC, datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from src.contracts import (
    AbsaResult,
    AspectPrediction,
    CategoryId,
    IngestMode,
    ModelOutput,
    PredictionStatus,
    ReviewInput,
    Sentiment,
)
from src.taxonomy import DEFAULT_TAXONOMY_PATH
from tests.conftest import MIGRATION_TAXONOMY_V2, MIGRATIONS

NOW = datetime(2026, 11, 25, 10, 15, 3, tzinfo=timezone(timedelta(hours=7)))


def _check_values(sql: str, column: str) -> set[str]:
    match = re.search(rf"CHECK \({re.escape(column)} IN \(([^)]*)\)\)", sql)
    assert match, f"không thấy CHECK của {column} trong migration"
    return set(re.findall(r"'([^']+)'", match.group(1)))


# --- Đồng bộ với database/migrations -----------------------------------------


def test_enums_match_migration_checks():
    sql = (MIGRATIONS / "001_init.sql").read_text(encoding="utf-8")
    assert {s.value for s in Sentiment} == _check_values(sql, "sentiment")
    assert {s.value for s in PredictionStatus} == _check_values(sql, "status")
    assert {m.value for m in IngestMode} == _check_values(sql, "ingest_mode")


def test_categories_match_taxonomy_file():
    import json

    data = json.loads(DEFAULT_TAXONOMY_PATH.read_text(encoding="utf-8"))
    assert {c.value for c in CategoryId} == set(data["categories"])


@pytest.mark.skipif(not MIGRATION_TAXONOMY_V2.exists(), reason="004_taxonomy_v2.sql chưa có trong worktree")
def test_categories_match_migration_004():
    sql = MIGRATION_TAXONOMY_V2.read_text(encoding="utf-8")
    block = sql.split("INSERT INTO dim_category", 1)[1].split(";", 1)[0]
    assert {c.value for c in CategoryId} == set(re.findall(r"\('([a-z_]+)',\s*'", block))


# --- Request -------------------------------------------------------------------


def test_minimal_request_is_valid(request_payload):
    review = ReviewInput.model_validate(request_payload)
    assert review.category_id is CategoryId.wired_charger
    assert review.prediction_set_id is None


def test_request_with_optional_metadata(request_payload):
    payload = {**request_payload, "prediction_set_id": "qwen35_2b_p1_tx1", "event_id": "uuid-1", "ingest_mode": "live"}
    review = ReviewInput.model_validate_json(ReviewInput.model_validate(payload).model_dump_json())
    assert review.ingest_mode is IngestMode.live
    assert review.prediction_set_id == "qwen35_2b_p1_tx1"


@pytest.mark.parametrize("field", ["schema_version", "review_key", "content_hash", "category_id", "text"])
def test_request_required_fields(request_payload, field):
    del request_payload[field]
    with pytest.raises(ValidationError, match=field):
        ReviewInput.model_validate(request_payload)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("schema_version", "absa_request_v2"),
        ("category_id", "laptop"),
        ("category_id", "charger"),  # category legacy taxonomy_v1
        ("category_id", "wall_car_charger"),  # tên cũ trước khi đổi thành wired_charger
        ("review_key", ""),
        ("review_key", " source:shop:rv_1"),
        ("content_hash", "   "),
        ("text", "   \n\t "),
        ("text", "​​"),  # chỉ có ký tự vô hình
        ("ingest_mode", "replay"),
    ],
)
def test_request_rejects_invalid_values(request_payload, field, value):
    with pytest.raises(ValidationError):
        ReviewInput.model_validate({**request_payload, field: value})


def test_request_rejects_rating_and_unknown_fields(request_payload):
    """Rating không được gửi cho AI (sheet 06); field lạ bị từ chối thay vì bỏ qua."""
    with pytest.raises(ValidationError, match="rating"):
        ReviewInput.model_validate({**request_payload, "rating": 3})


# --- Model output --------------------------------------------------------------


def test_model_output_has_only_three_fields():
    assert set(ModelOutput.model_json_schema()["$defs"]["ModelPrediction"]["properties"]) == {
        "aspect_id",
        "sentiment",
        "evidence_text",
    }
    with pytest.raises(ValidationError):
        ModelOutput.model_validate_json(
            '{"predictions":[{"aspect_id":"comfort","sentiment":"positive","evidence_text":"êm","confidence":0.9}]}'
        )


# --- Result --------------------------------------------------------------------


def _result(**overrides) -> dict:
    base = {
        "review_key": "source:shop:rv_123",
        "content_hash": "sha256:9f2c",
        "prediction_set_id": "qwen35_2b_p1_tx1",
        "status": "ok",
        "predicted_at": NOW,
        "predictions": [
            {
                "aspect_id": "charging_speed",
                "sentiment": "positive",
                "evidence_text": "Sạc nhanh",
                "evidence_grounded": True,
            }
        ],
    }
    return {**base, **overrides}


def test_ok_result_round_trips_as_json():
    result = AbsaResult.model_validate(_result())
    assert result.schema_version == "absa_result_v1"
    assert AbsaResult.model_validate_json(result.model_dump_json()) == result


def test_error_result_without_predictions_is_valid():
    result = AbsaResult.model_validate(_result(status="model_error", error_message="HTTP 400", predictions=[]))
    assert result.status is PredictionStatus.model_error


@pytest.mark.parametrize(
    "overrides",
    [
        {"status": "ok", "error_message": "không được có"},
        {"status": "invalid_output", "error_message": None, "predictions": []},
        {"status": "invalid_output", "error_message": "x"},  # lỗi nhưng vẫn có predictions
        {"status": "unknown"},
        {"predicted_at": datetime(2026, 11, 25, 10, 15)},  # thiếu múi giờ
        {"prediction_set_id": ""},
        {
            "predictions": [
                {"aspect_id": "durability", "sentiment": "negative", "evidence_text": "gãy", "evidence_grounded": True},
                {"aspect_id": "durability", "sentiment": "negative", "evidence_text": "đứt", "evidence_grounded": True},
            ]
        },
        {
            "predictions": [
                {"aspect_id": "durability", "sentiment": "bad", "evidence_text": "gãy", "evidence_grounded": True}
            ]
        },
    ],
)
def test_result_rejects_inconsistent_data(overrides):
    with pytest.raises(ValidationError):
        AbsaResult.model_validate(_result(**overrides))


def test_aspect_prediction_requires_grounded_flag():
    with pytest.raises(ValidationError, match="evidence_grounded"):
        AspectPrediction.model_validate({"aspect_id": "comfort", "sentiment": "positive", "evidence_text": "êm"})


def test_predicted_at_keeps_timezone():
    result = AbsaResult.model_validate(_result(predicted_at=datetime(2026, 11, 25, 3, 15, tzinfo=UTC)))
    assert result.model_dump(mode="json")["predicted_at"].endswith("Z")
