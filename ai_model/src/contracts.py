"""Contract dữ liệu của AI Core (Pydantic v2).

Ba lớp dữ liệu được tách rõ:

1. Request metadata (do R1 router / script bulk gửi qua Kafka): ``ReviewInput`` = ``absa_request_v1``.
2. Model-generated output (LLM chỉ được sinh phần này): ``ModelOutput`` = ``{"predictions": [...]}``,
   mỗi phần tử chỉ gồm ``aspect_id``, ``sentiment``, ``evidence_text``.
3. Worker-generated metadata: ``prediction_set_id``, ``status``, ``error_message``, ``predicted_at``,
   ``evidence_grounded`` trong ``AbsaResult`` = ``absa_result_v1``.

Nguồn sự thật cho enum và tên field (có test đối chiếu tự động, xem tests/test_contracts.py):
- ``database/migrations/001_init.sql``: sentiment (dòng 114), status (dòng 100), ingest_mode (dòng 72).
- ``database/migrations/004_taxonomy_v2.sql`` (origin/main): 5 category_id của taxonomy_v2 (= conf/taxonomy_v2.json).
- Google Sheet ``06_Hop_dong_du_lieu`` mục C.

CONTRACT DELTA (chưa được R1/R4 duyệt, xem docstring từng field có ghi "DELTA"):
- ``text`` trong request: sheet mục C không liệt kê, nhưng worker cần text để phân tích.
- ``schema_version`` trong request/result.
- ``error_message``, ``evidence_grounded`` trong result: có cột trong DB nhưng chưa có trong sheet.
- ``prediction_set_id`` trong request là TÙY CHỌN; worker cấu hình version là nguồn duy nhất (xem core.py).
"""

# src/contracts.py
from __future__ import annotations

from enum import StrEnum
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints, field_validator, model_validator

from .preprocess import clean_text

REQUEST_SCHEMA_VERSION = "absa_request_v1"
RESULT_SCHEMA_VERSION = "absa_result_v1"
ERROR_MESSAGE_MAX_CHARS = 500


class Sentiment(StrEnum):
    """001_init.sql:114 — CHECK (sentiment IN ('positive', 'negative', 'neutral', 'mixed'))."""

    positive = "positive"
    negative = "negative"
    neutral = "neutral"
    mixed = "mixed"


class PredictionStatus(StrEnum):
    """001_init.sql:100 — CHECK (status IN ('ok', 'invalid_output', 'model_error'))."""

    ok = "ok"
    invalid_output = "invalid_output"
    model_error = "model_error"


class CategoryId(StrEnum):
    """004_taxonomy_v2.sql — 5 ngành của taxonomy_v2.

    Category legacy của taxonomy_v1 (charger, earphones) vẫn còn trong dim_category cho dữ liệu cũ, nhưng
    worker không nhận: request mang category ngoài danh sách này bị từ chối (DLQ), không thành kết quả rỗng.
    """

    wired_charger = "wired_charger"
    wireless_charger = "wireless_charger"
    power_bank = "power_bank"
    cable = "cable"
    phone_case = "phone_case"


class IngestMode(StrEnum):
    """001_init.sql:72 — CHECK (ingest_mode IN ('live', 'backfill'))."""

    live = "live"
    backfill = "backfill"


# Chuỗi định danh: không rỗng, không có khoảng trắng ở hai đầu (review_key là Kafka key, phải ổn định)
Identifier = Annotated[str, StringConstraints(min_length=1, max_length=512, pattern=r"^\S(.*\S)?$")]
AspectId = Annotated[str, StringConstraints(min_length=1, max_length=64, pattern=r"^[a-z][a-z0-9_]*$")]


class _Contract(BaseModel):
    # forbid: field lạ (vd. rating) bị từ chối, không âm thầm bỏ qua. Thêm field = tăng schema_version.
    model_config = ConfigDict(extra="forbid", frozen=True)


# ---------------------------------------------------------------------------
# 1. Request — absa_request_v1
# ---------------------------------------------------------------------------


class ReviewInput(_Contract):
    """Một yêu cầu phân tích ABSA cho đúng một revision của review.

    Không có ``rating``: sheet 06 quy định rating không phải nhãn sentiment của aspect, nên không gửi cho AI.
    """

    schema_version: Literal["absa_request_v1"] = Field(description="DELTA: version của contract request")
    review_key: Identifier = Field(description="Kafka key; = review.review_key (001_init.sql:52)")
    content_hash: Identifier = Field(description="= review_revision.content_hash (001_init.sql:66)")
    category_id: CategoryId
    text: str = Field(description="DELTA: nội dung review; không được rỗng sau khi làm sạch")
    prediction_set_id: Identifier | None = Field(
        default=None, description="DELTA: tùy chọn; nếu có phải trùng version worker đang cấu hình"
    )
    event_id: Identifier | None = Field(default=None, description="Chỉ để truy vết log, không dùng chống trùng")
    ingest_mode: IngestMode | None = Field(default=None, description="live/backfill, chỉ để truy vết")

    @field_validator("text")
    @classmethod
    def _text_not_blank(cls, value: str) -> str:
        # Cùng quy tắc với preprocess, để core không bao giờ nhận text rỗng (sheet 06: "Không gửi text rỗng")
        if not clean_text(value):
            raise ValueError("text rỗng sau khi làm sạch; review không có text thì không gửi cho AI")
        return value


# ---------------------------------------------------------------------------
# 2. Model output — phần DUY NHẤT LLM được sinh
# ---------------------------------------------------------------------------


class ModelPrediction(_Contract):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    aspect_id: str
    sentiment: Sentiment
    evidence_text: str


class ModelOutput(_Contract):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    predictions: list[ModelPrediction]


# ---------------------------------------------------------------------------
# 3. Result — absa_result_v1
# ---------------------------------------------------------------------------


class AspectPrediction(_Contract):
    """Một dòng absa_aspect (001_init.sql:111-118)."""

    aspect_id: AspectId
    sentiment: Sentiment
    evidence_text: str | None
    evidence_grounded: bool = Field(description="DELTA: validator xác nhận evidence là đoạn nguyên văn của text")


class AbsaResult(_Contract):
    """Kết quả cho một request. PG sink (R1) ghi vào absa_prediction + absa_aspect."""

    schema_version: Literal["absa_result_v1"] = RESULT_SCHEMA_VERSION
    review_key: Identifier
    content_hash: Identifier
    prediction_set_id: Identifier
    status: PredictionStatus
    error_message: str | None = Field(default=None, max_length=ERROR_MESSAGE_MAX_CHARS, description="DELTA")
    predicted_at: AwareDatetime
    predictions: list[AspectPrediction] = Field(default_factory=list)

    @model_validator(mode="after")
    def _status_consistency(self) -> AbsaResult:
        if self.status is PredictionStatus.ok:
            if self.error_message is not None:
                raise ValueError("status ok thì error_message phải là null")
            aspect_ids = [p.aspect_id for p in self.predictions]
            if len(aspect_ids) != len(set(aspect_ids)):
                raise ValueError("mỗi aspect chỉ có một dòng (PK absa_aspect là prediction_id + aspect_id)")
        else:
            if not self.error_message:
                raise ValueError(f"status {self.status} phải có error_message")
            if self.predictions:
                raise ValueError(f"status {self.status} không được có predictions (lỗi không phải neutral)")
        return self
