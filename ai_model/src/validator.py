"""Kiểm tra output của model và chuyển thành danh sách AspectPrediction.

Quy tắc (đã được owner duyệt trong AI-IMPL-01):
- JSON hỏng hoặc sai schema (field thiếu/thừa, sentiment ngoài enum, evidence rỗng) → invalid_output.
- aspect_id không có trong taxonomy, hoặc không áp dụng cho category → invalid_output (không tự thêm aspect lạ).
- Trùng aspect cùng sentiment → gộp, giữ evidence grounded đầu tiên.
- Trùng aspect khác sentiment → invalid_output. KHÔNG tự đổi thành mixed.
- mixed chỉ hợp lệ khi chính model trả mixed kèm evidence (evidence rỗng đã bị chặn ở schema).
- Evidence được tìm lại trên TEXT GỐC. Không tìm thấy → giữ prediction, evidence_grounded=false (chưa loại bỏ).
- predictions rỗng → hợp lệ: review không nhắc aspect nào (không phải neutral).
"""

from __future__ import annotations

import json
from dataclasses import dataclass

from pydantic import ValidationError

from .contracts import (
    ERROR_MESSAGE_MAX_CHARS,
    AspectPrediction,
    CategoryId,
    ModelOutput,
    ModelPrediction,
    PredictionStatus,
)
from .preprocess import locate_evidence
from .taxonomy import Taxonomy


@dataclass(frozen=True)
class ValidationOutcome:
    status: PredictionStatus
    predictions: tuple[AspectPrediction, ...] = ()
    error_message: str | None = None

    @property
    def ok(self) -> bool:
        return self.status is PredictionStatus.ok


def _invalid(code: str, detail: str = "") -> ValidationOutcome:
    message = f"{code}: {detail}" if detail else code
    return ValidationOutcome(PredictionStatus.invalid_output, (), message[:ERROR_MESSAGE_MAX_CHARS])


def _schema_detail(exc: ValidationError) -> str:
    parts = []
    for err in exc.errors()[:3]:
        location = ".".join(str(p) for p in err["loc"]) or "<root>"
        parts.append(f"{location} {err['msg']}")
    return "; ".join(parts)


def _ground(item: ModelPrediction, raw_text: str) -> AspectPrediction:
    located = locate_evidence(raw_text, item.evidence_text)
    if located is not None:
        return AspectPrediction(
            aspect_id=item.aspect_id, sentiment=item.sentiment, evidence_text=located, evidence_grounded=True
        )
    return AspectPrediction(
        aspect_id=item.aspect_id,
        sentiment=item.sentiment,
        evidence_text=item.evidence_text.strip(),
        evidence_grounded=False,
    )


def validate_model_output(
    content: str, *, raw_text: str, category: CategoryId | str, taxonomy: Taxonomy
) -> ValidationOutcome:
    """content là chuỗi model trả về; raw_text là text GỐC của review để kiểm evidence."""
    category = CategoryId(category)

    try:
        json.loads(content)
    except (json.JSONDecodeError, TypeError) as exc:
        return _invalid("malformed_json", str(exc))
    try:
        output = ModelOutput.model_validate_json(content)
    except ValidationError as exc:
        return _invalid("schema_error", _schema_detail(exc))

    for item in output.predictions:
        if not item.evidence_text.strip():
            return _invalid("empty_evidence", item.aspect_id)
        if not taxonomy.is_known(item.aspect_id):
            return _invalid("unknown_aspect", item.aspect_id)
        if not taxonomy.is_applicable(category, item.aspect_id):
            return _invalid("aspect_not_applicable", f"{item.aspect_id} for {category.value}")

    merged: dict[str, AspectPrediction] = {}
    for item in output.predictions:
        grounded = _ground(item, raw_text)
        previous = merged.get(item.aspect_id)
        if previous is None:
            merged[item.aspect_id] = grounded
        elif previous.sentiment is not grounded.sentiment:
            return _invalid(
                "conflicting_sentiment", f"{item.aspect_id}: {previous.sentiment.value} vs {grounded.sentiment.value}"
            )
        elif not previous.evidence_grounded and grounded.evidence_grounded:
            merged[item.aspect_id] = grounded  # cùng sentiment: ưu tiên evidence đã grounded

    return ValidationOutcome(PredictionStatus.ok, tuple(merged.values()))
