from enum import StrEnum


class AbsaStatus(StrEnum):
    """Trạng thái phân tích AI của review (08_API_Contract mục D). pending KHÔNG phải neutral."""

    pending = "pending"
    ok = "ok"
    invalid_output = "invalid_output"
    model_error = "model_error"
    not_applicable = "not_applicable"


class Sentiment(StrEnum):
    positive = "positive"
    negative = "negative"
    neutral = "neutral"
    mixed = "mixed"


class AggWindow(StrEnum):
    """Cửa sổ gom số liệu cho biểu đồ theo thời gian."""

    week = "week"
    d28 = "28d"
