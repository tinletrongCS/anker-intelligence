from datetime import date

from pydantic import BaseModel, Field

from schemas.base_schema import ORMModel
from schemas.enums import AggWindow


class ReviewTrendItem(ORMModel):
    window_start: date
    review_count: int
    text_review_count: int
    predicted_count: int
    pending_count: int
    error_count: int
    predicted_coverage: float | None


class ReviewTrendData(BaseModel):
    window: AggWindow
    category_id: str | None = Field(description="null là toàn bộ các ngành")
    items: list[ReviewTrendItem]


class AspectTrendItem(ORMModel):
    window_start: date
    aspect_id: str
    text_review_count: int
    mention_count: int
    negative_count: int
    negative_rate: float | None
    complaint_prevalence: float | None


class AspectTrendData(BaseModel):
    window: AggWindow
    category_id: str | None
    items: list[AspectTrendItem]
