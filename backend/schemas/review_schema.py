from pydantic import BaseModel, Field

from schemas.base_schema import ICTDateTime, ORMModel, Page
from schemas.enums import AbsaStatus, Sentiment


class PredictionItem(ORMModel):
    aspect_id: str
    sentiment: Sentiment
    evidence_text: str | None
    evidence_grounded: bool = Field(description="Chỉ tô sáng evidence khi true")


class ReviewItem(BaseModel):
    review_uid: str
    product_uid: str
    category_id: str
    rating: int | None
    text: str | None
    review_created_at: ICTDateTime | None
    absa_status: AbsaStatus
    # Rỗng khi absa_status khác ok. Aspect không có trong list = không được nhắc tới
    predictions: list[PredictionItem]


class ReviewPage(Page[ReviewItem]):
    total_count: int


class ReviewDetail(ReviewItem):
    product_name: str
    fetched_at: ICTDateTime
    predicted_at: ICTDateTime | None
    absa_error: str | None = Field(description="Thông báo lỗi khi absa_status là invalid_output/model_error")
