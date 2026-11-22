from pydantic import BaseModel, Field

from schemas.base_schema import ORMModel


class TopComplaint(ORMModel):
    aspect_id: str
    negative_count: int
    mention_count: int


class OverviewData(BaseModel):
    category_id: str | None = Field(None, description="Ngành đang lọc; null là toàn bộ")
    review_count: int
    text_review_count: int
    predicted_count: int
    pending_count: int = Field(description="Review có nội dung đang chờ AI")
    error_count: int = Field(description="Review có nội dung bị lỗi AI (invalid_output + model_error)")
    predicted_coverage: float | None
    top_complaints: list[TopComplaint]
