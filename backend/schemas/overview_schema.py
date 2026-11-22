from pydantic import BaseModel

from schemas.base_schema import ORMModel


class TopComplaint(ORMModel):
    aspect_id: str
    negative_count: int
    mention_count: int


class OverviewData(BaseModel):
    review_count: int
    text_review_count: int
    predicted_count: int
    predicted_coverage: float | None
    top_complaints: list[TopComplaint]
