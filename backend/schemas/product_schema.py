from datetime import date

from pydantic import BaseModel, Field

from schemas.base_schema import ORMModel
from schemas.enums import AggWindow


class ProductItem(BaseModel):
    product_uid: str
    product_name: str
    category_id: str
    # null khi Gold chưa có số liệu cho sản phẩm này (không tự ghi 0)
    review_count: int | None
    text_review_count: int | None
    predicted_coverage: float | None


class ProductAspectItem(ORMModel):
    aspect_id: str
    window_start: date = Field(description="Ngày đầu của cửa sổ (tuần bắt đầu thứ Hai, giờ +07:00)")
    text_review_count: int
    mention_count: int
    negative_count: int
    negative_rate: float | None
    complaint_prevalence: float | None


class ProductAspectsData(BaseModel):
    product_uid: str
    product_name: str
    category_id: str
    window: AggWindow
    items: list[ProductAspectItem]
