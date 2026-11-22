"""Khung response chung theo 08_API_Contract (mục C):

{"data": {...}, "meta": {"data_as_of": ..., "prediction_set_id": ..., "generated_at": ...}}
"""

from datetime import datetime
from typing import Annotated, Generic, TypeVar

from pydantic import BaseModel, ConfigDict, Field, PlainSerializer

from core.timeutils import to_ict_iso, utc_now

T = TypeVar("T")

# Datetime luôn được trả ra dạng RFC3339 có múi giờ +07:00
ICTDateTime = Annotated[datetime, PlainSerializer(to_ict_iso, return_type=str, when_used="json")]


class ORMModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)


class Meta(BaseModel):
    data_as_of: ICTDateTime | None = Field(None, description="Mốc dữ liệu mới nhất đã tính vào Gold")
    prediction_set_id: str | None = Field(None, description="Phiên bản model + prompt + taxonomy đang dùng")
    generated_at: ICTDateTime = Field(default_factory=utc_now, description="Thời điểm API tạo response")


class ApiResponse(BaseModel, Generic[T]):
    data: T
    meta: Meta


class Page(BaseModel, Generic[T]):
    items: list[T]
    next_cursor: str | None = Field(None, description="null nghĩa là hết trang")


class ErrorBody(BaseModel):
    code: str
    message: str
    details: list[dict] | None = None


class ErrorMeta(BaseModel):
    generated_at: ICTDateTime


class ErrorResponse(BaseModel):
    error: ErrorBody
    meta: ErrorMeta


# Dùng cho tài liệu OpenAPI (/docs) để frontend biết các mã lỗi có thể gặp
ERROR_RESPONSES: dict[int | str, dict] = {
    404: {"model": ErrorResponse, "description": "Không tìm thấy (REVIEW_NOT_FOUND, PRODUCT_NOT_FOUND)"},
    422: {"model": ErrorResponse, "description": "Tham số không hợp lệ (INVALID_PARAMETER, INVALID_CURSOR)"},
    503: {
        "model": ErrorResponse,
        "description": "DB lỗi hoặc Gold chưa sẵn sàng (DATABASE_UNAVAILABLE, GOLD_NOT_READY)",
    },
}
