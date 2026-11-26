from datetime import date

from pydantic import BaseModel, Field


class AlertItem(BaseModel):
    alert_id: int
    category_id: str
    product_uid: str | None
    aspect_id: str
    window_type: str
    window_start: date
    support_n: int = Field(description="Số review nhắc aspect trong window")
    negative_count: int
    negative_rate: float | None
    baseline: float | None = Field(description="Tỷ lệ chê lịch sử để so sánh")
    status: str = Field(description="emerging | watch | insufficient_sample")
    reason: str


class AlertData(BaseModel):
    items: list[AlertItem]
    next_cursor: str | None = Field(default=None, description="Gửi lại nguyên văn để lấy trang sau; null là hết")
