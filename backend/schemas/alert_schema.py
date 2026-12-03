from datetime import date
from typing import Literal

from pydantic import BaseModel, Field

AlertStatus = Literal["emerging", "watch", "insufficient_sample"]
AlertScope = Literal["category", "product"]
AlertPriority = Literal["urgent", "act", "watch", "insufficient"]
AlertSort = Literal[
    "status",
    "aspect",
    "category",
    "product",
    "window_start",
    "support_n",
    "negative_count",
    "negative_rate",
    "baseline",
]


class AlertItem(BaseModel):
    alert_id: int
    category_id: str
    product_uid: str | None
    product_name: str | None = None
    aspect_id: str
    window_type: str
    window_start: date
    support_n: int = Field(description="Số review nhắc aspect trong window")
    negative_count: int
    negative_rate: float | None
    baseline: float | None = Field(description="Tỷ lệ chê lịch sử để so sánh")
    status: str = Field(description="emerging | watch | insufficient_sample")
    priority: AlertPriority
    excess_negatives: int = Field(description="Số đánh giá tiêu cực vượt mức nền, làm tròn và không âm")
    reason: str


class AlertData(BaseModel):
    items: list[AlertItem]
    next_cursor: str | None = Field(default=None, description="Gửi lại nguyên văn để lấy trang sau; null là hết")
    total_count: int
    status_counts: dict[AlertStatus, int] = Field(description="Số mục theo trạng thái, trước khi lọc status")
    priority_counts: dict[AlertPriority, int] = Field(description="Số mục theo mức ưu tiên, trước khi lọc trạng thái")
