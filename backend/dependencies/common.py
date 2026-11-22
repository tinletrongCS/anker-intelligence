from typing import Annotated

from fastapi import Depends, Query
from sqlalchemy.orm import Session

from core.config import settings
from database import get_db
from repositories import system_repository

DbSession = Annotated[Session, Depends(get_db)]


def get_active_prediction_set(db: DbSession) -> str | None:
    """prediction_set_id đang dùng: R3 khai báo trong bảng prediction_set (is_active)."""
    return system_repository.get_active_prediction_set_id(db) or settings.DEFAULT_PREDICTION_SET_ID or None


ActivePredictionSet = Annotated[str | None, Depends(get_active_prediction_set)]


class PageParams:
    """Phân trang kiểu cursor: frontend gửi lại nguyên văn next_cursor của trang trước."""

    def __init__(
        self,
        limit: Annotated[
            int, Query(ge=1, le=settings.MAX_PAGE_LIMIT, description="Số bản ghi mỗi trang (1–100)")
        ] = settings.DEFAULT_PAGE_LIMIT,
        cursor: Annotated[str | None, Query(description="Mã trang tiếp theo (opaque)")] = None,
    ):
        self.limit = limit
        self.cursor = cursor


Pagination = Annotated[PageParams, Depends()]
