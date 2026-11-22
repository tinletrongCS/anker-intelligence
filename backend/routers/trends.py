from typing import Annotated

from fastapi import APIRouter, Query

from dependencies.common import ActivePredictionSet, DbSession
from schemas.base_schema import ERROR_RESPONSES, ApiResponse
from schemas.enums import AggWindow
from schemas.trend_schema import AspectTrendData, ReviewTrendData
from services import trend_service

router = APIRouter(prefix="/trends", tags=["Trends"])

CategoryParam = Annotated[str | None, Query(description="Lọc theo ngành; bỏ trống là toàn bộ")]
WindowParam = Annotated[AggWindow, Query(description="week hoặc 28d")]


@router.get(
    "/reviews",
    response_model=ApiResponse[ReviewTrendData],
    responses=ERROR_RESPONSES,
    summary="Số review và độ phủ AI theo tuần hoặc 28 ngày",
)
def get_review_trend(
    db: DbSession,
    prediction_set_id: ActivePredictionSet,
    category_id: CategoryParam = None,
    window: WindowParam = AggWindow.week,
):
    return trend_service.review_trend(db, prediction_set_id, window, category_id)


@router.get(
    "/aspects",
    response_model=ApiResponse[AspectTrendData],
    responses=ERROR_RESPONSES,
    summary="Lượt nhắc, lượt chê và tỷ lệ chê của từng khía cạnh theo thời gian",
)
def get_aspect_trend(
    db: DbSession,
    prediction_set_id: ActivePredictionSet,
    category_id: CategoryParam = None,
    aspect_id: Annotated[str | None, Query(description="vd. thermal_behavior")] = None,
    window: WindowParam = AggWindow.week,
):
    return trend_service.aspect_trend(db, prediction_set_id, window, category_id, aspect_id)
