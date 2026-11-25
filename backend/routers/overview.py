from typing import Annotated

from fastapi import APIRouter, Query

from dependencies.common import ActivePredictionSet, DbSession
from schemas.base_schema import ERROR_RESPONSES, ApiResponse
from schemas.overview_schema import OverviewData
from services import overview_service

router = APIRouter(prefix="/overview", tags=["Overview"])


@router.get(
    "",
    response_model=ApiResponse[OverviewData],
    responses=ERROR_RESPONSES,
    summary="Màn Tổng quan: tổng review, coverage và các phàn nàn nổi bật",
)
def get_overview(
    db: DbSession,
    prediction_set_id: ActivePredictionSet,
    category_id: Annotated[str | None, Query(description="Lọc theo ngành, vd. wired_charger")] = None,
):
    return overview_service.get_overview(db, prediction_set_id, category_id)
