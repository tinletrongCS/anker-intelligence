from fastapi import APIRouter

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
def get_overview(db: DbSession, prediction_set_id: ActivePredictionSet):
    return overview_service.get_overview(db, prediction_set_id)
