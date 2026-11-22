from fastapi import APIRouter

from dependencies.common import ActivePredictionSet, DbSession
from schemas.base_schema import ERROR_RESPONSES, ApiResponse
from schemas.system_schema import FreshnessData
from services import system_service

router = APIRouter(prefix="/system", tags=["System"])


@router.get(
    "/freshness",
    response_model=ApiResponse[FreshnessData],
    responses=ERROR_RESPONSES,
    summary="Dữ liệu cập nhật đến khi nào, còn bao nhiêu review chờ AI",
)
def get_freshness(db: DbSession, prediction_set_id: ActivePredictionSet):
    return system_service.freshness(db, prediction_set_id)
