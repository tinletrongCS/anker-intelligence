from typing import Annotated

from fastapi import APIRouter, Query

from dependencies.common import ActivePredictionSet, DbSession
from schemas.aspect_schema import AspectMatrixData
from schemas.base_schema import ERROR_RESPONSES, ApiResponse
from services import aspect_service

router = APIRouter(prefix="/aspects", tags=["Aspects"])


@router.get(
    "/matrix",
    response_model=ApiResponse[AspectMatrixData],
    responses=ERROR_RESPONSES,
    summary="Tỷ lệ phàn nàn của các aspect theo ngành hàng (heatmap)",
)
def get_aspect_matrix(
    db: DbSession,
    prediction_set_id: ActivePredictionSet,
    category_id: Annotated[str | None, Query(description="Chỉ xem một ngành, vd. phone_case")] = None,
):
    return aspect_service.get_matrix(db, prediction_set_id, category_id)
