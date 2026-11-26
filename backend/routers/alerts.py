from typing import Annotated

from fastapi import APIRouter, Query

from dependencies.common import ActivePredictionSet, DbSession, Pagination
from schemas.alert_schema import AlertData
from schemas.base_schema import ERROR_RESPONSES, ApiResponse
from services import alert_service

router = APIRouter(prefix="/alerts", tags=["Alerts (P1)"])


@router.get(
    "",
    response_model=ApiResponse[AlertData],
    responses=ERROR_RESPONSES,
    summary="Vấn đề cần theo dõi; chỉ gắn 'emerging' khi đủ mẫu",
)
def list_alerts(
    db: DbSession,
    prediction_set_id: ActivePredictionSet,
    page: Pagination,
    category_id: Annotated[str | None, Query()] = None,
    product_uid: Annotated[str | None, Query()] = None,
):
    return alert_service.list_alerts(db, prediction_set_id, category_id, product_uid, page)
