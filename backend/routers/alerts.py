from typing import Annotated, Literal

from fastapi import APIRouter, Query

from dependencies.common import ActivePredictionSet, DbSession, Pagination
from schemas.alert_schema import AlertData, AlertScope, AlertSort, AlertStatus
from schemas.base_schema import ERROR_RESPONSES, ApiResponse
from schemas.enums import AggWindow
from services import alert_service

router = APIRouter(prefix="/alerts", tags=["Alerts (P1)"])


@router.get(
    "",
    response_model=ApiResponse[AlertData],
    responses=ERROR_RESPONSES,
    summary="Việc cần làm theo mức ưu tiên; ưu tiên kiểm tra phản ánh an toàn",
)
def list_alerts(
    db: DbSession,
    prediction_set_id: ActivePredictionSet,
    page: Pagination,
    category_id: Annotated[str | None, Query()] = None,
    product_uid: Annotated[str | None, Query()] = None,
    status: Annotated[AlertStatus | None, Query()] = None,
    window: Annotated[AggWindow | None, Query()] = None,
    sort: Annotated[AlertSort | None, Query()] = None,
    direction: Annotated[Literal["asc", "desc"], Query()] = "asc",
    scope: Annotated[AlertScope | None, Query()] = None,
    exclude_status: Annotated[AlertStatus | None, Query()] = None,
):
    return alert_service.list_alerts(
        db, prediction_set_id, category_id, product_uid, page, status, window, sort, direction, scope, exclude_status
    )
