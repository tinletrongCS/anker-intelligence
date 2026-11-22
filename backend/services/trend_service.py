from sqlalchemy.orm import Session

from repositories import mart_repository
from schemas.base_schema import ApiResponse, Meta
from schemas.enums import AggWindow
from schemas.trend_schema import AspectTrendData, AspectTrendItem, ReviewTrendData, ReviewTrendItem
from services.common import require_gold, validate_category


def review_trend(
    db: Session, prediction_set_id: str | None, window: AggWindow, category_id: str | None
) -> ApiResponse[ReviewTrendData]:
    if category_id:
        validate_category(db, category_id)
    overall = require_gold(db, prediction_set_id)
    rows = mart_repository.review_trend(db, prediction_set_id, window.value, category_id)
    data = ReviewTrendData(
        window=window, category_id=category_id, items=[ReviewTrendItem.model_validate(row) for row in rows]
    )
    return ApiResponse[ReviewTrendData](
        data=data, meta=Meta(data_as_of=overall.data_as_of, prediction_set_id=prediction_set_id)
    )


def aspect_trend(
    db: Session,
    prediction_set_id: str | None,
    window: AggWindow,
    category_id: str | None,
    aspect_id: str | None,
) -> ApiResponse[AspectTrendData]:
    if category_id:
        validate_category(db, category_id)
    overall = require_gold(db, prediction_set_id)
    rows = mart_repository.aspect_trend(db, prediction_set_id, window.value, category_id, aspect_id)
    data = AspectTrendData(
        window=window, category_id=category_id, items=[AspectTrendItem.model_validate(row) for row in rows]
    )
    return ApiResponse[AspectTrendData](
        data=data, meta=Meta(data_as_of=overall.data_as_of, prediction_set_id=prediction_set_id)
    )
