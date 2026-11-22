from typing import Annotated

from fastapi import APIRouter, Query

from dependencies.common import ActivePredictionSet, DbSession, Pagination
from schemas.base_schema import ERROR_RESPONSES, ApiResponse, Page
from schemas.enums import AbsaStatus, Sentiment
from schemas.review_schema import ReviewDetail, ReviewItem
from services import review_service

router = APIRouter(prefix="/reviews", tags=["Reviews"])


@router.get(
    "",
    response_model=ApiResponse[Page[ReviewItem]],
    responses=ERROR_RESPONSES,
    summary="Tìm review theo sản phẩm, aspect, sentiment và trạng thái AI",
)
def list_reviews(
    db: DbSession,
    prediction_set_id: ActivePredictionSet,
    page: Pagination,
    category_id: Annotated[str | None, Query(description="vd. power_bank")] = None,
    product_uid: Annotated[str | None, Query(description="vd. p_001")] = None,
    aspect_id: Annotated[str | None, Query(description="vd. thermal_behavior")] = None,
    sentiment: Annotated[Sentiment | None, Query()] = None,
    status: Annotated[AbsaStatus | None, Query(description="Trạng thái AI của review")] = None,
):
    return review_service.list_reviews(
        db,
        prediction_set_id,
        page,
        category_id=category_id,
        product_uid=product_uid,
        aspect_id=aspect_id,
        sentiment=sentiment,
        status=status,
    )


@router.get(
    "/{review_uid}",
    response_model=ApiResponse[ReviewDetail],
    responses=ERROR_RESPONSES,
    summary="Chi tiết một review kèm evidence cho từng nhãn AI",
)
def get_review(review_uid: str, db: DbSession, prediction_set_id: ActivePredictionSet):
    return review_service.get_review(db, prediction_set_id, review_uid)
