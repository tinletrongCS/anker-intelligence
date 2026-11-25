from typing import Annotated

from fastapi import APIRouter, Query

from dependencies.common import ActivePredictionSet, DbSession, Pagination
from schemas.base_schema import ERROR_RESPONSES, ApiResponse, Page
from schemas.enums import AggWindow
from schemas.product_schema import ProductAspectsData, ProductItem
from services import product_service

router = APIRouter(prefix="/products", tags=["Products"])


@router.get(
    "",
    response_model=ApiResponse[Page[ProductItem]],
    responses=ERROR_RESPONSES,
    summary="Danh sách sản phẩm, lọc theo category, phân trang",
)
def list_products(
    db: DbSession,
    prediction_set_id: ActivePredictionSet,
    page: Pagination,
    category_id: Annotated[str | None, Query(description="Lọc theo nhóm sản phẩm, vd. wired_charger")] = None,
):
    return product_service.list_products(db, prediction_set_id, category_id, page)


@router.get(
    "/{product_uid}/aspects",
    response_model=ApiResponse[ProductAspectsData],
    responses=ERROR_RESPONSES,
    summary="Aspect của một sản phẩm theo tuần hoặc 28 ngày",
)
def get_product_aspects(
    product_uid: str,
    db: DbSession,
    prediction_set_id: ActivePredictionSet,
    window: Annotated[AggWindow, Query(description="week hoặc 28d")] = AggWindow.week,
):
    return product_service.get_product_aspects(db, prediction_set_id, product_uid, window)
