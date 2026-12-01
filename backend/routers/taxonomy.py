from fastapi import APIRouter

from dependencies.common import ActivePredictionSet, DbSession
from repositories import review_repository
from schemas.base_schema import ERROR_RESPONSES, ApiResponse, Meta
from schemas.taxonomy_schema import TaxonomyActivity, TaxonomyData
from services import taxonomy_service

router = APIRouter(prefix="/taxonomy", tags=["Taxonomy"])


@router.get(
    "",
    response_model=ApiResponse[TaxonomyData],
    responses=ERROR_RESPONSES,
    summary="Tên hiển thị của ngành hàng, khía cạnh và khía cạnh áp dụng cho từng ngành",
)
def get_taxonomy(db: DbSession, prediction_set_id: ActivePredictionSet):
    return taxonomy_service.get_taxonomy(db, prediction_set_id)


@router.get("/activity", response_model=ApiResponse[TaxonomyActivity], responses=ERROR_RESPONSES)
def get_taxonomy_activity(db: DbSession, prediction_set_id: ActivePredictionSet):
    categories, mentions = review_repository.taxonomy_activity(db, prediction_set_id)
    return ApiResponse(
        data=TaxonomyActivity(categories=categories, mentions=mentions),
        meta=Meta(prediction_set_id=prediction_set_id),
    )
