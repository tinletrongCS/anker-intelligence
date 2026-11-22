from fastapi import APIRouter

from dependencies.common import ActivePredictionSet, DbSession
from schemas.base_schema import ERROR_RESPONSES, ApiResponse
from schemas.taxonomy_schema import TaxonomyData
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
