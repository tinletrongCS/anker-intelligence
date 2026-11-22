from sqlalchemy.orm import Session

from repositories import mart_repository
from schemas.aspect_schema import AspectMatrixData, AspectMatrixItem
from schemas.base_schema import ApiResponse, Meta
from services.common import require_gold, validate_category


def get_matrix(db: Session, prediction_set_id: str | None, category_id: str | None) -> ApiResponse[AspectMatrixData]:
    if category_id:
        validate_category(db, category_id)
    overall = require_gold(db, prediction_set_id)
    rows = mart_repository.aspect_matrix(db, prediction_set_id, category_id)

    data = AspectMatrixData(items=[AspectMatrixItem.model_validate(row) for row in rows])
    return ApiResponse[AspectMatrixData](
        data=data, meta=Meta(data_as_of=overall.data_as_of, prediction_set_id=prediction_set_id)
    )
