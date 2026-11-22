from sqlalchemy.orm import Session

from core.config import settings
from repositories import mart_repository
from schemas.base_schema import ApiResponse, Meta
from schemas.overview_schema import OverviewData, TopComplaint
from services.common import require_gold


def get_overview(db: Session, prediction_set_id: str | None) -> ApiResponse[OverviewData]:
    overall = require_gold(db, prediction_set_id)
    tops = mart_repository.top_complaints(db, prediction_set_id, settings.TOP_COMPLAINTS_LIMIT)

    data = OverviewData(
        review_count=overall.review_count,
        text_review_count=overall.text_review_count,
        predicted_count=overall.predicted_count,
        predicted_coverage=overall.predicted_coverage,  # lấy nguyên từ Gold, không tự chia
        top_complaints=[TopComplaint.model_validate(row) for row in tops],
    )
    return ApiResponse[OverviewData](
        data=data, meta=Meta(data_as_of=overall.data_as_of, prediction_set_id=prediction_set_id)
    )
