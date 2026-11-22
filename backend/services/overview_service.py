from sqlalchemy.orm import Session

from core.config import settings
from repositories import mart_repository
from schemas.base_schema import ApiResponse, Meta
from schemas.overview_schema import OverviewData, TopComplaint
from services.common import require_gold, validate_category


def get_overview(
    db: Session, prediction_set_id: str | None, category_id: str | None = None
) -> ApiResponse[OverviewData]:
    if category_id:
        validate_category(db, category_id)
    overall = require_gold(db, prediction_set_id)
    row = mart_repository.get_review_window(db, prediction_set_id, category_id) if category_id else overall
    tops = mart_repository.top_complaints(db, prediction_set_id, settings.TOP_COMPLAINTS_LIMIT, category_id)

    # Gold đã có nhưng ngành này chưa có review nào: số liệu thật là 0, tỷ lệ là null
    data = OverviewData(
        category_id=category_id,
        review_count=row.review_count if row else 0,
        text_review_count=row.text_review_count if row else 0,
        predicted_count=row.predicted_count if row else 0,
        pending_count=row.pending_count if row else 0,
        error_count=row.error_count if row else 0,
        predicted_coverage=row.predicted_coverage if row else None,  # lấy nguyên từ Gold, không tự chia
        top_complaints=[TopComplaint.model_validate(item) for item in tops],
    )
    return ApiResponse[OverviewData](
        data=data, meta=Meta(data_as_of=overall.data_as_of, prediction_set_id=prediction_set_id)
    )
