from sqlalchemy import Row
from sqlalchemy.orm import Session

from core.errors import AppError
from core.ids import PRODUCT_PREFIX, REVIEW_PREFIX, decode_cursor, decode_uid, encode_cursor, encode_uid
from dependencies.common import PageParams
from models import AbsaAspect
from repositories import catalog_repository, review_repository
from repositories.review_repository import ReviewFilter
from schemas.base_schema import ApiResponse, Meta
from schemas.enums import AbsaStatus, Sentiment
from schemas.review_schema import PredictionItem, ReviewDetail, ReviewItem, ReviewPage
from services.common import resolve_product, validate_category


def _predictions(row: Row, aspects: dict[int, list[AbsaAspect]]) -> list[PredictionItem]:
    if row.absa_status != AbsaStatus.ok:
        return []  # pending / lỗi / không có text: không có nhãn, KHÔNG gán neutral
    return [PredictionItem.model_validate(aspect) for aspect in aspects.get(row.prediction_id, [])]


def _item_fields(row: Row, aspects: dict[int, list[AbsaAspect]]) -> dict:
    return {
        "review_uid": encode_uid(REVIEW_PREFIX, row.review_id),
        "product_uid": encode_uid(PRODUCT_PREFIX, row.product_id),
        "category_id": row.category_id,
        "rating": row.rating,
        "text": row.text,
        "review_created_at": row.review_created_at,
        "absa_status": row.absa_status,
        "predictions": _predictions(row, aspects),
    }


def list_reviews(
    db: Session,
    prediction_set_id: str | None,
    page: PageParams,
    category_id: str | None = None,
    product_uid: str | None = None,
    aspect_id: str | None = None,
    sentiment: Sentiment | None = None,
    status: AbsaStatus | None = None,
) -> ApiResponse[ReviewPage]:
    if category_id:
        validate_category(db, category_id)
    product_id = resolve_product(db, product_uid).product_id if product_uid else None
    after_id = decode_cursor(page.cursor)

    flt = ReviewFilter(
        category_id=category_id,
        product_id=product_id,
        aspect_id=aspect_id,
        sentiment=sentiment.value if sentiment else None,
        status=status.value if status else None,
    )
    rows, total = review_repository.list_reviews(db, prediction_set_id, flt, after_id, page.limit + 1)
    has_more = len(rows) > page.limit
    rows = rows[: page.limit]

    ok_ids = [row.prediction_id for row in rows if row.absa_status == AbsaStatus.ok]
    aspects = review_repository.aspects_by_prediction(db, ok_ids)

    items = [ReviewItem(**_item_fields(row, aspects)) for row in rows]
    next_cursor = encode_cursor(rows[-1].review_id) if has_more else None
    # data_as_of = null: danh sách review đọc trực tiếp bảng review, không qua Gold
    return ApiResponse[ReviewPage](
        data=ReviewPage(items=items, next_cursor=next_cursor, total_count=total),
        meta=Meta(prediction_set_id=prediction_set_id),
    )


def get_review(db: Session, prediction_set_id: str | None, review_uid: str) -> ApiResponse[ReviewDetail]:
    review_id = decode_uid(REVIEW_PREFIX, review_uid)
    row = review_repository.get_review(db, prediction_set_id, review_id) if review_id else None
    if row is None:
        raise AppError(404, "REVIEW_NOT_FOUND", "Không tìm thấy đánh giá này.")

    aspects = review_repository.aspects_by_prediction(db, [row.prediction_id] if row.prediction_id else [])
    product = catalog_repository.get_product(db, row.product_id)
    is_error = row.absa_status in (AbsaStatus.invalid_output, AbsaStatus.model_error)

    detail = ReviewDetail(
        **_item_fields(row, aspects),
        product_name=product.product_name if product else "",
        fetched_at=row.fetched_at,
        predicted_at=row.predicted_at,
        absa_error=row.error_message if is_error else None,
    )
    return ApiResponse[ReviewDetail](data=detail, meta=Meta(prediction_set_id=prediction_set_id))
