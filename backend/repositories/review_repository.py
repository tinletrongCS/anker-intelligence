"""Đọc review + trạng thái ABSA của revision hiện hành.

absa_status được suy ra tại chỗ, không lưu thành cột:
  - revision không có text           -> not_applicable
  - chưa có prediction cho set active -> pending   (KHÔNG coi là neutral)
  - có prediction                     -> status của prediction (ok / invalid_output / model_error)
"""

from collections import defaultdict
from dataclasses import dataclass

from sqlalchemy import Row, Select, and_, case, func, not_, select
from sqlalchemy.orm import Session

from core.taxonomy import CATEGORY_ASPECTS
from models import AbsaAspect, AbsaPrediction, Review, ReviewRevision


@dataclass(frozen=True)
class ReviewFilter:
    category_id: str | None = None
    product_id: int | None = None
    aspect_id: str | None = None
    sentiment: str | None = None
    status: str | None = None


def _absa_status():
    return case(
        (not_(ReviewRevision.has_text), "not_applicable"),
        (AbsaPrediction.prediction_id.is_(None), "pending"),
        else_=AbsaPrediction.status,
    )


def _current_reviews(prediction_set_id: str | None, status_expr) -> Select:
    return (
        select(
            Review.review_id,
            Review.product_id,
            Review.category_id,
            Review.review_created_at,
            ReviewRevision.revision_id,
            ReviewRevision.text,
            ReviewRevision.rating,
            ReviewRevision.fetched_at,
            AbsaPrediction.prediction_id,
            AbsaPrediction.predicted_at,
            AbsaPrediction.error_message,
            status_expr.label("absa_status"),
        )
        .where(Review.category_id.in_(CATEGORY_ASPECTS))
        .join(ReviewRevision, ReviewRevision.revision_id == Review.current_revision_id)
        .outerjoin(
            AbsaPrediction,
            and_(
                AbsaPrediction.revision_id == ReviewRevision.revision_id,
                AbsaPrediction.prediction_set_id == prediction_set_id,
            ),
        )
    )


def list_reviews(
    db: Session,
    prediction_set_id: str | None,
    flt: ReviewFilter,
    after_review_id: int | None,
    limit: int,
) -> tuple[list[Row], int]:
    status_expr = _absa_status()
    stmt = _current_reviews(prediction_set_id, status_expr)

    if flt.category_id:
        stmt = stmt.where(Review.category_id == flt.category_id)
    if flt.product_id:
        stmt = stmt.where(Review.product_id == flt.product_id)
    if flt.status:
        stmt = stmt.where(status_expr == flt.status)
    if flt.aspect_id or flt.sentiment:
        # Chỉ review đã phân tích ok mới có aspect/sentiment để lọc
        conditions = [AbsaAspect.prediction_id == AbsaPrediction.prediction_id]
        if flt.aspect_id:
            conditions.append(AbsaAspect.aspect_id == flt.aspect_id)
        if flt.sentiment:
            conditions.append(AbsaAspect.sentiment == flt.sentiment)
        stmt = stmt.where(status_expr == "ok", select(AbsaAspect.prediction_id).where(*conditions).exists())
    total = db.scalar(select(func.count()).select_from(stmt.subquery())) or 0
    if after_review_id:
        stmt = stmt.where(Review.review_id < after_review_id)

    stmt = stmt.order_by(Review.review_id.desc()).limit(limit)
    return list(db.execute(stmt).all()), total


def taxonomy_activity(db: Session, prediction_set_id: str | None):
    current = _current_reviews(prediction_set_id, _absa_status()).subquery()
    categories = select(
        current.c.category_id,
        func.count().label("review_count"),
        func.count().filter(current.c.absa_status == "pending").label("pending_count"),
    ).group_by(current.c.category_id)
    mentions = (
        select(
            current.c.category_id,
            AbsaAspect.aspect_id,
            func.count().label("mention_count"),
            func.count().filter(AbsaAspect.sentiment == "positive").label("positive_count"),
            func.count().filter(AbsaAspect.sentiment == "negative").label("negative_count"),
        )
        .join_from(current, AbsaAspect, AbsaAspect.prediction_id == current.c.prediction_id)
        .where(current.c.absa_status == "ok")
        .group_by(current.c.category_id, AbsaAspect.aspect_id)
    )
    return db.execute(categories).mappings().all(), db.execute(mentions).mappings().all()


def get_review(db: Session, prediction_set_id: str | None, review_id: int) -> Row | None:
    stmt = _current_reviews(prediction_set_id, _absa_status()).where(Review.review_id == review_id)
    return db.execute(stmt).first()


def aspects_by_prediction(db: Session, prediction_ids: list[int]) -> dict[int, list[AbsaAspect]]:
    """Lấy aspect của nhiều prediction trong một truy vấn (tránh N+1)."""
    if not prediction_ids:
        return {}
    stmt = (
        select(AbsaAspect)
        .where(AbsaAspect.prediction_id.in_(prediction_ids))
        .order_by(AbsaAspect.prediction_id, AbsaAspect.aspect_id)
    )
    grouped: dict[int, list[AbsaAspect]] = defaultdict(list)
    for aspect in db.scalars(stmt):
        grouped[aspect.prediction_id].append(aspect)
    return grouped


def count_pending(db: Session, prediction_set_id: str | None) -> int:
    stmt = (
        select(func.count(Review.review_id))
        .where(Review.category_id.in_(CATEGORY_ASPECTS))
        .join(ReviewRevision, ReviewRevision.revision_id == Review.current_revision_id)
        .outerjoin(
            AbsaPrediction,
            and_(
                AbsaPrediction.revision_id == ReviewRevision.revision_id,
                AbsaPrediction.prediction_set_id == prediction_set_id,
            ),
        )
        .where(ReviewRevision.has_text, AbsaPrediction.prediction_id.is_(None))
    )
    return db.scalar(stmt) or 0
