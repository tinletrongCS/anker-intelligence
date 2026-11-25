from datetime import datetime

from sqlalchemy import func, select, text
from sqlalchemy.orm import Session

from core.taxonomy import CATEGORY_ASPECTS, TAXONOMY_VERSION
from models import MartReviewWindow, PredictionSet, Review, ReviewRevision


def ping(db: Session) -> None:
    db.execute(text("SELECT 1"))


def get_active_prediction_set_id(db: Session, fallback_id: str | None = None) -> str | None:
    stmt = (
        select(PredictionSet)
        .where(PredictionSet.is_active.is_(True) | (PredictionSet.prediction_set_id == fallback_id))
        .order_by(PredictionSet.is_active.desc(), PredictionSet.created_at.desc())
        .limit(1)
    )
    selected = db.scalars(stmt).first()
    return selected.prediction_set_id if selected and selected.taxonomy_version == TAXONOMY_VERSION else None


def get_last_ingested_at(db: Session) -> datetime | None:
    return db.scalar(
        select(func.max(ReviewRevision.ingested_at))
        .join(Review, Review.review_id == ReviewRevision.review_id)
        .where(Review.category_id.in_(CATEGORY_ASPECTS))
    )


def get_latest_data_as_of(db: Session, prediction_set_id: str | None) -> datetime | None:
    stmt = select(func.max(MartReviewWindow.data_as_of)).where(MartReviewWindow.prediction_set_id == prediction_set_id)
    return db.scalar(stmt)
