from datetime import datetime

from sqlalchemy import func, select, text
from sqlalchemy.orm import Session

from models import MartReviewWindow, PredictionSet, ReviewRevision


def ping(db: Session) -> None:
    db.execute(text("SELECT 1"))


def get_active_prediction_set_id(db: Session) -> str | None:
    stmt = (
        select(PredictionSet.prediction_set_id)
        .where(PredictionSet.is_active.is_(True))
        .order_by(PredictionSet.created_at.desc())
        .limit(1)
    )
    return db.scalars(stmt).first()


def get_last_ingested_at(db: Session) -> datetime | None:
    return db.scalar(select(func.max(ReviewRevision.ingested_at)))


def get_latest_data_as_of(db: Session, prediction_set_id: str | None) -> datetime | None:
    stmt = select(func.max(MartReviewWindow.data_as_of)).where(MartReviewWindow.prediction_set_id == prediction_set_id)
    return db.scalar(stmt)
