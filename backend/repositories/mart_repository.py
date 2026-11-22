"""Đọc bảng Gold (mart_*). Lọc đúng dòng R2 đã tính sẵn; không cộng gộp, không chia lại tỷ lệ."""

from sqlalchemy import select
from sqlalchemy.orm import Session

from models import MartAspectWindow, MartReviewWindow


def get_overall_review_window(db: Session, prediction_set_id: str | None) -> MartReviewWindow | None:
    stmt = select(MartReviewWindow).where(
        MartReviewWindow.window_type == "all",
        MartReviewWindow.scope == "all",
        MartReviewWindow.prediction_set_id == prediction_set_id,
    )
    return db.scalars(stmt).first()


def top_complaints(db: Session, prediction_set_id: str | None, limit: int) -> list[MartAspectWindow]:
    stmt = (
        select(MartAspectWindow)
        .where(
            MartAspectWindow.window_type == "all",
            MartAspectWindow.scope == "all",
            MartAspectWindow.prediction_set_id == prediction_set_id,
            MartAspectWindow.negative_count > 0,
        )
        .order_by(
            MartAspectWindow.negative_count.desc(),
            MartAspectWindow.mention_count.desc(),
            MartAspectWindow.aspect_id,
        )
        .limit(limit)
    )
    return list(db.scalars(stmt))


def aspect_matrix(db: Session, prediction_set_id: str | None, category_id: str | None) -> list[MartAspectWindow]:
    stmt = select(MartAspectWindow).where(
        MartAspectWindow.window_type == "all",
        MartAspectWindow.scope == "category",
        MartAspectWindow.prediction_set_id == prediction_set_id,
    )
    if category_id:
        stmt = stmt.where(MartAspectWindow.category_id == category_id)
    stmt = stmt.order_by(MartAspectWindow.category_id, MartAspectWindow.aspect_id)
    return list(db.scalars(stmt))


def product_aspects(
    db: Session, prediction_set_id: str | None, product_id: int, window_type: str
) -> list[MartAspectWindow]:
    stmt = (
        select(MartAspectWindow)
        .where(
            MartAspectWindow.window_type == window_type,
            MartAspectWindow.scope == "product",
            MartAspectWindow.product_id == product_id,
            MartAspectWindow.prediction_set_id == prediction_set_id,
        )
        .order_by(MartAspectWindow.window_start, MartAspectWindow.aspect_id)
    )
    return list(db.scalars(stmt))
