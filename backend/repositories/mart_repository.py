"""Đọc bảng Gold (mart_*). Lọc đúng dòng R2 đã tính sẵn; không cộng gộp, không chia lại tỷ lệ."""

from sqlalchemy import Select, select
from sqlalchemy.orm import Session

from models import MartAspectWindow, MartReviewWindow


def _scope_filter(stmt: Select, model, category_id: str | None) -> Select:
    """Không có category_id thì đọc dòng scope 'all'; có thì đọc dòng scope 'category' của ngành đó."""
    if category_id:
        return stmt.where(model.scope == "category", model.category_id == category_id)
    return stmt.where(model.scope == "all")


def get_overall_review_window(db: Session, prediction_set_id: str | None) -> MartReviewWindow | None:
    return get_review_window(db, prediction_set_id, None)


def get_review_window(db: Session, prediction_set_id: str | None, category_id: str | None) -> MartReviewWindow | None:
    stmt = select(MartReviewWindow).where(
        MartReviewWindow.window_type == "all",
        MartReviewWindow.prediction_set_id == prediction_set_id,
    )
    return db.scalars(_scope_filter(stmt, MartReviewWindow, category_id)).first()


def top_complaints(
    db: Session, prediction_set_id: str | None, limit: int, category_id: str | None = None
) -> list[MartAspectWindow]:
    stmt = select(MartAspectWindow).where(
        MartAspectWindow.window_type == "all",
        MartAspectWindow.prediction_set_id == prediction_set_id,
        MartAspectWindow.negative_count > 0,
    )
    stmt = (
        _scope_filter(stmt, MartAspectWindow, category_id)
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


def review_trend(
    db: Session, prediction_set_id: str | None, window_type: str, category_id: str | None
) -> list[MartReviewWindow]:
    stmt = select(MartReviewWindow).where(
        MartReviewWindow.window_type == window_type,
        MartReviewWindow.prediction_set_id == prediction_set_id,
    )
    stmt = _scope_filter(stmt, MartReviewWindow, category_id).order_by(MartReviewWindow.window_start)
    return list(db.scalars(stmt))


def aspect_trend(
    db: Session,
    prediction_set_id: str | None,
    window_type: str,
    category_id: str | None,
    aspect_id: str | None,
) -> list[MartAspectWindow]:
    stmt = select(MartAspectWindow).where(
        MartAspectWindow.window_type == window_type,
        MartAspectWindow.prediction_set_id == prediction_set_id,
    )
    if aspect_id:
        stmt = stmt.where(MartAspectWindow.aspect_id == aspect_id)
    stmt = _scope_filter(stmt, MartAspectWindow, category_id).order_by(
        MartAspectWindow.window_start, MartAspectWindow.aspect_id
    )
    return list(db.scalars(stmt))
