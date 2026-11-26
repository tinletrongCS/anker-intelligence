from sqlalchemy import case, select
from sqlalchemy.orm import Session

from models import Alert

_STATUS_ORDER = case((Alert.status == "emerging", 0), (Alert.status == "watch", 1), else_=2)


def list_alerts(
    db: Session,
    prediction_set_id: str | None,
    category_id: str | None,
    product_id: int | None,
    offset: int,
    limit: int,
) -> list[Alert]:
    stmt = select(Alert).where(Alert.prediction_set_id == prediction_set_id)
    if category_id:
        stmt = stmt.where(Alert.category_id == category_id)
    if product_id:
        stmt = stmt.where(Alert.product_id == product_id)
    # alert_id ở cuối làm thứ tự xác định, để phân trang bằng offset không lặp hay sót dòng
    stmt = (
        stmt.order_by(Alert.window_start.desc(), _STATUS_ORDER, Alert.negative_rate.desc().nulls_last(), Alert.alert_id)
        .offset(offset)
        .limit(limit)
    )
    return list(db.scalars(stmt))
