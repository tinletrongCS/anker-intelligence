from sqlalchemy import case, func, select
from sqlalchemy.orm import Session

from models import Alert, Aspect, Category, Product
from schemas.alert_schema import AlertSort, AlertStatus

_STATUS_ORDER = case((Alert.status == "emerging", 0), (Alert.status == "watch", 1), else_=2)


def list_alerts(
    db: Session,
    prediction_set_id: str | None,
    category_id: str | None,
    product_id: int | None,
    offset: int,
    limit: int,
    status: AlertStatus | None = None,
    window: str | None = None,
    sort: AlertSort | None = None,
    direction: str = "asc",
):
    stmt = select(Alert).where(Alert.prediction_set_id == prediction_set_id)
    if category_id:
        stmt = stmt.where(Alert.category_id == category_id)
    if product_id:
        stmt = stmt.where(Alert.product_id == product_id)
    if window:
        stmt = stmt.where(Alert.window_type == window)
    summary = db.execute(
        stmt.with_only_columns(
            Alert.status, func.count().label("alert_count"), func.max(Alert.data_as_of).label("data_as_of")
        ).group_by(Alert.status)
    ).all()
    if status:
        stmt = stmt.where(Alert.status == status)
    stmt = stmt.add_columns(Product.product_name).outerjoin(Product, Product.product_id == Alert.product_id)
    if sort == "category":
        stmt = stmt.join(Category, Category.category_id == Alert.category_id)
    if sort == "aspect":
        stmt = stmt.join(Aspect, Aspect.aspect_id == Alert.aspect_id)
    sort_column = {
        "status": _STATUS_ORDER,
        "aspect": Aspect.display_name,
        "category": Category.display_name,
        "product": Product.product_name,
        "window_start": Alert.window_start,
        "support_n": Alert.support_n,
        "negative_count": Alert.negative_count,
        "negative_rate": Alert.negative_rate,
        "baseline": Alert.baseline_rate,
    }.get(sort)
    # alert_id ở cuối làm thứ tự xác định, để phân trang bằng offset không lặp hay sót dòng
    order = [Alert.window_start.desc(), _STATUS_ORDER, Alert.negative_rate.desc().nulls_last()]
    if sort_column is not None:
        order = [(sort_column.desc() if direction == "desc" else sort_column.asc()).nulls_last()]
    stmt = stmt.order_by(*order, Alert.alert_id).offset(offset).limit(limit)
    return list(db.execute(stmt)), summary
