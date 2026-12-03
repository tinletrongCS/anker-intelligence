from sqlalchemy import and_, case, func, select
from sqlalchemy.orm import Session

from models import Alert, Aspect, Category, Product
from schemas.alert_schema import AlertScope, AlertSort, AlertStatus

_PRIORITY = case(
    (and_(Alert.status == "emerging", Alert.aspect_id == "safety_hazard"), "urgent"),
    (Alert.status == "emerging", "act"),
    (Alert.status == "watch", "watch"),
    else_="insufficient",
)
_PRIORITY_ORDER = case((_PRIORITY == "urgent", 0), (_PRIORITY == "act", 1), (_PRIORITY == "watch", 2), else_=3)
_EXCESS_NEGATIVES = Alert.negative_count - Alert.support_n * func.coalesce(Alert.baseline_rate, 0)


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
    scope: AlertScope | None = None,
    exclude_status: AlertStatus | None = None,
):
    stmt = select(Alert).where(Alert.prediction_set_id == prediction_set_id)
    if scope:
        stmt = stmt.where(Alert.scope == scope)
    if category_id:
        stmt = stmt.where(Alert.category_id == category_id)
    if product_id:
        stmt = stmt.where(Alert.product_id == product_id)
    if window:
        stmt = stmt.where(Alert.window_type == window)
    summary = db.execute(
        stmt.with_only_columns(
            Alert.status,
            _PRIORITY.label("priority"),
            func.count().label("alert_count"),
            func.max(Alert.data_as_of).label("data_as_of"),
        ).group_by(Alert.status, _PRIORITY)
    ).all()
    if status:
        stmt = stmt.where(Alert.status == status)
    if exclude_status:
        stmt = stmt.where(Alert.status != exclude_status)
    stmt = stmt.add_columns(
        Product.product_name, _PRIORITY.label("priority"), _EXCESS_NEGATIVES.label("excess_negatives")
    )
    stmt = stmt.outerjoin(Product, Product.product_id == Alert.product_id)
    if sort == "category":
        stmt = stmt.join(Category, Category.category_id == Alert.category_id)
    if sort == "aspect":
        stmt = stmt.join(Aspect, Aspect.aspect_id == Alert.aspect_id)
    sort_column = {
        "status": _PRIORITY_ORDER,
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
    order = [
        _PRIORITY_ORDER,
        _EXCESS_NEGATIVES.desc(),
        case((Alert.window_type == "28d", 0), else_=1),
        Alert.window_start.desc(),
    ]
    if sort_column is not None:
        order = [(sort_column.desc() if direction == "desc" else sort_column.asc()).nulls_last()]
    stmt = stmt.order_by(*order, Alert.alert_id).offset(offset).limit(limit)
    return list(db.execute(stmt)), summary
