from sqlalchemy.orm import Session

from core.ids import PRODUCT_PREFIX, decode_cursor, encode_cursor, encode_uid
from dependencies.common import PageParams
from repositories import alert_repository, system_repository
from schemas.alert_schema import AlertData, AlertItem, AlertScope, AlertSort, AlertStatus
from schemas.base_schema import ApiResponse, Meta
from services.common import resolve_product, validate_category


def list_alerts(
    db: Session,
    prediction_set_id: str | None,
    category_id: str | None,
    product_uid: str | None,
    page: PageParams,
    status: AlertStatus | None = None,
    window: str | None = None,
    sort: AlertSort | None = None,
    direction: str = "asc",
    scope: AlertScope | None = None,
    exclude_status: AlertStatus | None = None,
) -> ApiResponse[AlertData]:
    if category_id:
        validate_category(db, category_id)
    product_id = resolve_product(db, product_uid).product_id if product_uid else None
    # Thứ tự sắp xếp gồm nhiều cột (kỳ, mức độ, tỷ lệ chê) nên cursor mang vị trí (offset), vẫn là mã opaque
    offset = decode_cursor(page.cursor) or 0
    rows, summary = alert_repository.list_alerts(
        db,
        prediction_set_id,
        category_id,
        product_id,
        offset,
        page.limit + 1,
        status,
        window,
        sort,
        direction,
        scope,
        exclude_status,
    )
    has_more = len(rows) > page.limit
    rows = rows[: page.limit]
    next_cursor = encode_cursor(offset + page.limit) if has_more else None

    items = [
        AlertItem(
            alert_id=row.alert_id,
            category_id=row.category_id,
            product_uid=encode_uid(PRODUCT_PREFIX, row.product_id) if row.product_id else None,
            product_name=product_name,
            aspect_id=row.aspect_id,
            window_type=row.window_type,
            window_start=row.window_start,
            support_n=row.support_n,
            negative_count=row.negative_count,
            negative_rate=row.negative_rate,
            baseline=row.baseline_rate,
            status=row.status,
            priority=priority,
            excess_negatives=max(0, round(excess_negatives)),
            reason=row.reason,
        )
        for row, product_name, priority, excess_negatives in rows
    ]
    status_counts = {name: 0 for name in ("emerging", "watch", "insufficient_sample")}
    priority_counts = {name: 0 for name in ("urgent", "act", "watch", "insufficient")}
    for row in summary:
        status_counts[row.status] += row.alert_count
        priority_counts[row.priority] += row.alert_count
    total_count = sum(
        count for name, count in status_counts.items() if (not status or name == status) and name != exclude_status
    )
    data_as_of = max((row.data_as_of for row in summary), default=None) or system_repository.get_latest_data_as_of(
        db, prediction_set_id
    )
    return ApiResponse[AlertData](
        data=AlertData(
            items=items,
            next_cursor=next_cursor,
            total_count=total_count,
            status_counts=status_counts,
            priority_counts=priority_counts,
        ),
        meta=Meta(data_as_of=data_as_of, prediction_set_id=prediction_set_id),
    )
