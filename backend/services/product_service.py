from sqlalchemy.orm import Session

from core.ids import PRODUCT_PREFIX, decode_cursor, encode_cursor, encode_uid
from dependencies.common import PageParams
from repositories import catalog_repository, mart_repository
from schemas.base_schema import ApiResponse, Meta, Page
from schemas.enums import AggWindow
from schemas.product_schema import ProductAspectItem, ProductAspectsData, ProductItem
from services.common import require_gold, resolve_product, validate_category


def list_products(
    db: Session, prediction_set_id: str | None, category_id: str | None, page: PageParams
) -> ApiResponse[Page[ProductItem]]:
    if category_id:
        validate_category(db, category_id)
    after_id = decode_cursor(page.cursor)

    # Lấy dư 1 dòng để biết còn trang sau hay không
    rows = catalog_repository.list_products(db, prediction_set_id, category_id, after_id, page.limit + 1)
    has_more = len(rows) > page.limit
    rows = rows[: page.limit]

    items = [
        ProductItem(
            product_uid=encode_uid(PRODUCT_PREFIX, row.Product.product_id),
            product_name=row.Product.product_name,
            category_id=row.Product.category_id,
            review_count=row.review_count,
            text_review_count=row.text_review_count,
            predicted_coverage=row.predicted_coverage,
        )
        for row in rows
    ]
    next_cursor = encode_cursor(rows[-1].Product.product_id) if has_more else None
    data_as_of = max((row.data_as_of for row in rows if row.data_as_of), default=None)

    return ApiResponse[Page[ProductItem]](
        data=Page[ProductItem](items=items, next_cursor=next_cursor),
        meta=Meta(data_as_of=data_as_of, prediction_set_id=prediction_set_id),
    )


def get_product_aspects(
    db: Session, prediction_set_id: str | None, product_uid: str, window: AggWindow
) -> ApiResponse[ProductAspectsData]:
    product = resolve_product(db, product_uid)
    overall = require_gold(db, prediction_set_id)
    rows = mart_repository.product_aspects(db, prediction_set_id, product.product_id, window.value)

    data = ProductAspectsData(
        product_uid=encode_uid(PRODUCT_PREFIX, product.product_id),
        product_name=product.product_name,
        category_id=product.category_id,
        window=window,
        items=[ProductAspectItem.model_validate(row) for row in rows],
    )
    return ApiResponse[ProductAspectsData](
        data=data, meta=Meta(data_as_of=overall.data_as_of, prediction_set_id=prediction_set_id)
    )
