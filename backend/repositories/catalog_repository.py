from sqlalchemy import Row, and_, select
from sqlalchemy.orm import Session

from models import Aspect, AspectApplicability, Category, MartReviewWindow, Product


def category_exists(db: Session, category_id: str) -> bool:
    return db.get(Category, category_id) is not None


def list_categories(db: Session) -> list[Category]:
    return list(db.scalars(select(Category).order_by(Category.category_id)))


def list_aspects(db: Session) -> list[Aspect]:
    return list(db.scalars(select(Aspect).order_by(Aspect.aspect_id)))


def list_applicable_pairs(db: Session) -> list[Row]:
    stmt = (
        select(AspectApplicability.category_id, AspectApplicability.aspect_id)
        .where(AspectApplicability.applicable.is_(True))
        .order_by(AspectApplicability.category_id, AspectApplicability.aspect_id)
    )
    return list(db.execute(stmt).all())


def get_product(db: Session, product_id: int) -> Product | None:
    return db.get(Product, product_id)


def list_products(
    db: Session,
    prediction_set_id: str | None,
    category_id: str | None,
    after_product_id: int | None,
    limit: int,
) -> list[Row]:
    """Sản phẩm kèm số liệu Gold toàn thời gian (window 'all', scope 'product').

    LEFT JOIN để sản phẩm chưa có Gold vẫn hiện, với số liệu NULL thay vì 0.
    """
    mart = MartReviewWindow
    stmt = (
        select(Product, mart.review_count, mart.text_review_count, mart.predicted_coverage, mart.data_as_of)
        .outerjoin(
            mart,
            and_(
                mart.product_id == Product.product_id,
                mart.window_type == "all",
                mart.scope == "product",
                mart.prediction_set_id == prediction_set_id,
            ),
        )
        .order_by(Product.product_id)
        .limit(limit)
    )
    if category_id:
        stmt = stmt.where(Product.category_id == category_id)
    if after_product_id:
        stmt = stmt.where(Product.product_id > after_product_id)
    return list(db.execute(stmt).all())
