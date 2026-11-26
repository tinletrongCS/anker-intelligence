"""Các bước kiểm tra dùng chung giữa nhiều service."""

from sqlalchemy.orm import Session

from core.errors import AppError
from core.ids import PRODUCT_PREFIX, decode_uid
from models import MartReviewWindow, Product
from repositories import catalog_repository, mart_repository


def require_gold(db: Session, prediction_set_id: str | None) -> MartReviewWindow:
    """Màn KPI chỉ hiển thị khi R2 đã ghi Gold cho prediction set đang dùng."""
    overall = mart_repository.get_overall_review_window(db, prediction_set_id)
    if overall is None:
        raise AppError(
            503,
            "GOLD_NOT_READY",
            "Chưa có số liệu Gold cho phiên bản AI đang dùng. "
            "R2 cần chạy data_engineer/src/sync_silver_to_public_gold.py (README mục 9).",
        )
    return overall


def resolve_product(db: Session, product_uid: str) -> Product:
    product_id = decode_uid(PRODUCT_PREFIX, product_uid)
    product = catalog_repository.get_product(db, product_id) if product_id else None
    if product is None:
        raise AppError(404, "PRODUCT_NOT_FOUND", "Không tìm thấy sản phẩm này.")
    return product


def validate_category(db: Session, category_id: str) -> None:
    if not catalog_repository.category_exists(db, category_id):
        raise AppError(
            422,
            "INVALID_PARAMETER",
            "Tham số không hợp lệ. Hãy chọn lại điều kiện lọc.",
            [{"field": "category_id", "message": f"Không có nhóm sản phẩm '{category_id}'"}],
        )
