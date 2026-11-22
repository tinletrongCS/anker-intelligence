from datetime import datetime

from sqlalchemy import Boolean, Computed, DateTime, ForeignKey, SmallInteger, Text, UniqueConstraint, func
from sqlalchemy.orm import Mapped, mapped_column

from database import Base
from models._types import BigId


class Review(Base):
    """Một review duy nhất theo review_key; nội dung nằm ở revision hiện hành."""

    __tablename__ = "review"

    review_id: Mapped[int] = mapped_column(BigId, primary_key=True)
    review_key: Mapped[str] = mapped_column(Text, unique=True)
    product_id: Mapped[int] = mapped_column(BigId, ForeignKey("dim_product.product_id"), index=True)
    category_id: Mapped[str] = mapped_column(ForeignKey("dim_category.category_id"), index=True)
    review_created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    current_revision_id: Mapped[int | None] = mapped_column(
        BigId, ForeignKey("review_revision.revision_id", use_alter=True, name="fk_review_current_revision")
    )
    first_ingested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class ReviewRevision(Base):
    """Mỗi content_hash khác nhau của cùng review_key là một revision."""

    __tablename__ = "review_revision"
    __table_args__ = (UniqueConstraint("review_id", "content_hash", name="uq_revision"),)

    revision_id: Mapped[int] = mapped_column(BigId, primary_key=True)
    review_id: Mapped[int] = mapped_column(BigId, ForeignKey("review.review_id", ondelete="CASCADE"), index=True)
    content_hash: Mapped[str] = mapped_column(Text)
    text: Mapped[str | None] = mapped_column(Text)
    # Cột do DB tự tính (GENERATED ... STORED), không ghi từ code
    has_text: Mapped[bool] = mapped_column(
        Boolean, Computed("""length(trim(coalesce("text", ''))) > 0""", persisted=True)
    )
    rating: Mapped[int | None] = mapped_column(SmallInteger)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    ingested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    ingest_mode: Mapped[str] = mapped_column(Text)
    first_event_id: Mapped[str | None] = mapped_column(Text)
