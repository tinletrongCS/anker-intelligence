"""Bảng Gold do R2 (Spark batch) ghi. API chỉ đọc, không tự tính lại KPI."""

from datetime import date, datetime

from sqlalchemy import Date, DateTime, Float, ForeignKey, Integer, Text
from sqlalchemy.orm import Mapped, mapped_column

from database import Base
from models._types import BigId


class MartReviewWindow(Base):
    __tablename__ = "mart_review_window"

    row_id: Mapped[int] = mapped_column(BigId, primary_key=True)
    window_type: Mapped[str] = mapped_column(Text)  # all | week | 28d
    window_start: Mapped[date | None] = mapped_column(Date)
    scope: Mapped[str] = mapped_column(Text)  # all | category | product
    category_id: Mapped[str | None] = mapped_column(ForeignKey("dim_category.category_id"))
    product_id: Mapped[int | None] = mapped_column(BigId, ForeignKey("dim_product.product_id"))
    prediction_set_id: Mapped[str] = mapped_column(ForeignKey("prediction_set.prediction_set_id"))
    review_count: Mapped[int] = mapped_column(Integer)
    text_review_count: Mapped[int] = mapped_column(Integer)
    predicted_count: Mapped[int] = mapped_column(Integer)
    pending_count: Mapped[int] = mapped_column(Integer)
    error_count: Mapped[int] = mapped_column(Integer)
    predicted_coverage: Mapped[float | None] = mapped_column(Float)
    data_as_of: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    run_id: Mapped[int | None] = mapped_column(BigId, ForeignKey("pipeline_run.run_id"))


class MartAspectWindow(Base):
    __tablename__ = "mart_aspect_window"

    row_id: Mapped[int] = mapped_column(BigId, primary_key=True)
    window_type: Mapped[str] = mapped_column(Text)
    window_start: Mapped[date | None] = mapped_column(Date)
    scope: Mapped[str] = mapped_column(Text)
    category_id: Mapped[str | None] = mapped_column(ForeignKey("dim_category.category_id"))
    product_id: Mapped[int | None] = mapped_column(BigId, ForeignKey("dim_product.product_id"))
    aspect_id: Mapped[str] = mapped_column(ForeignKey("dim_aspect.aspect_id"))
    prediction_set_id: Mapped[str] = mapped_column(ForeignKey("prediction_set.prediction_set_id"))
    text_review_count: Mapped[int] = mapped_column(Integer)
    mention_count: Mapped[int] = mapped_column(Integer)
    negative_count: Mapped[int] = mapped_column(Integer)
    negative_rate: Mapped[float | None] = mapped_column(Float)
    complaint_prevalence: Mapped[float | None] = mapped_column(Float)
    data_as_of: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    run_id: Mapped[int | None] = mapped_column(BigId, ForeignKey("pipeline_run.run_id"))


class Alert(Base):
    __tablename__ = "alert"

    alert_id: Mapped[int] = mapped_column(BigId, primary_key=True)
    window_type: Mapped[str] = mapped_column(Text)  # week | 28d
    window_start: Mapped[date] = mapped_column(Date)
    scope: Mapped[str] = mapped_column(Text)  # category | product
    category_id: Mapped[str] = mapped_column(ForeignKey("dim_category.category_id"))
    product_id: Mapped[int | None] = mapped_column(BigId, ForeignKey("dim_product.product_id"))
    aspect_id: Mapped[str] = mapped_column(ForeignKey("dim_aspect.aspect_id"))
    prediction_set_id: Mapped[str] = mapped_column(ForeignKey("prediction_set.prediction_set_id"))
    support_n: Mapped[int] = mapped_column(Integer)
    negative_count: Mapped[int] = mapped_column(Integer)
    negative_rate: Mapped[float | None] = mapped_column(Float)
    baseline_rate: Mapped[float | None] = mapped_column(Float)
    status: Mapped[str] = mapped_column(Text)  # emerging | watch | insufficient_sample
    reason: Mapped[str] = mapped_column(Text)
    data_as_of: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    run_id: Mapped[int | None] = mapped_column(BigId, ForeignKey("pipeline_run.run_id"))
