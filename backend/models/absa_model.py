from datetime import datetime

from sqlalchemy import Boolean, DateTime, ForeignKey, Text, UniqueConstraint, func
from sqlalchemy.orm import Mapped, mapped_column

from database import Base
from models._types import BigId


class PredictionSet(Base):
    """Phiên bản model + prompt + taxonomy. API chỉ đọc kết quả của set is_active."""

    __tablename__ = "prediction_set"

    prediction_set_id: Mapped[str] = mapped_column(Text, primary_key=True)
    model_name: Mapped[str] = mapped_column(Text)
    prompt_version: Mapped[str] = mapped_column(Text)
    taxonomy_version: Mapped[str] = mapped_column(Text)
    is_active: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class AbsaPrediction(Base):
    __tablename__ = "absa_prediction"
    __table_args__ = (UniqueConstraint("revision_id", "prediction_set_id", name="uq_prediction"),)

    prediction_id: Mapped[int] = mapped_column(BigId, primary_key=True)
    revision_id: Mapped[int] = mapped_column(BigId, ForeignKey("review_revision.revision_id", ondelete="CASCADE"))
    prediction_set_id: Mapped[str] = mapped_column(ForeignKey("prediction_set.prediction_set_id"))
    status: Mapped[str] = mapped_column(Text)  # ok | invalid_output | model_error
    error_message: Mapped[str | None] = mapped_column(Text)
    predicted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    stored_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class AbsaAspect(Base):
    """Một aspect được nhắc trong review. Không có dòng nghĩa là NOT_MENTIONED."""

    __tablename__ = "absa_aspect"

    prediction_id: Mapped[int] = mapped_column(
        BigId, ForeignKey("absa_prediction.prediction_id", ondelete="CASCADE"), primary_key=True
    )
    aspect_id: Mapped[str] = mapped_column(ForeignKey("dim_aspect.aspect_id"), primary_key=True)
    sentiment: Mapped[str] = mapped_column(Text)  # positive | negative | neutral | mixed
    evidence_text: Mapped[str | None] = mapped_column(Text)
    evidence_grounded: Mapped[bool] = mapped_column(Boolean, default=False)
