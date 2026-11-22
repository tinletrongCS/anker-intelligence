from datetime import datetime

from sqlalchemy import Boolean, DateTime, ForeignKey, Text, func
from sqlalchemy.orm import Mapped, mapped_column

from database import Base
from models._types import BigId


class Category(Base):
    __tablename__ = "dim_category"

    category_id: Mapped[str] = mapped_column(Text, primary_key=True)
    display_name: Mapped[str] = mapped_column(Text)


class Product(Base):
    __tablename__ = "dim_product"

    product_id: Mapped[int] = mapped_column(BigId, primary_key=True)
    product_key: Mapped[str] = mapped_column(Text, unique=True)
    category_id: Mapped[str] = mapped_column(ForeignKey("dim_category.category_id"), index=True)
    product_name: Mapped[str] = mapped_column(Text)
    sku: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class Aspect(Base):
    __tablename__ = "dim_aspect"

    aspect_id: Mapped[str] = mapped_column(Text, primary_key=True)
    display_name: Mapped[str] = mapped_column(Text)
    description: Mapped[str | None] = mapped_column(Text)
    taxonomy_version: Mapped[str] = mapped_column(Text)


class AspectApplicability(Base):
    __tablename__ = "aspect_applicability"

    category_id: Mapped[str] = mapped_column(ForeignKey("dim_category.category_id"), primary_key=True)
    aspect_id: Mapped[str] = mapped_column(ForeignKey("dim_aspect.aspect_id"), primary_key=True)
    applicable: Mapped[bool] = mapped_column(Boolean)
