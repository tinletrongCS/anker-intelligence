"""Bảo vệ DB dùng chung (Supabase): seed không được xóa hay trộn lẫn dữ liệu thật của R1–R3."""

from datetime import UTC, datetime

import pytest
from sqlalchemy import create_engine, func, select

from models import Aspect, PredictionSet, Product, Review, ReviewRevision
from scripts.fixtures.seed_data import clear_seed_data, count_non_seed_rows
from scripts.init_db import apply_migrations, is_local_database


def _add_real_review(db) -> int:
    """Một review "thật" như R1 ghi vào, cùng một prediction set của R3 (chưa active)."""
    db.add(PredictionSet(prediction_set_id="qwen2b_v1", model_name="m", prompt_version="p", taxonomy_version="t"))
    product = Product(product_key="shopee:item_1", category_id="charger", product_name="Sạc thật")
    db.add(product)
    db.flush()
    review = Review(review_key="shopee:rv_1", product_id=product.product_id, category_id="charger")
    db.add(review)
    db.flush()
    revision = ReviewRevision(
        review_id=review.review_id,
        content_hash="sha256:real",
        text="Sạc ổn",
        fetched_at=datetime.now(UTC),
        ingest_mode="live",
    )
    db.add(revision)
    db.flush()
    review.current_revision_id = revision.revision_id
    db.commit()
    return review.review_id


def test_seeded_db_has_no_foreign_rows(db):
    assert count_non_seed_rows(db) == {}


def test_real_data_is_detected(db):
    _add_real_review(db)
    assert count_non_seed_rows(db) == {"review": 1, "dim_product": 1, "prediction_set": 1}


def test_legacy_rows_are_preserved_outside_bi(db, client):
    review_id = _add_real_review(db)
    assert db.get(Review, review_id).category_id == "charger"
    assert len(client.get("/api/v1/products", params={"limit": 100}).json()["data"]["items"]) == 8
    assert len(client.get("/api/v1/reviews", params={"limit": 100}).json()["data"]["items"]) == 41
    active = db.scalars(select(PredictionSet).where(PredictionSet.is_active)).one()
    active.taxonomy_version = "taxonomy_seed_v1"
    db.commit()
    assert client.get("/api/v1/overview").json()["error"]["code"] == "GOLD_NOT_READY"


def test_clear_removes_only_seed_rows(db, client):
    real_id = _add_real_review(db)

    removed = clear_seed_data(db)
    db.commit()

    assert removed == {"reviews": 41, "products": 8, "aspects": 0}
    assert db.scalars(select(Review.review_id)).all() == [real_id]
    assert db.scalar(select(func.count()).select_from(Product)) == 1
    assert db.scalar(select(func.count()).select_from(Aspect)) == 22
    assert db.scalars(select(PredictionSet.prediction_set_id)).all() == ["qwen2b_v1"]
    # Gold minh họa cũng bị xóa, nên API không còn hiển thị số liệu giả
    assert client.get("/api/v1/overview").json()["error"]["code"] == "GOLD_NOT_READY"


@pytest.mark.parametrize(
    ("url", "local"),
    [
        ("postgresql+psycopg://anker:anker@localhost:5436/anker_si", True),
        ("postgresql+psycopg://anker:anker@db:5432/anker_si", True),
        ("postgresql+psycopg://postgres.abc:pw@aws-0-ap-southeast-1.pooler.supabase.com:5432/postgres", False),
    ],
)
def test_local_database_detection(url, local):
    assert is_local_database(create_engine(url)) is local


def test_reset_is_refused_on_remote_database():
    remote = create_engine(
        "postgresql+psycopg://postgres.abc:pw@aws-0-ap-southeast-1.pooler.supabase.com:5432/postgres"
    )
    with pytest.raises(SystemExit, match="Từ chối --reset"):
        apply_migrations(reset=True, engine=remote)
