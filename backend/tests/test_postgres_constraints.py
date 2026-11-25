"""Ràng buộc chỉ có trên PostgreSQL mà R1/R2 dựa vào để chạy lại không đếm trùng.

Chỉ chạy khi đặt TEST_DATABASE_URL (CI job "Backend · migration + test (PostgreSQL 16)").
Các câu SQL upsert ở đây giống phần gợi ý cho R1 trong README.
"""

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from tests.conftest import TEST_DATABASE_URL

pytestmark = pytest.mark.skipif(not TEST_DATABASE_URL, reason="cần PostgreSQL (đặt TEST_DATABASE_URL)")


def _expect_integrity_error(db, sql: str) -> None:
    with pytest.raises(IntegrityError):
        db.execute(text(sql))
    db.rollback()


def test_gold_unique_key_treats_nulls_as_equal(db):
    """Ghi lại dòng window 'all' / scope 'all' lần 2 phải bị chặn (UNIQUE NULLS NOT DISTINCT)."""
    _expect_integrity_error(
        db,
        """
        INSERT INTO mart_review_window (window_type, window_start, scope, category_id, product_id, prediction_set_id,
            review_count, text_review_count, predicted_count, pending_count, error_count, data_as_of)
        VALUES ('all', NULL, 'all', NULL, NULL, 'ps_seed_v2', 1, 1, 1, 0, 0, now())
        """,
    )


def test_gold_scope_must_match_keys(db):
    _expect_integrity_error(
        db,
        """
        INSERT INTO mart_review_window (window_type, window_start, scope, category_id, product_id, prediction_set_id,
            review_count, text_review_count, predicted_count, pending_count, error_count, data_as_of)
        VALUES ('all', NULL, 'product', 'wired_charger', NULL, 'ps_seed_v2', 1, 1, 1, 0, 0, now())
        """,
    )


def test_gold_counts_must_be_consistent(db):
    _expect_integrity_error(
        db,
        """
        INSERT INTO mart_aspect_window (window_type, window_start, scope, category_id, product_id, aspect_id,
            prediction_set_id, text_review_count, mention_count, negative_count, data_as_of)
        VALUES ('week', DATE '2020-01-06', 'all', NULL, NULL, 'durability', 'ps_seed_v2', 5, 2, 3, now())
        """,
    )


def test_same_revision_is_not_inserted_twice(db):
    row = db.execute(
        text(
            """
            INSERT INTO review_revision (review_id, content_hash, "text", fetched_at, ingest_mode)
            SELECT review_id, content_hash, "text", now(), 'live' FROM review_revision ORDER BY revision_id LIMIT 1
            ON CONFLICT (review_id, content_hash) DO NOTHING
            RETURNING revision_id
            """
        )
    ).first()
    assert row is None
    db.rollback()


def test_has_text_is_generated_by_database(db):
    has_text = db.execute(
        text(
            """
            INSERT INTO review_revision (review_id, content_hash, "text", fetched_at, ingest_mode)
            VALUES (1, 'sha256:only-spaces', '   ', now(), 'live')
            RETURNING has_text
            """
        )
    ).scalar_one()
    assert has_text is False
    db.rollback()


def test_error_result_does_not_overwrite_ok(db):
    upsert = """
        INSERT INTO absa_prediction (revision_id, prediction_set_id, status, error_message, predicted_at)
        VALUES (:revision_id, 'ps_seed_v2', :status, :error, now())
        ON CONFLICT (revision_id, prediction_set_id) DO UPDATE
        SET status = EXCLUDED.status, error_message = EXCLUDED.error_message, predicted_at = EXCLUDED.predicted_at
        WHERE absa_prediction.status <> 'ok'
    """
    ok_revision = db.execute(text("SELECT revision_id FROM absa_prediction WHERE status = 'ok' LIMIT 1")).scalar_one()
    err_revision = db.execute(
        text("SELECT revision_id FROM absa_prediction WHERE status = 'invalid_output' LIMIT 1")
    ).scalar_one()

    db.execute(text(upsert), {"revision_id": ok_revision, "status": "model_error", "error": "timeout"})
    db.execute(text(upsert), {"revision_id": err_revision, "status": "ok", "error": None})

    status_of = "SELECT status FROM absa_prediction WHERE revision_id = :r AND prediction_set_id = 'ps_seed_v2'"
    assert db.execute(text(status_of), {"r": ok_revision}).scalar_one() == "ok"
    assert db.execute(text(status_of), {"r": err_revision}).scalar_one() == "ok"
    db.rollback()


def test_only_one_active_prediction_set(db):
    _expect_integrity_error(
        db,
        """
        INSERT INTO prediction_set (prediction_set_id, model_name, prompt_version, taxonomy_version, is_active)
        VALUES ('ps_other', 'x', 'v1', 'v1', true)
        """,
    )
