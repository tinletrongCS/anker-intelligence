"""Hai chế độ chạy test:

- Mặc định: SQLite in-memory, schema tạo từ ORM (Base.metadata.create_all). Không cần Docker.
- Có biến TEST_DATABASE_URL: chạy trên PostgreSQL thật. Mỗi test XÓA schema public rồi áp dụng lại
  database/migrations/*.sql, nên kiểm tra được cả DDL lẫn việc ORM khớp DDL. CI dùng chế độ này.
  Chỉ trỏ TEST_DATABASE_URL vào DB dành riêng cho test.
"""

import os

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import models  # noqa: F401  (đăng ký các bảng vào Base.metadata)
from core.config import normalize_database_url, settings
from database import Base, get_db
from main import app
from scripts.fixtures.seed_data import seed_database
from scripts.init_db import apply_migrations

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")


def _create_test_engine():
    if TEST_DATABASE_URL:
        engine = create_engine(normalize_database_url(TEST_DATABASE_URL))
        apply_migrations(reset=True, engine=engine)
        return engine
    engine = create_engine("sqlite+pysqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(engine)
    with engine.begin() as conn:
        for name in ("002_reference_data.sql", "004_taxonomy_v2.sql"):
            sql = (settings.MIGRATIONS_DIR / name).read_text(encoding="utf-8")
            conn.connection.driver_connection.executescript(sql)
    return engine


@pytest.fixture
def session_factory():
    engine = _create_test_engine()
    yield sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    engine.dispose()


def _make_client(factory) -> TestClient:
    def override_get_db():
        db = factory()
        try:
            yield db
        finally:
            db.close()

    app.dependency_overrides[get_db] = override_get_db
    return TestClient(app)


@pytest.fixture
def client(session_factory):
    with session_factory() as db:
        seed_database(db)
        db.commit()
    with _make_client(session_factory) as test_client:
        yield test_client
    app.dependency_overrides.clear()


@pytest.fixture
def empty_client(session_factory):
    with _make_client(session_factory) as test_client:
        yield test_client
    app.dependency_overrides.clear()


@pytest.fixture
def db(session_factory, client):
    """Session đọc thẳng DB đã seed, để so số liệu API với bảng Gold."""
    with session_factory() as session:
        yield session


def fetch_all(client: TestClient, url: str, **params) -> list[dict]:
    """Đi hết các trang của một endpoint có cursor."""
    items, cursor = [], None
    while True:
        query = {**params, **({"cursor": cursor} if cursor else {})}
        body = client.get(url, params=query).json()
        items += body["data"]["items"]
        cursor = body["data"]["next_cursor"]
        if cursor is None:
            return items
