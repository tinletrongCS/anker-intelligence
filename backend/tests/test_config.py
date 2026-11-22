import pytest

from core.config import normalize_database_url


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("postgresql://u:p@host:5432/db", "postgresql+psycopg://u:p@host:5432/db"),  # Render
        ("postgres://u:p@host/db", "postgresql+psycopg://u:p@host/db"),
        ("postgresql+psycopg://u:p@localhost:5433/db", "postgresql+psycopg://u:p@localhost:5433/db"),
        ("sqlite+pysqlite://", "sqlite+pysqlite://"),
    ],
)
def test_database_url_uses_psycopg_driver(raw, expected):
    assert normalize_database_url(raw) == expected
