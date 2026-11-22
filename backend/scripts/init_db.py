"""Tạo hoặc cập nhật schema PostgreSQL từ database/migrations/*.sql.

Đáp ứng W01: "Tạo DB mới bằng một lệnh". Chạy trong thư mục backend/:

    python -m scripts.init_db           # áp dụng các migration chưa chạy
    python -m scripts.init_db --reset   # XÓA toàn bộ schema public rồi tạo lại (chỉ dùng ở máy dev)
"""

import argparse
import logging

from sqlalchemy import Engine

from core.config import settings
from database import engine as default_engine

logger = logging.getLogger("init_db")

TRACKING_TABLE = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version    TEXT PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""


def apply_migrations(reset: bool = False, engine: Engine = default_engine) -> list[str]:
    if engine.dialect.name != "postgresql":
        raise SystemExit(f"init_db chỉ dành cho PostgreSQL, DATABASE_URL đang dùng '{engine.dialect.name}'.")
    files = sorted(settings.MIGRATIONS_DIR.glob("*.sql"))
    if not files:
        raise SystemExit(f"Không thấy file .sql trong {settings.MIGRATIONS_DIR}")

    applied: list[str] = []
    # Dùng thẳng kết nối psycopg: một file .sql có nhiều câu lệnh, mỗi file chạy trong một transaction
    raw = engine.raw_connection()
    try:
        with raw.cursor() as cur:
            if reset:
                cur.execute("DROP SCHEMA public CASCADE")
                cur.execute("CREATE SCHEMA public")
            cur.execute(TRACKING_TABLE)
            cur.execute("SELECT version FROM schema_migrations")
            done = {row[0] for row in cur.fetchall()}
        raw.commit()

        for path in files:
            if path.name in done:
                continue
            with raw.cursor() as cur:
                cur.execute(path.read_text(encoding="utf-8"))
                cur.execute("INSERT INTO schema_migrations (version) VALUES (%s)", (path.name,))
            raw.commit()
            applied.append(path.name)
            logger.info("Đã áp dụng %s", path.name)
    except Exception:
        raw.rollback()
        raise
    finally:
        raw.close()
    return applied


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--reset", action="store_true", help="xóa schema public rồi tạo lại từ đầu")
    args = parser.parse_args()

    applied = apply_migrations(reset=args.reset)
    logger.info("Schema đã cập nhật. Migration mới chạy: %s", ", ".join(applied) or "không có")


if __name__ == "__main__":
    main()
