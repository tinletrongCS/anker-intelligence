from sqlalchemy import create_engine
from sqlalchemy.orm import DeclarativeBase, sessionmaker

from core.config import settings

engine = create_engine(settings.DATABASE_URL, pool_pre_ping=True, echo=settings.DB_ECHO)

SessionLocal = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


class Base(DeclarativeBase):
    """Base cho ORM model. Schema thật do database/migrations/*.sql tạo, KHÔNG dùng create_all."""


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
