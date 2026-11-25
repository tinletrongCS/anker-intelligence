from pathlib import Path

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# backend/core/config.py -> parents[2] là thư mục project/ (trong Docker là "/")
PROJECT_ROOT = Path(__file__).resolve().parents[2]


def normalize_database_url(url: str) -> str:
    """Render cấp URL dạng postgresql:// (hoặc postgres://); SQLAlchemy cần chỉ rõ driver psycopg v3."""
    for prefix in ("postgres://", "postgresql://"):
        if url.startswith(prefix):
            return "postgresql+psycopg://" + url[len(prefix) :]
    return url


class Settings(BaseSettings):
    PROJECT_NAME: str = "Anker Seller Intelligence API"
    SERVICE_NAME: str = "anker-si-api"
    API_PREFIX: str = "/api/v1"

    # Mặc định trỏ tới Postgres của docker-compose (cổng 5436 trên máy host)
    DATABASE_URL: str = "postgresql+psycopg://anker:anker@localhost:5436/anker_si"
    DB_ECHO: bool = False
    MIGRATIONS_DIR: Path = PROJECT_ROOT / "database" / "migrations"

    # Vite dev 5173 (5174 khi 5173 bận), vite preview 4173, Streamlit 8501. Production đặt qua biến môi trường.
    CORS_ORIGINS: list[str] = [
        "http://localhost:5173",
        "http://localhost:5174",
        "http://localhost:4173",
        "http://localhost:8501",
    ]

    DEFAULT_PAGE_LIMIT: int = 20
    MAX_PAGE_LIMIT: int = 100
    TOP_COMPLAINTS_LIMIT: int = 5

    # Dùng khi bảng prediction_set chưa có dòng is_active (R3 chưa khai báo)
    DEFAULT_PREDICTION_SET_ID: str | None = None

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    @field_validator("DATABASE_URL")
    @classmethod
    def _use_psycopg_driver(cls, value: str) -> str:
        return normalize_database_url(value)


settings = Settings()
