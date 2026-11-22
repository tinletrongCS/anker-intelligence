import logging

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from core.config import settings
from repositories import review_repository, system_repository
from schemas.base_schema import ApiResponse, Meta
from schemas.system_schema import FreshnessData, HealthData

logger = logging.getLogger(__name__)


def health(db: Session) -> ApiResponse[HealthData]:
    try:
        system_repository.ping(db)
        database = "ok"
    except SQLAlchemyError as exc:
        logger.warning("Health check: DB ping failed: %s", exc)
        database = "unavailable"

    data = HealthData(status="ok" if database == "ok" else "degraded", service=settings.SERVICE_NAME, database=database)
    return ApiResponse[HealthData](data=data, meta=Meta())


def freshness(db: Session, prediction_set_id: str | None) -> ApiResponse[FreshnessData]:
    data_as_of = system_repository.get_latest_data_as_of(db, prediction_set_id)
    data = FreshnessData(
        last_ingested_at=system_repository.get_last_ingested_at(db),
        data_as_of=data_as_of,
        pending_count=review_repository.count_pending(db, prediction_set_id),
    )
    return ApiResponse[FreshnessData](data=data, meta=Meta(data_as_of=data_as_of, prediction_set_id=prediction_set_id))
