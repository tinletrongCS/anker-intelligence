from pydantic import BaseModel

from schemas.base_schema import ICTDateTime


class HealthData(BaseModel):
    status: str  # ok | degraded
    service: str
    database: str  # ok | unavailable


class FreshnessData(BaseModel):
    last_ingested_at: ICTDateTime | None
    data_as_of: ICTDateTime | None
    pending_count: int
