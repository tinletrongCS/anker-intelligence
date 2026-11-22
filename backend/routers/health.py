from fastapi import APIRouter

from dependencies.common import DbSession
from schemas.base_schema import ApiResponse
from schemas.system_schema import HealthData
from services import system_service

router = APIRouter(tags=["System"])


@router.get("/health", response_model=ApiResponse[HealthData], summary="Kiểm tra backend và DB")
def health(db: DbSession):
    return system_service.health(db)
