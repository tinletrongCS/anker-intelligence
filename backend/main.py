import logging

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from core.config import settings
from core.errors import register_exception_handlers
from routers import alerts, aspects, health, overview, products, reviews, system, taxonomy, trends

logging.basicConfig(level=logging.INFO)

app = FastAPI(
    title=settings.PROJECT_NAME,
    version="0.1.0",
    description=(
        "Backend chỉ đọc cho dashboard Anker Seller Intelligence. "
        "KPI lấy từ bảng Gold do R2 tạo; review và kết quả AI do R1/R3 ghi qua Kafka."
    ),
)

# Web chỉ gọi GET (08_API_Contract: dữ liệu review vào qua Kafka, không POST từ Web)
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.CORS_ORIGINS,
    allow_methods=["GET"],
    allow_headers=["*"],
)

register_exception_handlers(app)

for module in (health, overview, trends, aspects, products, reviews, alerts, taxonomy, system):
    app.include_router(module.router, prefix=settings.API_PREFIX)


@app.get("/", include_in_schema=False)
def root():
    return {"service": settings.SERVICE_NAME, "docs": "/docs"}
