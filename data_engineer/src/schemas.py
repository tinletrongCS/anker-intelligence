import json
from pathlib import Path
from pyspark.sql import types as T

# ==============================================================================
# 1. BRONZE SCHEMAS (Khớp Hợp đồng dữ liệu v1 - giữ nguyên bản gốc)
# ==============================================================================

BRONZE_REVIEWS_INPUT_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType(), True),
        T.StructField("review_key", T.StringType(), False),
        T.StructField("content_hash", T.StringType(), False),
        T.StructField("category_id", T.StringType(), True),
        T.StructField("product_key", T.StringType(), True),
        T.StructField("title", T.StringType(), True),
        T.StructField("text", T.StringType(), True),
        # Dùng DoubleType khi đọc raw để tương thích cả int (1..5) và float (Amazon 2023: 5.0)
        T.StructField("rating", T.DoubleType(), True),
        T.StructField("review_created_at", T.StringType(), True),
        T.StructField("fetched_at", T.StringType(), False),
        T.StructField("ingest_mode", T.StringType(), True),
    ]
)

ABSA_ASPECT_ITEM_SCHEMA = T.StructType(
    [
        T.StructField("aspect_id", T.StringType(), False),
        T.StructField("sentiment", T.StringType(), False),
        T.StructField("evidence_text", T.StringType(), True),
    ]
)

BRONZE_RESULTS_INPUT_SCHEMA = T.StructType(
    [
        T.StructField("review_key", T.StringType(), False),
        T.StructField("content_hash", T.StringType(), False),
        T.StructField("prediction_set_id", T.StringType(), False),
        T.StructField("status", T.StringType(), False),
        T.StructField("predictions", T.ArrayType(ABSA_ASPECT_ITEM_SCHEMA), True),
        T.StructField("predicted_at", T.StringType(), False),
    ]
)

# ==============================================================================
# 2. SILVER SCHEMAS (Chuẩn hóa, 1 revision hiện hành / review_key, không trùng)
# ==============================================================================

SILVER_REVIEWS_COLUMNS = [
    "review_key",
    "content_hash",
    "event_id",
    "category_id",
    "product_key",
    "title",
    "text",
    "clean_text",
    "has_text",
    "rating",
    "review_created_at",
    "fetched_at",
    "created_ts",
    "fetched_ts",
    "effective_ts",
    "window_start",
    "ingest_mode",
    "prediction_set_id",
    "absa_status",
    "predicted_at",
]

SILVER_PREDICTIONS_COLUMNS = [
    "review_key",
    "content_hash",
    "prediction_set_id",
    "status",
    "predictions",
    "predicted_at",
    "predicted_ts",
]

SILVER_ASPECTS_COLUMNS = [
    "review_key",
    "content_hash",
    "category_id",
    "product_key",
    "window_start",
    "prediction_set_id",
    "aspect_id",
    "sentiment",
    "evidence_text",
]


def export_schema_contract(out_path: Path) -> None:
    """Xuất đặc tả schema Bronze/Silver ra file JSON để lưu minh chứng & bàn giao."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    doc = {
        "bronze_reviews_input": json.loads(BRONZE_REVIEWS_INPUT_SCHEMA.json()),
        "bronze_results_input": json.loads(BRONZE_RESULTS_INPUT_SCHEMA.json()),
        "silver_reviews_columns": SILVER_REVIEWS_COLUMNS,
        "silver_predictions_columns": SILVER_PREDICTIONS_COLUMNS,
        "silver_aspects_columns": SILVER_ASPECTS_COLUMNS,
    }
    out_path.write_text(json.dumps(doc, ensure_ascii=False, indent=2), encoding="utf-8")