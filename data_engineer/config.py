import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
FIXTURES_DIR = BASE_DIR / "fixtures"
LAKEHOUSE_DIR = BASE_DIR / "lakehouse"
OUTPUTS_DIR = BASE_DIR / "outputs"

# ==============================================================================
# 1. CẤU HÌNH NGUỒN DỮ LIỆU ĐẦU VÀO (CHỈ CẦN SỬA ĐÚNG CHỖ NÀY KHI GHÉP INGESTION)
# ==============================================================================
# Mặc định trỏ vào bộ mock data nhỏ đi kèm repo để chạy test/demo ngay lập tức.
# Khi có dữ liệu thật từ Role 1 (Ingestion), chỉ cần đổi 2 đường dẫn dưới đây
# hoặc thiết lập biến môi trường DE_REVIEWS_INPUT / DE_RESULTS_INPUT.
# --- Nguồn chạy trước cho 6 job E01–E06 (Mock JSONL có đủ reviews + ABSA) ---
INPUT_SOURCE_TYPE = os.getenv("DE_SOURCE_TYPE", "file")
INPUT_REVIEWS_PATH = Path(os.getenv("DE_REVIEWS_INPUT", str(FIXTURES_DIR / "mock_reviews.jsonl")))
INPUT_RESULTS_PATH = Path(os.getenv("DE_RESULTS_INPUT", str(FIXTURES_DIR / "mock_absa_results.jsonl")))

# --- Kết nối PostgreSQL Docker của nhóm (cổng 5436, db anker_si) ---
POSTGRES_DSN = os.getenv("POSTGRES_DSN", "postgresql://anker:anker@localhost:5436/anker_si")
POSTGRES_JDBC_URL = os.getenv("POSTGRES_JDBC_URL", "jdbc:postgresql://localhost:5436/anker_si")
POSTGRES_USER = os.getenv("POSTGRES_USER", "anker")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "anker")

# Cột ưu tiên dùng để suy ra category_id khi Ingestion không truyền category_id (mặc định lấy từ title)
CATEGORY_FALLBACK_COLUMN = "title"  # Nếu có cột product_title riêng, đổi thành "product_title"
DEFAULT_UNKNOWN_CATEGORY = "uncategorized"

# Map tùy chọn nếu nhóm muốn gom bí danh về 1 tên (để trống = giữ động 100% theo dữ liệu Ingestion)
CATEGORY_ALIAS_MAP: dict[str, str] = {}

# ==============================================================================
# 2. THƯ MỤC ĐẦU RA & LAKEHOUSE PARQUET
# ==============================================================================
E01_OUTPUT_DIR = OUTPUTS_DIR / "e01_oracle"
E02_OUTPUT_DIR = OUTPUTS_DIR / "e02_bronze_silver"
E03_OUTPUT_DIR = OUTPUTS_DIR / "e03_gold_kpi"
E04_OUTPUT_DIR = OUTPUTS_DIR / "e04_postgres_publish"
E05_OUTPUT_DIR = OUTPUTS_DIR / "e05_complaint_monitor"
E06_OUTPUT_DIR = OUTPUTS_DIR / "e06_benchmark"
PIPELINE_STATE_PATH = OUTPUTS_DIR / "pipeline_state.json"

EXPECTED_ORACLE_KPI_PATH = FIXTURES_DIR / "expected_oracle_kpi.json"

BRONZE_REVIEWS_PATH = LAKEHOUSE_DIR / "bronze" / "reviews"
BRONZE_RESULTS_PATH = LAKEHOUSE_DIR / "bronze" / "absa_results"
SILVER_REVIEWS_PATH = LAKEHOUSE_DIR / "silver" / "reviews_current"
SILVER_PREDICTIONS_PATH = LAKEHOUSE_DIR / "silver" / "absa_predictions_current"
SILVER_ASPECTS_PATH = LAKEHOUSE_DIR / "silver" / "absa_aspects_current"

GOLD_MART_PATH = LAKEHOUSE_DIR / "gold" / "mart_aspect_window"
GOLD_BASE_COUNTS_PATH = LAKEHOUSE_DIR / "gold" / "base_counts_window"
GOLD_OVERVIEW_PATH = LAKEHOUSE_DIR / "gold" / "overview"
GOLD_CATEGORY_MATRIX_PATH = LAKEHOUSE_DIR / "gold" / "category_aspect_matrix"
GOLD_ISSUE_EVIDENCE_PATH = LAKEHOUSE_DIR / "gold" / "product_issue_evidence"
GOLD_COMPLAINT_MONITOR_PATH = LAKEHOUSE_DIR / "gold" / "complaint_monitor"

# ==============================================================================
# 3. CẤU HÌNH KAFKA, POSTGRESQL & NGƯỠNG XỬ LÝ
# ==============================================================================
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_RAW_REVIEWS = os.getenv("KAFKA_TOPIC_RAW_REVIEWS", "reviews.raw.v1")
KAFKA_TOPIC_ABSA_RESULTS = os.getenv("KAFKA_TOPIC_ABSA_RESULTS", "absa.results.v1")

POSTGRES_DSN = os.getenv("POSTGRES_DSN", "postgresql://anker:anker@localhost:5436/anker_si")
POSTGRES_JDBC_URL = os.getenv("POSTGRES_JDBC_URL", "jdbc:postgresql://localhost:5436/anker_si")
POSTGRES_USER = os.getenv("POSTGRES_USER", "anker")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "anker")
POSTGRES_JDBC_JAR = os.getenv("POSTGRES_JDBC_JAR", "")

ACTIVE_PREDICTION_SET_ID = os.getenv("DE_PREDICTION_SET_ID", "ps_v1")
TIMEZONE = "Asia/Ho_Chi_Minh"
MIXED_COUNTS_AS_NEGATIVE = False
FALLBACK_TO_FETCHED_AT = True
VALID_PREDICTION_STATUSES = {"ok"}
DEFAULT_UPDATE_INTERVAL_MINUTES = 5

# Ngưỡng E05 Complaint Monitor (chống báo giả khi thiếu mẫu)
E05_MIN_CURRENT_SUPPORT_N = 20
E05_MIN_CURRENT_NEGATIVE_COUNT = 5
E05_MIN_BASELINE_WEEKS = 2
E05_MIN_BASELINE_SUPPORT_N = 30
E05_BASELINE_LOOKBACK_WEEKS = 4
E05_MIN_RATE_DELTA = 0.05
E05_MIN_RATE_RATIO = 1.5
E06_OUTPUT_DIR = OUTPUTS_DIR / "e06_benchmark"
# --- Đường dẫn file CSV của DI & Kafka (dùng cho bronze_silver_kafka_pg.py) ---
DI_INPUT_DIR = OUTPUTS_DIR / "di_input"
DI_DIM_PRODUCTS_CSV = Path(
    os.getenv("DE_DI_DIM_PRODUCTS_CSV", str(DI_INPUT_DIR / "dim_products.csv"))
)
DI_REVIEWS_CSV = Path(
    os.getenv("DE_DI_REVIEWS_CSV", str(DI_INPUT_DIR / "prod_cleaned_reviews.csv"))
)
DI_ASIN_MAP_CSV = os.getenv("DE_DI_ASIN_MAP_CSV", "")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_SILVER_CLEAN = os.getenv("KAFKA_TOPIC_SILVER_CLEAN", "silver.anker.reviews.clean.v1")
KAFKA_TOPIC_SILVER_FILTERED = os.getenv("KAFKA_TOPIC_SILVER_FILTERED", "silver.anker.reviews.filtered.v1")

VALID_ANKER_CATEGORIES = (
    "wired_charger",
    "wireless_charger",
    "cable",
    "power_bank",
    "phone_case",
)