import argparse
import json
import logging
import os
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

sys.path.append(str(Path(__file__).resolve().parent.parent))
import config
from src.schemas import (
    BRONZE_RESULTS_INPUT_SCHEMA,
    BRONZE_REVIEWS_INPUT_SCHEMA,
    SILVER_ASPECTS_COLUMNS,
    SILVER_PREDICTIONS_COLUMNS,
    SILVER_REVIEWS_COLUMNS,
    export_schema_contract,
)

VN_TZ = timezone(timedelta(hours=7))


def configure_windows_hadoop() -> None:
    """Ensure HADOOP_HOME and bin (winutils.exe + hadoop.dll) are in PATH on Windows."""
    if os.name != "nt":
        return
    hadoop_home = Path(os.environ.get("HADOOP_HOME") or r"C:\hadoop")
    hadoop_bin = hadoop_home / "bin"
    if (hadoop_bin / "winutils.exe").exists():
        os.environ["HADOOP_HOME"] = str(hadoop_home)
        bin_str = str(hadoop_bin)
        if bin_str.lower() not in os.environ.get("PATH", "").lower():
            os.environ["PATH"] = f"{bin_str};{os.environ.get('PATH', '')}"


def get_spark(app_name: str = "AnkerSellerIntelligence-E02", enable_kafka: bool = False) -> SparkSession:
    configure_windows_hadoop()
    builder = (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.sql.session.timeZone", config.TIMEZONE)
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
    )
    if enable_kafka:
        kafka_pkg = os.getenv(
            "SPARK_KAFKA_PACKAGE",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
        )
        builder = builder.config("spark.jars.packages", kafka_pkg)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def setup_e02_logger(log_path: Path) -> logging.Logger:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("e02_bronze_silver")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
    fh = logging.FileHandler(log_path, mode="w", encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)

    logger.addHandler(fh)
    logger.addHandler(sh)
    return logger


def read_raw_sources(
    spark: SparkSession,
    source_type: str = "file",
    reviews_input: str | None = None,
    results_input: str | None = None,
    kafka_bootstrap: str = config.KAFKA_BOOTSTRAP_SERVERS,
) -> tuple[DataFrame, DataFrame]:
    """Đọc dữ liệu đầu vào từ file JSONL landing hoặc Kafka batch theo cơ chế đã chốt."""
    if source_type == "file":
        if not reviews_input or not results_input:
            raise ValueError("Khi source_type='file', cần truyền đủ reviews_input và results_input.")
        raw_reviews = spark.read.schema(BRONZE_REVIEWS_INPUT_SCHEMA).json(reviews_input)
        raw_results = spark.read.schema(BRONZE_RESULTS_INPUT_SCHEMA).json(results_input)
        return raw_reviews, raw_results

    if source_type == "kafka":
        raw_reviews = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", kafka_bootstrap)
            .option("subscribe", config.KAFKA_TOPIC_RAW_REVIEWS)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
            .select(F.from_json(F.col("value").cast("string"), BRONZE_REVIEWS_INPUT_SCHEMA).alias("data"))
            .select("data.*")
        )
        raw_results = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", kafka_bootstrap)
            .option("subscribe", config.KAFKA_TOPIC_ABSA_RESULTS)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
            .select(F.from_json(F.col("value").cast("string"), BRONZE_RESULTS_INPUT_SCHEMA).alias("data"))
            .select("data.*")
        )
        return raw_reviews, raw_results

    raise ValueError(f"source_type không hỗ trợ: {source_type}. Chọn 'file' hoặc 'kafka'.")

def normalize_category_spark_col():
    """Khớp 100% logic Polars: ưu tiên category_id từ Ingestion, nếu thiếu tự lấy từ title."""
    raw_cat = F.trim(F.coalesce(F.col("category_id"), F.lit("")))
    raw_title = F.trim(F.coalesce(F.col("title"), F.lit("")))

    chosen = (
        F.when(F.length(raw_cat) > 0, raw_cat)
        .when(F.length(raw_title) > 0, raw_title)
        .otherwise(F.lit(config.DEFAULT_UNKNOWN_CATEGORY))
    )
    slug = F.substring(
        F.regexp_replace(
            F.regexp_replace(F.lower(chosen), r"[^0-9a-zA-Z\u00C0-\u1EF9]+", "_"),
            r"^_+|_+$",
            "",
        ),
        1,
        64,
    )
    if config.CATEGORY_ALIAS_MAP:
        alias_map = F.create_map(*[F.lit(x) for kv in config.CATEGORY_ALIAS_MAP.items() for x in kv])
        slug = F.coalesce(alias_map[slug], slug)
    return F.when(F.length(slug) > 0, slug).otherwise(F.lit(config.DEFAULT_UNKNOWN_CATEGORY))

def run_e02_bronze_silver(
    reviews_input: str | None = None,
    results_input: str | None = None,
    source_type: str = "file",
    prediction_set_id: str = config.ACTIVE_PREDICTION_SET_ID,
    snapshot_as_of: str | None = None,
    out_dir: Path = config.E02_OUTPUT_DIR,
    spark: SparkSession | None = None,
    stop_spark: bool = True,
) -> dict:
    """
    Chạy trọn quy trình E02:
      1. Đọc raw reviews & ABSA results theo schema tường minh -> ghi Bronze Parquet.
      2. Làm sạch ở Silver: chuẩn category, ép kiểu rating, giữ revision mới nhất, chống trùng.
      3. Ghi Silver Parquet (reviews_current, absa_predictions_current, absa_aspects_current).
      4. Xuất log + báo cáo số dòng + schema contract.
    """
    logger = setup_e02_logger(out_dir / "e02_run.log")
    own_spark = spark is None
    if spark is None:
        spark = get_spark(enable_kafka=(source_type == "kafka"))

    try:
        logger.info("=== BẮT ĐẦU JOB E02: BRONZE -> SILVER PARQUET ===")
        logger.info("Source type   : %s", source_type)
        logger.info("Reviews input : %s", reviews_input or config.KAFKA_TOPIC_RAW_REVIEWS)
        logger.info("Results input : %s", results_input or config.KAFKA_TOPIC_ABSA_RESULTS)
        logger.info("Prediction set: %s | Snapshot cutoff: %s", prediction_set_id, snapshot_as_of or "NONE (full)")

        # 1. Đọc & ghi BRONZE Parquet (lưu bản gốc kèm _ingested_at; overwrite đảm bảo idempotent khi replay)
        raw_reviews_in, raw_results_in = read_raw_sources(
            spark=spark,
            source_type=source_type,
            reviews_input=reviews_input,
            results_input=results_input,
        )

        bronze_reviews = raw_reviews_in.filter(F.col("review_key").isNotNull()).withColumn(
            "_ingested_at", F.current_timestamp()
        )
        bronze_results = raw_results_in.filter(F.col("review_key").isNotNull()).withColumn(
            "_ingested_at", F.current_timestamp()
        )

        bronze_reviews.write.mode("overwrite").parquet(str(config.BRONZE_REVIEWS_PATH))
        bronze_results.write.mode("overwrite").parquet(str(config.BRONZE_RESULTS_PATH))

        # Đọc lại từ Bronze Parquet để tách biệt rạch ròi tầng Bronze -> Silver
        b_rev_df = spark.read.parquet(str(config.BRONZE_REVIEWS_PATH))
        b_res_df = spark.read.parquet(str(config.BRONZE_RESULTS_PATH))

        bronze_reviews_count = b_rev_df.count()
        bronze_results_count = b_res_df.count()

        
        rev_parsed = (
            b_rev_df.withColumn("fetched_ts", F.to_timestamp("fetched_at"))
            .withColumn("created_ts", F.to_timestamp("review_created_at"))
        )
        if snapshot_as_of:
            rev_parsed = rev_parsed.filter(F.col("fetched_ts") <= F.to_timestamp(F.lit(snapshot_as_of)))

        w_rev = Window.partitionBy("review_key").orderBy(
            F.col("fetched_ts").desc(),
            F.col("content_hash").desc(),
            F.col("event_id").desc(),
        )

        silver_reviews_base = (
            rev_parsed
            .withColumn("category_id", normalize_category_spark_col())
            .withColumn("clean_text", F.trim(F.coalesce(F.col("text"), F.lit(""))))
            .withColumn("has_text", F.length("clean_text") > 0)
            .withColumn("rating", F.round(F.col("rating")).cast("int"))
            .withColumn(
                "effective_ts",
                F.coalesce("created_ts", "fetched_ts") if config.FALLBACK_TO_FETCHED_AT else F.col("created_ts"),
            )
            .withColumn("rn", F.row_number().over(w_rev))
            .filter(F.col("rn") == 1)
            .drop("rn")
            .withColumn("window_start", F.date_format(F.date_trunc("week", F.col("effective_ts")), "yyyy-MM-dd"))
        )

        # 3. SILVER PREDICTIONS: lọc đúng prediction_set_id, dedup theo predicted_ts mới nhất, khớp revision hiện hành
        res_parsed = b_res_df.filter(F.col("prediction_set_id") == prediction_set_id).withColumn(
            "predicted_ts", F.to_timestamp("predicted_at")
        )
        if snapshot_as_of:
            res_parsed = res_parsed.filter(F.col("predicted_ts") <= F.to_timestamp(F.lit(snapshot_as_of)))

        w_res = Window.partitionBy("review_key", "content_hash", "prediction_set_id").orderBy(
            F.col("predicted_ts").desc()
        )
        silver_predictions_all = (
            res_parsed.withColumn("rn", F.row_number().over(w_res))
            .filter(F.col("rn") == 1)
            .drop("rn")
        )

        # Chỉ giữ prediction gắn với revision hiện hành của review
        current_keys = silver_reviews_base.select("review_key", "content_hash")
        silver_predictions_current = silver_predictions_all.join(
            current_keys, on=["review_key", "content_hash"], how="inner"
        ).select(*SILVER_PREDICTIONS_COLUMNS)

        # Gắn absa_status vào silver_reviews_current
        silver_reviews_current = (
            silver_reviews_base.join(
                silver_predictions_current.select("review_key", "content_hash", "status", "predicted_at"),
                on=["review_key", "content_hash"],
                how="left",
            )
            .withColumn("prediction_set_id", F.lit(prediction_set_id))
            .withColumn(
                "absa_status",
                F.when(~F.col("has_text"), F.lit("not_applicable"))
                .when(F.col("status").isNull(), F.lit("pending"))
                .otherwise(F.col("status")),
            )
            .select(*SILVER_REVIEWS_COLUMNS)
        )

        # 4. SILVER ASPECTS: bung mảng predictions cho review hợp lệ (has_text & ok), chống trùng aspect/review
        w_asp = Window.partitionBy("review_key", "prediction_set_id", "aspect_id").orderBy(
            F.col("sentiment").asc()
        )
        silver_aspects_current = (
            silver_reviews_current.filter(F.col("has_text") & (F.col("absa_status") == "ok"))
            .select("review_key", "content_hash", "category_id", "product_key", "window_start", "prediction_set_id")
            .join(
                silver_predictions_current.select("review_key", "content_hash", "prediction_set_id", "predictions"),
                on=["review_key", "content_hash", "prediction_set_id"],
                how="inner",
            )
            .select(
                "review_key",
                "content_hash",
                "category_id",
                "product_key",
                "window_start",
                "prediction_set_id",
                F.explode("predictions").alias("p"),
            )
            .select(
                "review_key",
                "content_hash",
                "category_id",
                "product_key",
                "window_start",
                "prediction_set_id",
                F.col("p.aspect_id").alias("aspect_id"),
                F.col("p.sentiment").alias("sentiment"),
                F.col("p.evidence_text").alias("evidence_text"),
            )
            .withColumn("rn", F.row_number().over(w_asp))
            .filter(F.col("rn") == 1)
            .drop("rn")
            .select(*SILVER_ASPECTS_COLUMNS)
        )

        # Ghi 3 bảng Silver Parquet (overwrite toàn bộ snapshot -> idempotent)
        silver_reviews_current.write.mode("overwrite").parquet(str(config.SILVER_REVIEWS_PATH))
        silver_predictions_current.write.mode("overwrite").parquet(str(config.SILVER_PREDICTIONS_PATH))
        silver_aspects_current.write.mode("overwrite").parquet(str(config.SILVER_ASPECTS_PATH))

        # Thống kê kiểm tra sau ghi (đọc lại từ đĩa để xác minh Parquet nguyên vẹn)
        s_rev_check = spark.read.parquet(str(config.SILVER_REVIEWS_PATH))
        s_pred_check = spark.read.parquet(str(config.SILVER_PREDICTIONS_PATH))
        s_asp_check = spark.read.parquet(str(config.SILVER_ASPECTS_PATH))

        status_breakdown = {
            row["absa_status"]: row["count"]
            for row in s_rev_check.groupBy("absa_status").count().collect()
        }
        category_breakdown = {
            row["category_id"]: row["count"]
            for row in s_rev_check.groupBy("category_id").count().collect()
        }

        summary = {
            "generated_at": datetime.now(VN_TZ).isoformat(timespec="seconds"),
            "source_type": source_type,
            "prediction_set_id": prediction_set_id,
            "snapshot_as_of": snapshot_as_of,
            "counts": {
                "bronze_reviews": bronze_reviews_count,
                "bronze_results": bronze_results_count,
                "silver_reviews_current": s_rev_check.count(),
                "silver_reviews_distinct_key": s_rev_check.select("review_key").distinct().count(),
                "silver_predictions_current": s_pred_check.count(),
                "silver_aspects_current": s_asp_check.count(),
            },
            "status_breakdown": status_breakdown,
            "category_breakdown": category_breakdown,
            "paths": {
                "bronze_reviews": str(config.BRONZE_REVIEWS_PATH),
                "bronze_results": str(config.BRONZE_RESULTS_PATH),
                "silver_reviews": str(config.SILVER_REVIEWS_PATH),
                "silver_predictions": str(config.SILVER_PREDICTIONS_PATH),
                "silver_aspects": str(config.SILVER_ASPECTS_PATH),
            },
        }

        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "e02_summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        export_schema_contract(out_dir / "e02_schemas.json")

        logger.info("Bronze reviews: %d -> Silver unique reviews: %d", bronze_reviews_count, summary["counts"]["silver_reviews_current"])
        logger.info("Bronze results: %d -> Silver current predictions: %d | Silver aspects: %d", bronze_results_count, summary["counts"]["silver_predictions_current"], summary["counts"]["silver_aspects_current"])
        logger.info("Status breakdown  : %s", status_breakdown)
        logger.info("Category breakdown: %s", category_breakdown)
        logger.info("Silver schema:\n%s", s_rev_check._jdf.schema().treeString())
        logger.info("=== HOÀN TẤT JOB E02 (Summary tại %s) ===", (out_dir / "e02_summary.json").resolve())
        return summary
    finally:
        if own_spark and stop_spark:
            spark.stop()


def verify_silver_vs_postgres_snapshot(
    conn,
    silver_reviews_path: Path = config.SILVER_REVIEWS_PATH,
    snapshot_as_of: str | None = None,
    pg_table: str = "review",
) -> dict:
    """
    Kiểm tra tiêu chí E02: số review Silver khớp PostgreSQL trên cùng một snapshot.
    Nhận `conn` (psycopg connection) để chạy được cả DB thật lẫn unit test mock.
    """
    import polars as pl

    silver_df = pl.read_parquet(str(silver_reviews_path / "*.parquet"))
    silver_count = silver_df.select("review_key").n_unique()

    with conn.cursor() as cur:
        if snapshot_as_of:
            cur.execute(
                f"SELECT COUNT(DISTINCT review_key) FROM {pg_table} WHERE fetched_at <= %s;",
                (snapshot_as_of,),
            )
        else:
            cur.execute(f"SELECT COUNT(DISTINCT review_key) FROM {pg_table};")
        pg_count = int(cur.fetchone()[0])

    return {
        "snapshot_as_of": snapshot_as_of,
        "silver_review_count": silver_count,
        "postgres_review_count": pg_count,
        "is_match": silver_count == pg_count,
        "diff": silver_count - pg_count,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="E02 PySpark Bronze -> Silver Parquet Job")
    parser.add_argument("--source", choices=["file", "kafka"], default="file")
    parser.add_argument("--reviews", default=str(config.INPUT_REVIEWS_PATH))
    parser.add_argument("--results", default=str(config.INPUT_RESULTS_PATH))
    parser.add_argument("--prediction-set", default=config.ACTIVE_PREDICTION_SET_ID)
    parser.add_argument("--snapshot-as-of", default=None, help="Mốc thời gian RFC3339 để cắt snapshot đối chiếu PG")
    parser.add_argument("--out-dir", type=Path, default=config.E02_OUTPUT_DIR)
    args = parser.parse_args()

    run_e02_bronze_silver(
        reviews_input=args.reviews if args.source == "file" else None,
        results_input=args.results if args.source == "file" else None,
        source_type=args.source,
        prediction_set_id=args.prediction_set,
        snapshot_as_of=args.snapshot_as_of,
        out_dir=args.out_dir,
    )