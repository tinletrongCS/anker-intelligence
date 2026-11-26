import argparse
import json
import logging
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path
from pyspark.sql import SparkSession

sys.path.append(str(Path(__file__).resolve().parent.parent))
import config
from src.e02_bronze_silver import get_spark

VN_TZ = timezone(timedelta(hours=7))


def setup_e03_logger(log_path: Path) -> logging.Logger:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("e03_gold_kpi")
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


def _neg_sentiment_sql_list() -> str:
    sentiments = ("negative", "mixed") if config.MIXED_COUNTS_AS_NEGATIVE else ("negative",)
    return ", ".join(f"'{s}'" for s in sentiments)


def run_e03_gold_kpi(
    prediction_set_id: str = config.ACTIVE_PREDICTION_SET_ID,
    silver_reviews_path: Path = config.SILVER_REVIEWS_PATH,
    silver_aspects_path: Path = config.SILVER_ASPECTS_PATH,
    out_dir: Path = config.E03_OUTPUT_DIR,
    export_readable: bool = True,
    spark: SparkSession | None = None,
    stop_spark: bool = True,
) -> dict:
    """
    E03: Dùng Spark SQL đọc Silver Parquet và tổng hợp 5 bảng Gold:
      - Overview tổng thể (gold/overview)
      - Base counts theo category x product x week (gold/base_counts_window)
      - Mart aspect theo category x product x week x aspect (gold/mart_aspect_window)
      - Matrix theo category x aspect (gold/category_aspect_matrix)
      - Product issue evidence kèm nguyên văn title & text comment (gold/product_issue_evidence)
    Quy tắc bắt buộc:
      - Review thiếu prediction (pending/model_error/invalid_output) vẫn nằm trong mẫu số text_review_count,
        KHÔNG được mặc định là neutral và KHÔNG tính vào predicted_count.
      - Mẫu số bằng 0 (n = 0) trả về NULL cho các tỷ lệ, không tự ghi 0%.
    """
    logger = setup_e03_logger(out_dir / "e03_run.log")
    own_spark = spark is None
    if spark is None:
        spark = get_spark("AnkerSellerIntelligence-E03-Gold-SQL")

    try:
        logger.info("=== BẮT ĐẦU JOB E03: SPARK SQL GOLD KPI ===")
        logger.info("Silver reviews: %s", silver_reviews_path)
        logger.info("Silver aspects: %s", silver_aspects_path)
        logger.info("Prediction set: %s | Mixed as negative: %s", prediction_set_id, config.MIXED_COUNTS_AS_NEGATIVE)

        silver_reviews = spark.read.parquet(str(silver_reviews_path))
        silver_aspects = spark.read.parquet(str(silver_aspects_path))

        silver_reviews.createOrReplaceTempView("silver_reviews")
        silver_aspects.createOrReplaceTempView("silver_aspects")

        neg_in = _neg_sentiment_sql_list()
        safe_ps_id = prediction_set_id.replace("'", "''")

        # 0. Tính mốc data_as_of xác định (deterministic) từ dữ liệu Silver
        spark.sql(
            f"""
            CREATE OR REPLACE TEMP VIEW v_watermark AS
            SELECT
                MAX(
                    CASE
                        WHEN predicted_at IS NOT NULL AND to_timestamp(predicted_at) > fetched_ts
                            THEN to_timestamp(predicted_at)
                        ELSE fetched_ts
                    END
                ) AS data_as_of
            FROM silver_reviews
            WHERE prediction_set_id = '{safe_ps_id}'
            """
        )

        # 1. Base counts: gom theo category x product x tuần (giữ cả sản phẩm chưa có mention hoặc text=0)
        base_counts_df = spark.sql(
            f"""
            SELECT
                r.category_id,
                r.product_key,
                r.window_start,
                '{safe_ps_id}' AS prediction_set_id,
                CAST(COUNT(*) AS BIGINT) AS review_count,
                CAST(SUM(CASE WHEN r.has_text THEN 1 ELSE 0 END) AS BIGINT) AS text_review_count,
                CAST(SUM(CASE WHEN r.has_text AND r.absa_status = 'ok' THEN 1 ELSE 0 END) AS BIGINT) AS predicted_count,
                CASE
                    WHEN SUM(CASE WHEN r.has_text THEN 1 ELSE 0 END) > 0
                        THEN CAST(SUM(CASE WHEN r.has_text AND r.absa_status = 'ok' THEN 1 ELSE 0 END) AS DOUBLE)
                             / CAST(SUM(CASE WHEN r.has_text THEN 1 ELSE 0 END) AS DOUBLE)
                    ELSE CAST(NULL AS DOUBLE)
                END AS predicted_coverage,
                w.data_as_of
            FROM silver_reviews r
            CROSS JOIN v_watermark w
            WHERE r.prediction_set_id = '{safe_ps_id}'
            GROUP BY r.category_id, r.product_key, r.window_start, w.data_as_of
            ORDER BY r.category_id, r.product_key, r.window_start
            """
        )
        base_counts_df.createOrReplaceTempView("v_base_counts")

        # 2. Overview tổng thể (dùng cho GET /api/v1/overview)
        overview_df = spark.sql(
            f"""
            SELECT
                '{safe_ps_id}' AS prediction_set_id,
                CAST(COUNT(*) AS BIGINT) AS review_count,
                CAST(SUM(CASE WHEN r.has_text THEN 1 ELSE 0 END) AS BIGINT) AS text_review_count,
                CAST(SUM(CASE WHEN r.has_text AND r.absa_status = 'ok' THEN 1 ELSE 0 END) AS BIGINT) AS predicted_count,
                CASE
                    WHEN SUM(CASE WHEN r.has_text THEN 1 ELSE 0 END) > 0
                        THEN CAST(SUM(CASE WHEN r.has_text AND r.absa_status = 'ok' THEN 1 ELSE 0 END) AS DOUBLE)
                             / CAST(SUM(CASE WHEN r.has_text THEN 1 ELSE 0 END) AS DOUBLE)
                    ELSE CAST(NULL AS DOUBLE)
                END AS predicted_coverage,
                CAST(SUM(CASE WHEN r.absa_status = 'pending' THEN 1 ELSE 0 END) AS BIGINT) AS pending_count,
                CAST(SUM(CASE WHEN r.absa_status IN ('model_error', 'invalid_output') THEN 1 ELSE 0 END) AS BIGINT) AS error_count,
                w.data_as_of
            FROM silver_reviews r
            CROSS JOIN v_watermark w
            WHERE r.prediction_set_id = '{safe_ps_id}'
            GROUP BY w.data_as_of
            """
        )

        # 3. Gold mart_aspect_window: gom theo category x product x tuần x aspect (bảng Gold chính)
        mart_aspect_window_df = spark.sql(
            f"""
            WITH aspect_agg AS (
                SELECT
                    category_id,
                    product_key,
                    window_start,
                    aspect_id,
                    CAST(COUNT(*) AS BIGINT) AS mention_count,
                    CAST(SUM(CASE WHEN sentiment IN ({neg_in}) THEN 1 ELSE 0 END) AS BIGINT) AS negative_count
                FROM silver_aspects
                WHERE prediction_set_id = '{safe_ps_id}'
                GROUP BY category_id, product_key, window_start, aspect_id
            )
            SELECT
                a.category_id,
                a.product_key,
                a.window_start,
                a.aspect_id,
                b.prediction_set_id,
                b.review_count,
                b.text_review_count,
                b.predicted_count,
                b.predicted_coverage,
                a.mention_count,
                a.negative_count,
                CASE
                    WHEN a.mention_count > 0
                        THEN CAST(a.negative_count AS DOUBLE) / CAST(a.mention_count AS DOUBLE)
                    ELSE CAST(NULL AS DOUBLE)
                END AS negative_rate,
                CASE
                    WHEN b.text_review_count > 0
                        THEN CAST(a.negative_count AS DOUBLE) / CAST(b.text_review_count AS DOUBLE)
                    ELSE CAST(NULL AS DOUBLE)
                END AS complaint_prevalence,
                b.data_as_of
            FROM aspect_agg a
            LEFT JOIN v_base_counts b
                ON a.category_id = b.category_id
               AND a.product_key = b.product_key
               AND a.window_start = b.window_start
            ORDER BY a.category_id, a.product_key, a.window_start, a.aspect_id
            """
        )

        # 4. Gold category_aspect_matrix: gom theo ngành hàng x aspect (dùng cho GET /api/v1/aspects/matrix)
        category_matrix_df = spark.sql(
            f"""
            WITH cat_base AS (
                SELECT
                    category_id,
                    CAST(SUM(review_count) AS BIGINT) AS review_count,
                    CAST(SUM(text_review_count) AS BIGINT) AS text_review_count,
                    CAST(SUM(predicted_count) AS BIGINT) AS predicted_count,
                    MAX(data_as_of) AS data_as_of
                FROM v_base_counts
                GROUP BY category_id
            ),
            cat_aspect AS (
                SELECT
                    category_id,
                    aspect_id,
                    CAST(COUNT(*) AS BIGINT) AS mention_count,
                    CAST(SUM(CASE WHEN sentiment IN ({neg_in}) THEN 1 ELSE 0 END) AS BIGINT) AS negative_count
                FROM silver_aspects
                WHERE prediction_set_id = '{safe_ps_id}'
                GROUP BY category_id, aspect_id
            )
            SELECT
                a.category_id,
                a.aspect_id,
                '{safe_ps_id}' AS prediction_set_id,
                b.review_count,
                b.text_review_count,
                b.predicted_count,
                CASE
                    WHEN b.text_review_count > 0
                        THEN CAST(b.predicted_count AS DOUBLE) / CAST(b.text_review_count AS DOUBLE)
                    ELSE CAST(NULL AS DOUBLE)
                END AS predicted_coverage,
                a.mention_count,
                a.negative_count,
                CASE
                    WHEN a.mention_count > 0
                        THEN CAST(a.negative_count AS DOUBLE) / CAST(a.mention_count AS DOUBLE)
                    ELSE CAST(NULL AS DOUBLE)
                END AS negative_rate,
                CASE
                    WHEN b.text_review_count > 0
                        THEN CAST(a.negative_count AS DOUBLE) / CAST(b.text_review_count AS DOUBLE)
                    ELSE CAST(NULL AS DOUBLE)
                END AS complaint_prevalence,
                b.data_as_of
            FROM cat_aspect a
            LEFT JOIN cat_base b ON a.category_id = b.category_id
            ORDER BY a.category_id, a.aspect_id
            """
        )

        # 5. Gold product_issue_evidence: nối aspect tiêu cực với comment thật của khách cho Dashboard
        issue_evidence_df = spark.sql(
            f"""
            SELECT
                a.category_id,
                a.product_key,
                a.window_start,
                a.aspect_id,
                a.sentiment,
                a.evidence_text,
                r.review_key,
                r.rating,
                r.title,
                r.text,
                r.review_created_at,
                a.prediction_set_id,
                w.data_as_of
            FROM silver_aspects a
            INNER JOIN silver_reviews r
                ON a.review_key = r.review_key
               AND a.content_hash = r.content_hash
            CROSS JOIN v_watermark w
            WHERE a.prediction_set_id = '{safe_ps_id}'
              AND a.sentiment IN ({neg_in})
            ORDER BY a.window_start DESC, a.category_id, a.product_key, a.aspect_id
            """
        )

        # Ghi 5 bảng Gold Parquet (overwrite đảm bảo idempotent)
        overview_df.write.mode("overwrite").parquet(str(config.GOLD_OVERVIEW_PATH))
        base_counts_df.write.mode("overwrite").parquet(str(config.GOLD_BASE_COUNTS_PATH))
        mart_aspect_window_df.write.mode("overwrite").parquet(str(config.GOLD_MART_PATH))
        category_matrix_df.write.mode("overwrite").parquet(str(config.GOLD_CATEGORY_MATRIX_PATH))
        issue_evidence_df.write.mode("overwrite").parquet(str(config.GOLD_ISSUE_EVIDENCE_PATH))

        # Đọc lại từ Gold Parquet để xác minh & xuất báo cáo/CSV dễ kiểm tra
        ov_check = spark.read.parquet(str(config.GOLD_OVERVIEW_PATH))
        base_check = spark.read.parquet(str(config.GOLD_BASE_COUNTS_PATH))
        mart_check = spark.read.parquet(str(config.GOLD_MART_PATH))
        cat_check = spark.read.parquet(str(config.GOLD_CATEGORY_MATRIX_PATH))
        ev_check = spark.read.parquet(str(config.GOLD_ISSUE_EVIDENCE_PATH))

        out_dir.mkdir(parents=True, exist_ok=True)
        if export_readable:
            import polars as pl

            pl.read_parquet(str(config.GOLD_OVERVIEW_PATH / "*.parquet")).write_csv(out_dir / "gold_overview.csv")
            pl.read_parquet(str(config.GOLD_BASE_COUNTS_PATH / "*.parquet")).write_csv(out_dir / "gold_base_counts.csv")
            pl.read_parquet(str(config.GOLD_MART_PATH / "*.parquet")).write_csv(out_dir / "gold_mart_aspect_window.csv")
            pl.read_parquet(str(config.GOLD_CATEGORY_MATRIX_PATH / "*.parquet")).write_csv(out_dir / "gold_category_aspect_matrix.csv")
            pl.read_parquet(str(silver_reviews_path / "*.parquet")).select(
                ["review_key", "category_id", "product_key", "rating", "title", "text", "absa_status", "review_created_at", "window_start"]
            ).write_csv(out_dir / "silver_reviews_with_text.csv")
            pl.read_parquet(str(config.GOLD_ISSUE_EVIDENCE_PATH / "*.parquet")).write_csv(
                out_dir / "gold_product_issue_evidence.csv"
            )

        ov_rows = ov_check.collect()
        data_as_of_val = ov_rows[0]["data_as_of"].isoformat() if (ov_rows and ov_rows[0]["data_as_of"]) else None

        summary = {
            "generated_at": datetime.now(VN_TZ).isoformat(timespec="seconds"),
            "prediction_set_id": prediction_set_id,
            "data_as_of": data_as_of_val,
            "row_counts": {
                "gold_overview": ov_check.count(),
                "gold_base_counts": base_check.count(),
                "gold_mart_aspect_window": mart_check.count(),
                "gold_category_aspect_matrix": cat_check.count(),
                "gold_product_issue_evidence": ev_check.count(),
            },
            "paths": {
                "gold_overview": str(config.GOLD_OVERVIEW_PATH),
                "gold_base_counts": str(config.GOLD_BASE_COUNTS_PATH),
                "gold_mart_aspect_window": str(config.GOLD_MART_PATH),
                "gold_category_aspect_matrix": str(config.GOLD_CATEGORY_MATRIX_PATH),
                "gold_product_issue_evidence": str(config.GOLD_ISSUE_EVIDENCE_PATH),
            },
        }
        (out_dir / "e03_summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")

        logger.info("data_as_of: %s", data_as_of_val)
        logger.info("Row counts: %s", summary["row_counts"])
        logger.info("\n--- GOLD OVERVIEW ---\n%s", ov_check._jdf.showString(20, 40, False))
        logger.info("\n--- GOLD BASE COUNTS ---\n%s", base_check._jdf.showString(20, 40, False))
        logger.info("\n--- GOLD MART ASPECT WINDOW ---\n%s", mart_check._jdf.showString(30, 40, False))
        logger.info("\n--- GOLD CATEGORY ASPECT MATRIX ---\n%s", cat_check._jdf.showString(30, 40, False))
        logger.info("\n--- GOLD PRODUCT ISSUE EVIDENCE (WITH TEXT) ---\n%s", ev_check._jdf.showString(15, 40, False))
        logger.info("=== HOÀN TẤT JOB E03 (Artifacts tại %s) ===", out_dir.resolve())
        return summary
    finally:
        if own_spark and stop_spark:
            spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="E03 Spark SQL Gold KPI Aggregation")
    parser.add_argument("--prediction-set", default=config.ACTIVE_PREDICTION_SET_ID)
    parser.add_argument("--silver-reviews", type=Path, default=config.SILVER_REVIEWS_PATH)
    parser.add_argument("--silver-aspects", type=Path, default=config.SILVER_ASPECTS_PATH)
    parser.add_argument("--out-dir", type=Path, default=config.E03_OUTPUT_DIR)
    args = parser.parse_args()

    run_e03_gold_kpi(
        prediction_set_id=args.prediction_set,
        silver_reviews_path=args.silver_reviews,
        silver_aspects_path=args.silver_aspects,
        out_dir=args.out_dir,
    )