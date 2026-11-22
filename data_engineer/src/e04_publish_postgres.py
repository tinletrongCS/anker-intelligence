import argparse
import json
import logging
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path
import polars as pl

sys.path.append(str(Path(__file__).resolve().parent.parent))
import config

VN_TZ = timezone(timedelta(hours=7))

CREATE_TABLES_SQL = """
CREATE TABLE IF NOT EXISTS mart_aspect_window (
    category_id          TEXT NOT NULL,
    product_key          TEXT NOT NULL,
    window_start         DATE NOT NULL,
    aspect_id            TEXT NOT NULL,
    prediction_set_id    TEXT NOT NULL,
    review_count         BIGINT NOT NULL,
    text_review_count    BIGINT NOT NULL,
    predicted_count      BIGINT NOT NULL,
    predicted_coverage   DOUBLE PRECISION,
    mention_count        BIGINT NOT NULL,
    negative_count       BIGINT NOT NULL,
    negative_rate        DOUBLE PRECISION,
    complaint_prevalence DOUBLE PRECISION,
    data_as_of           TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (category_id, product_key, window_start, aspect_id, prediction_set_id)
);

CREATE TABLE IF NOT EXISTS product_issue_evidence (
    category_id          TEXT NOT NULL,
    product_key          TEXT NOT NULL,
    window_start         DATE NOT NULL,
    aspect_id            TEXT NOT NULL,
    sentiment            TEXT NOT NULL,
    evidence_text        TEXT,
    review_key           TEXT NOT NULL,
    rating               INTEGER,
    title                TEXT,
    text                 TEXT,
    review_created_at    TIMESTAMPTZ,
    prediction_set_id    TEXT NOT NULL,
    data_as_of           TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (review_key, aspect_id, prediction_set_id)
);

CREATE TABLE IF NOT EXISTS pipeline_run (
    run_id               TEXT PRIMARY KEY,
    mode                 TEXT NOT NULL,
    watermark_col        TEXT NOT NULL,
    watermark_value      TIMESTAMPTZ,
    rows_ingested        BIGINT NOT NULL,
    mart_rows_written    BIGINT NOT NULL,
    data_as_of           TIMESTAMPTZ,
    executed_at          TIMESTAMPTZ NOT NULL
);
"""

DELETE_MART_WINDOW_SQL = """
DELETE FROM mart_aspect_window
WHERE prediction_set_id = %s AND window_start = ANY(%s::date[]);
"""

INSERT_MART_ROW_SQL = """
INSERT INTO mart_aspect_window (
    category_id, product_key, window_start, aspect_id, prediction_set_id,
    review_count, text_review_count, predicted_count, predicted_coverage,
    mention_count, negative_count, negative_rate, complaint_prevalence, data_as_of
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
"""

DELETE_EVIDENCE_WINDOW_SQL = """
DELETE FROM product_issue_evidence
WHERE prediction_set_id = %s AND window_start = ANY(%s::date[]);
"""

INSERT_EVIDENCE_ROW_SQL = """
INSERT INTO product_issue_evidence (
    category_id, product_key, window_start, aspect_id, sentiment,
    evidence_text, review_key, rating, title, text, review_created_at,
    prediction_set_id, data_as_of
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
"""

SWAP_STAGING_TO_MART_SQL = """
DELETE FROM mart_aspect_window
WHERE prediction_set_id = %s AND window_start = ANY(%s::date[]);

INSERT INTO mart_aspect_window (
    category_id, product_key, window_start, aspect_id, prediction_set_id,
    review_count, text_review_count, predicted_count, predicted_coverage,
    mention_count, negative_count, negative_rate, complaint_prevalence, data_as_of
)
SELECT
    category_id, product_key, window_start::date, aspect_id, prediction_set_id,
    review_count, text_review_count, predicted_count, predicted_coverage,
    mention_count, negative_count, negative_rate, complaint_prevalence, data_as_of
FROM mart_aspect_window_staging;
"""


def setup_e04_logger(log_path: Path) -> logging.Logger:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("e04_publish_postgres")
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


def load_parquet_dir(path: Path) -> pl.DataFrame:
    if not path.exists():
        return pl.DataFrame()
    if path.is_dir():
        files = list(path.glob("*.parquet"))
        return pl.read_parquet(str(path / "*.parquet")) if files else pl.DataFrame()
    return pl.read_parquet(str(path))


def _resolve_deterministic_as_of(df: pl.DataFrame, override: datetime | None = None) -> datetime:
    """Ưu tiên lấy data_as_of từ chính Gold Parquet để chạy lại 2 lần không bị đổi mốc thời gian."""
    if override is not None:
        return override
    if not df.is_empty() and "data_as_of" in df.columns:
        max_val = df["data_as_of"].max()
        if isinstance(max_val, datetime):
            return max_val if max_val.tzinfo else max_val.replace(tzinfo=VN_TZ)
        if isinstance(max_val, str):
            return datetime.fromisoformat(max_val)
    return datetime.now(VN_TZ)


def publish_mart_to_postgres(
    conn,
    gold_df: pl.DataFrame,
    evidence_df: pl.DataFrame | None = None,
    target_windows: list[str] | None = None,
    data_as_of: datetime | None = None,
) -> dict:
    """
    Ghi Gold KPI (mart_aspect_window) và comment vấn đề (product_issue_evidence) vào PostgreSQL
    trong 1 transaction duy nhất: thay nguyên window bị ảnh hưởng -> chạy lại 2 lần không đổi dữ liệu.
    """
    as_of = _resolve_deterministic_as_of(gold_df, override=data_as_of)

    if gold_df.is_empty():
        return {
            "rows_written": 0,
            "evidence_rows_written": 0,
            "windows": [],
            "prediction_set_id": config.ACTIVE_PREDICTION_SET_ID,
            "data_as_of": as_of.isoformat(),
        }

    pred_set_id = (
        str(gold_df["prediction_set_id"][0])
        if "prediction_set_id" in gold_df.columns
        else config.ACTIVE_PREDICTION_SET_ID
    )

    # Nếu chỉ định target_windows (chế độ incremental), chỉ cập nhật đúng các tuần bị ảnh hưởng
    mart_slice = gold_df.filter(pl.col("window_start").is_in(target_windows)) if target_windows else gold_df
    windows = sorted(mart_slice["window_start"].unique().to_list())

    mart_records = [
        (
            row["category_id"],
            row["product_key"],
            row["window_start"],
            row["aspect_id"],
            pred_set_id,
            int(row["review_count"]),
            int(row["text_review_count"]),
            int(row["predicted_count"]),
            row["predicted_coverage"],
            int(row["mention_count"]),
            int(row["negative_count"]),
            row["negative_rate"],
            row["complaint_prevalence"],
            as_of,
        )
        for row in mart_slice.iter_rows(named=True)
    ]

    ev_records = []
    if evidence_df is not None and not evidence_df.is_empty():
        ev_slice = evidence_df.filter(pl.col("window_start").is_in(windows)) if windows else evidence_df
        ev_records = [
            (
                row["category_id"],
                row["product_key"],
                row["window_start"],
                row["aspect_id"],
                row["sentiment"],
                row.get("evidence_text"),
                row["review_key"],
                int(row["rating"]) if row.get("rating") is not None else None,
                row.get("title"),
                row.get("text"),
                row.get("review_created_at"),
                pred_set_id,
                as_of,
            )
            for row in ev_slice.iter_rows(named=True)
        ]

    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLES_SQL)
            if windows:
                cur.execute(DELETE_MART_WINDOW_SQL, (pred_set_id, windows))
                cur.executemany(INSERT_MART_ROW_SQL, mart_records)
                if ev_records:
                    cur.execute(DELETE_EVIDENCE_WINDOW_SQL, (pred_set_id, windows))
                    cur.executemany(INSERT_EVIDENCE_ROW_SQL, ev_records)
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    return {
        "rows_written": len(mart_records),
        "evidence_rows_written": len(ev_records),
        "windows": windows,
        "prediction_set_id": pred_set_id,
        "data_as_of": as_of.isoformat(),
    }


def publish_via_spark_jdbc(
    gold_mart_path: Path = config.GOLD_MART_PATH,
    jdbc_url: str = config.POSTGRES_JDBC_URL,
    pg_user: str = config.POSTGRES_USER,
    pg_password: str = config.POSTGRES_PASSWORD,
    dsn: str = config.POSTGRES_DSN,
    target_windows: list[str] | None = None,
) -> dict:
    """
    Cơ chế Spark JDBC chuẩn E04:
      1. PySpark ghi bảng Gold ra bảng tạm `mart_aspect_window_staging` qua JDBC.
      2. Mở 1 SQL transaction trên PostgreSQL để thay nguyên window từ staging -> mart_aspect_window.
    """
    import psycopg
    from src.e02_bronze_silver import get_spark

    spark = get_spark("AnkerSellerIntelligence-E04-JDBC")
    try:
        mart_df = spark.read.parquet(str(gold_mart_path))
        if target_windows:
            mart_df = mart_df.filter(mart_df.window_start.isin(target_windows))

        windows = [r["window_start"] for r in mart_df.select("window_start").distinct().collect()]
        pred_set_id = mart_df.select("prediction_set_id").first()["prediction_set_id"] if windows else config.ACTIVE_PREDICTION_SET_ID
        data_as_of_val = mart_df.agg({"data_as_of": "max"}).first()[0]
        row_count = mart_df.count()

        if row_count == 0:
            return {"rows_written": 0, "windows": [], "method": "spark_jdbc"}

        (
            mart_df.write.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", "mart_aspect_window_staging")
            .option("user", pg_user)
            .option("password", pg_password)
            .option("driver", "org.postgresql.Driver")
            .mode("overwrite")
            .save()
        )
    finally:
        spark.stop()

    with psycopg.connect(dsn) as conn:
        try:
            with conn.cursor() as cur:
                cur.execute(CREATE_TABLES_SQL)
                cur.execute(SWAP_STAGING_TO_MART_SQL, (pred_set_id, sorted(windows)))
            conn.commit()
        except Exception:
            conn.rollback()
            raise

    return {
        "rows_written": row_count,
        "windows": sorted(windows),
        "prediction_set_id": pred_set_id,
        "data_as_of": data_as_of_val.isoformat() if data_as_of_val else None,
        "method": "spark_jdbc",
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="E04 Publish Gold KPI & Issue Evidence to PostgreSQL")
    parser.add_argument("--method", choices=["psycopg", "spark_jdbc"], default="psycopg")
    parser.add_argument("--out-dir", type=Path, default=config.E04_OUTPUT_DIR)
    args = parser.parse_args()

    logger = setup_e04_logger(args.out_dir / "e04_run.log")
    logger.info("=== BẮT ĐẦU JOB E04 (method=%s) ===", args.method)

    if args.method == "spark_jdbc":
        summary = publish_via_spark_jdbc()
    else:
        import psycopg

        gold_df = load_parquet_dir(config.GOLD_MART_PATH)
        ev_df = load_parquet_dir(config.GOLD_ISSUE_EVIDENCE_PATH)
        with psycopg.connect(config.POSTGRES_DSN) as conn:
            summary = publish_mart_to_postgres(conn, gold_df, evidence_df=ev_df)

    args.out_dir.mkdir(parents=True, exist_ok=True)
    (args.out_dir / "e04_summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    logger.info("E04 Summary: %s", summary)
    logger.info("=== HOÀN TẤT JOB E04 ===")


if __name__ == "__main__":
    main()