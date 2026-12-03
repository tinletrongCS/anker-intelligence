from __future__ import annotations

import argparse
import os
import re
from datetime import datetime, timezone
from typing import Iterable

import psycopg
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.window import Window

STG_REVIEW_TABLE = "public.stg_mart_review_window"
STG_ASPECT_TABLE = "public.stg_mart_aspect_window"
STG_ALERT_TABLE = "public.stg_alert"

_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_.\-:]+$")


def _validate_identifier(value: str, name: str) -> str:
    if not value or not _SAFE_ID_RE.match(value):
        raise ValueError(f"Giá trị {name} không hợp lệ: {value!r}")
    return value


def build_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def read_pg_table(spark: SparkSession, jdbc_url: str, props: dict, query: str) -> DataFrame:
    return (
        spark.read.option("fetchsize", "10000")
        .jdbc(url=jdbc_url, table=f"({query}) AS t", properties=props)
    )


# ==============================================================================
# CORE GOLD LOGIC (Dùng chung cho cả Luồng Batch và Luồng Streaming)
# ==============================================================================
def compute_gold_marts(
    df_reviews: DataFrame,
    df_pred: DataFrame,
    df_aspect: DataFrame,
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """
    Input columns:
    - df_reviews: review_id, revision_id, product_id, category_id, rating, has_text, effective_ts
    - df_pred:    prediction_id, revision_id
    - df_aspect:  prediction_id, aspect_id, sentiment
    """
    base_rev = (
        df_reviews.alias("r")
        .join(df_pred.alias("p"), F.col("r.revision_id") == F.col("p.revision_id"), "left")
        .select(
            F.col("r.review_id"),
            F.col("r.product_id"),
            F.col("r.category_id"),
            F.col("r.rating"),
            F.coalesce(F.col("r.has_text"), F.lit(False)).alias("has_text"),
            F.date_trunc("week", F.col("r.effective_ts")).cast("date").alias("window_start"),
            F.when(F.col("p.prediction_id").isNotNull(), F.lit(1)).otherwise(F.lit(0)).alias("has_absa"),
            F.col("p.prediction_id"),
        )
    )

    # 1. mart_review_window (Trend theo tuần)
    mart_review_window = (
        base_rev.groupBy("product_id", "category_id", "window_start")
        .agg(
            F.count("review_id").alias("review_count"),
            F.sum(F.when(F.col("has_text"), F.lit(1)).otherwise(F.lit(0))).alias("text_review_count"),
            F.avg("rating").alias("avg_rating"),
            F.sum("has_absa").alias("absa_covered_count"),
        )
        .withColumn(
            "coverage_rate",
            F.when(
                F.col("text_review_count") > 0,
                F.col("absa_covered_count") / F.col("text_review_count"),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn("window_type", F.lit("7d"))
    )

    # 2. mart_aspect_window (Aggregate theo product_id + aspect_id + window)
    base_asp = (
        base_rev.join(df_aspect.alias("a"), "prediction_id", "inner")
        .select(
            "product_id",
            "category_id",
            "window_start",
            F.col("a.aspect_id"),
            F.col("a.sentiment"),
        )
    )

    mart_aspect_window = (
        base_asp.groupBy("product_id", "category_id", "window_start", "aspect_id")
        .agg(
            F.count("*").alias("mention_count"),
            F.sum(F.when(F.col("sentiment") == "negative", 1).otherwise(0)).alias("negative_count"),
            F.sum(F.when(F.col("sentiment") == "positive", 1).otherwise(0)).alias("positive_count"),
            F.sum(F.when(F.col("sentiment") == "neutral", 1).otherwise(0)).alias("neutral_count"),
            F.sum(F.when(F.col("sentiment") == "mixed", 1).otherwise(0)).alias("mixed_count"),
        )
        .withColumn(
            "negative_rate",
            F.when(F.col("mention_count") > 0, F.col("negative_count") / F.col("mention_count"))
            .otherwise(F.lit(None).cast("double")),
        )
        .withColumn("window_type", F.lit("7d"))
    )

    # 3. Alert Rules: >= 20 mention, có kỳ nền (prev_neg_rate NOT NULL),
    #    delta >= 5pp (0.05) hoặc tăng >= 1.5x so với kỳ trước
    w_prev = Window.partitionBy("product_id", "aspect_id").orderBy("window_start")
    alerts = (
        mart_aspect_window.withColumn("prev_neg_rate", F.lag("negative_rate").over(w_prev))
        .filter(F.col("prev_neg_rate").isNotNull())
        .withColumn("delta_pp", F.col("negative_rate") - F.col("prev_neg_rate"))
        .withColumn(
            "ratio_vs_prev",
            F.when(F.col("prev_neg_rate") > 0, F.col("negative_rate") / F.col("prev_neg_rate"))
            .otherwise(F.lit(None).cast("double")),
        )
        .filter(
            (F.col("mention_count") >= 20)
            & (
                (F.col("delta_pp") >= 0.05)
                | (F.coalesce(F.col("ratio_vs_prev"), F.lit(0.0)) >= 1.5)
            )
        )
        .select(
            "product_id",
            "category_id",
            "aspect_id",
            "window_start",
            "mention_count",
            "negative_rate",
            "prev_neg_rate",
            "delta_pp",
            "ratio_vs_prev",
        )
    )

    return mart_review_window, mart_aspect_window, alerts


def log_pipeline_run(
    pg_dsn: str,
    mode: str,
    status: str,
    started_at: datetime,
    rows_in: int,
    rows_out: int,
    note: str = "staging_run_no_overwrite",
) -> None:
    if not pg_dsn:
        return
    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO public.pipeline_run (
                    job_name, status, started_at, finished_at, rows_in, rows_out, note
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    f"spark_job3_gold_{mode}",
                    status,
                    started_at,
                    datetime.now(timezone.utc),
                    rows_in,
                    rows_out,
                    note[:500],
                ),
            )
        conn.commit()


def resolve_affected_product_ids(
    pg_dsn: str, raw_product_ids: Iterable[str], review_keys: Iterable[str]
) -> list[int]:
    """Chuẩn hóa danh sách product_id (int) từ cả $.product_id và $.review_key."""
    pids: set[int] = set()
    for p in raw_product_ids:
        if p is not None and str(p).strip().isdigit():
            pids.add(int(str(p).strip()))

    keys = [str(k).strip() for k in review_keys if k and str(k).strip()]
    if keys and pg_dsn:
        with psycopg.connect(pg_dsn) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT DISTINCT product_id FROM public.review WHERE review_key = ANY(%s)",
                    (keys,),
                )
                for (pid,) in cur.fetchall():
                    if pid is not None:
                        pids.add(int(pid))

    return sorted(pids)



def write_csv_results(
    mart_rev: DataFrame, mart_asp: DataFrame, alerts: DataFrame, output_dir: str, mode: str
) -> dict:
    import json
    from pathlib import Path
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    for name, df in (
        ("mart_review_window", mart_rev),
        ("mart_aspect_window", mart_asp),
        ("alert", alerts),
    ):
        df.coalesce(1).write.mode("overwrite").option("header", "true").csv(str(out / name))
    summary = {
        "mode": mode,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "mart_review_window_rows": mart_rev.count(),
        "mart_aspect_window_rows": mart_asp.count(),
        "alert_rows": alerts.count(),
    }
    (out / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


def delete_staging_products(pg_dsn: str, product_ids: list[int]) -> None:
    """Xóa phạm vi các product_id sắp cập nhật khỏi bảng stg_* (nếu bảng đã tồn tại)."""
    if not pg_dsn or not product_ids:
        return
    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            for tbl in (STG_REVIEW_TABLE, STG_ASPECT_TABLE, STG_ALERT_TABLE):
                cur.execute("SELECT to_regclass(%s)", (tbl,))
                if cur.fetchone()[0] is not None:
                    cur.execute(f"DELETE FROM {tbl} WHERE product_id = ANY(%s)", (product_ids,))
        conn.commit()


# ==============================================================================
# LUỒNG 1: BATCH (Đọc toàn bộ lịch sử từ Neon Postgres -> Ghi bảng tạm stg_*)
# ==============================================================================
def run_batch(
    spark: SparkSession, jdbc_url: str, props: dict, pg_dsn: str, pred_set_id: str,
    output_mode: str = 'csv', output_dir: str = 'output_results/spark_job3'
) -> None:
    pred_set_id = _validate_identifier(pred_set_id, "prediction_set_id")
    started_at = datetime.now(timezone.utc)
    mart_rev = mart_asp = alerts = None

    try:
        df_reviews = read_pg_table(
            spark,
            jdbc_url,
            props,
            """
            SELECT r.review_id,
                   r.current_revision_id AS revision_id,
                   r.product_id,
                   r.category_id,
                   rr.rating,
                   rr.has_text,
                   COALESCE(r.review_created_at, rr.fetched_at) AS effective_ts
            FROM public.review r
            JOIN public.review_revision rr ON r.current_revision_id = rr.revision_id
            """,
        )
        df_pred = read_pg_table(
            spark,
            jdbc_url,
            props,
            f"""
            SELECT prediction_id, revision_id
            FROM public.absa_prediction
            WHERE prediction_set_id = '{pred_set_id}' AND status = 'ok'
            """,
        )
        df_aspect = read_pg_table(
            spark,
            jdbc_url,
            props,
            f"""
            SELECT a.prediction_id, a.aspect_id, a.sentiment
            FROM public.absa_aspect a
            JOIN public.absa_prediction p ON p.prediction_id = a.prediction_id
            WHERE p.prediction_set_id = '{pred_set_id}' AND p.status = 'ok'
            """,
        )

        mart_rev, mart_asp, alerts = compute_gold_marts(df_reviews, df_pred, df_aspect)
        mart_rev.cache()
        mart_asp.cache()
        alerts.cache()

        if output_mode == "csv":
            # Chỉ xuất file ra máy (CSV + summary.json); không tạo/ghi bảng nào trên Neon
            summary = write_csv_results(mart_rev, mart_asp, alerts, output_dir, "batch")
            print(f"[BATCH] CSV -> {output_dir} | {summary}")
        else:
            # Ghi ra bảng tạm stg_mart_* (KHÔNG ghi đè bảng Gold chính thức)
            mart_rev.write.option("batchsize", "5000").jdbc(
                jdbc_url, STG_REVIEW_TABLE, mode="overwrite", properties=props
            )
            mart_asp.write.option("batchsize", "5000").jdbc(
                jdbc_url, STG_ASPECT_TABLE, mode="overwrite", properties=props
            )
            alerts.write.option("batchsize", "5000").jdbc(
                jdbc_url, STG_ALERT_TABLE, mode="overwrite", properties=props
            )

        stats = mart_rev.agg(
            F.count("*").alias("c_rev"),
            F.coalesce(F.sum("review_count"), F.lit(0)).alias("rows_in"),
        ).first()
        c_rev = int(stats["c_rev"])
        rows_in = int(stats["rows_in"])
        c_asp = mart_asp.count()
        c_alt = alerts.count()

        log_pipeline_run(pg_dsn, "batch", "success", started_at, rows_in, c_rev + c_asp + c_alt)
        target = output_dir if output_mode == "csv" else "Neon stg_*"
        print(
            f"[BATCH] Done (rows_in={rows_in:,}) -> {target}: "
            f"mart_review_window={c_rev:,} | mart_aspect_window={c_asp:,} | alert={c_alt:,}"
        )
    except Exception as exc:
        log_pipeline_run(pg_dsn, "batch", "failed", started_at, 0, 0, note=str(exc))
        raise
    finally:
        for df in (mart_rev, mart_asp, alerts):
            if df is not None:
                df.unpersist()


# ==============================================================================
# LUỒNG 2: STREAMING (Đọc Kafka absa.results.v1 -> Incremental Update stg_*)
# ==============================================================================
def run_streaming(
    spark: SparkSession,
    kafka_bootstrap: str,
    topic: str,
    jdbc_url: str,
    props: dict,
    pg_dsn: str,
    pred_set_id: str,
    checkpoint_dir: str,
    trigger_interval: str = "30 seconds",
    starting_offsets: str = "latest",
    lookback_days: int = 0,
) -> None:
    pred_set_id = _validate_identifier(pred_set_id, "prediction_set_id")

    stream_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
        .selectExpr("CAST(value AS STRING) AS json_str")
    )

    def _foreach_batch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        started_at = datetime.now(timezone.utc)
        mart_rev = mart_asp = alerts = None

        try:
            extracted = (
                batch_df.select(
                    F.get_json_object("json_str", "$.product_id").alias("product_id"),
                    F.get_json_object("json_str", "$.review_key").alias("review_key"),
                )
                .distinct()
                .collect()
            )
            product_ids = resolve_affected_product_ids(
                pg_dsn,
                [r["product_id"] for r in extracted],
                [r["review_key"] for r in extracted],
            )
            if not product_ids:
                print(
                    f"[STREAMING batch={batch_id}] Bỏ qua: chưa map được product_id nào "
                    "(kiểm tra public.review đã sync chưa)."
                )
                return

            in_clause = ", ".join(str(pid) for pid in product_ids)
            time_filter = (
                f"AND COALESCE(r.review_created_at, rr.fetched_at) >= NOW() - INTERVAL '{int(lookback_days)} days'"
                if lookback_days > 0
                else ""
            )

            df_reviews = read_pg_table(
                spark,
                jdbc_url,
                props,
                f"""
                SELECT r.review_id,
                       r.current_revision_id AS revision_id,
                       r.product_id,
                       r.category_id,
                       rr.rating,
                       rr.has_text,
                       COALESCE(r.review_created_at, rr.fetched_at) AS effective_ts
                FROM public.review r
                JOIN public.review_revision rr ON r.current_revision_id = rr.revision_id
                WHERE r.product_id IN ({in_clause})
                  {time_filter}
                """,
            )
            df_pred = read_pg_table(
                spark,
                jdbc_url,
                props,
                f"""
                SELECT p.prediction_id, p.revision_id
                FROM public.absa_prediction p
                JOIN public.review r ON r.current_revision_id = p.revision_id
                WHERE r.product_id IN ({in_clause})
                  AND p.prediction_set_id = '{pred_set_id}'
                  AND p.status = 'ok'
                """,
            )
            df_aspect = read_pg_table(
                spark,
                jdbc_url,
                props,
                f"""
                SELECT a.prediction_id, a.aspect_id, a.sentiment
                FROM public.absa_aspect a
                JOIN public.absa_prediction p ON p.prediction_id = a.prediction_id
                JOIN public.review r ON r.current_revision_id = p.revision_id
                WHERE r.product_id IN ({in_clause})
                  AND p.prediction_set_id = '{pred_set_id}'
                  AND p.status = 'ok'
                """,
            )

            mart_rev, mart_asp, alerts = compute_gold_marts(df_reviews, df_pred, df_aspect)
            mart_rev.cache()
            mart_asp.cache()
            alerts.cache()

            c_rev, c_asp, c_alt = mart_rev.count(), mart_asp.count(), alerts.count()

            # Xóa theo phạm vi product_id rồi append để không làm mất dữ liệu các sản phẩm khác
            delete_staging_products(pg_dsn, product_ids)
            write_mode = "append" if pg_dsn else "overwrite"
            mart_rev.write.option("batchsize", "2000").jdbc(
                jdbc_url, STG_REVIEW_TABLE, mode=write_mode, properties=props
            )
            mart_asp.write.option("batchsize", "2000").jdbc(
                jdbc_url, STG_ASPECT_TABLE, mode=write_mode, properties=props
            )
            alerts.write.option("batchsize", "2000").jdbc(
                jdbc_url, STG_ALERT_TABLE, mode=write_mode, properties=props
            )

            log_pipeline_run(
                pg_dsn,
                "streaming",
                "success",
                started_at,
                len(product_ids),
                c_rev + c_asp + c_alt,
                note=f"batch_id={batch_id};products={len(product_ids)}",
            )
            print(
                f"[STREAMING batch={batch_id}] Updated {len(product_ids)} products -> "
                f"review_win={c_rev:,}, aspect_win={c_asp:,}, alert={c_alt:,}"
            )
        except Exception as exc:
            log_pipeline_run(pg_dsn, "streaming", "failed", started_at, 0, 0, note=str(exc))
            raise
        finally:
            for df in (mart_rev, mart_asp, alerts):
                if df is not None:
                    df.unpersist()

    query = (
        stream_df.writeStream.foreachBatch(_foreach_batch)
        .option("checkpointLocation", checkpoint_dir)
        .trigger(processingTime=trigger_interval)
        .start()
    )
    query.awaitTermination()


def main() -> None:
    p = argparse.ArgumentParser(description="Spark Job 3: Gold Mart & Alert Aggregation (Batch / Streaming)")
    p.add_argument("--mode", choices=["batch", "streaming"], required=True)
    p.add_argument("--jdbc-url", required=True)
    p.add_argument("--pg-user", required=True)
    p.add_argument("--pg-password", required=True)
    p.add_argument("--pg-dsn", default=os.environ.get("DATABASE_URL", ""))
    p.add_argument("--prediction-set-id", default="qwen35_2b_prompt_v1_taxonomy_v2")
    p.add_argument("--kafka-bootstrap", default="localhost:9092")
    p.add_argument("--kafka-topic", default="absa.results.v1")
    p.add_argument("--checkpoint-dir", default="checkpoints/spark_job3_gold")
    p.add_argument("--trigger-interval", default="30 seconds")
    p.add_argument("--starting-offsets", default="latest")
    p.add_argument("--lookback-days", type=int, default=0, help="0 = toàn bộ lịch sử của các product bị ảnh hưởng")
    p.add_argument("--output-mode", choices=["csv", "stg"], default="csv",
                   help="batch: csv = chỉ xuất CSV + summary.json ra máy (không ghi Neon); stg = ghi bảng stg_* trên Neon")
    p.add_argument("--output-dir", default="output_results/spark_job3", help="Thư mục xuất khi --output-mode csv")
    args = p.parse_args()

    spark = build_spark(f"anker-spark-job3-gold-{args.mode}")
    props = {
        "user": args.pg_user,
        "password": args.pg_password,
        "driver": "org.postgresql.Driver",
        "sslmode": "require",
    }

    try:
        if args.mode == "batch":
            run_batch(spark, args.jdbc_url, props, args.pg_dsn, args.prediction_set_id, args.output_mode, args.output_dir)
        else:
            run_streaming(
                spark,
                args.kafka_bootstrap,
                args.kafka_topic,
                args.jdbc_url,
                props,
                args.pg_dsn,
                args.prediction_set_id,
                args.checkpoint_dir,
                trigger_interval=args.trigger_interval,
                starting_offsets=args.starting_offsets,
                lookback_days=args.lookback_days,
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()