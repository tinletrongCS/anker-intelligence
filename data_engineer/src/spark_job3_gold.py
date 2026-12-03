import argparse
import os
import uuid
from datetime import datetime, timezone
import psycopg
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.window import Window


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
      - df_reviews: review_id, revision_id, product_id, category_id, rating, review_created_at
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
            F.date_trunc("week", "r.review_created_at").cast("date").alias("window_start"),
            F.when(F.col("p.prediction_id").isNotNull(), F.lit(1)).otherwise(F.lit(0)).alias("has_absa"),
            F.col("p.prediction_id"),
        )
    )

    # 1. mart_review_window (Trend theo tuần)
    mart_review_window = (
        base_rev.groupBy("product_id", "category_id", "window_start")
        .agg(
            F.count("review_id").alias("review_count"),
            F.avg("rating").alias("avg_rating"),
            F.sum("has_absa").alias("absa_covered_count"),
            (F.sum("has_absa") / F.count("review_id")).alias("coverage_rate"),
        )
        .withColumn("window_type", F.lit("7d"))
    )

    # 2. mart_aspect_window (Aggregate theo aspect_id + window)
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
        )
        .withColumn(
            "negative_rate",
            F.when(F.col("mention_count") > 0, F.col("negative_count") / F.col("mention_count")).otherwise(0.0),
        )
        .withColumn("window_type", F.lit("7d"))
    )

    # 3. Alert Rules: >= 20 mention, delta >= 5pp (0.05) hoặc tăng >= 1.5x so với kỳ trước
    w_prev = Window.partitionBy("product_id", "aspect_id").orderBy("window_start")
    alerts = (
        mart_aspect_window.withColumn("prev_neg_rate", F.lag("negative_rate").over(w_prev))
        .withColumn("delta_pp", F.col("negative_rate") - F.coalesce(F.col("prev_neg_rate"), F.lit(0.0)))
        .withColumn(
            "ratio_vs_prev",
            F.when(F.col("prev_neg_rate") > 0, F.col("negative_rate") / F.col("prev_neg_rate")).otherwise(0.0),
        )
        .filter(
            (F.col("mention_count") >= 20)
            & ((F.col("delta_pp") >= 0.05) | (F.col("ratio_vs_prev") >= 1.5))
        )
        .select(
            "product_id",
            "category_id",
            "aspect_id",
            "window_start",
            "mention_count",
            "negative_rate",
            "delta_pp",
            "ratio_vs_prev",
        )
    )

    return mart_review_window, mart_aspect_window, alerts


def log_pipeline_run(
    pg_dsn: str, mode: str, status: str, started_at: datetime, rows_in: int, rows_out: int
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
                    "staging_run_no_overwrite",
                ),
            )
        conn.commit()


# ==============================================================================
# LUỒNG 1: BATCH (Đọc toàn bộ lịch sử từ Neon Postgres)
# ==============================================================================
def run_batch(spark: SparkSession, jdbc_url: str, props: dict, pg_dsn: str, pred_set_id: str) -> None:
    started_at = datetime.now(timezone.utc)

    df_reviews = read_pg_table(
        spark, jdbc_url, props,
        """
        SELECT r.review_id, r.current_revision_id AS revision_id,
               r.product_id, r.category_id, rr.rating, r.review_created_at
        FROM public.review r
        JOIN public.review_revision rr ON r.current_revision_id = rr.revision_id
        """
    )
    df_pred = read_pg_table(
        spark, jdbc_url, props,
        f"""
        SELECT prediction_id, revision_id
        FROM public.absa_prediction
        WHERE prediction_set_id = '{pred_set_id}' AND status = 'ok'
        """
    )
    df_aspect = read_pg_table(
        spark, jdbc_url, props,
        "SELECT prediction_id, aspect_id, sentiment FROM public.absa_aspect"
    )

    mart_rev, mart_asp, alerts = compute_gold_marts(df_reviews, df_pred, df_aspect)
    mart_rev.cache()
    mart_asp.cache()
    alerts.cache()

    # Ghi ra bảng tạm stg_mart_* (KHÔNG ghi đè bảng Gold hiện có)
    mart_rev.write.option("batchsize", "5000").jdbc(jdbc_url, "public.stg_mart_review_window", mode="overwrite", properties=props)
    mart_asp.write.option("batchsize", "5000").jdbc(jdbc_url, "public.stg_mart_aspect_window", mode="overwrite", properties=props)
    alerts.write.option("batchsize", "5000").jdbc(jdbc_url, "public.stg_alert", mode="overwrite", properties=props)

    c_rev, c_asp, c_alt = mart_rev.count(), mart_asp.count(), alerts.count()
    log_pipeline_run(pg_dsn, "batch", "success", started_at, df_reviews.count(), c_rev + c_asp + c_alt)
    print(f"[BATCH] Done -> stg_mart_review_window={c_rev:,} | stg_mart_aspect_window={c_asp:,} | stg_alert={c_alt:,}")


# ==============================================================================
# LUỒNG 2: STREAMING (Đọc Kafka absa.results.v1 -> Incremental Gold)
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
) -> None:
    stream_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .load()
        .selectExpr("CAST(value AS STRING) AS json_str")
    )

    def _foreach_batch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        started_at = datetime.now(timezone.utc)

        product_ids = [
            r[0]
            for r in batch_df.select(F.get_json_object("json_str", "$.product_id")).distinct().collect()
            if r[0]
        ]
        if not product_ids:
            return

        in_clause = ", ".join(f"'{pid}'" for pid in product_ids)

        df_reviews = read_pg_table(
            spark, jdbc_url, props,
            f"""
            SELECT r.review_id, r.current_revision_id AS revision_id,
                   r.product_id, r.category_id, rr.rating, r.review_created_at
            FROM public.review r
            JOIN public.review_revision rr ON r.current_revision_id = rr.revision_id
            WHERE r.product_id IN ({in_clause})
              AND r.review_created_at >= NOW() - INTERVAL '28 days'
            """
        )
        df_pred = read_pg_table(
            spark, jdbc_url, props,
            f"""
            SELECT prediction_id, revision_id
            FROM public.absa_prediction
            WHERE prediction_set_id = '{pred_set_id}' AND status = 'ok'
            """
        )
        df_aspect = read_pg_table(
            spark, jdbc_url, props,
            "SELECT prediction_id, aspect_id, sentiment FROM public.absa_aspect"
        )

        mart_rev, mart_asp, alerts = compute_gold_marts(df_reviews, df_pred, df_aspect)
        mart_rev.write.jdbc(jdbc_url, "public.stg_mart_review_window", mode="overwrite", properties=props)
        mart_asp.write.jdbc(jdbc_url, "public.stg_mart_aspect_window", mode="overwrite", properties=props)
        alerts.write.jdbc(jdbc_url, "public.stg_alert", mode="overwrite", properties=props)

        c_rev = mart_rev.count()
        log_pipeline_run(pg_dsn, "streaming", "success", started_at, len(product_ids), c_rev)
        print(f"[STREAMING batch={batch_id}] Updated {len(product_ids)} products -> Gold refreshed.")

    query = (
        stream_df.writeStream.foreachBatch(_foreach_batch)
        .option("checkpointLocation", checkpoint_dir)
        .trigger(processingTime="30 seconds")
        .start()
    )
    query.awaitTermination()


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--mode", choices=["batch", "streaming"], required=True)
    p.add_argument("--jdbc-url", required=True)
    p.add_argument("--pg-user", required=True)
    p.add_argument("--pg-password", required=True)
    p.add_argument("--pg-dsn", default=os.environ.get("DATABASE_URL", ""))
    p.add_argument("--prediction-set-id", default="qwen35_2b_prompt_v1_taxonomy_v2")
    p.add_argument("--kafka-bootstrap", default="localhost:9092")
    p.add_argument("--kafka-topic", default="absa.results.v1")
    p.add_argument("--checkpoint-dir", default="checkpoints/spark_job3_gold")
    args = p.parse_args()

    spark = build_spark(f"anker-spark-job3-gold-{args.mode}")
    props = {
        "user": args.pg_user,
        "password": args.pg_password,
        "driver": "org.postgresql.Driver",
        "sslmode": "require",
    }

    if args.mode == "batch":
        run_batch(spark, args.jdbc_url, props, args.pg_dsn, args.prediction_set_id)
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
        )


if __name__ == "__main__":
    main()