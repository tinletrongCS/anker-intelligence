#!/usr/bin/env python3
"""
Spark Job 1 — Structured Streaming (thay `cleaning_consumer.py`)
================================================================
Luồng khớp slide + contract anker-intelligence:

  reviews.raw.v1
    -> parse + validate          lỗi -> pipeline.dlq.v1 (+ ops_dead_letter_events)
    -> clean                     HTML / star-title / URL / email / SĐT (giữ nguyên luật)
    -> normalize                 UTC, brand chính hãng theo store
    -> deduplicate               review_id + watermark(ingest_timestamp)
    -> category mapping          taxonomy v2 — 5 ngành
    -> revision detection        content_hash = md5(text)
    -> Silver clean              public.silver_reviews_clean
                                 + silver.anker.reviews.clean.v1
    -> ABSA queue (có text NLP)  absa.requests.bulk.v1 / live.v1 (tiêu đề hoặc thân, xem build_absa_request)

Giữ nguyên luật làm sạch: UDF gọi `spark_cleaning.process_raw_payload`,
vốn dùng chung `common_config` với `cleaning_consumer.py` (consumer cũ
giữ lại để rollback, không chạy song song cùng group/checkpoint).

Chạy Kafka (Structured Streaming):
  python src/spark_job1_cleaning.py \
      --dim-csv output_csv/dim_products.csv \
      --trigger availableNow

Chạy liên tục: bỏ --trigger (mặc định processingTime=10s qua --processing-time).

Bronze trên Postgres (de_lakehouse.bronze_raw_reviews, vd. Neon) -> Silver (chạy hết rồi dừng):
  BRONZE_DSN=<neon> python src/spark_job1_cleaning.py --source bronze-pg --products-source pg \
      --sink pg --replace
  (--silver-dsn / SILVER_DSN mặc định = BRONZE_DSN; --sink pg chỉ ghi silver_reviews_clean/filtered,
   không ghi bảng vận hành, không đẩy Kafka; --replace = thay toàn bộ Silver trong 1 transaction.)

Smoke test không cần Kafka/PG (Spark batch trên JSONL, ghi JSONL ra đĩa):
  python src/spark_job1_cleaning.py --source file \
      --input data/smoke_raw.jsonl --dim-csv output_csv/dim_products.csv \
      --sink file --output-dir data/spark_smoke_out
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

sys.path.insert(0, str(Path(__file__).resolve().parent))

from common_config import (  # noqa: E402
    KAFKA_BOOTSTRAP_SERVERS,
    PgConfig,
    TOPIC_DLQ,
    TOPIC_RAW,
    ensure_handoff_schema,
    ensure_silver_schema,
    setup_logger,
)
from spark_cleaning import (  # noqa: E402
    dedupe_cleaned_rows,
    load_products_from_dim_csv,
    load_products_from_meta_jsonl,
    load_products_from_pg,
    process_raw_payload,
    silver_and_absa,
)

logger = setup_logger("spark_job1_cleaning")


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Spark Job 1 Structured Streaming cleaning (thay cleaning_consumer).",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--source", choices=["kafka", "file", "bronze-pg"], default="kafka")
    p.add_argument("--input", type=Path, default=None, help="JSONL raw khi --source file.")
    p.add_argument(
        "--bronze-dsn", default=os.getenv("BRONZE_DSN"),
        help="DB chứa de_lakehouse.bronze_* (--source bronze-pg, --products-source pg). Mặc định POSTGRES_* local.",
    )
    p.add_argument(
        "--silver-dsn", default=os.getenv("SILVER_DSN"),
        help="DB đích cho --sink pg. Mặc định = --bronze-dsn, rồi POSTGRES_* local.",
    )
    p.add_argument("--bootstrap-servers", default=KAFKA_BOOTSTRAP_SERVERS)
    p.add_argument("--input-topic", default=TOPIC_RAW)
    p.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"])
    p.add_argument("--checkpoint-dir", type=Path, default=Path("checkpoints/spark_job1"))
    p.add_argument(
        "--trigger",
        choices=["availableNow", "processingTime", "once"],
        default="processingTime",
        help="availableNow/once = chạy hết dữ liệu hiện có rồi dừng.",
    )
    p.add_argument("--processing-time", default="10 seconds")
    p.add_argument("--watermark-delay", default="1 day", help="Watermark trên ingest_timestamp.")
    p.add_argument("--max-offsets-per-trigger", type=int, default=None)

    p.add_argument("--dim-csv", type=Path, default=Path("output_csv/dim_products.csv"))
    p.add_argument("--meta-jsonl", type=Path, default=None, help="filtered_products_meta.jsonl (thay dim-csv).")
    p.add_argument(
        "--products-source",
        choices=["csv", "jsonl", "pg"],
        default=None,
        help="Mặc định: jsonl nếu --meta-jsonl, ngược lại csv.",
    )

    p.add_argument("--sink", choices=["pg-kafka", "pg", "file"], default="pg-kafka")
    p.add_argument(
        "--replace", action="store_true",
        help="--sink pg + nguồn batch: TRUNCATE Silver rồi ghi lại toàn bộ trong cùng 1 transaction.",
    )
    p.add_argument("--output-dir", type=Path, default=Path("data/spark_job1_out"))
    p.add_argument("--app-name", default="anker-spark-job1-cleaning")
    return p.parse_args(argv)


# ---------------------------------------------------------------------------
# Spark setup
# ---------------------------------------------------------------------------

def _configure_windows_hadoop() -> None:
    if os.name != "nt":
        return
    hadoop_home = Path(os.environ.get("HADOOP_HOME") or r"C:\hadoop")
    if (hadoop_home / "bin" / "winutils.exe").exists():
        os.environ["HADOOP_HOME"] = str(hadoop_home)
        bin_str = str(hadoop_home / "bin")
        if bin_str.lower() not in os.environ.get("PATH", "").lower():
            os.environ["PATH"] = f"{bin_str};{os.environ.get('PATH', '')}"


def build_spark(app_name: str, *, enable_kafka: bool):
    _configure_windows_hadoop()
    # Worker Python phải là đúng interpreter đang chạy (tránh WindowsApps stub).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    import pyspark
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
    )
    if enable_kafka:
        version = pyspark.__version__
        scala = "2.13" if int(version.split(".")[0]) >= 4 else "2.12"
        pkg = os.getenv(
            "SPARK_KAFKA_PACKAGE",
            f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{version}",
        )
        builder = builder.config("spark.jars.packages", pkg)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def load_products(args: argparse.Namespace) -> Dict[str, Dict[str, Any]]:
    source = args.products_source or ("jsonl" if args.meta_jsonl else "csv")
    if source == "jsonl":
        if not args.meta_jsonl or not args.meta_jsonl.exists():
            raise FileNotFoundError(f"Không thấy meta jsonl: {args.meta_jsonl}")
        products = load_products_from_meta_jsonl(args.meta_jsonl)
    elif source == "pg":
        conn = _connect(args.bronze_dsn)
        try:
            products = load_products_from_pg(conn)
        finally:
            conn.close()
    else:
        if not args.dim_csv.exists():
            raise FileNotFoundError(
                f"Không thấy dim csv: {args.dim_csv}. "
                "Chạy load_products_meta/export_clean_csv trước, hoặc dùng --meta-jsonl / --products-source pg."
            )
        products = load_products_from_dim_csv(args.dim_csv)
    if not products:
        raise ValueError("Danh sách sản phẩm rỗng — không thể validate parent_asin.")
    logger.info("Đã nạp %d sản phẩm (source=%s) cho broadcast join/UDF.", len(products), source)
    return products


# ---------------------------------------------------------------------------
# Transformation: raw_payload -> cleaned / dlq (dùng chung cho stream + batch)
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Sinks (foreachBatch): PG+Kafka khớp consumer cũ, hoặc file cho smoke test
# ---------------------------------------------------------------------------

def _connect(dsn: Optional[str]) -> Any:
    import psycopg2

    return psycopg2.connect(dsn) if dsn else psycopg2.connect(**PgConfig().to_psycopg_kwargs())


def read_bronze_payloads(dsn: Optional[str]) -> List[str]:
    """Bronze PG -> raw_payload giống message reviews.raw.v1 (review gốc + metadata), thứ tự cố định.

    Thứ tự (review_timestamp_ms, raw_hash) giúp dedupe tie-break ra cùng kết quả mỗi lần chạy.
    """
    conn = _connect(dsn)
    try:
        with conn.cursor(name="bronze_raw_reviews") as cur:
            cur.itersize = 10_000
            cur.execute(
                """
                SELECT payload, event_id::text, batch_id, is_test, ingest_timestamp
                FROM de_lakehouse.bronze_raw_reviews
                ORDER BY review_timestamp_ms, raw_hash
                """
            )
            out: List[str] = []
            for payload, event_id, batch_id, is_test, ingest_ts in cur:
                ev = dict(payload)
                ev.update(event_id=event_id, batch_id=batch_id, is_test=bool(is_test),
                          ingest_timestamp=ingest_ts.isoformat())
                out.append(json.dumps(ev, ensure_ascii=False))
    finally:
        conn.close()
    logger.info("Đọc %d review từ de_lakehouse.bronze_raw_reviews", len(out))
    return out


def _sink_pg(cleaned_rows: List[Dict[str, Any]], dsn: Optional[str], replace: bool) -> None:
    """Chỉ ghi Silver (clean + filtered) vào DB đích; không bảng vận hành, không Kafka."""
    from cleaning_consumer import filtered_record, upsert_silver_tables

    kept, dropped_id, dropped_cross = dedupe_cleaned_rows(cleaned_rows)
    silver_rows: List[Dict[str, Any]] = []
    filtered_rows: List[Dict[str, Any]] = []
    for r in kept:
        silver, _absa_req, reason = silver_and_absa(r)
        if silver is not None:
            silver_rows.append(silver)
        elif not r.get("is_test"):
            filtered_rows.append(filtered_record(r, reason or "non_anker_or_out_of_scope"))

    conn = _connect(dsn)
    try:
        ensure_silver_schema(conn)
        with conn.cursor() as cur:
            if replace:
                cur.execute("TRUNCATE public.silver_reviews_clean, public.silver_reviews_filtered")
            upsert_silver_tables(cur, silver_rows, filtered_rows)
            if replace:
                cur.execute("SELECT count(*) FROM public.silver_reviews_clean")
                n_clean = cur.fetchone()[0]
                cur.execute("SELECT count(*) FROM public.silver_reviews_filtered")
                n_filt = cur.fetchone()[0]
                if (n_clean, n_filt) != (len(silver_rows), len(filtered_rows)):
                    raise RuntimeError(f"Silver sau ghi ({n_clean}, {n_filt}) != dự kiến "
                                       f"({len(silver_rows)}, {len(filtered_rows)}) -> rollback")
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    logger.info(
        "PG sink (Silver) | clean=%d filtered=%d | dedupe review_id=%d cross-listing=%d | replace=%s",
        len(silver_rows), len(filtered_rows), dropped_id, dropped_cross, replace,
    )


def _sink_pg_kafka(cleaned_rows: List[Dict[str, Any]], dlq_rows: List[Dict[str, Any]], bootstrap: str) -> None:
    import psycopg2
    from confluent_kafka import Producer

    # Import muộn để --sink file không cần PG/Kafka.
    from cleaning_consumer import flush_batch_to_pg_and_kafka

    kept, dropped_id, dropped_cross = dedupe_cleaned_rows(cleaned_rows)
    if dropped_id or dropped_cross:
        logger.info("Batch dedupe | review_id dropped=%d | cross-listing dropped=%d", dropped_id, dropped_cross)

    conn = psycopg2.connect(**PgConfig().to_psycopg_kwargs())
    try:
        ensure_handoff_schema(conn)

        # Revision detection: review đã có hash khác trong Silver = revision mới.
        revisions = 0
        keys = [r["review_id"] for r in kept]
        if keys:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT review_key, content_hash FROM public.silver_reviews_clean "
                    "WHERE review_key = ANY(%s)",
                    (keys,),
                )
                existing = {str(k): str(h) for k, h in cur.fetchall()}
            revisions = sum(
                1 for r in kept
                if r["review_id"] in existing and existing[r["review_id"]] != str(r.get("content_hash"))
            )
        if revisions:
            logger.info("Revision detection | %d review có content_hash mới.", revisions)

        producer = Producer(
            {"bootstrap.servers": bootstrap, "acks": "all", "compression.type": "lz4", "linger.ms": 5}
        )
        buffer = {r["review_id"]: r for r in kept}
        c_cnt, d_cnt, cross_cnt = flush_batch_to_pg_and_kafka(conn, producer, buffer, dlq_rows)
        logger.info("PG+Kafka sink | cleaned=%d dlq=%d cross_dropped=%d revisions=%d", c_cnt, d_cnt, cross_cnt, revisions)
    finally:
        conn.close()


def _sink_file(
    cleaned_rows: List[Dict[str, Any]],
    dlq_rows: List[Dict[str, Any]],
    out_dir: Path,
    batch_id: int,
) -> None:
    kept, dropped_id, dropped_cross = dedupe_cleaned_rows(cleaned_rows)
    out_dir.mkdir(parents=True, exist_ok=True)

    def _append(name: str, rows: List[Dict[str, Any]]) -> None:
        if not rows:
            return
        with (out_dir / f"{name}.jsonl").open("a", encoding="utf-8") as fh:
            for r in rows:
                fh.write(json.dumps(r, ensure_ascii=False, default=str) + "\n")

    silver_rows: List[Dict[str, Any]] = []
    absa_rows: List[Dict[str, Any]] = []
    filtered_rows: List[Dict[str, Any]] = []
    for r in kept:
        silver, absa_req, reason = silver_and_absa(r)
        if silver is not None:
            silver_rows.append({"layer": "silver_clean", **silver})
            if absa_req is not None:
                absa_rows.append(absa_req)
        elif not r.get("is_test"):
            filtered_rows.append(
                {"layer": "silver_filtered", "review_key": r["review_id"], "filter_reason": reason}
            )

    _append("silver_reviews_clean", silver_rows)
    _append("absa_requests", absa_rows)
    _append("silver_reviews_filtered", filtered_rows)
    _append("reviews_cleaned", kept)
    _append("dlq", dlq_rows)
    logger.info(
        "File sink batch=%d | cleaned=%d silver=%d absa_req=%d filtered=%d dlq=%d dedup=(%d,%d)",
        batch_id, len(kept), len(silver_rows), len(absa_rows), len(filtered_rows), len(dlq_rows),
        dropped_id, dropped_cross,
    )


def run(args: argparse.Namespace) -> int:
    products = load_products(args)
    if args.replace and (args.sink != "pg" or args.source == "kafka"):
        raise SystemExit("--replace chỉ dùng với --sink pg và nguồn batch (--source bronze-pg|file)")
    spark = build_spark(args.app_name, enable_kafka=args.source == "kafka")
    try:
        # UDF worker cần import được luật làm sạch dùng chung.
        src_dir = Path(__file__).resolve().parent
        for py_file in ("common_config.py", "spark_cleaning.py"):
            spark.sparkContext.addPyFile(str(src_dir / py_file))

        from pyspark.sql import functions as F

        if args.source == "kafka":
            raw_stream = (
                spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", args.bootstrap_servers)
                .option("subscribe", args.input_topic)
                .option("startingOffsets", args.starting_offsets)
                .option("failOnDataLoss", "false")
            )
            if args.max_offsets_per_trigger:
                raw_stream = raw_stream.option("maxOffsetsPerTrigger", str(args.max_offsets_per_trigger))
            raw_df = raw_stream.load().select(
                F.col("value").cast("string").alias("raw_payload"),
                F.col("topic").alias("source_topic"),
                F.col("partition").alias("kafka_partition"),
                F.col("offset").alias("kafka_offset"),
            )
        elif args.source == "bronze-pg":
            payloads = read_bronze_payloads(args.bronze_dsn)
            raw_df = spark.createDataFrame([(x,) for x in payloads], "raw_payload string").select(
                F.col("raw_payload"),
                F.lit(args.input_topic).alias("source_topic"),
                F.lit(-1).alias("kafka_partition"),
                F.monotonically_increasing_id().alias("kafka_offset"),
            )
        else:
            if not args.input or not args.input.exists():
                raise FileNotFoundError(f"Không thấy input JSONL: {args.input}")
            raw_df = spark.read.text(str(args.input)).select(
                F.col("value").alias("raw_payload"),
                F.lit(args.input_topic).alias("source_topic"),
                F.lit(-1).alias("kafka_partition"),
                F.monotonically_increasing_id().alias("kafka_offset"),
            )

        transformed = build_transformed_for_sink(spark, raw_df, products)

        valid = transformed.filter(F.col("status") == "ok")
        dlq = transformed.filter(F.col("status") == "dlq")

        # Dedupe review_id + watermark (chỉ áp cho valid; DLQ không có review_id).
        valid = valid.withWatermark("ingest_ts", args.watermark_delay).dropDuplicates(["review_id"])

        def _valid_handler(df: Any, batch_id: int) -> None:
            rows = [_row_to_objs(r) for r in df.collect()]
            cleaned = [c for c, _d in rows if c]
            if args.sink == "file":
                _sink_file(cleaned, [], args.output_dir, batch_id)
            elif args.sink == "pg":
                _sink_pg(cleaned, args.silver_dsn or args.bronze_dsn, replace=False)
            else:
                _sink_pg_kafka(cleaned, [], args.bootstrap_servers)

        def _dlq_handler(df: Any, batch_id: int) -> None:
            rows = [_row_to_objs(r) for r in df.collect()]
            dlqs = [d for _c, d in rows if d]
            if not dlqs:
                return
            if args.sink == "file":
                _sink_file([], dlqs, args.output_dir, batch_id)
            elif args.sink == "pg":
                logger.warning("DLQ batch=%d: %d bản ghi lỗi (sink pg không lưu DLQ)", batch_id, len(dlqs))
            else:
                _sink_pg_kafka([], dlqs, args.bootstrap_servers)

        if args.source in ("file", "bronze-pg"):
            # Batch: chạy cùng transform + sink, không cần checkpoint; dedupe trên toàn bộ nguồn.
            all_rows = [_row_to_objs(r) for r in transformed.collect()]
            cleaned = [c for c, _d in all_rows if c]
            dlqs = [d for _c, d in all_rows if d]
            if args.sink == "file":
                _sink_file(cleaned, dlqs, args.output_dir, 0)
            elif args.sink == "pg":
                if dlqs:
                    logger.warning("%d bản ghi lỗi validate (sink pg không lưu DLQ)", len(dlqs))
                _sink_pg(cleaned, args.silver_dsn or args.bronze_dsn, replace=args.replace)
            else:
                _sink_pg_kafka(cleaned, dlqs, args.bootstrap_servers)
            logger.info("Batch xong (%s) | cleaned=%d dlq=%d", args.source, len(cleaned), len(dlqs))
            return 0

        valid_q = (
            valid.writeStream.foreachBatch(_valid_handler)
            .option("checkpointLocation", str(args.checkpoint_dir / "valid"))
        )
        dlq_q = (
            dlq.writeStream.foreachBatch(_dlq_handler)
            .option("checkpointLocation", str(args.checkpoint_dir / "dlq"))
        )
        if args.trigger in ("availableNow", "once"):
            valid_q = valid_q.trigger(availableNow=True)
            dlq_q = dlq_q.trigger(availableNow=True)
        else:
            valid_q = valid_q.trigger(processingTime=args.processing_time)
            dlq_q = dlq_q.trigger(processingTime=args.processing_time)

        q1 = valid_q.start()
        q2 = dlq_q.start()
        logger.info(
            "Spark Job 1 đang chạy | topic=%s | sink=%s | watermark=%s | checkpoint=%s",
            args.input_topic, args.sink, args.watermark_delay, args.checkpoint_dir,
        )
        # Chờ CẢ HAI query: awaitAnyTermination sẽ dừng sớm khi DLQ xong trước
        # (availableNow) và giết mất valid query đang chạy.
        q1.awaitTermination()
        q2.awaitTermination()
        return 0
    finally:
        spark.stop()


def _row_to_objs(row: Any):
    d = row.asDict(recursive=True) if hasattr(row, "asDict") else dict(row)
    cleaned = d.get("_cleaned_obj")
    dlq = d.get("_dlq_obj")
    if isinstance(cleaned, str):
        cleaned = json.loads(cleaned) if cleaned else None
    if isinstance(dlq, str):
        dlq = json.loads(dlq) if dlq else None
    return cleaned, dlq


def build_transformed_for_sink(spark: Any, raw_df: Any, products: Dict[str, Dict[str, Any]]):
    """Như build_transformed_df nhưng giữ JSON cleaned/dlq cho sink."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    broadcast = spark.sparkContext.broadcast(products)

    def _process(raw: Any, topic: Any, part: Any, off: Any) -> str:
        cleaned, dlq = process_raw_payload(
            str(raw or ""),
            broadcast.value,
            source_topic=str(topic or "reviews.raw.v1"),
            source_partition=int(part) if part is not None else -1,
            source_offset=int(off) if off is not None else -1,
        )
        return json.dumps({"cleaned": cleaned, "dlq": dlq}, ensure_ascii=False, default=str)

    process_udf = F.udf(_process, StringType())
    out = (
        raw_df.withColumn(
            "_result",
            process_udf(F.col("raw_payload"), F.col("source_topic"), F.col("kafka_partition"), F.col("kafka_offset")),
        )
        .withColumn("_cleaned_obj", F.get_json_object(F.col("_result"), "$.cleaned"))
        .withColumn("_dlq_obj", F.get_json_object(F.col("_result"), "$.dlq"))
        .withColumn("review_id", F.get_json_object(F.col("_result"), "$.cleaned.review_id"))
        .withColumn("parent_asin", F.get_json_object(F.col("_result"), "$.cleaned.parent_asin"))
        .withColumn("category_id", F.get_json_object(F.col("_result"), "$.cleaned.category_id"))
        .withColumn("brand_normalized", F.get_json_object(F.col("_result"), "$.cleaned.brand_normalized"))
        .withColumn("content_hash", F.get_json_object(F.col("_result"), "$.cleaned.content_hash"))
        .withColumn("ingest_ts", F.to_timestamp(F.get_json_object(F.col("_result"), "$.cleaned.ingest_timestamp")))
        .withColumn(
            "status",
            F.when(F.get_json_object(F.col("_result"), "$.cleaned").isNotNull(), F.lit("ok")).otherwise(F.lit("dlq")),
        )
        .drop("_result")
    )
    return out


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    try:
        return run(args)
    except Exception:  # noqa: BLE001
        logger.exception("Spark Job 1 lỗi.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
