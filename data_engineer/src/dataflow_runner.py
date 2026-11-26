import argparse
import json
import logging
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
import polars as pl
from pyspark.sql import Window
from pyspark.sql import functions as F

sys.path.append(str(Path(__file__).resolve().parent.parent))
import config
from src.e02_bronze_silver import get_spark, normalize_category_spark_col, run_e02_bronze_silver
from src.e03_gold_kpi import run_e03_gold_kpi
from src.e04_publish_postgres import load_parquet_dir, publish_mart_to_postgres
from src.schemas import (
    BRONZE_RESULTS_INPUT_SCHEMA,
    BRONZE_REVIEWS_INPUT_SCHEMA,
    SILVER_ASPECTS_COLUMNS,
    SILVER_PREDICTIONS_COLUMNS,
    SILVER_REVIEWS_COLUMNS,
)

VN_TZ = timezone(timedelta(hours=7))


def setup_flow_logger(log_path: Path) -> logging.Logger:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("dataflow_runner")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
    fh = logging.FileHandler(log_path, mode="a", encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(sh)
    return logger


def load_state(state_path: Path = config.PIPELINE_STATE_PATH) -> dict:
    if state_path.exists():
        return json.loads(state_path.read_text(encoding="utf-8"))
    return {"last_watermark": None, "runs": []}


def save_state(state: dict, state_path: Path = config.PIPELINE_STATE_PATH) -> None:
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")


def run_dataflow_cycle(
    mode: str,
    reviews_input: Path,
    results_input: Path,
    watermark_col: str = "fetched_at",
    initial_cutoff: str | None = None,
    state_path: Path = config.PIPELINE_STATE_PATH,
    publish_pg: bool = False,
    pg_conn=None,
    out_dir: Path = config.OUTPUTS_DIR / "dataflow",
) -> dict:
    """
    Chạy 1 chu kỳ Dataflow chuẩn:
      - mode='initial':
          Nạp dữ liệu ngày đầu (<= initial_cutoff nếu có), dựng Bronze/Silver/Gold + Publish PG + ghi watermark đầu tiên.
      - mode='incremental':
          Đọc last_watermark -> CHỈ lọc bản ghi mới có `watermark_col > last_watermark`
          -> Append Bronze -> Merge Silver -> Cập nhật Gold + Comment Issues -> Chỉ cập nhật các tuần bị ảnh hưởng lên PG.
    """
    logger = setup_flow_logger(out_dir / "dataflow.log")
    state = load_state(state_path)
    prev_watermark = state.get("last_watermark")

    if mode == "incremental" and not prev_watermark:
        raise ValueError("Chưa có watermark từ ngày đầu! Hãy chạy `--mode initial` trước.")

    logger.info("=== DATAFLOW CYCLE | mode=%s | watermark_col=%s | prev_watermark=%s ===", mode, watermark_col, prev_watermark)

    # Dùng Polars lọc nhanh phần delta theo timestamp để kiểm tra có dữ liệu mới không trước khi bật JVM Spark
    rev_raw = pl.read_ndjson(reviews_input)
    if watermark_col not in rev_raw.columns:
        raise ValueError(f"Không tìm thấy cột watermark `{watermark_col}` trong {reviews_input}")

    rev_ts = rev_raw.with_columns(
        pl.col(watermark_col)
        .str.to_datetime(time_zone="UTC")
        .alias("_wm_ts")
    )

    if mode == "initial":
        if initial_cutoff:
            cutoff_dt = datetime.fromisoformat(initial_cutoff).astimezone(timezone.utc)
            delta_rev = rev_ts.filter(pl.col("_wm_ts") <= cutoff_dt)
        else:
            delta_rev = rev_ts
    else:
        prev_dt = datetime.fromisoformat(prev_watermark).astimezone(timezone.utc)
        delta_rev = rev_ts.filter(pl.col("_wm_ts") > prev_dt)

    new_rev_count = delta_rev.height
    if new_rev_count == 0:
        logger.info("[SKIP] Không có bản ghi mới nào sau watermark %s. Giữ nguyên Silver/Gold/DB.", prev_watermark)
        return {"status": "no_new_data", "mode": mode, "new_reviews": 0, "last_watermark": prev_watermark}

    new_max_wm_dt = delta_rev["_wm_ts"].max().astimezone(VN_TZ)
    new_max_wm_iso = new_max_wm_dt.isoformat(timespec="seconds")

    # Ghi tạm phần delta JSONL (để Spark chỉ đọc đúng dữ liệu thuộc đợt này)
    out_dir.mkdir(parents=True, exist_ok=True)
    delta_rev_file = out_dir / f"delta_reviews_{mode}.jsonl"
    delta_rev.drop("_wm_ts").write_ndjson(delta_rev_file)

    # Lọc kết quả ABSA tương ứng với các review_key trong đợt này (hoặc mới hơn watermark)
    res_raw_rows = []
    delta_keys = set(delta_rev["review_key"].to_list())
    with open(results_input, "r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            obj = json.loads(line)
            if mode == "initial":
                if obj.get("review_key") in delta_keys:
                    res_raw_rows.append(obj)
            else:
                pred_dt = datetime.fromisoformat(obj["predicted_at"]).astimezone(VN_TZ)
                if obj.get("review_key") in delta_keys or pred_dt > datetime.fromisoformat(prev_watermark).astimezone(VN_TZ):
                    res_raw_rows.append(obj)

    delta_res_file = out_dir / f"delta_results_{mode}.jsonl"
    with open(delta_res_file, "w", encoding="utf-8") as f:
        for obj in res_raw_rows:
            f.write(json.dumps(obj, ensure_ascii=False) + "\n")

    spark = get_spark(f"AnkerDataflow-{mode}")
    try:
        if mode == "initial":
            # Ngày đầu: chạy full E02 -> E03 trên tập initial
            run_e02_bronze_silver(
                reviews_input=str(delta_rev_file),
                results_input=str(delta_res_file),
                source_type="file",
                out_dir=out_dir / "e02_initial",
                spark=spark,
                stop_spark=False,
            )
            affected_windows = None  # Initial đẩy toàn bộ windows
        else:
            # Incremental: chỉ APPEND delta vào Bronze, sau đó rebuild Silver từ Bronze mới nhất
            new_b_rev = spark.read.schema(BRONZE_REVIEWS_INPUT_SCHEMA).json(str(delta_rev_file)).withColumn(
                "_ingested_at", F.current_timestamp()
            )
            new_b_rev.write.mode("append").parquet(str(config.BRONZE_REVIEWS_PATH))

            if res_raw_rows:
                new_b_res = spark.read.schema(BRONZE_RESULTS_INPUT_SCHEMA).json(str(delta_res_file)).withColumn(
                    "_ingested_at", F.current_timestamp()
                )
                new_b_res.write.mode("append").parquet(str(config.BRONZE_RESULTS_PATH))

            # Xác định đúng những window_start bị ảnh hưởng bởi batch mới
            affected_windows = (
                delta_rev.with_columns(
                    pl.coalesce(
                        [
                            pl.col("review_created_at").str.to_datetime(time_zone="UTC").dt.convert_time_zone(config.TIMEZONE),
                            pl.col("fetched_at").str.to_datetime(time_zone="UTC").dt.convert_time_zone(config.TIMEZONE),
                        ]
                    )
                    .dt.truncate("1w")
                    .dt.strftime("%Y-%m-%d")
                    .alias("window_start")
                )["window_start"]
                .unique()
                .sort()
                .to_list()
            )

            # Rebuild Silver sạch từ Bronze đã append (đảm bảo dedup revision trên toàn lịch sử)
            b_rev_all = spark.read.parquet(str(config.BRONZE_REVIEWS_PATH))
            b_res_all = spark.read.parquet(str(config.BRONZE_RESULTS_PATH))

            w_rev = Window.partitionBy("review_key").orderBy(
                F.col("fetched_ts").desc(), F.col("content_hash").desc(), F.col("event_id").desc()
            )
            s_rev_base = (
                b_rev_all.withColumn("fetched_ts", F.to_timestamp("fetched_at"))
                .withColumn("created_ts", F.to_timestamp("review_created_at"))
                .withColumn("category_id", normalize_category_spark_col())
                .withColumn("clean_text", F.trim(F.coalesce(F.col("text"), F.lit(""))))
                .withColumn("has_text", F.length("clean_text") > 0)
                .withColumn("rating", F.round(F.col("rating")).cast("int"))
                .withColumn("effective_ts", F.coalesce("created_ts", "fetched_ts"))
                .withColumn("rn", F.row_number().over(w_rev))
                .filter(F.col("rn") == 1)
                .drop("rn")
                .withColumn("window_start", F.date_format(F.date_trunc("week", F.col("effective_ts")), "yyyy-MM-dd"))
            )

            w_res = Window.partitionBy("review_key", "content_hash", "prediction_set_id").orderBy(
                F.col("predicted_ts").desc()
            )
            s_pred = (
                b_res_all.filter(F.col("prediction_set_id") == config.ACTIVE_PREDICTION_SET_ID)
                .withColumn("predicted_ts", F.to_timestamp("predicted_at"))
                .withColumn("rn", F.row_number().over(w_res))
                .filter(F.col("rn") == 1)
                .drop("rn")
                .join(s_rev_base.select("review_key", "content_hash"), on=["review_key", "content_hash"], how="inner")
                .select(*SILVER_PREDICTIONS_COLUMNS)
            )
            s_rev = (
                s_rev_base.join(
                    s_pred.select("review_key", "content_hash", "status", "predicted_at"),
                    on=["review_key", "content_hash"],
                    how="left",
                )
                .withColumn("prediction_set_id", F.lit(config.ACTIVE_PREDICTION_SET_ID))
                .withColumn(
                    "absa_status",
                    F.when(~F.col("has_text"), F.lit("not_applicable"))
                    .when(F.col("status").isNull(), F.lit("pending"))
                    .otherwise(F.col("status")),
                )
                .select(*SILVER_REVIEWS_COLUMNS)
            )
            w_asp = Window.partitionBy("review_key", "prediction_set_id", "aspect_id").orderBy(F.col("sentiment").asc())
            s_asp = (
                s_rev.filter(F.col("has_text") & (F.col("absa_status") == "ok"))
                .select("review_key", "content_hash", "category_id", "product_key", "window_start", "prediction_set_id")
                .join(
                    s_pred.select("review_key", "content_hash", "prediction_set_id", "predictions"),
                    on=["review_key", "content_hash", "prediction_set_id"],
                    how="inner",
                )
                .select(
                    "review_key", "content_hash", "category_id", "product_key", "window_start", "prediction_set_id",
                    F.explode("predictions").alias("p"),
                )
                .select(
                    "review_key", "content_hash", "category_id", "product_key", "window_start", "prediction_set_id",
                    F.col("p.aspect_id").alias("aspect_id"),
                    F.col("p.sentiment").alias("sentiment"),
                    F.col("p.evidence_text").alias("evidence_text"),
                )
                .withColumn("rn", F.row_number().over(w_asp))
                .filter(F.col("rn") == 1)
                .drop("rn")
                .select(*SILVER_ASPECTS_COLUMNS)
            )

            s_rev.write.mode("overwrite").parquet(str(config.SILVER_REVIEWS_PATH))
            s_pred.write.mode("overwrite").parquet(str(config.SILVER_PREDICTIONS_PATH))
            s_asp.write.mode("overwrite").parquet(str(config.SILVER_ASPECTS_PATH))

        # Chạy E03 Gold (xuất đủ KPI + CSV có text comment vấn đề sản phẩm)
        e03_summary = run_e03_gold_kpi(
            out_dir=out_dir / f"e03_{mode}",
            export_readable=True,
            spark=spark,
            stop_spark=False,
        )
    finally:
        spark.stop()

    # Chạy E04 Publish sang PostgreSQL (nếu bật publish_pg hoặc có truyền pg_conn mock)
    e04_summary = None
    if publish_pg or pg_conn is not None:
        gold_df = load_parquet_dir(config.GOLD_MART_PATH)
        ev_df = load_parquet_dir(config.GOLD_ISSUE_EVIDENCE_PATH)
        if pg_conn is not None:
            e04_summary = publish_mart_to_postgres(pg_conn, gold_df, evidence_df=ev_df, target_windows=affected_windows)
        else:
            import psycopg
            with psycopg.connect(config.POSTGRES_DSN) as conn:
                e04_summary = publish_mart_to_postgres(conn, gold_df, evidence_df=ev_df, target_windows=affected_windows)
    from src.e05_complaint_monitor import run_e05_complaint_monitor

    e05_summary = run_e05_complaint_monitor(
        out_dir=out_dir / f"e05_{mode}",
        publish_pg=publish_pg,
        pg_conn=pg_conn,
    )
    # CHỈ cập nhật watermark sau khi toàn bộ các tầng (và DB) đã ghi thành công
    run_record = {
        "mode": mode,
        "watermark_col": watermark_col,
        "prev_watermark": prev_watermark,
        "new_watermark": new_max_wm_iso,
        "new_reviews_ingested": new_rev_count,
        "new_results_ingested": len(res_raw_rows),
        "affected_windows": affected_windows,
        "data_as_of": e03_summary["data_as_of"],
        "e04_summary": e04_summary,
        "executed_at": datetime.now(VN_TZ).isoformat(timespec="seconds"),
    }
    state["last_watermark"] = new_max_wm_iso
    state["watermark_col"] = watermark_col
    state["runs"].append(run_record)
    save_state(state, state_path)

    logger.info("[SUCCESS] mode=%s | new_reviews=%d | new_watermark=%s | data_as_of=%s", mode, new_rev_count, new_max_wm_iso, e03_summary["data_as_of"])
    return run_record


def main() -> None:
    parser = argparse.ArgumentParser(description="Luồng Dataflow: Initial Day-0 + Incremental Update mỗi N phút")
    parser.add_argument("--mode", choices=["initial", "incremental"], required=True)
    parser.add_argument("--reviews", type=Path, default=config.INPUT_REVIEWS_PATH)
    parser.add_argument("--results", type=Path, default=config.INPUT_RESULTS_PATH)
    parser.add_argument("--watermark-col", choices=["fetched_at", "review_created_at"], default="fetched_at")
    parser.add_argument("--initial-cutoff", default=None, help="Mốc cắt ngày đầu (RFC3339), ví dụ 2026-11-18T12:00:00+07:00")
    parser.add_argument("--interval-minutes", type=float, default=config.DEFAULT_UPDATE_INTERVAL_MINUTES)
    parser.add_argument("--once", action="store_true", help="Chỉ chạy 1 lượt incremental rồi thoát (dùng cho test/cron)")
    parser.add_argument("--publish-pg", action="store_true", help="Bật ghi vào PostgreSQL thật ở cuối chu kỳ")
    args = parser.parse_args()

    if args.mode == "initial" or args.once:
        run_dataflow_cycle(
            mode=args.mode,
            reviews_input=args.reviews,
            results_input=args.results,
            watermark_col=args.watermark_col,
            initial_cutoff=args.initial_cutoff,
            publish_pg=args.publish_pg,
        )
    else:
        print(f"[SCHEDULER] Đang chạy vòng lặp incremental mỗi {args.interval_minutes} phút (Ctrl+C để dừng)...")
        while True:
            run_dataflow_cycle(
                mode="incremental",
                reviews_input=args.reviews,
                results_input=args.results,
                watermark_col=args.watermark_col,
                publish_pg=args.publish_pg,
            )
            time.sleep(args.interval_minutes * 60)


if __name__ == "__main__":
    main()