import argparse
import json
import logging
from datetime import datetime, timezone, timedelta
from pathlib import Path
import sys
import polars as pl

sys.path.append(str(Path(__file__).resolve().parent.parent))
import config

VN_TZ = timezone(timedelta(hours=7))


def setup_logger(log_path: Path) -> logging.Logger:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("e01_polars_oracle")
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


def load_jsonl_reviews(path: Path) -> pl.DataFrame:
    return pl.read_ndjson(path)


def load_jsonl_results(path: Path) -> pl.DataFrame:
    rows = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                rows.append(json.loads(line))
    if not rows:
        return pl.DataFrame(
            schema={
                "review_key": pl.Utf8,
                "content_hash": pl.Utf8,
                "prediction_set_id": pl.Utf8,
                "status": pl.Utf8,
                "predictions": pl.List(
                    pl.Struct({"aspect_id": pl.Utf8, "sentiment": pl.Utf8, "evidence_text": pl.Utf8})
                ),
                "predicted_at": pl.Utf8,
            }
        )
    return pl.DataFrame(rows)

def _normalize_category_polars_expr() -> pl.Expr:
    """Ưu tiên category_id từ Ingestion; nếu thiếu thì tự trích động từ cột title (không hardcode mặt hàng)."""
    raw_cat = pl.col("category_id").cast(pl.Utf8).fill_null("").str.strip_chars()
    raw_title = pl.col("title").cast(pl.Utf8).fill_null("").str.strip_chars()

    chosen = (
        pl.when(raw_cat.str.len_chars() > 0)
        .then(raw_cat)
        .when(raw_title.str.len_chars() > 0)
        .then(raw_title)
        .otherwise(pl.lit(config.DEFAULT_UNKNOWN_CATEGORY))
    )
    slug = (
        chosen.str.to_lowercase()
        .str.replace_all(r"[^0-9a-zA-Z\u00C0-\u1EF9]+", "_")
        .str.strip_chars("_")
        .str.slice(0, 64)
    )
    if config.CATEGORY_ALIAS_MAP:
        slug = slug.replace(config.CATEGORY_ALIAS_MAP)
    return pl.when(slug.str.len_chars() > 0).then(slug).otherwise(pl.lit(config.DEFAULT_UNKNOWN_CATEGORY))


def build_silver_reviews_polars(raw_df: pl.DataFrame) -> pl.DataFrame:
    """Làm sạch, chuẩn hóa category động (từ category_id hoặc title), ép kiểu rating, chọn revision mới nhất."""
    if "title" not in raw_df.columns:
        raw_df = raw_df.with_columns(pl.lit(None).cast(pl.Utf8).alias("title"))
    if "category_id" not in raw_df.columns:
        raw_df = raw_df.with_columns(pl.lit(None).cast(pl.Utf8).alias("category_id"))

    return (
        raw_df.with_columns(
            pl.col("fetched_at")
            .str.to_datetime(time_zone="UTC")
            .dt.convert_time_zone(config.TIMEZONE)
            .alias("fetched_ts"),
            pl.col("review_created_at")
            .str.to_datetime(time_zone="UTC")
            .dt.convert_time_zone(config.TIMEZONE)
            .alias("created_ts"),
            _normalize_category_polars_expr().alias("category_id"),
            pl.col("text").fill_null("").str.strip_chars().alias("clean_text"),
            pl.col("rating").cast(pl.Float64, strict=False).round(0).cast(pl.Int64).alias("rating"),
        )
        .with_columns(
            (pl.col("clean_text").str.len_chars() > 0).alias("has_text"),
            (
                pl.coalesce(["created_ts", "fetched_ts"])
                if config.FALLBACK_TO_FETCHED_AT
                else pl.col("created_ts")
            ).alias("effective_ts"),
        )
        .sort(["review_key", "fetched_ts", "content_hash", "event_id"], descending=[False, True, True, True])
        .unique(subset=["review_key"], keep="first")
        .with_columns(
            pl.col("effective_ts").dt.truncate("1w").dt.strftime("%Y-%m-%d").alias("window_start")
        )
    )

def compute_aspect_rates(df: pl.DataFrame) -> pl.DataFrame:
    """Công thức chuẩn cho negative_rate & complaint_prevalence (mẫu số 0 -> NULL)."""
    return df.with_columns(
        pl.when(pl.col("mention_count") > 0)
        .then(pl.col("negative_count") / pl.col("mention_count"))
        .otherwise(None)
        .alias("negative_rate"),
        pl.when(pl.col("text_review_count") > 0)
        .then(pl.col("negative_count") / pl.col("text_review_count"))
        .otherwise(None)
        .alias("complaint_prevalence"),
    )


def compute_kpis_polars(
    reviews_path: Path,
    results_path: Path,
    prediction_set_id: str = config.ACTIVE_PREDICTION_SET_ID,
) -> dict[str, pl.DataFrame]:
    raw_df = load_jsonl_reviews(reviews_path)
    res_df = load_jsonl_results(results_path)

    silver_reviews = build_silver_reviews_polars(raw_df)

    valid_res = (
        res_df.filter(pl.col("prediction_set_id") == prediction_set_id)
        .with_columns(
            pl.col("predicted_at")
            .str.to_datetime(time_zone="UTC")
            .dt.convert_time_zone(config.TIMEZONE)
            .alias("pred_ts")
        )
        .sort(["review_key", "content_hash", "pred_ts"], descending=[False, False, True])
        .unique(subset=["review_key", "content_hash"], keep="first")
    )

    joined = (
        silver_reviews.join(
            valid_res.select(["review_key", "content_hash", "status", "predictions", "pred_ts"]),
            on=["review_key", "content_hash"],
            how="left",
        )
        .with_columns(
            pl.when(~pl.col("has_text"))
            .then(pl.lit("not_applicable"))
            .when(pl.col("status").is_null())
            .then(pl.lit("pending"))
            .otherwise(pl.col("status"))
            .alias("absa_status")
        )
        .sort("review_key")
    )

    # 1. Tổng hợp mức Product x Week
    base_counts = (
        joined.group_by(["category_id", "product_key", "window_start"])
        .agg(
            pl.len().alias("review_count"),
            pl.col("has_text").sum().cast(pl.Int64).alias("text_review_count"),
            (pl.col("has_text") & (pl.col("absa_status") == "ok")).sum().cast(pl.Int64).alias("predicted_count"),
        )
        .with_columns(
            pl.when(pl.col("text_review_count") > 0)
            .then(pl.col("predicted_count") / pl.col("text_review_count"))
            .otherwise(None)
            .alias("predicted_coverage"),
            pl.lit(prediction_set_id).alias("prediction_set_id"),
        )
        .sort(["category_id", "product_key", "window_start"])
    )

    # 2. Explode predictions cho review hợp lệ (status == 'ok')
    neg_sentiments = ["negative", "mixed"] if config.MIXED_COUNTS_AS_NEGATIVE else ["negative"]

    exploded = (
        joined.filter(pl.col("has_text") & (pl.col("absa_status") == "ok"))
        .select(["review_key", "category_id", "product_key", "window_start", "predictions"])
        .explode("predictions")
        .filter(pl.col("predictions").is_not_null())
        .with_columns(
            pl.col("predictions").struct.field("aspect_id").alias("aspect_id"),
            pl.col("predictions").struct.field("sentiment").alias("sentiment"),
        )
        .sort(["review_key", "aspect_id", "sentiment"])
        .unique(subset=["review_key", "aspect_id"], keep="first")
    )

    aspect_counts = exploded.group_by(["category_id", "product_key", "window_start", "aspect_id"]).agg(
        pl.len().alias("mention_count"),
        pl.col("sentiment").is_in(neg_sentiments).sum().cast(pl.Int64).alias("negative_count"),
    )

    # 3. Bảng Gold: mart_aspect_window
    mart_aspect_window = compute_aspect_rates(
        aspect_counts.join(base_counts, on=["category_id", "product_key", "window_start"], how="left")
    ).select(
        [
            "category_id",
            "product_key",
            "window_start",
            "aspect_id",
            "prediction_set_id",
            "review_count",
            "text_review_count",
            "predicted_count",
            "predicted_coverage",
            "mention_count",
            "negative_count",
            "negative_rate",
            "complaint_prevalence",
        ]
    ).sort(["category_id", "product_key", "window_start", "aspect_id"])

    # 4. Bảng Overview tổng thể
    overview = joined.select(
        pl.len().alias("review_count"),
        pl.col("has_text").sum().cast(pl.Int64).alias("text_review_count"),
        (pl.col("has_text") & (pl.col("absa_status") == "ok")).sum().cast(pl.Int64).alias("predicted_count"),
    ).with_columns(
        pl.when(pl.col("text_review_count") > 0)
        .then(pl.col("predicted_count") / pl.col("text_review_count"))
        .otherwise(None)
        .alias("predicted_coverage"),
        pl.lit(prediction_set_id).alias("prediction_set_id"),
    )

    return {
        "raw_count": raw_df.height,
        "results_count": res_df.height,
        "silver_reviews": joined,
        "base_counts": base_counts,
        "mart_aspect_window": mart_aspect_window,
        "overview": overview,
    }


def export_e01_artifacts(
    reviews_path: Path,
    results_path: Path,
    out_dir: Path = config.E01_OUTPUT_DIR,
    prediction_set_id: str = config.ACTIVE_PREDICTION_SET_ID,
) -> dict:
    """Chạy Oracle, ghi log chi tiết và xuất toàn bộ data files (.csv, .json, .parquet)."""
    out_dir.mkdir(parents=True, exist_ok=True)
    logger = setup_logger(out_dir / "e01_run.log")

    logger.info("=== BẮT ĐẦU CHẠY E01 POLARS ORACLE ===")
    logger.info("Reviews input : %s", reviews_path)
    logger.info("Results input : %s", results_path)
    logger.info("Prediction set: %s | Timezone: %s", prediction_set_id, config.TIMEZONE)

    out = compute_kpis_polars(reviews_path, results_path, prediction_set_id=prediction_set_id)
    run_ts = datetime.now(VN_TZ).isoformat(timespec="seconds")

    # 1. Xuất Silver Reviews (Parquet giữ đủ nested struct; CSV có đầy đủ title và text)
    silver_df: pl.DataFrame = out["silver_reviews"]
    if "title" not in silver_df.columns:
        silver_df = silver_df.with_columns(pl.lit(None).cast(pl.Utf8).alias("title"))
    silver_df.write_parquet(out_dir / "oracle_silver_reviews.parquet")
    silver_df.select(
        [
            "review_key",
            "content_hash",
            "category_id",
            "product_key",
            "rating",
            "title",
            "text",
            "has_text",
            "absa_status",
            "window_start",
        ]
    ).write_csv(out_dir / "oracle_silver_reviews.csv")

    # 2. Xuất Overview (JSON + CSV)
    ov_df: pl.DataFrame = out["overview"]
    ov_df.write_csv(out_dir / "oracle_overview.csv")
    with open(out_dir / "oracle_overview.json", "w", encoding="utf-8") as f:
        json.dump({"data": ov_df.to_dicts()[0], "meta": {"generated_at": run_ts}}, f, ensure_ascii=False, indent=2)

    # 3. Xuất Base Counts (CSV + Parquet)
    base_df: pl.DataFrame = out["base_counts"]
    base_df.write_csv(out_dir / "oracle_base_counts.csv")
    base_df.write_parquet(out_dir / "oracle_base_counts.parquet")

    # 4. Xuất Mart Aspect Window (CSV + JSON + Parquet)
    mart_df: pl.DataFrame = out["mart_aspect_window"]
    mart_df.write_csv(out_dir / "oracle_mart_aspect_window.csv")
    mart_df.write_parquet(out_dir / "oracle_mart_aspect_window.parquet")
    with open(out_dir / "oracle_mart_aspect_window.json", "w", encoding="utf-8") as f:
        json.dump(
            {"data": mart_df.to_dicts(), "meta": {"generated_at": run_ts, "prediction_set_id": prediction_set_id}},
            f,
            ensure_ascii=False,
            indent=2,
        )

    # Ghi log tóm tắt để xem trực tiếp kết quả
    logger.info("Raw reviews: %d -> Silver unique reviews: %d", out["raw_count"], silver_df.height)
    logger.info("Raw ABSA results: %d", out["results_count"])
    logger.info("\n--- SILVER STATUS BREAKDOWN ---\n%s", silver_df.group_by("absa_status").len().sort("absa_status"))
    logger.info("\n--- OVERVIEW KPI ---\n%s", ov_df)
    logger.info("\n--- BASE COUNTS (PRODUCT x WEEK) ---\n%s", base_df)
    logger.info("\n--- MART ASPECT WINDOW (GOLD ORACLE) ---\n%s", mart_df)
    logger.info("Đã xuất data files + log tại: %s", out_dir.resolve())
    logger.info("=== HOÀN TẤT E01 POLARS ORACLE ===")
    return out


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="E01 Polars KPI Oracle & Artifact Exporter")
    parser.add_argument("--reviews", type=Path, default=config.INPUT_REVIEWS_PATH)
    parser.add_argument("--results", type=Path, default=config.INPUT_RESULTS_PATH)
    parser.add_argument("--out-dir", type=Path, default=config.E01_OUTPUT_DIR)
    parser.add_argument("--prediction-set", default=config.ACTIVE_PREDICTION_SET_ID)
    args = parser.parse_args()

    export_e01_artifacts(
        reviews_path=args.reviews,
        results_path=args.results,
        out_dir=args.out_dir,
        prediction_set_id=args.prediction_set,
    )