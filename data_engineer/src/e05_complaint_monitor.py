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

CREATE_ALERT_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS alert (
    category_id             TEXT NOT NULL,
    product_key             TEXT NOT NULL,
    window_start            DATE NOT NULL,
    aspect_id               TEXT NOT NULL,
    prediction_set_id       TEXT NOT NULL,
    support_n               BIGINT NOT NULL,
    mention_count           BIGINT NOT NULL,
    negative_count          BIGINT NOT NULL,
    current_rate            DOUBLE PRECISION,
    negative_rate           DOUBLE PRECISION,
    baseline_weeks          INTEGER NOT NULL,
    baseline_support_n      BIGINT NOT NULL,
    baseline_negative_count BIGINT NOT NULL,
    baseline_rate           DOUBLE PRECISION,
    rate_delta              DOUBLE PRECISION,
    rate_ratio              DOUBLE PRECISION,
    wow_delta               DOUBLE PRECISION,
    alert_status            TEXT NOT NULL,
    is_alert                BOOLEAN NOT NULL,
    status_reason           TEXT NOT NULL,
    data_as_of              TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (category_id, product_key, window_start, aspect_id, prediction_set_id)
);
"""

DELETE_ALERT_WINDOW_SQL = """
DELETE FROM alert
WHERE prediction_set_id = %s AND window_start = ANY(%s::date[]);
"""

INSERT_ALERT_ROW_SQL = """
INSERT INTO alert (
    category_id, product_key, window_start, aspect_id, prediction_set_id,
    support_n, mention_count, negative_count, current_rate, negative_rate,
    baseline_weeks, baseline_support_n, baseline_negative_count, baseline_rate,
    rate_delta, rate_ratio, wow_delta, alert_status, is_alert, status_reason, data_as_of
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
"""


def setup_e05_logger(log_path: Path) -> logging.Logger:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("e05_complaint_monitor")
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


def _read_parquet_safe(path: Path) -> pl.DataFrame:
    if not path.exists():
        return pl.DataFrame()
    if path.is_dir():
        files = list(path.glob("*.parquet"))
        return pl.read_parquet(str(path / "*.parquet")) if files else pl.DataFrame()
    return pl.read_parquet(str(path))


def build_complaint_monitor(
    base_counts_df: pl.DataFrame,
    mart_aspect_df: pl.DataFrame,
    prediction_set_id: str = config.ACTIVE_PREDICTION_SET_ID,
    min_current_support_n: int = config.E05_MIN_CURRENT_SUPPORT_N,
    min_current_negative_count: int = config.E05_MIN_CURRENT_NEGATIVE_COUNT,
    min_baseline_weeks: int = config.E05_MIN_BASELINE_WEEKS,
    min_baseline_support_n: int = config.E05_MIN_BASELINE_SUPPORT_N,
    lookback_weeks: int = config.E05_BASELINE_LOOKBACK_WEEKS,
    min_rate_delta: float = config.E05_MIN_RATE_DELTA,
    min_rate_ratio: float = config.E05_MIN_RATE_RATIO,
) -> pl.DataFrame:
    """
    Tính bảng complaint monitor theo (category_id, product_key, aspect_id, window_start):
      - Giữ lại cả các tuần sản phẩm có review nhưng 0 phàn nàn để tính baseline lịch sử chính xác.
      - Gắn nhãn trạng thái minh bạch:
          * insufficient_sample : Chưa đủ mẫu tuần hiện tại -> không bật cảnh báo
          * no_baseline         : Chưa đủ tuần/mẫu lịch sử làm baseline -> chỉ theo dõi mô tả
          * notable_increase    : Tăng đáng chú ý (cần kiểm tra thêm, KHÔNG gọi là lỗi sản phẩm)
          * stable              : Chưa vượt ngưỡng tăng đáng chú ý
    """
    if mart_aspect_df.is_empty() or base_counts_df.is_empty():
        return pl.DataFrame()

    # Lọc đúng prediction_set_id nếu cột tồn tại
    if "prediction_set_id" in base_counts_df.columns:
        base_df = base_counts_df.filter(pl.col("prediction_set_id") == prediction_set_id)
    else:
        base_df = base_counts_df

    if "prediction_set_id" in mart_aspect_df.columns:
        mart_df = mart_aspect_df.filter(pl.col("prediction_set_id") == prediction_set_id)
    else:
        mart_df = mart_aspect_df

    if mart_df.is_empty() or base_df.is_empty():
        return pl.DataFrame()

    # Xác định data_as_of ổn định từ dữ liệu Gold
    as_of_val = None
    for df_cand in (mart_df, base_df):
        if "data_as_of" in df_cand.columns and not df_cand.is_empty():
            as_of_val = df_cand["data_as_of"].max()
            break
    if as_of_val is None:
        as_of_val = datetime.now(VN_TZ)
    elif isinstance(as_of_val, str):
        as_of_val = datetime.fromisoformat(as_of_val)
    elif isinstance(as_of_val, datetime) and as_of_val.tzinfo is None:
        as_of_val = as_of_val.replace(tzinfo=VN_TZ)

    # Tạo lưới (product x tất cả tuần có review x các aspect đã từng xuất hiện của product đó)
    active_pairs = mart_df.select(["category_id", "product_key", "aspect_id"]).unique()
    grid = (
        base_df.select(["category_id", "product_key", "window_start", "text_review_count"])
        .join(active_pairs, on=["category_id", "product_key"], how="inner")
        .join(
            mart_df.select(
                ["category_id", "product_key", "window_start", "aspect_id", "mention_count", "negative_count", "negative_rate"]
            ),
            on=["category_id", "product_key", "window_start", "aspect_id"],
            how="left",
        )
        .with_columns(
            pl.col("mention_count").fill_null(0).cast(pl.Int64),
            pl.col("negative_count").fill_null(0).cast(pl.Int64),
            pl.col("text_review_count").cast(pl.Int64),
        )
        .sort(["category_id", "product_key", "aspect_id", "window_start"])
    )

    # Tính baseline cửa sổ trượt và gắn nhãn cảnh báo cho từng dòng
    rows_out: list[dict] = []
    for _, group_df in grid.group_by(["category_id", "product_key", "aspect_id"], maintain_order=True):
        recs = group_df.to_dicts()
        for idx, cur in enumerate(recs):
            hist = recs[max(0, idx - lookback_weeks) : idx]
            b_weeks = len(hist)
            b_n = sum(h["text_review_count"] for h in hist)
            b_neg = sum(h["negative_count"] for h in hist)
            b_rate = (b_neg / b_n) if b_n > 0 else None

            cur_n = int(cur["text_review_count"])
            cur_m = int(cur["mention_count"])
            cur_neg = int(cur["negative_count"])
            cur_rate = (cur_neg / cur_n) if cur_n > 0 else None
            neg_rate = (cur_neg / cur_m) if cur_m > 0 else None

            # So với tuần liền kề trước đó (Week-over-Week)
            if idx > 0 and recs[idx - 1]["text_review_count"] > 0 and cur_rate is not None:
                prev_rate = recs[idx - 1]["negative_count"] / recs[idx - 1]["text_review_count"]
                wow_delta = cur_rate - prev_rate
            else:
                wow_delta = None

            rate_delta = (cur_rate - b_rate) if (cur_rate is not None and b_rate is not None) else None
            rate_ratio = (
                (cur_rate / b_rate) if (cur_rate is not None and b_rate is not None and b_rate > 0) else None
            )

            # Luật gắn nhãn nghiêm ngặt theo tiêu chí E05 & T06
            if cur_n < min_current_support_n:
                status = "insufficient_sample"
                is_alert = False
                reason = (
                    f"Chưa đủ mẫu tuần hiện tại (N={cur_n} < ngưỡng tối thiểu {min_current_support_n}); "
                    f"không bật cảnh báo."
                )
            elif b_weeks < min_baseline_weeks or b_n < min_baseline_support_n:
                status = "no_baseline"
                is_alert = False
                reason = (
                    f"Chưa đủ dữ liệu lịch sử làm baseline ({b_weeks}/{min_baseline_weeks} tuần, "
                    f"N_baseline={b_n}/{min_baseline_support_n}); chỉ theo dõi mô tả."
                )
            elif (
                cur_neg >= min_current_negative_count
                and rate_delta is not None
                and rate_delta >= min_rate_delta
                and (b_rate == 0.0 or (rate_ratio is not None and rate_ratio >= min_rate_ratio))
            ):
                status = "notable_increase"
                is_alert = True
                reason = (
                    f"Tỷ lệ phàn nàn tăng đáng chú ý ({cur_rate:.1%} so với baseline {b_rate:.1%}, "
                    f"N={cur_n}, x={cur_neg}); cần kiểm tra review minh chứng (không kết luận lỗi sản phẩm)."
                )
            else:
                status = "stable"
                is_alert = False
                reason = (
                    f"Chưa vượt ngưỡng tăng đáng chú ý (hiện tại {cur_rate:.1%}, baseline {b_rate:.1%}, "
                    f"N={cur_n}, x={cur_neg})."
                )

            rows_out.append(
                {
                    "category_id": cur["category_id"],
                    "product_key": cur["product_key"],
                    "window_start": cur["window_start"],
                    "aspect_id": cur["aspect_id"],
                    "prediction_set_id": prediction_set_id,
                    "support_n": cur_n,
                    "mention_count": cur_m,
                    "negative_count": cur_neg,
                    "current_rate": cur_rate,
                    "negative_rate": neg_rate,
                    "baseline_weeks": b_weeks,
                    "baseline_support_n": b_n,
                    "baseline_negative_count": b_neg,
                    "baseline_rate": b_rate,
                    "rate_delta": rate_delta,
                    "rate_ratio": rate_ratio,
                    "wow_delta": wow_delta,
                    "alert_status": status,
                    "is_alert": is_alert,
                    "status_reason": reason,
                    "data_as_of": as_of_val,
                }
            )

    return pl.DataFrame(rows_out).sort(["window_start", "is_alert", "rate_delta"], descending=[True, True, True])


def publish_alerts_to_postgres(conn, monitor_df: pl.DataFrame) -> dict:
    """Đẩy bảng complaint monitor sang bảng `alert` trong PostgreSQL (1 transaction, idempotent)."""
    if monitor_df.is_empty():
        return {"rows_written": 0, "alerts_active": 0, "windows": []}

    pred_set_id = str(monitor_df["prediction_set_id"][0])
    windows = sorted(monitor_df["window_start"].unique().to_list())
    active_count = int(monitor_df.filter(pl.col("is_alert")).height)

    records = [
        (
            r["category_id"],
            r["product_key"],
            r["window_start"],
            r["aspect_id"],
            r["prediction_set_id"],
            int(r["support_n"]),
            int(r["mention_count"]),
            int(r["negative_count"]),
            r["current_rate"],
            r["negative_rate"],
            int(r["baseline_weeks"]),
            int(r["baseline_support_n"]),
            int(r["baseline_negative_count"]),
            r["baseline_rate"],
            r["rate_delta"],
            r["rate_ratio"],
            r["wow_delta"],
            r["alert_status"],
            bool(r["is_alert"]),
            r["status_reason"],
            r["data_as_of"],
        )
        for r in monitor_df.iter_rows(named=True)
    ]

    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_ALERT_TABLE_SQL)
            cur.execute(DELETE_ALERT_WINDOW_SQL, (pred_set_id, windows))
            cur.executemany(INSERT_ALERT_ROW_SQL, records)
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    return {
        "rows_written": len(records),
        "alerts_active": active_count,
        "windows": windows,
        "prediction_set_id": pred_set_id,
    }


def save_trend_chart(monitor_df: pl.DataFrame, out_png: Path) -> bool:
    """Vẽ biểu đồ complaint trend theo tuần (bàn giao tùy chọn nếu máy có cài matplotlib)."""
    if monitor_df.is_empty():
        return False
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return False

    trend_df = (
        monitor_df.group_by(["window_start", "aspect_id"])
        .agg(
            pl.col("negative_count").sum().alias("neg"),
            pl.col("support_n").sum().alias("n"),
        )
        .with_columns(
            pl.when(pl.col("n") > 0).then(pl.col("neg") / pl.col("n")).otherwise(None).alias("rate")
        )
        .sort(["aspect_id", "window_start"])
    )

    top_aspects = (
        trend_df.group_by("aspect_id")
        .agg(pl.col("neg").sum().alias("total_neg"))
        .sort("total_neg", descending=True)
        .head(5)["aspect_id"]
        .to_list()
    )

    plt.figure(figsize=(9, 4.5))
    for asp in top_aspects:
        sub = trend_df.filter(pl.col("aspect_id") == asp)
        plt.plot(sub["window_start"].to_list(), [v * 100 if v is not None else 0 for v in sub["rate"].to_list()], marker="o", label=asp)

    plt.title("Weekly Complaint Prevalence Trend by Top Aspects (E05)")
    plt.xlabel("Week Start")
    plt.ylabel("Complaint Prevalence (%)")
    plt.xticks(rotation=30, ha="right")
    plt.grid(True, linestyle="--", alpha=0.4)
    plt.legend()
    plt.tight_layout()
    plt.savefig(out_png, dpi=150)
    plt.close()
    return True


def run_e05_complaint_monitor(
    base_counts_path: Path = config.GOLD_BASE_COUNTS_PATH,
    mart_aspect_path: Path = config.GOLD_MART_PATH,
    out_dir: Path = config.E05_OUTPUT_DIR,
    publish_pg: bool = False,
    pg_conn=None,
) -> dict:
    logger = setup_e05_logger(out_dir / "e05_run.log")
    logger.info("=== BẮT ĐẦU JOB E05: COMPLAINT MONITOR ===")

    base_df = _read_parquet_safe(base_counts_path)
    mart_df = _read_parquet_safe(mart_aspect_path)

    monitor_df = build_complaint_monitor(base_df, mart_df)
    out_dir.mkdir(parents=True, exist_ok=True)
    config.GOLD_COMPLAINT_MONITOR_PATH.parent.mkdir(parents=True, exist_ok=True)

    if monitor_df.is_empty():
        logger.warning("Không có dữ liệu Gold để tính complaint monitor.")
        return {"rows": 0, "alerts_active": 0, "status_breakdown": {}}

    # Ghi Gold Parquet + CSV + JSON cho API/báo cáo
    monitor_df.write_parquet(config.GOLD_COMPLAINT_MONITOR_PATH.with_suffix(".parquet"))
    monitor_df.write_csv(out_dir / "e05_complaint_monitor.csv")

    serializable_items = [
        {k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in row.items()}
        for row in monitor_df.to_dicts()
    ]
    (out_dir / "e05_alerts.json").write_text(
        json.dumps({"items": serializable_items}, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    chart_saved = save_trend_chart(monitor_df, out_dir / "e05_complaint_trend.png")

    pg_summary = None
    if publish_pg or pg_conn is not None:
        if pg_conn is not None:
            pg_summary = publish_alerts_to_postgres(pg_conn, monitor_df)
        else:
            import psycopg
            with psycopg.connect(config.POSTGRES_DSN) as conn:
                pg_summary = publish_alerts_to_postgres(conn, monitor_df)

    breakdown = dict(
        zip(
            monitor_df.group_by("alert_status").len()["alert_status"].to_list(),
            monitor_df.group_by("alert_status").len()["len"].to_list(),
        )
    )
    summary = {
        "generated_at": datetime.now(VN_TZ).isoformat(timespec="seconds"),
        "rows": monitor_df.height,
        "alerts_active": int(monitor_df.filter(pl.col("is_alert")).height),
        "status_breakdown": breakdown,
        "chart_saved": chart_saved,
        "pg_publish": pg_summary,
    }
    (out_dir / "e05_summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")

    logger.info("Row count: %d | Active alerts (notable_increase): %d", summary["rows"], summary["alerts_active"])
    logger.info("Status breakdown: %s", breakdown)
    logger.info("\n--- SAMPLE COMPLAINT MONITOR ---\n%s", monitor_df.select(["product_key", "window_start", "aspect_id", "support_n", "negative_count", "current_rate", "baseline_rate", "alert_status"]).head(10))
    logger.info("=== HOÀN TẤT JOB E05 (Artifacts tại %s) ===", out_dir.resolve())
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="E05 Complaint Monitor & Notable Increase Detector")
    parser.add_argument("--base-counts", type=Path, default=config.GOLD_BASE_COUNTS_PATH)
    parser.add_argument("--mart-aspect", type=Path, default=config.GOLD_MART_PATH)
    parser.add_argument("--out-dir", type=Path, default=config.E05_OUTPUT_DIR)
    parser.add_argument("--publish-pg", action="store_true")
    args = parser.parse_args()

    run_e05_complaint_monitor(
        base_counts_path=args.base_counts,
        mart_aspect_path=args.mart_aspect,
        out_dir=args.out_dir,
        publish_pg=args.publish_pg,
    )