import argparse
import json
import logging
import os
import platform
import random
import sys
import threading
import time
import tracemalloc
from datetime import datetime, timezone, timedelta
from pathlib import Path
import polars as pl

sys.path.append(str(Path(__file__).resolve().parent.parent))
import config
from src.polars_oracle import compute_kpis_polars
from src.e02_bronze_silver import get_spark, run_e02_bronze_silver
from src.e03_gold_kpi import run_e03_gold_kpi

VN_TZ = timezone(timedelta(hours=7))

CATEGORIES = {
    "charger": ["charging_speed", "thermal_behavior", "build_quality"],
    "cable": ["durability", "charging_speed", "length"],
    "power_bank": ["battery_capacity", "thermal_behavior", "portability"],
    "earphones": ["sound_quality", "comfort", "battery_life"],
}
SENTIMENTS = ["positive", "negative", "neutral", "mixed"]


def setup_e06_logger(log_path: Path) -> logging.Logger:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("e06_benchmark")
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


class ProcessTreeRamMonitor:
    """Đo Peak RSS (MB) của toàn bộ cây tiến trình (Python + JVM Spark con) bằng psutil."""

    def __init__(self, interval: float = 0.05):
        self.interval = interval
        self.peak_mb = 0.0
        self.baseline_mb = 0.0
        self.delta_peak_mb = 0.0
        self.method = "tracemalloc_fallback"
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._psutil = None

    def _current_tree_rss_mb(self) -> float:
        proc = self._psutil.Process(os.getpid())
        total = proc.memory_info().rss
        for child in proc.children(recursive=True):
            try:
                total += child.memory_info().rss
            except self._psutil.Error:
                continue
        return total / (1024 * 1024)

    def _loop(self) -> None:
        while not self._stop.is_set():
            rss = self._current_tree_rss_mb()
            if rss > self.peak_mb:
                self.peak_mb = rss
            time.sleep(self.interval)

    def __enter__(self):
        try:
            import psutil

            self._psutil = psutil
            self.method = "psutil_process_tree_rss"
            self.baseline_mb = self._current_tree_rss_mb()
            self.peak_mb = self.baseline_mb
            self._thread = threading.Thread(target=self._loop, daemon=True)
            self._thread.start()
        except ImportError:
            tracemalloc.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._psutil is not None:
            self._stop.set()
            if self._thread:
                self._thread.join(timeout=1.0)
            final_rss = self._current_tree_rss_mb()
            self.peak_mb = max(self.peak_mb, final_rss)
            self.delta_peak_mb = max(0.0, self.peak_mb - self.baseline_mb)
        else:
            _, peak = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            self.peak_mb = peak / (1024 * 1024)
            self.delta_peak_mb = self.peak_mb


def get_machine_info() -> dict:
    info = {
        "os": f"{platform.system()} {platform.release()}",
        "python": platform.python_version(),
        "cpu_model": platform.processor() or "Unknown",
        "cpu_cores_logical": os.cpu_count(),
        "total_ram_gb": None,
    }
    try:
        import psutil

        info["total_ram_gb"] = round(psutil.virtual_memory().total / (1024**3), 2)
    except ImportError:
        pass
    return info


def generate_synthetic_dataset(n_reviews: int, out_dir: Path, seed: int = 42) -> tuple[Path, Path]:
    """Sinh dữ liệu benchmark/synthetic (ghi rõ không phải dữ liệu thật)."""
    rng = random.Random(seed)
    out_dir.mkdir(parents=True, exist_ok=True)
    rev_path = out_dir / f"synthetic_reviews_{n_reviews}.jsonl"
    res_path = out_dir / f"synthetic_results_{n_reviews}.jsonl"

    cat_keys = list(CATEGORIES.keys())
    days = ["2026-11-02", "2026-11-09", "2026-11-16", "2026-11-23"]

    with open(rev_path, "w", encoding="utf-8") as f_rev, open(res_path, "w", encoding="utf-8") as f_res:
        for i in range(n_reviews):
            cat = cat_keys[i % len(cat_keys)]
            prod = f"synthetic:anker:{cat}_p{i % 25:02d}"
            rkey = f"synthetic:anker:rv_{i:07d}"
            chash = f"h_{i:07d}"
            day = days[i % len(days)]
            has_text = i % 10 != 0  # 10% không có text

            rev_obj = {
                "event_id": f"ev_{i}",
                "review_key": rkey,
                "content_hash": chash,
                "category_id": cat,
                "product_key": prod,
                "title": f"Synthetic title #{i}" if has_text else None,
                "text": f"Synthetic benchmark review #{i} about {cat}" if has_text else "",
                "rating": float((i % 5) + 1),
                "review_created_at": f"{day}T10:00:00+07:00",
                "fetched_at": f"{day}T10:05:00+07:00",
                "ingest_mode": "backfill",
            }
            f_rev.write(json.dumps(rev_obj) + "\n")

            if has_text and (i % 10 != 1):
                status = "model_error" if (i % 20 == 2) else "ok"
                preds = []
                if status == "ok":
                    aspect = rng.choice(CATEGORIES[cat])
                    preds.append(
                        {
                            "aspect_id": aspect,
                            "sentiment": rng.choice(SENTIMENTS),
                            "evidence_text": "Synthetic",
                        }
                    )
                res_obj = {
                    "review_key": rkey,
                    "content_hash": chash,
                    "prediction_set_id": config.ACTIVE_PREDICTION_SET_ID,
                    "status": status,
                    "predictions": preds,
                    "predicted_at": f"{day}T10:05:10+07:00",
                }
                f_res.write(json.dumps(res_obj) + "\n")

    return rev_path, res_path


def check_parity(polars_mart: pl.DataFrame, spark_mart_path: Path, tol: float = 1e-9) -> tuple[bool, str]:
    """Kiểm tra counts khớp tuyệt đối, rates và vị trí NULL khớp trong sai số số học."""
    spark_df = pl.read_parquet(str(spark_mart_path / "*.parquet"))
    cols = [
        "category_id",
        "product_key",
        "window_start",
        "aspect_id",
        "review_count",
        "text_review_count",
        "predicted_count",
        "predicted_coverage",
        "mention_count",
        "negative_count",
        "negative_rate",
        "complaint_prevalence",
    ]
    p_df = polars_mart.select(cols).sort(["category_id", "product_key", "window_start", "aspect_id"])
    s_df = spark_df.select(cols).sort(["category_id", "product_key", "window_start", "aspect_id"])

    if p_df.height != s_df.height:
        return False, f"Row count mismatch: Polars={p_df.height} vs Spark={s_df.height}"

    for c in ["review_count", "text_review_count", "predicted_count", "mention_count", "negative_count"]:
        if (p_df[c] != s_df[c]).any():
            return False, f"Count mismatch at column {c}"

    for c in ["predicted_coverage", "negative_rate", "complaint_prevalence"]:
        if (p_df[c].is_null() != s_df[c].is_null()).any():
            return False, f"Null mask mismatch at column {c}"
        diff = (p_df[c].fill_null(0.0) - s_df[c].fill_null(0.0)).abs().max()
        if diff is not None and diff > tol:
            return False, f"Rate mismatch at {c}: max_diff={diff}"

    return True, "EXACT_MATCH"


def build_honest_conclusion(rows: list[dict]) -> str:
    """Sinh nhận xét trung thực theo số liệu thực đo (không thiên vị Spark)."""
    polars_wins = sum(1 for r in rows if r["polars_sec"] < r["spark_compute_sec"])
    all_parity = all(r["parity_ok"] for r in rows)
    parity_text = "Khớp tuyệt đối 100% (EXACT_MATCH) trên mọi quy mô." if all_parity else "CÓ SAI LỆCH - cần kiểm tra lại."

    if polars_wins == len(rows):
        speed_note = (
            "Trên cấu hình máy đơn (single-node) với các quy mô thử nghiệm hiện tại, "
            "**Polars chạy nhanh hơn PySpark** (do Polars xử lý trực tiếp trên RAM bằng Rust không tốn chi phí khởi tạo JVM, "
            "shuffle và ghi/đọc 3 tầng Parquet Bronze/Silver/Gold ra đĩa như PySpark)."
        )
    elif polars_wins == 0:
        speed_note = "Trên toàn bộ các quy mô thử nghiệm, PySpark nhanh hơn Polars."
    else:
        speed_note = (
            "Polars nhanh hơn ở tập dữ liệu nhỏ/vừa nhờ không có overhead JVM, "
            "trong khi khoảng cách thu hẹp dần khi quy mô tăng lớn."
        )

    return (
        f"- **Tính đúng đắn (Parity vs Oracle):** {parity_text}\n"
        f"- **Nhận xét tốc độ & tài nguyên trung thực:** {speed_note}\n"
        f"- **Lý do kiến trúc vẫn dùng PySpark cho pipeline chính:** "
        f"PySpark hỗ trợ đọc trực tiếp Kafka batch/streaming, chuẩn hóa Lakehouse (Bronze/Silver/Gold Parquet), "
        f"ghi PostgreSQL qua JDBC và mở rộng ngang (scale-out) sang cụm nhiều máy khi dữ liệu vượt quá dung lượng RAM một máy — "
        f"còn Polars đóng vai trò Oracle kiểm chuẩn siêu nhanh cho bài kiểm thử cục bộ."
    )


def save_benchmark_chart(rows: list[dict], out_png: Path) -> bool:
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return False

    labels = [f"{r['n_reviews']:,}" for r in rows]
    x = list(range(len(labels)))
    width = 0.35

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.5))

    ax1.bar([i - width / 2 for i in x], [r["polars_sec"] for r in rows], width, label="Polars (In-memory)")
    ax1.bar([i + width / 2 for i in x], [r["spark_compute_sec"] for r in rows], width, label="PySpark (Bronze→Silver→Gold)")
    ax1.set_title("Runtime Comparison (Lower is Faster)")
    ax1.set_xlabel("Synthetic Scale (# Reviews)")
    ax1.set_ylabel("Seconds (s)")
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels)
    ax1.grid(axis="y", linestyle="--", alpha=0.4)
    ax1.legend()

    ax2.bar([i - width / 2 for i in x], [r["polars_peak_ram_mb"] for r in rows], width, label="Polars Peak RAM")
    ax2.bar([i + width / 2 for i in x], [r["spark_peak_ram_mb"] for r in rows], width, label="PySpark Tree Peak RAM")
    ax2.set_title("Peak RAM Usage (Process Tree RSS)")
    ax2.set_xlabel("Synthetic Scale (# Reviews)")
    ax2.set_ylabel("RAM (MB)")
    ax2.set_xticks(x)
    ax2.set_xticklabels(labels)
    ax2.grid(axis="y", linestyle="--", alpha=0.4)
    ax2.legend()

    plt.tight_layout()
    plt.savefig(out_png, dpi=150)
    plt.close()
    return True


def run_benchmark(
    scales: list[int],
    out_dir: Path = config.E06_OUTPUT_DIR,
    keep_synthetic_files: bool = False,
) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    logger = setup_e06_logger(out_dir / "e06_run.log")
    machine = get_machine_info()

    logger.info("=== BẮT ĐẦU JOB E06: BENCHMARK PYSPARK VS POLARS ===")
    logger.info("Machine info: %s", machine)
    logger.info("Scales (synthetic_benchmark): %s", scales)

    # Khởi động SparkSession 1 lần để đo riêng thời gian JVM init và thời gian compute từng quy mô
    t_jvm0 = time.perf_counter()
    spark = get_spark("AnkerSellerIntelligence-E06-Benchmark")
    jvm_startup_sec = round(time.perf_counter() - t_jvm0, 3)
    logger.info("Spark JVM startup time: %.3fs", jvm_startup_sec)

    rows: list[dict] = []
    try:
        for n in scales:
            logger.info("--- Đang benchmark quy mô synthetic: %s reviews ---", f"{n:,}")
            rev_path, res_path = generate_synthetic_dataset(n, out_dir / "tmp_data")
            input_mb = round((rev_path.stat().st_size + res_path.stat().st_size) / (1024 * 1024), 2)

            # 1. Đo Polars Oracle
            with ProcessTreeRamMonitor() as mon_p:
                t0 = time.perf_counter()
                polars_out = compute_kpis_polars(rev_path, res_path)
                polars_sec = round(time.perf_counter() - t0, 3)

            # 2. Đo PySpark (E02 Bronze->Silver + E03 Gold Spark SQL)
            with ProcessTreeRamMonitor() as mon_s:
                t1 = time.perf_counter()
                run_e02_bronze_silver(
                    reviews_input=str(rev_path),
                    results_input=str(res_path),
                    out_dir=out_dir / f"spark_e02_{n}",
                    spark=spark,
                    stop_spark=False,
                )
                run_e03_gold_kpi(
                    out_dir=out_dir / f"spark_e03_{n}",
                    export_readable=False,
                    spark=spark,
                    stop_spark=False,
                )
                spark_compute_sec = round(time.perf_counter() - t1, 3)

            # 3. Kiểm tra Parity tuyệt đối
            is_match, msg = check_parity(polars_out["mart_aspect_window"], config.GOLD_MART_PATH)

            faster_engine = "Polars" if polars_sec < spark_compute_sec else "Spark"
            rows.append(
                {
                    "dataset_label": "synthetic_benchmark",
                    "n_reviews": n,
                    "input_size_mb": input_mb,
                    "polars_sec": polars_sec,
                    "polars_peak_ram_mb": round(mon_p.peak_mb, 2),
                    "spark_compute_sec": spark_compute_sec,
                    "spark_with_jvm_sec": round(spark_compute_sec + jvm_startup_sec, 3),
                    "spark_peak_ram_mb": round(mon_s.peak_mb, 2),
                    "ram_measure_method": mon_s.method,
                    "faster_on_local": faster_engine,
                    "parity_ok": is_match,
                    "parity_note": msg,
                }
            )
            logger.info(
                "Scale=%s (%.2f MB) | Polars=%.3fs (%.1f MB) | Spark=%.3fs (%.1f MB) | Parity=%s",
                f"{n:,}", input_mb, polars_sec, mon_p.peak_mb, spark_compute_sec, mon_s.peak_mb, msg,
            )

            if not keep_synthetic_files:
                rev_path.unlink(missing_ok=True)
                res_path.unlink(missing_ok=True)
    finally:
        spark.stop()

    summary_df = pl.DataFrame(rows)
    csv_path = out_dir / "e06_benchmark_summary.csv"
    summary_df.write_csv(csv_path)

    chart_saved = save_benchmark_chart(rows, out_dir / "e06_benchmark_chart.png")
    conclusion_md = build_honest_conclusion(rows)
    repro_cmd = f"python data_engineer/src/e06_benchmark.py --scales {' '.join(map(str, scales))}"

    # Xuất báo cáo Markdown sẵn sàng chép vào báo cáo BTL
    md_lines = [
        "# E06 — Kết quả Benchmark PySpark vs Polars",
        "",
        f"- **Thời điểm chạy:** {datetime.now(VN_TZ).isoformat(timespec='seconds')}",
        f"- **Nhãn dữ liệu:** `synthetic_benchmark` (dữ liệu mô phỏng mở rộng quy mô, không phải dữ liệu thật của shop)",
        f"- **Cấu hình máy:** OS `{machine['os']}` | Python `{machine['python']}` | CPU `{machine['cpu_model']}` ({machine['cpu_cores_logical']} logical cores) | RAM `{machine['total_ram_gb']} GB`",
        f"- **Thời gian khởi động Spark JVM (1 lần):** `{jvm_startup_sec}s`",
        f"- **Lệnh tái lập:** `{repro_cmd}`",
        "",
        "## Bảng số liệu thực đo",
        "",
        "| Quy mô (reviews) | Dung lượng (MB) | Polars (s) | Polars Peak RAM (MB) | Spark Compute (s) | Spark + JVM (s) | Spark Tree RAM (MB) | Nhanh hơn (local) | Parity vs Oracle |",
        "|---:|---:|---:|---:|---:|---:|---:|:---:|:---:|",
    ]
    for r in rows:
        md_lines.append(
            f"| {r['n_reviews']:,} | {r['input_size_mb']} | {r['polars_sec']} | {r['polars_peak_ram_mb']} | "
            f"{r['spark_compute_sec']} | {r['spark_with_jvm_sec']} | {r['spark_peak_ram_mb']} | "
            f"{r['faster_on_local']} | {r['parity_note']} |"
        )
    md_lines.extend(["", "## Nhận xét trung thực", "", conclusion_md, ""])
    (out_dir / "e06_benchmark_report.md").write_text("\n".join(md_lines), encoding="utf-8")

    payload = {
        "generated_at": datetime.now(VN_TZ).isoformat(timespec="seconds"),
        "machine": machine,
        "jvm_startup_sec": jvm_startup_sec,
        "reproduce_command": repro_cmd,
        "chart_saved": chart_saved,
        "results": rows,
        "honest_conclusion": conclusion_md,
    }
    (out_dir / "e06_summary.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

    logger.info("=== HOÀN TẤT JOB E06 (Report tại %s) ===", (out_dir / "e06_benchmark_report.md").resolve())
    return payload


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="E06 Benchmark Spark vs Polars")
    parser.add_argument("--scales", nargs="+", type=int, default=[10000, 100000, 300000])
    parser.add_argument("--out-dir", type=Path, default=config.E06_OUTPUT_DIR)
    parser.add_argument("--keep-synthetic", action="store_true")
    args = parser.parse_args()
    run_benchmark(scales=args.scales, out_dir=args.out_dir, keep_synthetic_files=args.keep_synthetic)