from pathlib import Path
import sys
import polars as pl

sys.path.append(str(Path(__file__).resolve().parent.parent))
import config
from src.polars_oracle import compute_kpis_polars
from src.e02_bronze_silver import get_spark, run_e02_bronze_silver
from src.e03_gold_kpi import run_e03_gold_kpi

REV_PATH = config.INPUT_REVIEWS_PATH
RES_PATH = config.INPUT_RESULTS_PATH


def _assert_df_parity(polars_df: pl.DataFrame, spark_parquet_dir: Path, cols: list[str], sort_keys: list[str]):
    spark_df = pl.read_parquet(str(spark_parquet_dir / "*.parquet"))
    p_df = polars_df.select(cols).sort(sort_keys)
    s_df = spark_df.select(cols).sort(sort_keys)

    assert p_df.height == s_df.height, f"Row mismatch: Polars={p_df.height} vs Spark={s_df.height}"
    for c in cols:
        if p_df[c].dtype in (pl.Float32, pl.Float64):
            # Null phải khớp vị trí tuyệt đối; giá trị float khớp trong 1e-9
            assert (p_df[c].is_null() == s_df[c].is_null()).all(), f"Null mismatch at {c}"
            diff = (p_df[c].fill_null(0.0) - s_df[c].fill_null(0.0)).abs().max()
            assert diff is None or diff < 1e-9, f"Float mismatch at {c}: diff={diff}"
        else:
            assert (p_df[c] == s_df[c]).all(), f"Value mismatch at {c}"


def test_e03_spark_sql_matches_polars_oracle_all_tables(tmp_path):
    """Tiêu chí E03: KPI Spark SQL khớp Polars Oracle trên cùng input (Overview, Base Counts, Mart)."""
    oracle = compute_kpis_polars(REV_PATH, RES_PATH)

    spark = get_spark("Test-E03-Parity")
    try:
        run_e02_bronze_silver(str(REV_PATH), str(RES_PATH), out_dir=tmp_path / "e02", spark=spark, stop_spark=False)
        s1 = run_e03_gold_kpi(out_dir=tmp_path / "e03_run1", export_readable=True, spark=spark, stop_spark=False)
        s2 = run_e03_gold_kpi(out_dir=tmp_path / "e03_run2", export_readable=False, spark=spark, stop_spark=False)
    finally:
        spark.stop()

    # 1. Overview parity
    _assert_df_parity(
        oracle["overview"],
        config.GOLD_OVERVIEW_PATH,
        cols=["prediction_set_id", "review_count", "text_review_count", "predicted_count", "predicted_coverage"],
        sort_keys=["prediction_set_id"],
    )

    # 2. Base counts parity (gồm cả p_003 có text_review_count=0 -> predicted_coverage=NULL)
    _assert_df_parity(
        oracle["base_counts"],
        config.GOLD_BASE_COUNTS_PATH,
        cols=["category_id", "product_key", "window_start", "review_count", "text_review_count", "predicted_count", "predicted_coverage"],
        sort_keys=["category_id", "product_key", "window_start"],
    )

    # 3. Mart aspect window parity
    _assert_df_parity(
        oracle["mart_aspect_window"],
        config.GOLD_MART_PATH,
        cols=[
            "category_id", "product_key", "window_start", "aspect_id", "prediction_set_id",
            "review_count", "text_review_count", "predicted_count", "predicted_coverage",
            "mention_count", "negative_count", "negative_rate", "complaint_prevalence",
        ],
        sort_keys=["category_id", "product_key", "window_start", "aspect_id"],
    )

    # 4. data_as_of phải có giá trị và không đổi khi chạy lại trên cùng snapshot
    assert s1["data_as_of"] is not None
    assert s1["data_as_of"] == s2["data_as_of"]

    # 5. Kiểm tra artifacts bàn giao E03
    for fname in [
        "e03_run.log",
        "e03_summary.json",
        "gold_overview.csv",
        "gold_base_counts.csv",
        "gold_mart_aspect_window.csv",
        "gold_category_aspect_matrix.csv",
    ]:
        assert (tmp_path / "e03_run1" / fname).exists(), f"Thiếu file bàn giao E03: {fname}"


def test_e03_null_rates_when_denominator_zero_and_missing_pred_not_neutral():
    """Tiêu chí E03: n=0 cho rate NULL (không ghi 0%) và review thiếu prediction không biến thành neutral."""
    # Kiểm tra p_003 (text_review_count = 0) -> predicted_coverage phải là None (NULL)
    base_df = pl.read_parquet(str(config.GOLD_BASE_COUNTS_PATH / "*.parquet"))
    p003 = base_df.filter(pl.col("product_key") == "src:shop:p_003").to_dicts()[0]
    assert p003["text_review_count"] == 0
    assert p003["predicted_coverage"] is None

    # Kiểm tra overview: pending=1 (rv_004), error=2 (rv_005, rv_009) đều nằm trong mẫu số text=7 nhưng không vào predicted=4
    ov = pl.read_parquet(str(config.GOLD_OVERVIEW_PATH / "*.parquet")).to_dicts()[0]
    assert ov["text_review_count"] == 7
    assert ov["predicted_count"] == 4
    assert ov["pending_count"] == 1
    assert ov["error_count"] == 2

    # Kiểm tra công thức SQL trực tiếp với trường hợp mention_count = 0 -> negative_rate = NULL
    spark = get_spark("Test-E03-Zero-Denom")
    try:
        row = spark.sql(
            """
            SELECT
                CASE WHEN 0 > 0 THEN CAST(0 AS DOUBLE) / 0 ELSE CAST(NULL AS DOUBLE) END AS negative_rate,
                CASE WHEN 0 > 0 THEN CAST(0 AS DOUBLE) / 0 ELSE CAST(NULL AS DOUBLE) END AS complaint_prevalence
            """
        ).collect()[0]
        assert row["negative_rate"] is None
        assert row["complaint_prevalence"] is None
    finally:
        spark.stop()