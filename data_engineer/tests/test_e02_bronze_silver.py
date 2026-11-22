from pathlib import Path
from unittest.mock import MagicMock
import sys
import polars as pl

sys.path.append(str(Path(__file__).resolve().parent.parent))
import config
from src.e02_bronze_silver import (
    get_spark,
    run_e02_bronze_silver,
    verify_silver_vs_postgres_snapshot,
)

REV_PATH = str(config.INPUT_REVIEWS_PATH)
RES_PATH = str(config.INPUT_RESULTS_PATH)


def test_e02_idempotent_rerun_no_duplication(tmp_path):
    """Tiêu chí E02: Chạy lại job 2 lần liên tiếp -> không nhân bản dòng ở Bronze lẫn Silver."""
    spark = get_spark("Test-E02-Idempotent")
    try:
        s1 = run_e02_bronze_silver(REV_PATH, RES_PATH, out_dir=tmp_path / "run1", spark=spark, stop_spark=False)
        s2 = run_e02_bronze_silver(REV_PATH, RES_PATH, out_dir=tmp_path / "run2", spark=spark, stop_spark=False)
    finally:
        spark.stop()

    assert s1["counts"] == s2["counts"]
    assert s2["counts"]["bronze_reviews"] == 11
    assert s2["counts"]["silver_reviews_current"] == 9
    assert s2["counts"]["silver_reviews_distinct_key"] == 9
    # Kiểm tra file log, summary và schema contract đã được sinh ra
    assert (tmp_path / "run2" / "e02_run.log").exists()
    assert (tmp_path / "run2" / "e02_summary.json").exists()
    assert (tmp_path / "run2" / "e02_schemas.json").exists()


def test_e02_silver_cleaning_and_revision_rules(tmp_path):
    """Kiểm tra chuẩn hóa category, revision mới nhất, tách version ps_v0 và chống trùng aspect."""
    run_e02_bronze_silver(REV_PATH, RES_PATH, out_dir=tmp_path)

    s_rev = pl.read_parquet(str(config.SILVER_REVIEWS_PATH / "*.parquet"))
    s_asp = pl.read_parquet(str(config.SILVER_ASPECTS_PATH / "*.parquet"))

    # 1. Không còn 'Charger' viết hoa
    assert set(s_rev["category_id"].to_list()) == {"product_line_a", "product_line_b", "product_line_c"}

    # 2. rv_002 giữ đúng revision mới nhất (h_002_v2)
    rv2 = s_rev.filter(pl.col("review_key") == "src:shop:rv_002").to_dicts()[0]
    assert rv2["content_hash"] == "h_002_v2"
    assert rv2["absa_status"] == "ok"

    # 3. Đủ 5 trạng thái AI chuẩn contract
    status_set = set(s_rev["absa_status"].to_list())
    assert status_set == {"ok", "pending", "not_applicable", "model_error", "invalid_output"}

    # 4. rv_001 bị lặp charging_speed 2 lần trong JSON -> Silver Aspects chỉ giữ 1 dòng
    rv1_cs = s_asp.filter(
        (pl.col("review_key") == "src:shop:rv_001") & (pl.col("aspect_id") == "performance")
    )
    assert rv1_cs.height == 1


def test_e02_snapshot_cutoff_and_postgres_parity_mock(tmp_path):
    """Tiêu chí E02: Số review Silver khớp PostgreSQL trên cùng một snapshot."""
    # Chỉ lấy các review có fetched_at <= 2026-11-18T12:00:00+07:00 (gồm rv_001 và rv_002)
    cutoff = "2026-11-18T12:00:00+07:00"
    summary = run_e02_bronze_silver(REV_PATH, RES_PATH, snapshot_as_of=cutoff, out_dir=tmp_path)
    assert summary["counts"]["silver_reviews_current"] == 2

    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_cursor.fetchone.return_value = (2,)
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    parity = verify_silver_vs_postgres_snapshot(mock_conn, config.SILVER_REVIEWS_PATH, snapshot_as_of=cutoff)
    assert parity["is_match"] is True
    assert parity["silver_review_count"] == 2
    assert parity["postgres_review_count"] == 2