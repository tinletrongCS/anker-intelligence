from datetime import datetime, timezone, timedelta
from pathlib import Path
from unittest.mock import MagicMock
import sys
import pytest

sys.path.append(str(Path(__file__).resolve().parent.parent))
import config
from src.polars_oracle import compute_kpis_polars
from src.e04_publish_postgres import publish_mart_to_postgres
from src.spark_pipeline import run_bronze_silver_gold
from src.e06_benchmark import check_parity, generate_synthetic_dataset


def test_e04_publish_postgres_mock_commit():
    """Mock test E04: kiểm tra transaction xóa window cũ + ghi mới + commit."""
    out = compute_kpis_polars(
        config.INPUT_REVIEWS_PATH,
        config.INPUT_RESULTS_PATH,
    )
    mart_df = out["mart_aspect_window"]

    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    fixed_time = datetime(2026, 11, 19, 10, 0, 0, tzinfo=timezone(timedelta(hours=7)))
    summary = publish_mart_to_postgres(mock_conn, mart_df, data_as_of=fixed_time)

    assert summary["rows_written"] == mart_df.height
    assert summary["data_as_of"] == "2026-11-19T10:00:00+07:00"
    assert mock_cursor.execute.call_count == 2  # CREATE TABLE + DELETE WINDOW
    assert mock_cursor.executemany.call_count == 1  # INSERT ROWS
    mock_conn.commit.assert_called_once()
    mock_conn.rollback.assert_not_called()


def test_e04_publish_postgres_mock_rollback_on_failure():
    """Mock test E04: giả lập DB lỗi giữa transaction -> bắt buộc rollback."""
    out = compute_kpis_polars(
        config.INPUT_REVIEWS_PATH,
        config.INPUT_RESULTS_PATH,
    )
    mart_df = out["mart_aspect_window"]

    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_cursor.executemany.side_effect = RuntimeError("Simulated DB connection lost")
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    with pytest.raises(RuntimeError, match="Simulated DB connection lost"):
        publish_mart_to_postgres(mock_conn, mart_df)

    mock_conn.commit.assert_not_called()
    mock_conn.rollback.assert_called_once()


def test_t05_spark_vs_polars_parity_on_fixtures():
    """T05: Kiểm tra KPI từ PySpark khớp tuyệt đối với Polars Oracle."""
    rev_path = config.INPUT_REVIEWS_PATH
    res_path = config.INPUT_RESULTS_PATH

    polars_out = compute_kpis_polars(rev_path, res_path)
    run_bronze_silver_gold(str(rev_path), str(res_path))

    is_match, msg = check_parity(polars_out["mart_aspect_window"], config.GOLD_MART_PATH)
    assert is_match, f"Spark vs Polars parity failed: {msg}"


def test_e06_synthetic_generator_sanity(tmp_path):
    """Kiểm tra bộ sinh dữ liệu benchmark E06 tạo đúng schema và chạy được Oracle."""
    rev_path, res_path = generate_synthetic_dataset(n_reviews=200, out_dir=tmp_path)
    out = compute_kpis_polars(rev_path, res_path)

    assert out["overview"]["review_count"][0] == 200
    assert out["mart_aspect_window"].height > 0