from pathlib import Path
from unittest.mock import MagicMock
import sys
import polars as pl

sys.path.append(str(Path(__file__).resolve().parent.parent))
import config
from src.dataflow_runner import run_dataflow_cycle
from src.e04_publish_postgres import load_parquet_dir, publish_mart_to_postgres

REV_PATH = config.INPUT_REVIEWS_PATH
RES_PATH = config.INPUT_RESULTS_PATH


def test_dataflow_initial_then_incremental_watermark_and_text_csv(tmp_path):
    """
    1. Chạy ngày đầu (initial) cắt tới 2026-11-18T12:00:00+07:00 -> chỉ nạp 4 event đầu (rv_001, rv_002).
    2. Chạy incremental lần 1 -> chỉ nạp 7 event mới hơn watermark, KHÔNG đọc lại 4 event cũ.
    3. Chạy incremental lần 2 (không có data mới) -> trả 'no_new_data', giữ nguyên watermark.
    4. Kiểm tra CSV xuất ra có đầy đủ cột `text` (comment người dùng) và `evidence_text`.
    """
    state_file = tmp_path / "pipeline_state.json"
    out_dir = tmp_path / "dataflow_out"
    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    # Bước 1: Ngày đầu (Initial Load)
    r_init = run_dataflow_cycle(
        mode="initial",
        reviews_input=REV_PATH,
        results_input=RES_PATH,
        watermark_col="fetched_at",
        initial_cutoff="2026-11-18T12:00:00+07:00",
        state_path=state_file,
        pg_conn=mock_conn,
        out_dir=out_dir,
    )
    assert r_init["new_reviews_ingested"] == 4
    assert r_init["new_watermark"] == "2026-11-18T11:00:00+07:00"

    # Bước 2: Update đợt sau (Incremental — chỉ lấy các dòng có fetched_at > 2026-11-18T11:00:00+07:00)
    r_inc1 = run_dataflow_cycle(
        mode="incremental",
        reviews_input=REV_PATH,
        results_input=RES_PATH,
        watermark_col="fetched_at",
        state_path=state_file,
        pg_conn=mock_conn,
        out_dir=out_dir,
    )
    assert r_inc1["new_reviews_ingested"] == 7  # 11 - 4 = 7 dòng mới, không lấy lại 4 dòng cũ
    assert r_inc1["new_watermark"] == "2026-11-19T10:05:00+07:00"

    # Bước 3: Chạy lại incremental khi chưa có dữ liệu mới -> tự động bỏ qua
    r_inc2 = run_dataflow_cycle(
        mode="incremental",
        reviews_input=REV_PATH,
        results_input=RES_PATH,
        watermark_col="fetched_at",
        state_path=state_file,
        pg_conn=mock_conn,
        out_dir=out_dir,
    )
    assert r_inc2["status"] == "no_new_data"
    assert r_inc2["new_reviews"] == 0

    # Bước 4: Kiểm tra CSV phục vụ Dashboard có đầy đủ cột `text` (comment người dùng) & `evidence_text`
    issue_csv = out_dir / "e03_incremental" / "gold_product_issue_evidence.csv"
    silver_csv = out_dir / "e03_incremental" / "silver_reviews_with_text.csv"
    assert issue_csv.exists() and silver_csv.exists()

    issue_df = pl.read_csv(issue_csv)
    assert {"product_key", "aspect_id", "sentiment", "evidence_text", "title", "text"}.issubset(set(issue_df.columns))
    assert issue_df.height >= 2
    assert issue_df["text"].drop_nulls().len() == issue_df.height


def test_e04_idempotent_two_runs_same_data_as_of():
    """Tiêu chí E04: Chạy job hai lần trên cùng dữ liệu Gold -> giá trị mart và data_as_of giống hệt nhau."""
    gold_df = load_parquet_dir(config.GOLD_MART_PATH)
    ev_df = load_parquet_dir(config.GOLD_ISSUE_EVIDENCE_PATH)

    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    s1 = publish_mart_to_postgres(mock_conn, gold_df, evidence_df=ev_df)
    s2 = publish_mart_to_postgres(mock_conn, gold_df, evidence_df=ev_df)

    assert s1["rows_written"] == s2["rows_written"]
    assert s1["evidence_rows_written"] == s2["evidence_rows_written"]
    assert s1["data_as_of"] == s2["data_as_of"]
    assert mock_conn.commit.call_count == 2