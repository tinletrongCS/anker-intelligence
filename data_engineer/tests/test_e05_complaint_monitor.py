from datetime import datetime, timezone, timedelta
from pathlib import Path
from unittest.mock import MagicMock
import sys
import polars as pl

sys.path.append(str(Path(__file__).resolve().parent.parent))
from src.e05_complaint_monitor import build_complaint_monitor, publish_alerts_to_postgres

VN_TZ = timezone(timedelta(hours=7))
FIXED_AS_OF = datetime(2026, 11, 19, 10, 0, 0, tzinfo=VN_TZ)


def _sample_gold_tables() -> tuple[pl.DataFrame, pl.DataFrame]:
    base_rows = [
        # 1. Sản phẩm chỉ có 2 review mỗi tuần (T06)
        {"category_id": "charger", "product_key": "p_low_n", "window_start": "2026-11-02", "prediction_set_id": "ps_v1", "text_review_count": 2, "data_as_of": FIXED_AS_OF},
        {"category_id": "charger", "product_key": "p_low_n", "window_start": "2026-11-09", "prediction_set_id": "ps_v1", "text_review_count": 2, "data_as_of": FIXED_AS_OF},
        {"category_id": "charger", "product_key": "p_low_n", "window_start": "2026-11-16", "prediction_set_id": "ps_v1", "text_review_count": 2, "data_as_of": FIXED_AS_OF},
        # 2. Sản phẩm đủ mẫu tuần hiện tại (N=30) nhưng chưa có tuần lịch sử -> no_baseline
        {"category_id": "cable", "product_key": "p_no_base", "window_start": "2026-11-16", "prediction_set_id": "ps_v1", "text_review_count": 30, "data_as_of": FIXED_AS_OF},
        # 3. Sản phẩm có baseline 2 tuần (0 phàn nàn) rồi tuần 3 tăng vọt 12/40 (30%) -> notable_increase
        {"category_id": "charger", "product_key": "p_spike_from_zero", "window_start": "2026-11-02", "prediction_set_id": "ps_v1", "text_review_count": 40, "data_as_of": FIXED_AS_OF},
        {"category_id": "charger", "product_key": "p_spike_from_zero", "window_start": "2026-11-09", "prediction_set_id": "ps_v1", "text_review_count": 40, "data_as_of": FIXED_AS_OF},
        {"category_id": "charger", "product_key": "p_spike_from_zero", "window_start": "2026-11-16", "prediction_set_id": "ps_v1", "text_review_count": 40, "data_as_of": FIXED_AS_OF},
        # 4. Sản phẩm ổn định (baseline 10% -> tuần này 12%) -> stable
        {"category_id": "earphones", "product_key": "p_stable", "window_start": "2026-11-02", "prediction_set_id": "ps_v1", "text_review_count": 50, "data_as_of": FIXED_AS_OF},
        {"category_id": "earphones", "product_key": "p_stable", "window_start": "2026-11-09", "prediction_set_id": "ps_v1", "text_review_count": 50, "data_as_of": FIXED_AS_OF},
        {"category_id": "earphones", "product_key": "p_stable", "window_start": "2026-11-16", "prediction_set_id": "ps_v1", "text_review_count": 50, "data_as_of": FIXED_AS_OF},
    ]

    mart_rows = [
        # p_low_n: 2/2 review tiêu cực (100%)
        {"category_id": "charger", "product_key": "p_low_n", "window_start": "2026-11-16", "aspect_id": "thermal_behavior", "prediction_set_id": "ps_v1", "mention_count": 2, "negative_count": 2, "negative_rate": 1.0, "data_as_of": FIXED_AS_OF},
        # p_no_base: 10/30 tiêu cực nhưng không có lịch sử
        {"category_id": "cable", "product_key": "p_no_base", "window_start": "2026-11-16", "aspect_id": "durability", "prediction_set_id": "ps_v1", "mention_count": 15, "negative_count": 10, "negative_rate": 10 / 15, "data_as_of": FIXED_AS_OF},
        # p_spike_from_zero: 2 tuần đầu 0 phàn nàn (không xuất hiện ở mart), tuần 3 có 12/40 tiêu cực
        {"category_id": "charger", "product_key": "p_spike_from_zero", "window_start": "2026-11-16", "aspect_id": "thermal_behavior", "prediction_set_id": "ps_v1", "mention_count": 20, "negative_count": 12, "negative_rate": 0.6, "data_as_of": FIXED_AS_OF},
        # p_stable: 5/50, 5/50, 6/50
        {"category_id": "earphones", "product_key": "p_stable", "window_start": "2026-11-02", "aspect_id": "comfort", "prediction_set_id": "ps_v1", "mention_count": 20, "negative_count": 5, "negative_rate": 0.25, "data_as_of": FIXED_AS_OF},
        {"category_id": "earphones", "product_key": "p_stable", "window_start": "2026-11-09", "aspect_id": "comfort", "prediction_set_id": "ps_v1", "mention_count": 20, "negative_count": 5, "negative_rate": 0.25, "data_as_of": FIXED_AS_OF},
        {"category_id": "earphones", "product_key": "p_stable", "window_start": "2026-11-16", "aspect_id": "comfort", "prediction_set_id": "ps_v1", "mention_count": 20, "negative_count": 6, "negative_rate": 0.30, "data_as_of": FIXED_AS_OF},
    ]
    return pl.DataFrame(base_rows), pl.DataFrame(mart_rows)


def test_e05_t06_two_reviews_never_flagged_severe():
    """Tiêu chí E05 & T06: Sản phẩm có 2 review (kể cả 100% chê) không bị bật alert và có lý do rõ ràng."""
    base_df, mart_df = _sample_gold_tables()
    mon = build_complaint_monitor(base_df, mart_df)

    low_n = mon.filter((pl.col("product_key") == "p_low_n") & (pl.col("window_start") == "2026-11-16")).to_dicts()[0]
    assert low_n["support_n"] == 2
    assert low_n["is_alert"] is False
    assert low_n["alert_status"] == "insufficient_sample"
    assert "Chưa đủ mẫu" in low_n["status_reason"]


def test_e05_no_baseline_not_flagged():
    """Đủ mẫu tuần hiện tại nhưng thiếu tuần lịch sử -> no_baseline, không bật alert."""
    base_df, mart_df = _sample_gold_tables()
    mon = build_complaint_monitor(base_df, mart_df)

    row = mon.filter((pl.col("product_key") == "p_no_base") & (pl.col("window_start") == "2026-11-16")).to_dicts()[0]
    assert row["support_n"] == 30
    assert row["is_alert"] is False
    assert row["alert_status"] == "no_baseline"
    assert "baseline" in row["status_reason"].lower()


def test_e05_notable_increase_detected_without_claiming_product_defect():
    """Đủ mẫu + đủ baseline (tính đúng cả tuần lịch sử 0 phàn nàn) + tăng mạnh -> notable_increase."""
    base_df, mart_df = _sample_gold_tables()
    mon = build_complaint_monitor(base_df, mart_df)

    row = mon.filter((pl.col("product_key") == "p_spike_from_zero") & (pl.col("window_start") == "2026-11-16")).to_dicts()[0]
    assert row["baseline_weeks"] == 2
    assert row["baseline_support_n"] == 80
    assert row["baseline_rate"] == 0.0
    assert abs(row["current_rate"] - 0.30) < 1e-9
    assert row["alert_status"] == "notable_increase"
    assert row["is_alert"] is True
    assert "không kết luận lỗi sản phẩm" in row["status_reason"].lower()


def test_e05_stable_product_not_flagged():
    """Biến động nhỏ (10% -> 12%) -> stable, không bật cảnh báo."""
    base_df, mart_df = _sample_gold_tables()
    mon = build_complaint_monitor(base_df, mart_df)

    row = mon.filter((pl.col("product_key") == "p_stable") & (pl.col("window_start") == "2026-11-16")).to_dicts()[0]
    assert row["alert_status"] == "stable"
    assert row["is_alert"] is False


def test_e05_publish_alerts_to_postgres_mock():
    """Kiểm tra đẩy bảng complaint monitor vào PostgreSQL `alert` trong 1 transaction."""
    base_df, mart_df = _sample_gold_tables()
    mon = build_complaint_monitor(base_df, mart_df)

    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    summary = publish_alerts_to_postgres(mock_conn, mon)
    assert summary["rows_written"] == mon.height
    assert summary["alerts_active"] == 1
    mock_conn.commit.assert_called_once()
    mock_conn.rollback.assert_not_called()