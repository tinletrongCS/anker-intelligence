import json
from pathlib import Path
import sys
import polars as pl
import pytest

sys.path.append(str(Path(__file__).resolve().parent.parent))
import config
from src.polars_oracle import compute_kpis_polars, compute_aspect_rates, export_e01_artifacts

REV_PATH = config.INPUT_REVIEWS_PATH
RES_PATH = config.INPUT_RESULTS_PATH


@pytest.fixture(scope="module")
def oracle_out():
    return compute_kpis_polars(REV_PATH, RES_PATH)


def test_01_duplicate_replay_no_double_count(oracle_out):
    """Case 1 (Review trùng): 11 raw events có replay rv_001 -> chỉ còn 9 review duy nhất."""
    assert oracle_out["raw_count"] == 11
    assert oracle_out["overview"]["review_count"][0] == 9


def test_02_review_revision_uses_latest_only(oracle_out):
    """Case 2 (Sửa revision): rv_002 có v1 (positive) và v2 (negative) -> chỉ lấy v2."""
    silver = oracle_out["silver_reviews"]
    rv2 = silver.filter(pl.col("review_key") == "src:shop:rv_002").to_dicts()[0]
    assert rv2["content_hash"] == "h_002_v2"
    assert rv2["predictions"][0]["sentiment"] == "negative"


def test_03_empty_and_null_text_not_applicable(oracle_out):
    """Case 3 (Review rỗng / null): rv_003 ('   ') và rv_008 (null) -> not_applicable, không tính vào text_review_count."""
    silver = oracle_out["silver_reviews"]
    na_keys = set(silver.filter(pl.col("absa_status") == "not_applicable")["review_key"].to_list())
    assert na_keys == {"src:shop:rv_003", "src:shop:rv_008"}
    assert oracle_out["overview"]["text_review_count"][0] == 7


def test_04_pending_review_in_coverage_denominator_not_neutral(oracle_out):
    """Case 4 (Pending): rv_004 có text nhưng chưa có AI -> trạng thái pending, tính vào mẫu số text, không thành neutral."""
    silver = oracle_out["silver_reviews"]
    rv4 = silver.filter(pl.col("review_key") == "src:shop:rv_004").to_dicts()[0]
    assert rv4["has_text"] is True
    assert rv4["absa_status"] == "pending"


def test_05_model_error_and_invalid_output_excluded_from_predicted(oracle_out):
    """Case 5 (AI lỗi): rv_005 (model_error) và rv_009 (invalid_output) -> không tính vào predicted_count."""
    silver = oracle_out["silver_reviews"]
    err_map = dict(
        zip(
            silver.filter(pl.col("review_key").is_in(["src:shop:rv_005", "src:shop:rv_009"]))["review_key"],
            silver.filter(pl.col("review_key").is_in(["src:shop:rv_005", "src:shop:rv_009"]))["absa_status"],
        )
    )
    assert err_map == {"src:shop:rv_005": "model_error", "src:shop:rv_009": "invalid_output"}
    assert oracle_out["overview"]["predicted_count"][0] == 4


def test_06_ok_review_with_no_mention(oracle_out):
    """Case 6 (Không có mention): rv_006 status=ok nhưng predictions=[] -> vẫn tính predicted_count, không tạo mention."""
    silver = oracle_out["silver_reviews"]
    rv6 = silver.filter(pl.col("review_key") == "src:shop:rv_006").to_dicts()[0]
    assert rv6["absa_status"] == "ok"
    assert rv6["predictions"] == []


def test_07_multi_aspect_and_dedup_aspect_in_single_review(oracle_out):
    """Case 7 (Nhiều aspect & chống lặp aspect): rv_001 có 2 lần charging_speed + 1 thermal_behavior -> chỉ đếm 1 charging_speed."""
    mart = oracle_out["mart_aspect_window"]
    cs = mart.filter((pl.col("product_key") == "src:shop:p_001") & (pl.col("aspect_id") == "performance")).to_dicts()[0]
    assert cs["mention_count"] == 1
    assert cs["negative_count"] == 0

    # rv_007 (p_002) có 3 aspect khác nhau: sound_quality, battery_life, comfort
    p2_aspects = set(mart.filter(pl.col("product_key") == "src:shop:p_002")["aspect_id"].to_list())
    assert p2_aspects == {"sound_quality", "battery_life", "comfort"}


def test_08_zero_denominator_rates_are_null(oracle_out):
    """Case 8 (Mẫu số = 0 -> NULL): p_003 có text_review_count=0 -> coverage=None; mention_count=0 -> negative_rate=None."""
    p003 = oracle_out["base_counts"].filter(pl.col("product_key") == "src:shop:p_003").to_dicts()[0]
    assert p003["text_review_count"] == 0
    assert p003["predicted_coverage"] is None

    zero_mention_df = pl.DataFrame({"mention_count": [0], "negative_count": [0], "text_review_count": [0]})
    rated = compute_aspect_rates(zero_mention_df).to_dicts()[0]
    assert rated["negative_rate"] is None
    assert rated["complaint_prevalence"] is None


def test_09_category_norm_missing_created_at_and_version_isolation(oracle_out):
    """Case 9 (Chuẩn hóa & tách version): 'Charger' -> 'charger', rv_007 fallback fetched_at, lọc bỏ ps_v0."""
    silver = oracle_out["silver_reviews"]
    cats = set(silver["category_id"].to_list())
    assert "Product Line A" not in cats and "product_line_a" in cats

    rv7 = silver.filter(pl.col("review_key") == "src:shop:rv_007").to_dicts()[0]
    assert rv7["window_start"] == "2026-11-16"

    # Nếu ps_v0 bị lẫn vào, thermal_behavior của p_001 sẽ không còn negative_rate = 1.0
    th = oracle_out["mart_aspect_window"].filter(
        (pl.col("product_key") == "src:shop:p_001") & (pl.col("aspect_id") == "thermal_behavior")
    ).to_dicts()[0]
    assert th["mention_count"] == 2 and th["negative_count"] == 2


def test_10_fixed_golden_kpi_table_and_artifact_export(tmp_path):
    """Case 10 (Đối chiếu bảng KPI cố định & xuất data files + log E01)."""
    out = export_e01_artifacts(REV_PATH, RES_PATH, out_dir=tmp_path)
    expected = json.loads(config.EXPECTED_ORACLE_KPI_PATH.read_text(encoding="utf-8"))

    # Kiểm tra Overview khớp đáp án cố định
    ov_actual = out["overview"].to_dicts()[0]
    for k, v in expected["overview"].items():
        if isinstance(v, float):
            assert abs(ov_actual[k] - v) < 1e-9
        else:
            assert ov_actual[k] == v

    # Kiểm tra Mart khớp từng dòng và đủ tên cột chuẩn API Contract
    mart_actual = out["mart_aspect_window"].to_dicts()
    assert len(mart_actual) == len(expected["mart_aspect_window"])
    for act, exp in zip(mart_actual, expected["mart_aspect_window"]):
        for k, v in exp.items():
            if isinstance(v, float):
                assert abs(act[k] - v) < 1e-9
            else:
                assert act[k] == v

    # Xác nhận đầy đủ file log + data files đã được sinh ra
    for fname in [
        "e01_run.log",
        "oracle_overview.json",
        "oracle_overview.csv",
        "oracle_base_counts.csv",
        "oracle_base_counts.parquet",
        "oracle_mart_aspect_window.csv",
        "oracle_mart_aspect_window.json",
        "oracle_mart_aspect_window.parquet",
        "oracle_silver_reviews.csv",
        "oracle_silver_reviews.parquet",
    ]:
        assert (tmp_path / fname).exists(), f"Thiếu file bàn giao E01: {fname}"