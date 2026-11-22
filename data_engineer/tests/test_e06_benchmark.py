from pathlib import Path
import sys

sys.path.append(str(Path(__file__).resolve().parent.parent))
from src.e06_benchmark import run_benchmark


def test_e06_benchmark_two_scales_parity_and_report(tmp_path):
    """Kiểm tra E06 chạy >= 2 quy mô synthetic, parity 100% và xuất đủ bảng + báo cáo."""
    payload = run_benchmark(scales=[100, 300], out_dir=tmp_path)

    assert len(payload["results"]) == 2
    assert all(r["dataset_label"] == "synthetic_benchmark" for r in payload["results"])
    assert all(r["parity_ok"] is True for r in payload["results"])
    assert payload["machine"]["os"]
    assert (tmp_path / "e06_benchmark_summary.csv").exists()
    assert (tmp_path / "e06_benchmark_report.md").exists()
    assert (tmp_path / "e06_summary.json").exists()
    assert (tmp_path / "e06_run.log").exists()