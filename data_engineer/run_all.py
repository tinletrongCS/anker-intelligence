import argparse
import json
from pathlib import Path
from unittest.mock import MagicMock
import sys

sys.path.append(str(Path(__file__).resolve().parent))
import config
from src.polars_oracle import export_e01_artifacts
from src.e02_bronze_silver import get_spark, run_e02_bronze_silver
from src.e03_gold_kpi import run_e03_gold_kpi
from src.e04_publish_postgres import load_parquet_dir, publish_mart_to_postgres
from src.e05_complaint_monitor import run_e05_complaint_monitor
from src.e06_benchmark import run_benchmark
from src.visualize_pipeline import generate_pipeline_dashboard


def main() -> None:
    parser = argparse.ArgumentParser(description="Chạy trọn bộ 6 job Data Engineering (E01–E06) & xuất Dashboard HTML")
    parser.add_argument("--reviews", type=Path, default=config.INPUT_REVIEWS_PATH)
    parser.add_argument("--results", type=Path, default=config.INPUT_RESULTS_PATH)
    parser.add_argument("--scales", nargs="+", type=int, default=[5000, 25000], help="Quy mô synthetic cho E06 (mặc định chạy nhanh để test)")
    parser.add_argument("--publish-pg", action="store_true", help="Ghi vào PostgreSQL thật thay vì dry-run mock")
    args = parser.parse_args()

    print("\n[1/7] Chạy E01: Polars Oracle...")
    export_e01_artifacts(args.reviews, args.results)

    print("\n[2/7 & 3/7] Chạy E02 (Bronze→Silver) và E03 (Spark SQL Gold)...")
    spark = get_spark("AnkerSellerIntelligence-RunAll")
    try:
        run_e02_bronze_silver(str(args.reviews), str(args.results), spark=spark, stop_spark=False)
        run_e03_gold_kpi(export_readable=True, spark=spark, stop_spark=False)
    finally:
        spark.stop()

    print("\n[4/7] Chạy E04: Publish Gold sang PostgreSQL...")
    gold_df = load_parquet_dir(config.GOLD_MART_PATH)
    ev_df = load_parquet_dir(config.GOLD_ISSUE_EVIDENCE_PATH)
    if args.publish_pg:
        import psycopg

        with psycopg.connect(config.POSTGRES_DSN) as conn:
            e04_sum = publish_mart_to_postgres(conn, gold_df, evidence_df=ev_df)
        e04_sum["mode"] = "postgres_real"
    else:
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        e04_sum = publish_mart_to_postgres(mock_conn, gold_df, evidence_df=ev_df)
        e04_sum["mode"] = "dry_run_mock"

    config.E04_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    (config.E04_OUTPUT_DIR / "e04_summary.json").write_text(
        json.dumps(e04_sum, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    print("\n[5/7] Chạy E05: Complaint Monitor...")
    run_e05_complaint_monitor()

    print(f"\n[6/7] Chạy E06: Benchmark Spark vs Polars trên scales={args.scales}...")
    run_benchmark(scales=args.scales)

    print("\n[7/7] Xuất Dashboard trực quan toàn bộ 6 job...")
    dash_path = generate_pipeline_dashboard()
    print(f"\nHOÀN TẤT! Mở file sau trên trình duyệt để xem trực quan 6 job:\n  {dash_path}")


if __name__ == "__main__":
    main()