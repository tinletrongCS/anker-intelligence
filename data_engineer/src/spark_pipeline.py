from pathlib import Path
import sys

sys.path.append(str(Path(__file__).resolve().parent.parent))
import config
from src.e02_bronze_silver import get_spark, run_e02_bronze_silver
from src.e03_gold_kpi import run_e03_gold_kpi


def run_bronze_silver_gold(
    reviews_input: str,
    results_input: str,
    prediction_set_id: str = config.ACTIVE_PREDICTION_SET_ID,
    snapshot_as_of: str | None = None,
    export_readable: bool = False,
) -> dict:
    """Chạy nối tiếp E02 (Bronze -> Silver) và E03 (Spark SQL Gold KPI)."""
    spark = get_spark("AnkerSellerIntelligence-E02-E03")
    try:
        e02_summary = run_e02_bronze_silver(
            reviews_input=reviews_input,
            results_input=results_input,
            source_type="file",
            prediction_set_id=prediction_set_id,
            snapshot_as_of=snapshot_as_of,
            spark=spark,
            stop_spark=False,
        )
        e03_summary = run_e03_gold_kpi(
            prediction_set_id=prediction_set_id,
            export_readable=export_readable,
            spark=spark,
            stop_spark=False,
        )
        return {"e02": e02_summary, "e03": e03_summary}
    finally:
        spark.stop()


if __name__ == "__main__":
    run_bronze_silver_gold(
        str(config.INPUT_REVIEWS_PATH),
        str(config.INPUT_RESULTS_PATH),
        export_readable=True,
    )