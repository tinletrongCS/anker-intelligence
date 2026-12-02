#!/usr/bin/env bash
set -e
export HOME=/tmp
pip3 install --target=/tmp/pylibs python-dotenv confluent-kafka psycopg2-binary >/dev/null 2>&1 || true
export PYTHONPATH="/tmp/pylibs:${PYTHONPATH:-}"
/opt/spark/bin/spark-submit --master local[2] \
  --conf spark.jars.ivy=/tmp/ivy \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7 \
  src/silver_backfill.py \
  --input-topic spark.smoke.raw.v1 \
  --bootstrap-servers kafka:29092 \
  --starting-offsets earliest \
  --dim-csv output_csv/dim_products.csv \
  --sink file --output-dir data/silver_backfill_smoke \
  --checkpoint-dir data/silver_backfill_checkpoint_smoke > data/silver_backfill_smoke.log 2>&1 || true
tail -60 data/silver_backfill_smoke.log
echo "---SILVER BACKFILL SMOKE OUTPUTS---"
ls -la data/silver_backfill_smoke/ || true
for f in data/silver_backfill_smoke/*.jsonl; do echo "== $f"; wc -l "$f"; done
