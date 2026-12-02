#!/usr/bin/env bash
# Silver backfill thật: reviews.raw.v1 (earliest) -> PG + Kafka, chia micro-batch 20k.
# PG qua env POSTGRES_HOST/POSTGRES_PORT (set ở docker run), Kafka kafka:29092.
export HOME=/tmp
pip3 install --target=/tmp/pylibs python-dotenv confluent-kafka psycopg2-binary >/dev/null 2>&1 || true
export PYTHONPATH="/tmp/pylibs:${PYTHONPATH:-}"
/opt/spark/bin/spark-submit --master local[2] \
  --conf spark.jars.ivy=/tmp/ivy \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7 \
  src/silver_backfill.py \
  --input-topic reviews.raw.v1 \
  --bootstrap-servers kafka:29092 \
  --starting-offsets earliest \
  --max-offsets-per-trigger 20000 \
  --dim-csv output_csv/dim_products.csv \
  --sink pg-kafka \
  --checkpoint-dir data/silver_backfill_checkpoint_main >> data/silver_backfill_main.log 2>&1
echo "EXIT_CODE=$?" >> data/silver_backfill_main.log
