#!/usr/bin/env bash
set -e
export HOME=/tmp
pip3 install --target=/tmp/pylibs python-dotenv confluent-kafka psycopg2-binary >/dev/null 2>&1 || true
export PYTHONPATH="/tmp/pylibs:${PYTHONPATH:-}"
/opt/spark/bin/spark-submit --master local[2] \
  --conf spark.jars.ivy=/tmp/ivy \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7 \
  src/spark_job1_cleaning.py \
  --source kafka \
  --input-topic spark.smoke.raw.v1 \
  --bootstrap-servers kafka:29092 \
  --starting-offsets earliest \
  --trigger availableNow \
  --dim-csv output_csv/dim_products.csv \
  --sink file --output-dir data/spark_smoke_out_kafka3 \
  --checkpoint-dir data/spark_smoke_checkpoint_kafka3 > data/kafka_smoke.log 2>&1 || true
tail -80 data/kafka_smoke.log
echo "---KAFKA SMOKE OUTPUTS---"
ls -la data/spark_smoke_out_kafka3/ || true
for f in data/spark_smoke_out_kafka3/*.jsonl; do echo "== $f"; wc -l "$f"; done

