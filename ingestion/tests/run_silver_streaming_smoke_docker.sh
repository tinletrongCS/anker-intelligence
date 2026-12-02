#!/usr/bin/env bash
# Chạy silver_streaming.py (Bronze -> Silver, streaming) trong container Spark.
# Dùng topic smoke + sink file để demo an toàn; container bị stop từ bên ngoài.
export HOME=/tmp
pip3 install --target=/tmp/pylibs python-dotenv confluent-kafka psycopg2-binary >/dev/null 2>&1 || true
export PYTHONPATH="/tmp/pylibs:${PYTHONPATH:-}"
/opt/spark/bin/spark-submit --master local[2] \
  --conf spark.jars.ivy=/tmp/ivy \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7 \
  src/silver_streaming.py \
  --input-topic spark.smoke.raw.v1 \
  --bootstrap-servers kafka:29092 \
  --starting-offsets latest \
  --processing-time "5 seconds" \
  --dim-csv output_csv/dim_products.csv \
  --sink file --output-dir data/silver_streaming_smoke \
  --checkpoint-dir data/silver_streaming_checkpoint_smoke >> data/silver_streaming_smoke.log 2>&1
