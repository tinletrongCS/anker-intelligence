#!/usr/bin/env bash
set -e
which python3
python3 --version
export HOME=/tmp
pip3 install --target=/tmp/pylibs python-dotenv
export PYTHONPATH="/tmp/pylibs:${PYTHONPATH:-}"
python3 -c "import dotenv; print('dotenv ok')"
/opt/spark/bin/spark-submit --master local[2] src/spark_job1_cleaning.py --source file \
  --input data/spark_smoke/raw.jsonl \
  --dim-csv output_csv/dim_products.csv \
  --sink file --output-dir data/spark_smoke_out_docker 2>&1 | tail -25
echo "---OUTPUTS---"
ls -la data/spark_smoke_out_docker/
for f in data/spark_smoke_out_docker/*.jsonl; do echo "== $f"; cat "$f"; done
