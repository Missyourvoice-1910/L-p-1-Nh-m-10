#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

PY_BIN="${PYTHON_BIN:-python3}"
if [ ! -d ".venv" ]; then
  $PY_BIN -m venv .venv
fi
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt

JAR_NAME="flink-sql-connector-kafka-5.1.0-2.3.jar"
mkdir -p jars
if [ ! -f "jars/$JAR_NAME" ]; then
  curl -fL \
    "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/$JAR_NAME" \
    -o "jars/$JAR_NAME"
fi

docker compose up -d --wait
docker exec redpanda rpk topic create stock-ticks stock-agg || true
docker exec redpanda rpk topic list

python historical_crawler.py
echo "=== HOÀN TẤT CÀI ĐẶT v2.0! ==="
