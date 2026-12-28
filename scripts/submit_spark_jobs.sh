#!/usr/bin/env bash
# ==============================================================================
# IT4931 - LƯU TRỮ VÀ XỬ LÝ DỮ LIỆU LỚN (NHÓM 3)
# Script khởi tạo dữ liệu HDFS và submit các tác vụ Spark Batch, Streaming & Benchmark
# ==============================================================================
set -euo pipefail

echo "[1/4] Generating >1,000,000 historical e-commerce transactions & seed clickstream JSON..."
docker exec spark-master-service python3 -m src.ingestion.historical_data_loader --rows 1050000
docker exec spark-master-service python3 -c \
  "from src.ingestion.event_generator import ClickstreamEventGenerator; \
   g = ClickstreamEventGenerator(seed=42); \
   g.save_jsonl_to_raw_layer(g.generate_batch(count=3600, step_ms=100, inject_edge_cases=True))"

echo "[2/4] Uploading Raw CSV & Clickstream JSON to HDFS Raw Layer (BlockSize=128MB, Replication=1)..."
docker exec hdfs-namenode-service hdfs dfs -mkdir -p \
  /data/raw/transactions_csv /data/raw/products_csv /data/raw/clickstream_json \
  /data/refined /data/partitioned /data/checkpoints
docker exec hdfs-namenode-service hdfs dfs -D dfs.blocksize=134217728 -D dfs.replication=1 \
  -put -f /data/raw/transactions_csv/transactions.csv /data/raw/transactions_csv/
docker exec hdfs-namenode-service hdfs dfs -D dfs.blocksize=134217728 -D dfs.replication=1 \
  -put -f /data/raw/products_csv/products_catalog.csv /data/raw/products_csv/
docker exec hdfs-namenode-service hdfs dfs -D dfs.blocksize=134217728 -D dfs.replication=1 \
  -put -f /data/raw/clickstream_json/clickstream_events.json /data/raw/clickstream_json/

echo "[3/4] Submitting Spark Batch ETL, Analytics, MLlib RFM & SQL Benchmark on HDFS cluster..."
docker exec spark-master-service spark-submit \
  --master spark://spark-master-service:7077 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  /app/src/batch/run_spark_batch_job.py

echo "[4/4] Submitting Spark Structured Streaming Job (Sliding Window 1m/10s, Watermark 10m)..."
# Stop any prior streaming job cleanly before restarting to avoid checkpoint lock collisions
# Bracketed regex '[r]un_spark_stream_job.py' prevents Linux procps-ng pkill -f from self-killing bash -c
docker exec spark-master-service bash -c "pkill -f '[r]un_spark_stream_job.py' || true"
sleep 2

# Kafka & PostgreSQL connector JARs are pre-baked into /opt/bitnami/spark/jars/ in Dockerfile.spark
docker exec -d spark-master-service bash -c \
  "spark-submit \
    --master spark://spark-master-service:7077 \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    /app/src/streaming/run_spark_stream_job.py > /tmp/spark_streaming.log 2>&1"

sleep 10
if docker exec spark-master-service pgrep -f run_spark_stream_job.py >/dev/null 2>&1; then
  echo "Streaming job is running (logs: /tmp/spark_streaming.log)."
else
  echo "ERROR: Spark Structured Streaming job exited prematurely! Recent log:" >&2
  docker exec spark-master-service tail -n 40 /tmp/spark_streaming.log >&2 || true
  exit 1
fi

echo "All pipeline jobs submitted! Open Streamlit Dashboard at http://localhost:8501"
