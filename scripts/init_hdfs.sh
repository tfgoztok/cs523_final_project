#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

echo "Waiting for HDFS safe mode to finish..."
docker compose exec -T namenode hdfs dfsadmin -safemode wait

echo "Creating HDFS directories..."
docker compose exec -T namenode hdfs dfs -mkdir -p /data/static /user/hive/warehouse /tmp/hive /tmp/spark-checkpoints/wikimedia_analytics
docker compose exec -T namenode hdfs dfs -chmod -R 777 /data /user/hive /tmp

echo "Uploading static wiki metadata to HDFS..."
docker compose exec -T namenode sh -c 'cat > /tmp/wiki_metadata.csv' < data/static/wiki_metadata.csv
docker compose exec -T namenode hdfs dfs -put -f /tmp/wiki_metadata.csv /data/static/wiki_metadata.csv
docker compose exec -T namenode hdfs dfs -ls /data/static
