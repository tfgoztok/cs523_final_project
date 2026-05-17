#!/usr/bin/env bash
set -euo pipefail

DRIVER_HOST="${SPARK_DRIVER_HOST:-$(hostname -i | awk '{print $1}')}"

exec /spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.5 \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf "spark.driver.host=${DRIVER_HOST}" \
  --conf spark.sql.shuffle.partitions=4 \
  /app/spark/wikimedia_streaming_job.py
