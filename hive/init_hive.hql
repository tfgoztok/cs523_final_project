CREATE DATABASE IF NOT EXISTS wikimedia_analytics;

USE wikimedia_analytics;

CREATE TABLE IF NOT EXISTS recentchange_enriched (
  event_id STRING,
  event_time TIMESTAMP,
  ingest_time TIMESTAMP,
  wiki STRING,
  server_name STRING,
  project_label STRING,
  project_family STRING,
  language_code STRING,
  geo_label STRING,
  latitude DOUBLE,
  longitude DOUBLE,
  change_type STRING,
  title STRING,
  user_name STRING,
  bot BOOLEAN,
  minor BOOLEAN,
  namespace INT,
  new_length BIGINT,
  old_length BIGINT,
  length_delta BIGINT,
  abs_length_delta BIGINT,
  is_anomaly BOOLEAN,
  comment STRING,
  kafka_topic STRING,
  kafka_partition INT,
  kafka_offset BIGINT,
  batch_id BIGINT,
  updated_at TIMESTAMP
)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS wiki_window_metrics (
  window_start TIMESTAMP,
  window_end TIMESTAMP,
  wiki STRING,
  project_label STRING,
  language_code STRING,
  project_family STRING,
  geo_label STRING,
  latitude DOUBLE,
  longitude DOUBLE,
  total_events BIGINT,
  edit_events BIGINT,
  new_pages BIGINT,
  log_events BIGINT,
  bot_events BIGINT,
  human_events BIGINT,
  minor_events BIGINT,
  avg_length_delta DOUBLE,
  max_abs_length_delta BIGINT,
  anomaly_events BIGINT,
  batch_id BIGINT,
  updated_at TIMESTAMP
)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS top_pages_window (
  window_start TIMESTAMP,
  window_end TIMESTAMP,
  wiki STRING,
  project_label STRING,
  title STRING,
  change_count BIGINT,
  bot_count BIGINT,
  human_count BIGINT,
  max_abs_length_delta BIGINT,
  batch_id BIGINT,
  updated_at TIMESTAMP
)
STORED AS PARQUET;
