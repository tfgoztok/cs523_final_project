# Real-Time Wikimedia Analytics Pipeline

This project streams Wikimedia `recentchange` events into Kafka, processes them with Spark Structured Streaming, enriches each event with static metadata from HDFS, writes the results to Hive, and visualizes the live analytics in Streamlit.

## Team Members

- Taner Furkan Goztok (619210)
- Haining Song (619200)
- Moges Tesfay Yohannes (619204)

## Stack

- Wikimedia EventStreams: public real-time source.
- Kafka: raw event buffer topic, `wikimedia.recentchange.raw`.
- Spark Structured Streaming: JSON parsing, enrichment, window metrics, anomaly detection.
- Spark Standalone cluster: one master and two worker containers for the demo.
- HDFS: stores the static wiki metadata CSV for the Spark SQL enrichment bonus.
- Hive: persistent storage for enriched events and aggregate tables.
- Streamlit: dark operations dashboard with live charts, top pages, anomalies, latest edits, and a world activity map. The default refresh interval is 30 seconds because Hive queries run through HiveServer2.

## Prerequisites

Install and start Docker Desktop, then verify the daemon is running:

```bash
./scripts/check_prereqs.sh
```

The first run downloads several large images and may take a few minutes.

## Start The Pipeline

Start the infrastructure and dashboard:

```bash
docker compose up -d --build
```

Initialize HDFS and Hive:

```bash
./scripts/init_hdfs.sh
./scripts/init_hive.sh
```

Show the empty Hive tables before streaming starts:

```bash
./scripts/show_table_counts.sh
```

Open a terminal for the Wikimedia producer:

```bash
./scripts/run_producer.sh
```

Open another terminal for the Spark Structured Streaming job:

```bash
./scripts/run_spark_stream.sh
```

After one or two Spark micro-batches, show that Hive is populated:

```bash
./scripts/show_table_counts.sh
```

Open the dashboard:

```text
http://localhost:8501
```

Useful UIs:

- Kafka broker: `localhost:9092`
- Spark master UI: `http://localhost:8080` (shows both Spark workers)
- Spark worker UIs: `http://localhost:8081` and `http://localhost:8082`
- HDFS NameNode UI: `http://localhost:50070`
- HiveServer2 JDBC: `jdbc:hive2://localhost:10000/default;auth=noSasl`

## Hive Tables

Database: `wikimedia_analytics`

- `recentchange_enriched`: event-level records enriched with project metadata, edit-size deltas, anomaly flags, Kafka offsets, and batch metadata.
- `wiki_window_metrics`: per-wiki one-minute window summaries for event counts, bots/humans, edit types, and anomaly counts.
- `top_pages_window`: most changed pages per micro-batch window.

## Spark SQL Bonus

The static metadata file is stored in HDFS at:

```text
/data/static/wiki_metadata.csv
```

The Spark job reads this CSV from HDFS and joins it with the live streaming events before writing to Hive. The metadata includes project labels plus `geo_label`, `latitude`, and `longitude` fields used by the dashboard map.

## Stop Or Reset

Stop containers without deleting data:

```bash
docker compose down
```

Reset all demo data and volumes:

```bash
./scripts/reset_demo_data.sh
```
