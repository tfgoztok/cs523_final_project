import os
import time
from typing import List

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.functions import (
    avg,
    coalesce,
    col,
    count,
    current_timestamp,
    desc,
    from_json,
    from_unixtime,
    lit,
    max as spark_max,
    sha2,
    sum as spark_sum,
    to_timestamp,
    trim,
    when,
    window,
)
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


RAW_TOPIC = os.getenv("RAW_TOPIC", "wikimedia.recentchange.raw")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
HIVE_DATABASE = os.getenv("HIVE_DATABASE", "wikimedia_analytics")
HIVE_METASTORE_URI = os.getenv("HIVE_METASTORE_URI", "thrift://hive-metastore:9083")
HDFS_METADATA_PATH = os.getenv("HDFS_METADATA_PATH", "hdfs://namenode:8020/data/static/wiki_metadata.csv")
SPARK_CHECKPOINT_DIR = os.getenv("SPARK_CHECKPOINT_DIR", "hdfs://namenode:8020/tmp/spark-checkpoints/wikimedia_analytics")
SPARK_WAREHOUSE_DIR = os.getenv("SPARK_WAREHOUSE_DIR", "hdfs://namenode:8020/user/hive/warehouse")
WINDOW_DURATION = os.getenv("WINDOW_DURATION", "1 minute")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "10 seconds")
ANOMALY_THRESHOLD = int(os.getenv("ANOMALY_THRESHOLD", "5000"))
TOP_PAGE_LIMIT = int(os.getenv("TOP_PAGE_LIMIT", "50"))
STOP_AFTER_SECONDS = int(os.getenv("STOP_AFTER_SECONDS", "0"))


ENRICHED_COLUMNS = [
    "event_id",
    "event_time",
    "ingest_time",
    "wiki",
    "server_name",
    "project_label",
    "project_family",
    "language_code",
    "geo_label",
    "latitude",
    "longitude",
    "change_type",
    "title",
    "user_name",
    "bot",
    "minor",
    "namespace",
    "new_length",
    "old_length",
    "length_delta",
    "abs_length_delta",
    "is_anomaly",
    "comment",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "batch_id",
    "updated_at",
]

METRIC_COLUMNS = [
    "window_start",
    "window_end",
    "wiki",
    "project_label",
    "language_code",
    "project_family",
    "geo_label",
    "latitude",
    "longitude",
    "total_events",
    "edit_events",
    "new_pages",
    "log_events",
    "bot_events",
    "human_events",
    "minor_events",
    "avg_length_delta",
    "max_abs_length_delta",
    "anomaly_events",
    "batch_id",
    "updated_at",
]

TOP_PAGE_COLUMNS = [
    "window_start",
    "window_end",
    "wiki",
    "project_label",
    "title",
    "change_count",
    "bot_count",
    "human_count",
    "max_abs_length_delta",
    "batch_id",
    "updated_at",
]


def event_schema() -> StructType:
    return StructType(
        [
            StructField("$schema", StringType(), True),
            StructField("id", LongType(), True),
            StructField("type", StringType(), True),
            StructField("title", StringType(), True),
            StructField("user", StringType(), True),
            StructField("bot", BooleanType(), True),
            StructField("minor", BooleanType(), True),
            StructField("namespace", IntegerType(), True),
            StructField("comment", StringType(), True),
            StructField("server_name", StringType(), True),
            StructField("server_url", StringType(), True),
            StructField("wiki", StringType(), True),
            StructField("timestamp", LongType(), True),
            StructField(
                "length",
                StructType(
                    [
                        StructField("old", LongType(), True),
                        StructField("new", LongType(), True),
                    ]
                ),
                True,
            ),
            StructField(
                "meta",
                StructType(
                    [
                        StructField("id", StringType(), True),
                        StructField("dt", StringType(), True),
                        StructField("domain", StringType(), True),
                        StructField("stream", StringType(), True),
                        StructField("uri", StringType(), True),
                    ]
                ),
                True,
            ),
        ]
    )


def spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("WikimediaRecentChangeStructuredStreaming")
        .config("spark.sql.warehouse.dir", SPARK_WAREHOUSE_DIR)
        .config("hive.metastore.uris", HIVE_METASTORE_URI)
        .config("spark.sql.shuffle.partitions", "4")
        .enableHiveSupport()
        .getOrCreate()
    )


def ensure_hive_schema(spark: SparkSession) -> None:
    spark.sql("CREATE DATABASE IF NOT EXISTS {0}".format(HIVE_DATABASE))
    spark.sql("USE {0}".format(HIVE_DATABASE))
    spark.sql(
        """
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
        STORED AS PARQUET
        """
    )
    spark.sql(
        """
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
        STORED AS PARQUET
        """
    )
    spark.sql(
        """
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
        STORED AS PARQUET
        """
    )


def load_metadata(spark: SparkSession) -> DataFrame:
    metadata = (
        spark.read.option("header", "true")
        .option("mode", "DROPMALFORMED")
        .csv(HDFS_METADATA_PATH)
        .select(
            trim(col("wiki")).alias("wiki"),
            trim(col("server_name")).alias("metadata_server_name"),
            trim(col("language_code")).alias("metadata_language_code"),
            trim(col("project_family")).alias("metadata_project_family"),
            trim(col("project_label")).alias("metadata_project_label"),
            trim(col("geo_label")).alias("metadata_geo_label"),
            trim(col("latitude")).cast(DoubleType()).alias("metadata_latitude"),
            trim(col("longitude")).cast(DoubleType()).alias("metadata_longitude"),
        )
    )
    # Force an early read so setup mistakes fail before the streaming query starts.
    metadata_count = metadata.count()
    print("Loaded {0} static wiki metadata rows from {1}".format(metadata_count, HDFS_METADATA_PATH))
    return metadata


def kafka_source(spark: SparkSession) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", RAW_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )


def parsed_events(kafka_df: DataFrame) -> DataFrame:
    parsed = (
        kafka_df.select(
            col("topic").alias("kafka_topic"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
            col("timestamp").alias("kafka_timestamp"),
            col("value").cast("string").alias("raw_json"),
        )
        .withColumn("event", from_json(col("raw_json"), event_schema()))
        .filter(col("event").isNotNull())
        .filter((col("event.meta.domain").isNull()) | (col("event.meta.domain") != lit("canary")))
        .filter(col("event.meta.stream").isNotNull())
    )

    old_length = coalesce(col("event.length.old").cast("long"), lit(0).cast("long"))
    new_length = coalesce(col("event.length.new").cast("long"), lit(0).cast("long"))
    length_delta = new_length - old_length

    return parsed.select(
        coalesce(col("event.meta.id"), col("event.id").cast("string"), sha2(col("raw_json"), 256)).alias("event_id"),
        coalesce(
            to_timestamp(col("event.meta.dt")),
            from_unixtime(col("event.timestamp")).cast("timestamp"),
            col("kafka_timestamp"),
        ).alias("event_time"),
        current_timestamp().alias("ingest_time"),
        col("event.wiki").alias("wiki"),
        col("event.server_name").alias("server_name"),
        col("event.type").alias("change_type"),
        col("event.title").alias("title"),
        col("event.user").alias("user_name"),
        coalesce(col("event.bot"), lit(False)).alias("bot"),
        coalesce(col("event.minor"), lit(False)).alias("minor"),
        col("event.namespace").cast("int").alias("namespace"),
        new_length.alias("new_length"),
        old_length.alias("old_length"),
        length_delta.cast("long").alias("length_delta"),
        col("event.comment").alias("comment"),
        col("kafka_topic"),
        col("kafka_partition"),
        col("kafka_offset"),
    )


def enrich_with_metadata(base_events: DataFrame, metadata: DataFrame) -> DataFrame:
    base_events.createOrReplaceTempView("recent_changes_stream")
    metadata.createOrReplaceTempView("wiki_metadata_static")
    return base_events.sql_ctx.sparkSession.sql(
        """
        SELECT
          e.event_id,
          e.event_time,
          e.ingest_time,
          e.wiki,
          COALESCE(e.server_name, m.metadata_server_name) AS server_name,
          COALESCE(m.metadata_project_label, e.server_name, e.wiki, 'Unknown project') AS project_label,
          COALESCE(m.metadata_project_family, 'unknown') AS project_family,
          COALESCE(m.metadata_language_code, 'unknown') AS language_code,
          COALESCE(m.metadata_geo_label, 'Unknown region') AS geo_label,
          m.metadata_latitude AS latitude,
          m.metadata_longitude AS longitude,
          e.change_type,
          e.title,
          e.user_name,
          e.bot,
          e.minor,
          e.namespace,
          e.new_length,
          e.old_length,
          e.length_delta,
          CAST(ABS(e.length_delta) AS BIGINT) AS abs_length_delta,
          CASE WHEN ABS(e.length_delta) >= {0} THEN true ELSE false END AS is_anomaly,
          e.comment,
          e.kafka_topic,
          e.kafka_partition,
          e.kafka_offset
        FROM recent_changes_stream e
        LEFT JOIN wiki_metadata_static m
          ON e.wiki = m.wiki
        """.format(
            ANOMALY_THRESHOLD
        )
    )


def add_batch_columns(df: DataFrame, batch_id: int) -> DataFrame:
    return df.withColumn("batch_id", lit(batch_id).cast("long")).withColumn("updated_at", current_timestamp())


def sum_when(condition: Column) -> Column:
    return spark_sum(when(condition, lit(1)).otherwise(lit(0))).cast("long")


def select_columns(df: DataFrame, columns: List[str]) -> DataFrame:
    return df.select([col(column) for column in columns])


def write_microbatch(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.rdd.isEmpty():
        print("Batch {0}: no records".format(batch_id))
        return

    batch_df.persist()
    try:
        enriched_to_write = add_batch_columns(batch_df, batch_id)
        select_columns(enriched_to_write, ENRICHED_COLUMNS).write.mode("append").insertInto(
            "{0}.recentchange_enriched".format(HIVE_DATABASE)
        )

        metrics = (
            batch_df.groupBy(
                window(col("event_time"), WINDOW_DURATION).alias("event_window"),
                col("wiki"),
                col("project_label"),
                col("language_code"),
                col("project_family"),
                col("geo_label"),
                col("latitude"),
                col("longitude"),
            )
            .agg(
                count(lit(1)).cast("long").alias("total_events"),
                sum_when(col("change_type") == lit("edit")).alias("edit_events"),
                sum_when(col("change_type") == lit("new")).alias("new_pages"),
                sum_when(col("change_type") == lit("log")).alias("log_events"),
                sum_when(col("bot")).alias("bot_events"),
                sum_when(~col("bot")).alias("human_events"),
                sum_when(col("minor")).alias("minor_events"),
                avg(col("length_delta").cast("double")).alias("avg_length_delta"),
                spark_max(col("abs_length_delta")).cast("long").alias("max_abs_length_delta"),
                sum_when(col("is_anomaly")).alias("anomaly_events"),
            )
            .select(
                col("event_window.start").alias("window_start"),
                col("event_window.end").alias("window_end"),
                col("wiki"),
                col("project_label"),
                col("language_code"),
                col("project_family"),
                col("geo_label"),
                col("latitude"),
                col("longitude"),
                col("total_events"),
                col("edit_events"),
                col("new_pages"),
                col("log_events"),
                col("bot_events"),
                col("human_events"),
                col("minor_events"),
                col("avg_length_delta"),
                col("max_abs_length_delta"),
                col("anomaly_events"),
            )
        )
        select_columns(add_batch_columns(metrics, batch_id), METRIC_COLUMNS).write.mode("append").insertInto(
            "{0}.wiki_window_metrics".format(HIVE_DATABASE)
        )

        top_pages = (
            batch_df.filter(col("title").isNotNull())
            .groupBy(
                window(col("event_time"), WINDOW_DURATION).alias("event_window"),
                col("wiki"),
                col("project_label"),
                col("title"),
            )
            .agg(
                count(lit(1)).cast("long").alias("change_count"),
                sum_when(col("bot")).alias("bot_count"),
                sum_when(~col("bot")).alias("human_count"),
                spark_max(col("abs_length_delta")).cast("long").alias("max_abs_length_delta"),
            )
            .select(
                col("event_window.start").alias("window_start"),
                col("event_window.end").alias("window_end"),
                col("wiki"),
                col("project_label"),
                col("title"),
                col("change_count"),
                col("bot_count"),
                col("human_count"),
                col("max_abs_length_delta"),
            )
            .orderBy(desc("change_count"))
            .limit(TOP_PAGE_LIMIT)
        )
        select_columns(add_batch_columns(top_pages, batch_id), TOP_PAGE_COLUMNS).write.mode("append").insertInto(
            "{0}.top_pages_window".format(HIVE_DATABASE)
        )

        print("Batch {0}: wrote events, window metrics, and top pages to Hive".format(batch_id))
    finally:
        batch_df.unpersist()


def main() -> None:
    spark = spark_session()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    ensure_hive_schema(spark)

    metadata = load_metadata(spark)
    events = parsed_events(kafka_source(spark))
    enriched = enrich_with_metadata(events, metadata)

    query = (
        enriched.writeStream.foreachBatch(write_microbatch)
        .option("checkpointLocation", "{0}/main".format(SPARK_CHECKPOINT_DIR.rstrip("/")))
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )
    print(
        "Streaming query started: topic={0}, checkpoint={1}, trigger={2}".format(
            RAW_TOPIC, SPARK_CHECKPOINT_DIR, TRIGGER_INTERVAL
        )
    )
    if STOP_AFTER_SECONDS > 0:
        deadline = time.time() + STOP_AFTER_SECONDS
        while time.time() < deadline and query.isActive:
            time.sleep(min(5, max(1, int(deadline - time.time()))))
        if query.isActive:
            print("Stopping streaming query after {0} seconds".format(STOP_AFTER_SECONDS))
            query.stop()
    else:
        query.awaitTermination()

    if query.exception() is not None:
        raise query.exception()


if __name__ == "__main__":
    main()
