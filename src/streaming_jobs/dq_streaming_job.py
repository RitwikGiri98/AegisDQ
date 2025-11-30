# src/streaming_jobs/dq_streaming_job.py
import json
from typing import List, Dict, Any

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, udf, explode, current_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, BooleanType
)

from .rule_engine import run_all_rules

TOPIC_NAME = "raw_events"
BOOTSTRAP_SERVERS = "localhost:9092"

# ---- Schema for parsed events ----
event_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("country", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("timestamp", StringType(), True),  # ISO string
])

# ---- UDF to apply rules ----
def rules_udf_impl(event_json: str) -> List[Dict[str, Any]]:
    try:
        event = json.loads(event_json)
    except Exception:
        return [{
            "event_id": None,
            "dataset_name": "transactions",
            "rule_id": "R000",
            "rule_name": "json_parse_error",
            "rule_type": "parse_check",
            "passed": False,
            "severity": "ERROR",
            "message": "failed to parse JSON payload",
        }]
    return run_all_rules(event)

from pyspark.sql.types import ArrayType, StructType as SparkStructType

rule_result_schema = SparkStructType([
    StructField("event_id", StringType(), True),
    StructField("dataset_name", StringType(), True),
    StructField("rule_id", StringType(), True),
    StructField("rule_name", StringType(), True),
    StructField("rule_type", StringType(), True),
    StructField("passed", BooleanType(), True),
    StructField("severity", StringType(), True),
    StructField("message", StringType(), True),
])

rules_udf = udf(rules_udf_impl, ArrayType(rule_result_schema))


def main():
    spark = (
        SparkSession.builder
        .appName("AegisDQStreamingJobV1")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    # Suppress KafkaDataConsumer warnings (common in local development)
    spark.sparkContext._jvm.org.apache.log4j.LogManager.getLogger(
        "org.apache.spark.sql.kafka010.KafkaDataConsumer"
    ).setLevel(spark.sparkContext._jvm.org.apache.log4j.Level.ERROR)

    # 1) Read from Kafka
    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC_NAME)
        .option("startingOffsets", "latest")
        .load()
    )

    value_df = raw_df.selectExpr("CAST(value AS STRING) as value_str")

    # 2) Parse JSON into structured columns (clean events)
    parsed_df = value_df.withColumn(
        "json_data",
        from_json(col("value_str"), event_schema)
    ).select("json_data.*")

    clean_events_df = parsed_df.withColumn("ingest_ts", current_timestamp())

    # 3) Apply rules to original JSON (keep everything)
    rules_df = value_df.withColumn("rule_results", rules_udf(col("value_str"))) \
                       .withColumn("ingest_ts", current_timestamp()) \
                       .select(explode(col("rule_results")).alias("rule"), col("ingest_ts")) \
                       .select(
                           col("rule.event_id"),
                           col("rule.dataset_name"),
                           col("rule.rule_id"),
                           col("rule.rule_name"),
                           col("rule.rule_type"),
                           col("rule.passed"),
                           col("rule.severity"),
                           col("rule.message"),
                           col("ingest_ts")
                       )

    # 4) Write clean events
    clean_query = (
        clean_events_df.writeStream
        .format("parquet")
        .option("path", "data/clean_events")
        .option("checkpointLocation", "data/checkpoints/clean_events")
        .outputMode("append")
        .start()
    )

    # 5) Write DQ rule results
    rules_query = (
        rules_df.writeStream
        .format("parquet")
        .option("path", "data/dq_rule_results")
        .option("checkpointLocation", "data/checkpoints/dq_rule_results")
        .outputMode("append")
        .start()
    )

    print("Streaming queries started… Press Ctrl+C to stop.")
    print(f"Waiting for events from Kafka topic '{TOPIC_NAME}'...")
    print("Start the producer in another terminal to see activity.")
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("Stopping streaming queries...")
        clean_query.stop()
        rules_query.stop()

if __name__ == "__main__":
    main()
