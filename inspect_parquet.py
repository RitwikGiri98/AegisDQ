from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("InspectParquet")
    .getOrCreate()
)

print("=== clean_events ===")
df_clean = spark.read.parquet("data/clean_events")
df_clean.show(10, truncate=False)

print("=== dq_rule_results ===")
df_rules = spark.read.parquet("data/dq_rule_results")
df_rules.show(10, truncate=False)
