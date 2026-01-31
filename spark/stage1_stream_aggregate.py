from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window
from pyspark.sql.types import (
    StructType, StructField,
    StringType, TimestampType
)

# ----------------------------------
# Spark Session
# ----------------------------------
spark = SparkSession.builder \
    .appName("ABExperimentStage1Aggregation") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ----------------------------------
# Event Schema
# ----------------------------------
event_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),   # exposure | conversion
    StructField("user_id", StringType(), True),
    StructField("experiment_id", StringType(), True),
    StructField("variant", StringType(), True),
    StructField("event_time", TimestampType(), True)
])

# ----------------------------------
# Read Kafka Stream
# ----------------------------------
raw_events = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "experiment_events") \
    .option("startingOffsets", "earliest") \
    .load()

parsed_events = raw_events \
    .selectExpr("CAST(value AS STRING) AS json") \
    .select(from_json(col("json"), event_schema).alias("event")) \
    .select("event.*")

# ----------------------------------
# Windowed Aggregation
# ----------------------------------
aggregated_metrics = parsed_events \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(col("event_time"), "5 minutes"),
        col("experiment_id"),
        col("variant"),
        col("event_type")
    ) \
    .count()

# ----------------------------------
# Write Aggregates (Append Mode)
# ----------------------------------
query = aggregated_metrics.writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", "/tmp/ab_stage1_metrics") \
    .option("checkpointLocation", "/tmp/ab_stage1_checkpoint") \
    .start()

query.awaitTermination()
