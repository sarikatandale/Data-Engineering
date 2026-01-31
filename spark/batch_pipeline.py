from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

spark = SparkSession.builder.appName("ABExperimentBatch").getOrCreate()

schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("experiment_id", StringType(), True),
    StructField("variant", StringType(), True),
    StructField("event_time", TimestampType(), True)
])

# Read raw events (for demo, could be Kafka topic or storage)
raw_df = spark.read.format("json").load("/path/to/raw_events")  

# Compute batch metrics (similar to streaming)
exposures = raw_df.filter(col("event_type") == "exposure")
conversions = raw_df.filter(col("event_type") == "conversion")

exposure_counts = exposures.groupBy("experiment_id", "variant").count().withColumnRenamed("count", "exposures")
conversion_counts = conversions.groupBy("experiment_id", "variant").count().withColumnRenamed("count", "conversions")

metrics = exposure_counts.join(conversion_counts, ["experiment_id", "variant"], "left")\
    .withColumn("conversion_rate", col("conversions") / col("exposures"))

# Save final authoritative metrics
metrics.write.mode("overwrite").parquet("/path/to/final_metrics")
