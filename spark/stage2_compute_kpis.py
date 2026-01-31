from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, when

spark = SparkSession.builder \
    .appName("ABExperimentStage2KPIs") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ----------------------------------
# Read Stage 1 Metrics
# ----------------------------------
metrics = spark.read.parquet("/tmp/ab_stage1_metrics")

# ----------------------------------
# Pivot & Compute KPIs
# ----------------------------------
kpis = metrics.groupBy(
    "window",
    "experiment_id",
    "variant"
).agg(
    sum(when(col("event_type") == "exposure", col("count"))).alias("exposures"),
    sum(when(col("event_type") == "conversion", col("count"))).alias("conversions")
).withColumn(
    "conversion_rate",
    col("conversions") / col("exposures")
)

kpis.show(truncate=False)
