import json
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType
)

BROKER = "192.168.193.49:9092"
TOPIC = "fraud-exp4-beyond-watermark"
CHECKPOINT = (
    "hdfs://192.168.193.214:9000"
    "/fraud-monitoring/checkpoints/fraud-exp4-watermark"
)
TABLE = "fraud.fraud_db.fraud_exp4_window_counts"

spark = (
    SparkSession.builder
    .appName("FraudExperiment4NativeWatermark")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

spark.sql("""
CREATE TABLE IF NOT EXISTS fraud.fraud_db.fraud_exp4_window_counts (
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    source_account STRING,
    transaction_count BIGINT
) USING iceberg
""")

schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("event_timestamp", StringType()),
    StructField("source_account", StringType())
])

source = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BROKER)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

events = (
    source
    .select(
        F.from_json(
            F.col("value").cast("string"), schema
        ).alias("tx")
    )
    .select("tx.*")
    .withColumn(
        "event_time",
        F.to_timestamp(
            "event_timestamp",
            "yyyy-MM-dd'T'HH:mm:ssX"
        )
    )
    .filter(F.col("event_time").isNotNull())
)

windowed = (
    events
    .withWatermark("event_time", "1 minute")
    .groupBy(
        F.window("event_time", "2 minutes", "30 seconds"),
        F.col("source_account")
    )
    .count()
)

results = windowed.select(
    F.col("window.start").alias("window_start"),
    F.col("window.end").alias("window_end"),
    F.col("source_account"),
    F.col("count").alias("transaction_count")
)

def save_batch(batch, batch_id):
    count = batch.count()
    print(
        f"EXP4 WATERMARK BATCH {batch_id}: "
        f"{count} finalized window rows",
        flush=True
    )

    if count:
        batch.writeTo(TABLE).append()

query = (
    results.writeStream
    .outputMode("append")
    .foreachBatch(save_batch)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(processingTime="30 seconds")
    .start()
)

print("EXPERIMENT 4 NATIVE WATERMARK STREAM READY", flush=True)
print("Watermark: 1 minute", flush=True)
print("Window: 2 minutes", flush=True)
print("Slide: 30 seconds", flush=True)

query.awaitTermination()
