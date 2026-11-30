import csv
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

spark = (
    SparkSession.builder
    .appName("OfficialKafkaStreamingReplayV2")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

BASE = "hdfs://192.168.193.214:9000/fraud-monitoring"

OUTPUT = BASE + "/official/transactions_stream_replay_v2"
CHECKPOINT = BASE + "/checkpoints/official-replay-v2"

csv_path = (
    Path.home()
    / "fraud-monitoring/project-datasets"
    / "fraud_monitoring_system/input/transactions.csv"
)

with csv_path.open(newline="") as f:
    fields = next(csv.reader(f))

schema = StructType([
    StructField(name, StringType(), True)
    for name in fields
])

print("===== REPLAYING EXISTING KAFKA TRANSACTIONS =====", flush=True)

kafka = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "192.168.193.6:9092")
    .option("subscribe", "fraud-payments-official")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 200)
    .load()
)

transactions = (
    kafka
    .select(F.from_json(
        F.col("value").cast("string"), schema
    ).alias("tx"))
    .select("tx.*")
    .withColumn("amount", F.col("amount").cast("decimal(18,2)"))
    .withColumn(
        "event_time",
        F.to_timestamp(
            "event_timestamp",
            "yyyy-MM-dd'T'HH:mm:ssX"
        )
    )
)

if "account_age_days" in transactions.columns:
    transactions = transactions.withColumn(
        "account_age_days",
        F.col("account_age_days").cast("int")
    )

# Backfill watermark covers the full historical dataset.
# The original one-minute stream remains unchanged.
deduplicated = (
    transactions
    .withWatermark("event_time", "9 hours")
    .dropDuplicates(["transaction_id"])
)

query = (
    deduplicated.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", OUTPUT)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .start()
)

query.awaitTermination()

print("===== VERIFYING KAFKA REPLAY =====", flush=True)

stored = spark.read.parquet(OUTPUT)

total = stored.count()
unique = stored.select("transaction_id").distinct().count()

print("STORED TRANSACTIONS:", total, flush=True)
print("UNIQUE TRANSACTIONS:", unique, flush=True)
print("EXPECTED UNIQUE:", 1990, flush=True)

if total == unique == 1990:
    print("KAFKA STREAMING REPLAY: PASS", flush=True)
else:
    print("KAFKA STREAMING REPLAY: FAIL", flush=True)
    raise RuntimeError("Transaction count mismatch")

spark.stop()
