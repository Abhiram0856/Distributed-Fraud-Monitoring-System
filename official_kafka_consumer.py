import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

BROKER = "192.168.193.6:9092"
TOPIC = "fraud-payments-official"
HDFS = "hdfs://192.168.193.214:9000"

OUTPUT = HDFS + "/fraud-monitoring/official/transactions"
CHECKPOINT = HDFS + "/fraud-monitoring/checkpoints/official-ingestion-v1"

FIELDS = [
    "event_id",
    "transaction_id",
    "user_id",
    "customer_id",
    "source_account",
    "destination_account",
    "merchant_id",
    "device_id",
    "event_timestamp",
    "amount",
    "currency",
    "transaction_type",
    "location",
    "channel",
    "account_age_days"
]

schema = StructType([
    StructField(name, StringType(), True)
    for name in FIELDS
])

parser = argparse.ArgumentParser()
parser.add_argument("--start", action="store_true")
args = parser.parse_args()

spark = (
    SparkSession.builder
    .appName("OfficialFraudKafkaIngestion")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "3")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("===== CHECKING KAFKA CONNECTION =====", flush=True)

# Batch snapshot verifies Kafka connectivity.
snapshot = (
    spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", BROKER)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

existing_messages = snapshot.count()

print("Kafka Broker:", BROKER)
print("Kafka Topic:", TOPIC)
print("Existing Messages:", existing_messages)

print("===== PREPARING STREAMING PIPELINE =====", flush=True)

kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BROKER)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 200)
    .load()
)

parsed = (
    kafka_stream
    .select(
        F.from_json(
            F.col("value").cast("string"),
            schema
        ).alias("transaction")
    )
    .select("transaction.*")
    .withColumn(
        "amount",
        F.col("amount").cast("decimal(18,2)")
    )
    .withColumn(
        "event_time",
        F.to_timestamp(
            "event_timestamp",
            "yyyy-MM-dd'T'HH:mm:ssX"
        )
    )
    .withColumn(
        "account_age_days",
        F.col("account_age_days").cast("int")
    )
)

deduplicated = (
    parsed
    .withWatermark("event_time", "1 minute")
    .dropDuplicates(["transaction_id"])
)

print("Structured Streaming:", deduplicated.isStreaming)
print("Watermark: 1 minute")
print("Deduplication: transaction_id")
print("HDFS Output:", OUTPUT)
print("Checkpoint:", CHECKPOINT)

if not args.start:
    print("\n===== CONSUMER CHECK COMPLETED =====")
    print("No streaming query started.")
    print("No transactions written to HDFS.")
    spark.stop()

else:
    print("\n===== STARTING STREAMING INGESTION =====", flush=True)

    query = (
        deduplicated.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", OUTPUT)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("STREAMING CONSUMER STARTED", flush=True)
    query.awaitTermination()
