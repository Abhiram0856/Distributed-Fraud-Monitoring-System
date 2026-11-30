from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, from_json, to_timestamp, when,
    lag, greatest, concat_ws, lit
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, IntegerType
)

spark = SparkSession.builder \
    .appName("DistributedFraudDetection") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("account_id", StringType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("merchant_id", StringType()),
    StructField("country", StringType()),
    StructField("home_country", StringType()),
    StructField("device_id", StringType()),
    StructField("registered_device_id", StringType()),
    StructField("transaction_hour", IntegerType()),
    StructField("event_time", StringType()),
    StructField("is_fraud", IntegerType()),
    StructField("fraud_type", StringType())
])


print("===== CREATING ICEBERG TABLE =====", flush=True)

spark.sql("""
CREATE TABLE IF NOT EXISTS fraud.fraud_db.fraud_results (
    transaction_id STRING,
    account_id STRING,
    amount DOUBLE,
    is_fraud INT,
    predicted_fraud INT,
    fraud_type STRING,
    fraud_reasons STRING
)
USING iceberg
""")

print("===== ICEBERG TABLE READY =====", flush=True)

print("===== FRAUD ENGINE STARTED =====", flush=True)

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "192.168.193.6:9092") \
    .option("subscribe", "fraud-transactions") \
    .option("startingOffsets", "latest") \
    .load()

transactions = kafka_df.select(
    from_json(col("value").cast("string"), schema).alias("tx")
).select("tx.*")


def process_batch(batch_df, batch_id):

    print(f"===== PROCESSING BATCH {batch_id} =====", flush=True)

    if batch_df.isEmpty():
        print("Empty batch", flush=True)
        return

    df = batch_df.withColumn(
        "event_timestamp", to_timestamp("event_time")
    )

    # Rule 1: High amount
    df = df.withColumn(
        "rule_high_amount",
        when(col("amount") >= 100000, 1).otherwise(0)
    )

    # Rule 2: Foreign country
    df = df.withColumn(
        "rule_foreign",
        when(col("country") != col("home_country"), 1).otherwise(0)
    )

    # Rule 3: Unknown device
    df = df.withColumn(
        "rule_new_device",
        when(col("device_id") != col("registered_device_id"), 1)
        .otherwise(0)
    )

    # Rule 4: Unusual transaction hour
    df = df.withColumn(
        "rule_unusual_hour",
        when(
            (col("transaction_hour") >= 0) &
            (col("transaction_hour") < 5),
            1
        ).otherwise(0)
    )

    # Rule 5: Three transactions within 60 seconds
    account_window = Window.partitionBy("account_id") \
        .orderBy("event_timestamp", "transaction_id")

    df = df.withColumn(
        "two_transactions_ago",
        lag("event_timestamp", 2).over(account_window)
    )

    time_difference = (
        col("event_timestamp").cast("long") -
        col("two_transactions_ago").cast("long")
    )

    df = df.withColumn(
        "rule_velocity",
        when(
            (time_difference >= 0) &
            (time_difference <= 60),
            1
        ).otherwise(0)
    )

    # Combine the five rules
    df = df.withColumn(
        "predicted_fraud",
        greatest(
            col("rule_high_amount"),
            col("rule_foreign"),
            col("rule_new_device"),
            col("rule_unusual_hour"),
            col("rule_velocity")
        )
    )

    df = df.withColumn(
        "fraud_reasons",
        concat_ws(
            ", ",
            when(col("rule_high_amount") == 1, lit("HIGH_AMOUNT")),
            when(col("rule_foreign") == 1, lit("FOREIGN_COUNTRY")),
            when(col("rule_new_device") == 1, lit("NEW_DEVICE")),
            when(col("rule_unusual_hour") == 1, lit("UNUSUAL_HOUR")),
            when(col("rule_velocity") == 1, lit("HIGH_VELOCITY"))
        )
    )

    result = df.select(
        "transaction_id",
        "account_id",
        "amount",
        "is_fraud",
        "predicted_fraud",
        "fraud_type",
        "fraud_reasons"
    )

    result.cache()

    print("===== FRAUD DETECTION RESULTS =====", flush=True)
    result.show(30, truncate=False)

    total = result.count()

    tp = result.filter(
        (col("predicted_fraud") == 1) &
        (col("is_fraud") == 1)
    ).count()

    fp = result.filter(
        (col("predicted_fraud") == 1) &
        (col("is_fraud") == 0)
    ).count()

    fn = result.filter(
        (col("predicted_fraud") == 0) &
        (col("is_fraud") == 1)
    ).count()

    precision = tp / (tp + fp) if tp + fp else 0
    recall = tp / (tp + fn) if tp + fn else 0

    f1 = (
        2 * precision * recall / (precision + recall)
        if precision + recall else 0
    )

    print("===== FRAUD DETECTION METRICS =====", flush=True)
    print("Total Transactions:", total, flush=True)
    print("Fraud Alerts:", tp + fp, flush=True)
    print("True Positives:", tp, flush=True)
    print("False Positives:", fp, flush=True)
    print("False Negatives:", fn, flush=True)
    print("Precision:", round(precision, 4), flush=True)
    print("Recall:", round(recall, 4), flush=True)
    print("F1 Score:", round(f1, 4), flush=True)


    print("===== WRITING RESULTS TO ICEBERG =====", flush=True)

    result.writeTo("fraud.fraud_db.fraud_results").append()

    print("===== ICEBERG WRITE SUCCESSFUL =====", flush=True)

    result.unpersist()



query = transactions.writeStream \
    .foreachBatch(process_batch) \
    .option(
        "checkpointLocation",
        "hdfs://192.168.193.214:9000/fraud-monitoring/checkpoints/fraud-rules-v3-continuous"
    ) \
    .trigger(processingTime="10 seconds") \
    .start()

query.awaitTermination()

print("===== FRAUD DETECTION COMPLETED =====", flush=True)

spark.stop()
