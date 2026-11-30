from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("OfficialFraudStage1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

BASE = "file:///home/pes1ug24cs232/fraud-monitoring/project-datasets/fraud_monitoring_system"

print("===== LOADING OFFICIAL DATASET =====", flush=True)

raw = (
    spark.read
    .option("header", "true")
    .csv(BASE + "/input/transactions.csv")
)

input_count = raw.count()

# Deterministically retain one record per transaction ID.
dedup_window = (
    Window.partitionBy("transaction_id")
    .orderBy("event_timestamp", "event_id")
)

transactions = (
    raw.withColumn(
        "row_number",
        F.row_number().over(dedup_window)
    )
    .filter(F.col("row_number") == 1)
    .drop("row_number")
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
)

transactions.cache()

unique_count = transactions.count()

print("===== DEDUPLICATION =====", flush=True)
print("Input Transactions:", input_count)
print("Unique Transactions:", unique_count)
print("Duplicates Removed:", input_count - unique_count)

print("===== EVENT-TIME VALIDATION =====", flush=True)

invalid_timestamps = transactions.filter(
    F.col("event_time").isNull()
).count()

print("Invalid Timestamps:", invalid_timestamps)

# Official R1: INR payment >= 50,000.
transactions = transactions.withColumn(
    "r1_triggered",
    (
        (F.col("currency") == "INR") &
        
        (F.col("amount") >= 50000)
    )
)

print("===== R1 HIGH-AMOUNT DETECTION =====", flush=True)

r1_count = transactions.filter(
    F.col("r1_triggered")
).count()

print("R1 Triggered:", r1_count)

# Verify R1 against the official ground truth.
truth = (
    spark.read
    .option("header", "true")
    .csv(
        BASE +
        "/ground_truth/ground_truth_transaction_decisions.csv"
    )
)

expected_r1 = truth.filter(
    F.lower(F.col("r1_triggered")) == "true"
).count()

print("Expected R1:", expected_r1)

print(
    "R1 Count Validation:",
    "PASS" if r1_count == expected_r1 else "FAIL",
    flush=True
)

print("===== FINAL STAGE 1 VALIDATION =====", flush=True)

checks = {
    "Input count": input_count == 2000,
    "Unique count": unique_count == 1990,
    "Duplicate count": input_count - unique_count == 10,
    "Timestamps": invalid_timestamps == 0,
    "R1 count": r1_count == expected_r1 == 194
}

for name, passed in checks.items():
    print(name, "PASS" if passed else "FAIL")

print(
    "STAGE 1 RESULT:",
    "PASS" if all(checks.values()) else "FAIL",
    flush=True
)

transactions.unpersist()
spark.stop()
