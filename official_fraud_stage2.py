from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("OfficialFraudStage2")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

BASE = (
    "file:///home/pes1ug24cs232/fraud-monitoring/"
    "project-datasets/fraud_monitoring_system"
)

print("===== LOADING OFFICIAL TRANSACTIONS =====", flush=True)

raw = spark.read.option("header", True).csv(
    BASE + "/input/transactions.csv"
)

dedup_window = (
    Window.partitionBy("transaction_id")
    .orderBy("event_timestamp", "event_id")
)

tx = (
    raw.withColumn("rn", F.row_number().over(dedup_window))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .withColumn("amount", F.col("amount").cast("decimal(18,2)"))
    .withColumn(
        "event_time",
        F.to_timestamp(
            "event_timestamp",
            "yyyy-MM-dd'T'HH:mm:ssX"
        )
    )
)

tx.cache()

print("Unique transactions:", tx.count(), flush=True)

# Each transaction is assigned to overlapping 2-minute windows.
expanded = tx.withColumn(
    "time_window",
    F.window("event_time", "2 minutes", "30 seconds")
)

# R2 and R3: account-level window aggregation.
account_windows = expanded.groupBy(
    "source_account", "time_window"
).agg(
    F.count("*").alias("transaction_count"),

    F.sum(
        F.when(F.col("currency") == "INR", 1).otherwise(0)
    ).alias("inr_count"),

    F.sum(
        F.when(
            F.col("currency") == "INR",
            F.col("amount")
        ).otherwise(F.lit(0))
    ).alias("total_inr"),

    F.collect_set("transaction_id").alias("transaction_ids"),

    F.collect_set(
        F.when(
            F.col("currency") == "INR",
            F.col("transaction_id")
        )
    ).alias("inr_transaction_ids")
)

# R2: At least five transactions in the window.
r2_windows = account_windows.filter(
    F.col("transaction_count") >= 5
)

# R3: At least two INR transactions and sum > 600000.
r3_windows = account_windows.filter(
    (F.col("inr_count") >= 2) &
    (F.col("total_inr") > 600000)
)

# R4: At least three transactions to the same destination.
destination_windows = expanded.groupBy(
    "source_account",
    "destination_account",
    "time_window"
).agg(
    F.count("*").alias("transaction_count"),
    F.collect_set("transaction_id").alias("transaction_ids")
)


# R4: Identify qualifying destination patterns.
r4_candidates = destination_windows.filter(
    F.col("transaction_count") >= 3
)

# Ground truth emits one R4 alert per account/window.
# Keep the destination with the highest transaction count.
r4_ranking = Window.partitionBy(
    "source_account", "time_window"
).orderBy(
    F.desc("transaction_count"),
    F.asc("destination_account")
)

r4_windows = (
    r4_candidates
    .withColumn(
        "destination_rank",
        F.row_number().over(r4_ranking)
    )
    .filter(F.col("destination_rank") == 1)
    .drop("destination_rank")
)

print("\n===== WINDOW ALERT COUNTS =====", flush=True)

for name, df, expected in [
    ("R2", r2_windows, 90),
    ("R3", r3_windows, 14),
    ("R4", r4_windows, 25)
]:
    actual = df.count()
    print(
        name,
        "Actual:", actual,
        "Expected:", expected,
        "PASS" if actual == expected else "MISMATCH",
        flush=True
    )

# Identify transactions belonging to triggered windows.
def flagged_ids(windows, ids_column, rule_name):
    return (
        windows
        .select(F.explode(ids_column).alias("transaction_id"))
        .distinct()
        .withColumn(rule_name + "_actual", F.lit(True))
    )

r2_ids = flagged_ids(
    r2_windows, "transaction_ids", "r2"
)

r3_ids = flagged_ids(
    r3_windows, "inr_transaction_ids", "r3"
)

# Flag every transaction of an account in a qualifying
# R4 window, not just payments to the selected destination.
r4_active_windows = r4_windows.select(
    "source_account",
    "time_window"
).distinct()

r4_ids = (
    expanded
    .join(
        r4_active_windows,
        ["source_account", "time_window"],
        "inner"
    )
    .select("transaction_id")
    .distinct()
    .withColumn("r4_actual", F.lit(True))
)

results = (
    tx.select("transaction_id")
    .join(r2_ids, "transaction_id", "left")
    .join(r3_ids, "transaction_id", "left")
    .join(r4_ids, "transaction_id", "left")
)

for rule in ["r2", "r3", "r4"]:
    results = results.withColumn(
        rule + "_actual",
        F.coalesce(F.col(rule + "_actual"), F.lit(False))
    )

# Ground-truth comparison.
truth = spark.read.option("header", True).csv(
    BASE + "/ground_truth/ground_truth_transaction_decisions.csv"
)

comparison = results.join(
    truth.select(
        "transaction_id",
        "r2_triggered",
        "r3_triggered",
        "r4_triggered"
    ),
    "transaction_id"
)

print("\n===== TRANSACTION-LEVEL RULE VALIDATION =====", flush=True)

for rule, expected_count in [
    ("r2", 203),
    ("r3", 66),
    ("r4", 98)
]:
    actual = rule + "_actual"
    expected = rule + "_triggered"

    actual_count = comparison.filter(F.col(actual)).count()

    expected_flag = (
        F.lower(F.col(expected)) == "true"
    )

    mismatches = comparison.filter(
        F.col(actual) != expected_flag
    )

    mismatch_count = mismatches.count()

    print(
        rule.upper(),
        "Actual:", actual_count,
        "Expected:", expected_count,
        "Mismatched transaction IDs:", mismatch_count,
        flush=True
    )

    if mismatch_count:
        mismatches.select(
            "transaction_id", actual, expected
        ).show(5, truncate=False)

print("\n===== STAGE 2 VALIDATION COMPLETED =====", flush=True)

spark.stop()
