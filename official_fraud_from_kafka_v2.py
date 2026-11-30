from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("OfficialFraudStage3")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

BASE = (
    "file:///home/pes1ug24cs232/fraud-monitoring/"
    "project-datasets/fraud_monitoring_system"
)

print("===== LOADING OFFICIAL DATASET =====", flush=True)

raw = spark.read.parquet(
    "hdfs://192.168.193.214:9000/fraud-monitoring/official/transactions_stream_replay_v2"
)

dedup = Window.partitionBy("transaction_id").orderBy(
    "event_timestamp", "event_id"
)

tx = (
    raw.withColumn("rn", F.row_number().over(dedup))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .withColumn("amount", F.col("amount").cast("decimal(18,2)"))
    .withColumn(
        "event_time",
        F.to_timestamp("event_timestamp", "yyyy-MM-dd'T'HH:mm:ssX")
    )
    .withColumn(
        "r1_triggered",
        (F.col("currency") == "INR") & (F.col("amount") >= 50000)
    )
)

print("===== CALCULATING R2, R3 AND R4 =====", flush=True)

expanded = tx.withColumn(
    "time_window",
    F.window("event_time", "2 minutes", "30 seconds")
)

account_windows = expanded.groupBy(
    "source_account", "time_window"
).agg(
    F.count("*").alias("tx_count"),
    F.sum(
        F.when(F.col("currency") == "INR", 1).otherwise(0)
    ).alias("inr_count"),
    F.sum(
        F.when(F.col("currency") == "INR", F.col("amount"))
        .otherwise(F.lit(0))
    ).alias("total_inr"),
    F.collect_set("transaction_id").alias("transaction_ids"),
    F.collect_set(
        F.when(
            F.col("currency") == "INR",
            F.col("transaction_id")
        )
    ).alias("inr_transaction_ids")
)

r2_windows = account_windows.filter(
    F.col("tx_count") >= 5
)

r3_windows = account_windows.filter(
    (F.col("inr_count") >= 2) &
    (F.col("total_inr") > 600000)
)

destination_windows = expanded.groupBy(
    "source_account",
    "destination_account",
    "time_window"
).agg(
    F.count("*").alias("tx_count")
)

r4_candidates = destination_windows.filter(
    F.col("tx_count") >= 3
)

ranking = Window.partitionBy(
    "source_account", "time_window"
).orderBy(
    F.desc("tx_count"),
    F.asc("destination_account")
)

r4_windows = (
    r4_candidates
    .withColumn("rank", F.row_number().over(ranking))
    .filter(F.col("rank") == 1)
    .drop("rank")
)

def extract_ids(df, column_name, rule):
    return (
        df.select(F.explode(column_name).alias("transaction_id"))
        .distinct()
        .withColumn(rule, F.lit(True))
    )

r2_ids = extract_ids(r2_windows, "transaction_ids", "r2_triggered")
r3_ids = extract_ids(r3_windows, "inr_transaction_ids", "r3_triggered")

r4_ids = (
    expanded
    .join(
        r4_windows.select(
            "source_account", "time_window"
        ).distinct(),
        ["source_account", "time_window"],
        "inner"
    )
    .select("transaction_id")
    .distinct()
    .withColumn("r4_triggered", F.lit(True))
)

print("===== APPLYING OFFICIAL FRAUD RULES =====", flush=True)

results = (
    tx.select("transaction_id", "r1_triggered")
    .join(r2_ids, "transaction_id", "left")
    .join(r3_ids, "transaction_id", "left")
    .join(r4_ids, "transaction_id", "left")
    .fillna(False, subset=[
        "r2_triggered",
        "r3_triggered",
        "r4_triggered"
    ])
)

# R5: Count active rules.
results = results.withColumn(
    "r5_risk_score",
    F.col("r1_triggered").cast("int") +
    F.col("r2_triggered").cast("int") +
    F.col("r3_triggered").cast("int") +
    F.col("r4_triggered").cast("int")
)

results = (
    results
    .withColumn(
        "r5_block_triggered",
        F.col("r5_risk_score") >= 2
    )
    .withColumn(
        "decision",
        F.when(
            F.col("r5_risk_score") >= 2,
            "BLOCK"
        ).when(
            F.col("r5_risk_score") == 1,
            "REVIEW"
        ).otherwise("APPROVE")
    )
)

results.cache()

print("\n===== FINAL TRANSACTION DECISIONS =====", flush=True)

results.groupBy("decision").count().orderBy("decision").show()

print("===== R5 RISK SCORE DISTRIBUTION =====", flush=True)

results.groupBy("r5_risk_score").count() \
    .orderBy("r5_risk_score").show()

print("===== VALIDATING AGAINST GROUND TRUTH =====", flush=True)

truth = spark.read.option("header", True).csv(
    BASE + "/ground_truth/ground_truth_transaction_decisions.csv"
)

fields = [
    "r1_triggered",
    "r2_triggered",
    "r3_triggered",
    "r4_triggered",
    "r5_risk_score",
    "r5_block_triggered",
    "decision"
]

truth_columns = [F.col("transaction_id")]

for field in fields:
    if field == "decision":
        expression = F.col(field)
    elif field == "r5_risk_score":
        expression = F.col(field).cast("int")
    else:
        expression = F.lower(F.col(field)) == "true"

    truth_columns.append(
        expression.alias("expected_" + field)
    )

expected = truth.select(*truth_columns)

comparison = results.join(
    expected,
    "transaction_id",
    "full_outer"
)

for field in fields:
    actual = F.col(field)
    expected_field = F.col("expected_" + field)

    mismatches = comparison.filter(
        ~actual.eqNullSafe(expected_field)
    ).count()

    print(
        field,
        "PASS" if mismatches == 0 else "FAIL",
        "Mismatches:", mismatches,
        flush=True
    )

    if mismatches:
        comparison.filter(
            ~actual.eqNullSafe(expected_field)
        ).select(
            "transaction_id",
            field,
            "expected_" + field
        ).show(5, truncate=False)

actual_total = results.count()
expected_total = truth.count()

print("\n===== FINAL VALIDATION SUMMARY =====", flush=True)
print("Actual Decisions:", actual_total)
print("Expected Decisions:", expected_total)

print(
    "Total Count:",
    "PASS" if actual_total == expected_total == 1990 else "FAIL"
)

print("===== STAGE 3 VALIDATION COMPLETED =====", flush=True)

results.unpersist()
spark.stop()
