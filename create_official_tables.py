from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CreateOfficialFraudTables")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("===== CREATING TRANSACTION DECISIONS TABLE =====", flush=True)

spark.sql("""
CREATE TABLE IF NOT EXISTS fraud.fraud_db.transaction_decisions (
    transaction_id STRING,
    source_account STRING,
    destination_account STRING,
    event_timestamp TIMESTAMP,
    evaluated_at TIMESTAMP,
    amount DECIMAL(18,2),
    currency STRING,
    r1_triggered BOOLEAN,
    r2_triggered BOOLEAN,
    r3_triggered BOOLEAN,
    r4_triggered BOOLEAN,
    r5_risk_score INT,
    r5_block_triggered BOOLEAN,
    decision STRING,
    related_alert_ids ARRAY<STRING>
)
USING iceberg
""")

print("TRANSACTION DECISIONS TABLE READY", flush=True)

print("===== CREATING ACCOUNT RISK ALERTS TABLE =====", flush=True)

spark.sql("""
CREATE TABLE IF NOT EXISTS fraud.fraud_db.account_risk_alerts (
    alert_id STRING,
    rule_id STRING,
    source_account STRING,
    destination_account STRING,
    trigger_transaction_id STRING,
    finding_scope STRING,
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    observed_count INT,
    observed_amount_inr DECIMAL(18,2),
    count_threshold INT,
    amount_threshold_inr DECIMAL(18,2),
    supporting_transaction_ids ARRAY<STRING>,
    explanation STRING,
    triggered_at TIMESTAMP
)
USING iceberg
""")

print("ACCOUNT RISK ALERTS TABLE READY", flush=True)

print("===== VERIFYING ICEBERG TABLES =====", flush=True)

for table in [
    "fraud.fraud_db.transaction_decisions",
    "fraud.fraud_db.account_risk_alerts"
]:
    df = spark.table(table)

    print("Table:", table, flush=True)
    print("Existing Records:", df.count(), flush=True)

print("===== BOTH OFFICIAL ICEBERG TABLES READY =====", flush=True)

spark.stop()
