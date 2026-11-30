from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("VerifyStoredFraudResults") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

df = spark.table("fraud.fraud_db.fraud_results")

print("\n===== STORED FRAUD RESULTS =====", flush=True)

df.groupBy("predicted_fraud").count() \
    .orderBy("predicted_fraud").show()

print("===== ICEBERG STORAGE SUMMARY =====", flush=True)

print("Total Transactions:", df.count(), flush=True)
print("Fraud Alerts:", df.filter(col("predicted_fraud") == 1).count(), flush=True)
print("Normal Transactions:", df.filter(col("predicted_fraud") == 0).count(), flush=True)
print("Unique Transaction IDs:", df.select("transaction_id").distinct().count(), flush=True)

print("===== ICEBERG VERIFICATION COMPLETED =====", flush=True)

spark.stop()
