from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("VerifyFraudIceberg") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("===== VERIFYING ICEBERG =====", flush=True)

df = spark.sql("""
SELECT transaction_id, status
FROM fraud.fraud_db.iceberg_test
""")

df.show()

print("ICEBERG READ SUCCESSFUL", flush=True)

spark.stop()
