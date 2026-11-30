from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("FraudMonitoringIcebergTest") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("===== ICEBERG TEST STARTED =====")

# Create database
spark.sql("""
CREATE NAMESPACE IF NOT EXISTS fraud.fraud_db
""")

# Create Iceberg table
spark.sql("""
CREATE TABLE IF NOT EXISTS fraud.fraud_db.iceberg_test (
    transaction_id BIGINT,
    status STRING
)
USING iceberg
""")

# Insert test record
spark.sql("""
INSERT OVERWRITE fraud.fraud_db.iceberg_test
VALUES (1001, 'SUCCESS')
""")

# Read test record
print("===== ICEBERG TABLE CONTENTS =====")

spark.sql("""
SELECT * FROM fraud.fraud_db.iceberg_test
""").show()

print("===== ICEBERG TEST COMPLETED =====")

spark.stop()
