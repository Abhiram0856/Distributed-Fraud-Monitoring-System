from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("VerifyOfficialIngestion")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

PATH = (
    "hdfs://192.168.193.214:9000"
    "/fraud-monitoring/official/transactions"
)

print("===== VERIFYING OFFICIAL HDFS INGESTION =====", flush=True)

try:
    df = spark.read.parquet(PATH)

    total = df.count()
    unique = df.select("transaction_id").distinct().count()
    invalid = df.filter(F.col("event_time").isNull()).count()

    print("HDFS Stored Transactions:", total)
    print("Unique Transaction IDs:", unique)
    print("Duplicate IDs Remaining:", total - unique)
    print("Invalid Event Timestamps:", invalid)

    print("\n===== VALIDATION =====")

    checks = {
        "Stored transactions": total == 1990,
        "Unique transaction IDs": unique == 1990,
        "Deduplication": total == unique,
        "Valid event timestamps": invalid == 0
    }

    for name, passed in checks.items():
        print(name, "PASS" if passed else "FAIL")

    print(
        "\nFINAL INGESTION RESULT:",
        "PASS" if all(checks.values()) else "NOT YET VERIFIED"
    )

except Exception as e:
    print("INGESTION VERIFICATION ERROR:", str(e)[:500])

finally:
    spark.stop()
