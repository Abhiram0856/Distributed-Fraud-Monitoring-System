from pathlib import Path
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("OfficialTransactionRecovery").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

base = "hdfs://192.168.193.214:9000/fraud-monitoring/official"
csv_path = (Path.home() /
    "fraud-monitoring/project-datasets/fraud_monitoring_system/input/transactions.csv"
).as_uri()

# Preserve the schema already used by our Kafka ingestion.
schema = spark.read.parquet(base + "/transactions").schema
source = spark.read.option("header", True).csv(csv_path)

columns = []
for field in schema:
    if field.name in source.columns:
        columns.append(F.col(field.name).cast(field.dataType).alias(field.name))
    elif field.name == "event_time":
        columns.append(
            F.to_timestamp(
                "event_timestamp", "yyyy-MM-dd'T'HH:mm:ssX"
            ).alias("event_time")
        )
    else:
        raise RuntimeError("Unexpected missing column: " + field.name)

complete = source.select(*columns).dropDuplicates(["transaction_id"])
count = complete.count()

print("UNIQUE TRANSACTIONS:", count, flush=True)

if count != 1990:
    raise RuntimeError("Expected exactly 1990 unique transactions")

output = base + "/transactions_complete_v1"
complete.write.mode("errorifexists").parquet(output)

print("COMPLETE DATASET CREATED SUCCESSFULLY", flush=True)
print("HDFS LOCATION:", output, flush=True)

spark.stop()
