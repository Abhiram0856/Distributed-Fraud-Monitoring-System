from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType
)

spark = SparkSession.builder \
    .appName("FraudKafkaStreamingTest") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("account_id", StringType()),
    StructField("amount", DoubleType()),
    StructField("is_fraud", IntegerType()),
    StructField("fraud_type", StringType())
])

print("===== CONNECTING SPARK TO KAFKA =====", flush=True)

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "192.168.193.6:9092") \
    .option("subscribe", "fraud-transactions") \
    .option("startingOffsets", "earliest") \
    .load()

transactions = kafka_df \
    .select(from_json(col("value").cast("string"), schema).alias("tx")) \
    .select("tx.*")

print("===== STARTING STREAMING TEST =====", flush=True)

query = transactions.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .option("numRows", 25) \
    .option("checkpointLocation", "hdfs://192.168.193.214:9000/fraud-monitoring/checkpoints/kafka-stream-test") \
    .trigger(once=True) \
    .start()

query.awaitTermination()

print("===== SPARK KAFKA STREAMING TEST COMPLETED =====", flush=True)

spark.stop()
