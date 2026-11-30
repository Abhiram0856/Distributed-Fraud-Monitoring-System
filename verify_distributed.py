from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("DistributedClusterVerification").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

print("SPARK MASTER:", spark.sparkContext.master, flush=True)

result = (
    spark.range(12)
    .repartition(3)
    .groupBy(F.spark_partition_id().alias("partition"))
    .count()
    .agg(F.sum("count"))
    .first()[0]
)

print("PROCESSED RECORDS:", result, flush=True)
print("REGISTERED EXECUTORS:",
      spark.sparkContext._jsc.sc().getExecutorMemoryStatus().toString(),
      flush=True)

spark.stop()
