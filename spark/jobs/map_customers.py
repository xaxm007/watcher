from pyspark.sql import SparkSession
from pyspark.sql import functions as F

STAGED = "/opt/data/staged/customers.csv"
OUTPUT = "/opt/data/output/customers_mapped"

spark = SparkSession.builder.appName("customers_mapper").getOrCreate()

customers = (
    spark.read
    .option("header", True)
    .schema("id INT, first_name STRING, last_name STRING, email STRING")
    .csv(STAGED)
)

mapped = customers.select(
    F.col("id"),
    F.concat_ws(" ", F.col("first_name"), F.col("last_name")).alias("full_name"),
    F.sha2(F.col("email"), 256).alias("email_hash"),
)

mapped.write.mode("overwrite").parquet(OUTPUT)

spark.stop()
