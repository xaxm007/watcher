import sys
sys.path.insert(0, "/opt/spark-app")

from session import build
from pyspark.sql import functions as F
from lineage_enrich import run as enrich_lineage


spark = build("customers_mapper")

root_run_id = spark.conf.get("spark.openlineage.rootParentRunId", None)

JDBC = "jdbc:postgresql://warehouse:5432/warehouse"
PROPS = {"user": "warehouse", "password": "warehouse", "driver": "org.postgresql.Driver"}

def row_id(*cols):
    """Deterministic row identity. Stable across re-runs -
    monotonically_increasing_id() is not."""
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in cols]
    return F.sha2(F.concat_ws("\u0001", *parts), 256)


customers = spark.read.jdbc(JDBC, "public.customers", properties=PROPS)
addresses = spark.read.jdbc(JDBC, "public.addresses", properties=PROPS)

customers = customers.withColumn("_src_row_id", row_id(*customers.columns))
addresses = addresses.withColumn("_src_row_id", row_id(*addresses.columns))

c, a = customers.alias("c"), addresses.alias("a")
joined = c.join(a, F.col("c.id") == F.col("a.customer_id"), "left")

out = joined.select(
    F.col("c.id").alias("id"),
    F.concat_ws(" ", F.col("c.first_name"), F.col("c.last_name")).alias("full_name"),
    F.sha2(F.col("c.email"), 256).alias("email_hash"),
    F.col("a.city").alias("city"),
    F.col("a.country").alias("country"),
    F.col("c._src_row_id").alias("_customers_row_id"),
    F.col("a._src_row_id").alias("_addresses_row_id"),
)
out = out.withColumn(
    "_tgt_row_id", row_id("id", "full_name", "email_hash", "city", "country")
).cache()

# target keeps _tgt_row_id so rows are addressable
(out.drop("_customers_row_id", "_addresses_row_id")
    .write.mode("overwrite").jdbc(JDBC, "public.customers_mapped", properties=PROPS))

# one map row per contributing source row
def contribution(src_col, dataset):
    return out.select(
        F.col("_tgt_row_id").alias("target_row_id"),
        F.lit(dataset).alias("source_dataset"),
        F.col(src_col).alias("source_row_id"),
    )

record_map = (
    contribution("_customers_row_id", "warehouse.public.customers")
    .union(contribution("_addresses_row_id", "warehouse.public.addresses"))
    .where(F.col("source_row_id").isNotNull())
    .withColumn("run_id", F.lit(root_run_id))
    .withColumn("job_name", F.lit("customers_mapper"))
)
record_map.write.mode("append").jdbc(
    JDBC, "public.customers_record_map", properties=PROPS)

print(f"[record-lineage] targets={out.count()} map_rows={record_map.count()}")

spark.stop()

enrich_lineage(root_run_id=root_run_id)