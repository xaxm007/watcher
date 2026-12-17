import sys
sys.path.insert(0, "/opt/spark-app")

from session import build
from pyspark.sql import functions as F
from lineage_enrich import run as enrich_lineage


spark = build("customers_mapper")

root_run_id = spark.conf.get("spark.openlineage.rootParentRunId", None)

JDBC = "jdbc:postgresql://warehouse:5432/warehouse"
PROPS = {"user": "warehouse", "password": "warehouse", "driver": "org.postgresql.Driver"}

src = spark.read.jdbc(JDBC, "public.customers", properties=PROPS)

out = src.select(
    F.col("id"),
    F.concat_ws(" ", F.col("first_name"), F.col("last_name")).alias("full_name"),
    F.sha2(F.col("email"), 256).alias("email_hash"),
)

out.write.mode("overwrite").jdbc(JDBC, "public.customers_mapped", properties=PROPS)

spark.stop()

enrich_lineage(root_run_id=root_run_id)