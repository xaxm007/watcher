import sys, uuid, yaml, datetime, json, urllib.request
sys.path.insert(0, "/opt/spark-app")

from session import build
from pyspark.sql import functions as F



spark = build("customers_mapper")

JDBC = "jdbc:postgresql://warehouse:5432/warehouse"
PROPS = {"user": "warehouse", "password": "warehouse", "driver": "org.postgresql.Driver"}

src = spark.read.jdbc(JDBC, "public.customers", properties=PROPS)

out = src.select(
    F.col("id"),
    F.concat_ws(" ", F.col("first_name"), F.col("last_name")).alias("full_name"),
    F.sha2(F.col("email"), 256).alias("email_hash"),
)

out.write.mode("overwrite").jdbc(JDBC, "public.customers_mapped", properties=PROPS)

cfg = yaml.safe_load(open("/opt/spark-app/configs/mapper_rules.yaml"))

ns = "postgres://warehouse:5432"
ds = "warehouse.public.customers_mapped"

transform_facet = {
    "_producer": "https://github.com/you/lineage-poc",
    "_schemaURL": "https://github.com/you/lineage-poc/blob/main/facets/PocTransformRulesDatasetFacet.json",
    "ruleSetVersion": cfg["version"],
    "sourceSystem": cfg["source_system"],
    "columns": cfg["columns"],
}

event = {
    "eventType": "COMPLETE",
    "eventTime": datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z"),
    "producer": "https://github.com/you/lineage-poc",
    "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
    "run": {"runId": str(uuid.uuid4())},
    "job": {"namespace": "lineage-poc", "name": "customers_mapper.transform_rules"},
    "inputs": [],
    "outputs": [{"namespace": ns, "name": ds, "facets": {"pocTransformRules": transform_facet}}],
}

req = urllib.request.Request(
    "http://marquez-api:9000/api/v1/lineage",
    data=json.dumps(event).encode(),
    headers={"Content-Type": "application/json"},
)
urllib.request.urlopen(req)

spark.stop()