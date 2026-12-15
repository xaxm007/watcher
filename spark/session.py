import os
from pyspark.sql import SparkSession


JARS = ",".join([
    "/opt/jars/openlineage-spark_2.13-1.55.0.jar",
    "/opt/jars/postgresql-42.7.4.jar",
])


def build(app_name: str) -> SparkSession:
    b = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.jars", JARS)
        .config("spark.driver.extraClassPath", JARS.replace(",", ":"))
        .config("spark.extraListeners", "io.openlineage.spark.agent.OpenLineageSparkListener")
        # .config("spark.openlineage.facets.disabled", "[debug;spark_unknown]")
        .config("spark.openlineage.facets.spark.logicalPlan.disabled", "false")
        .config("spark.openlineage.transport.type", "composite")
        .config("spark.openlineage.transport.transports.marquez.type", "http")
        .config("spark.openlineage.transport.transports.marquez.url", "http://marquez-api:9000")
        .config("spark.openlineage.transport.transports.marquez.endpoint", "api/v1/lineage")
        .config("spark.openlineage.transport.transports.spark_file.type", "file")
        .config("spark.openlineage.transport.transports.spark_file.location", "/opt/events/spark-events.jsonl")
        .config("spark.openlineage.namespace", "lineage-poc")
        .config("spark.driver.extraJavaOptions", "--add-opens=java.base/java.security=ALL-UNNAMED")
    )
    for key in ("parentJobNamespace", "parentJobName", "parentRunId"):
        val = os.environ.get(f"OL_{key}")
        if val:
            b = b.config(f"spark.openlineage.{key}", val)
    return b.getOrCreate()
