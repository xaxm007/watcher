"""POC DAG shaped like the real ones: a @task.pyspark task on the `spark_connect` connection."""
import pendulum

from openlineage.client.event_v2 import Dataset

from airflow.sdk import DAG, task

with DAG(
    dag_id="connect_customer_etl",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["replica", "spark-connect", "openlineage"],
):

    @task.pyspark(
        conn_id="spark_connect",
        # An OpenLineage Dataset, not an Airflow Asset: openlineage provider 2.2.0 (the
        # version Airflow 3.0.0's constraints pin) ignores Asset inlets on tasks.
        # Namespace "file" + absolute path is Spark's own dataset identity.
        inlets=[Dataset(namespace="file", name="/mnt/storage/input/customers.csv")],
    )
    def transform(spark):
        from pyspark.sql import functions as F
        from pyspark.sql.types import IntegerType, StringType, StructField, StructType

        schema = StructType([
            StructField("customer_id", IntegerType()),
            StructField("first_name", StringType()),
            StructField("last_name", StringType()),
            StructField("email", StringType()),
            StructField("country", StringType()),
            StructField("age", IntegerType()),
        ])
        (
            spark.read.option("header", True).option("mode", "FAILFAST")
            .schema(schema).csv("/mnt/storage/input/customers.csv")
            .filter(F.col("customer_id").isNotNull())
            .withColumn("email", F.lower(F.trim("email")))
            .withColumn("full_name", F.concat_ws(" ", "first_name", "last_name"))
            .write.mode("overwrite").parquet("/mnt/storage/output/customers")
        )

    transform()
