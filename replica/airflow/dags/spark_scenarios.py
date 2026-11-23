"""Transformation scenarios for OpenLineage (join, aggregation, split to two outputs).

Same shape as the real DAGs: one @task.pyspark task per DAG on the `spark_connect`
connection. Each task declares its inputs as OpenLineage Datasets (see
connect_customer_etl.py for why they are not Airflow Assets) and no outlets
(Airflow would emit the output without a schema and hide Spark's).
"""
import pendulum
from openlineage.client.event_v2 import Dataset

from airflow.sdk import DAG, task

STORAGE = "/mnt/storage"
CUSTOMERS = f"{STORAGE}/input/customers.csv"
ORDERS = f"{STORAGE}/input/orders.csv"


def _dataset(path):
    return Dataset(namespace="file", name=path)


def _read(spark, path, columns):
    """Read a CSV with an explicit schema (no inference pass) and FAILFAST."""
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

    types = {"int": IntegerType(), "double": DoubleType(), "string": StringType()}
    schema = StructType([StructField(n, types[t]) for n, t in columns])
    return spark.read.option("header", True).option("mode", "FAILFAST").schema(schema).csv(path)


CUSTOMER_COLUMNS = [
    ("customer_id", "int"), ("first_name", "string"), ("last_name", "string"),
    ("email", "string"), ("country", "string"), ("age", "int"),
]
ORDER_COLUMNS = [
    ("order_id", "int"), ("customer_id", "int"), ("amount", "double"),
    ("status", "string"), ("order_date", "string"),
]


def _dag(dag_id):
    return DAG(
        dag_id=dag_id,
        start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
        schedule=None,
        catchup=False,
        tags=["replica", "spark-connect", "openlineage", "scenario"],
    )


JOIN_RULES = [
    {"rule_id": "R1", "step": "filter", "description": "Keep only paid orders",
     "expression": "status = 'PAID'", "dropped_when": "status != 'PAID'"},
    {"rule_id": "R2", "step": "join", "description": "Attach customer to order (inner join)",
     "expression": "orders.customer_id = customers.customer_id", "dropped_when": "order has no matching customer"},
    {"rule_id": "R3", "step": "derive", "description": "customer_name from first and last name",
     "expression": "concat_ws(' ', first_name, last_name)", "dropped_when": None},
]


def _emit_rules(job_name, rules):
    """POC: send the rules as a custom job facet in a standalone OTHER event.

    It is a separate run, since Airflow's own run id is not easy to reuse from inside the task.
    """
    import uuid
    from datetime import datetime, timezone

    import attr
    from openlineage.client import OpenLineageClient
    from openlineage.client.event_v2 import Job, Run, RunEvent, RunState
    from openlineage.client.facet_v2 import JobFacet

    @attr.define(kw_only=True)
    class TransformationRulesJobFacet(JobFacet):
        rules: list

    OpenLineageClient(url="http://host.docker.internal:9000").emit(
        RunEvent(
            eventType=RunState.OTHER,
            eventTime=datetime.now(timezone.utc).isoformat(),
            run=Run(runId=str(uuid.uuid4())),
            job=Job(
                namespace="data-lineage",
                name=job_name,
                facets={"transformationRules": TransformationRulesJobFacet(rules=rules)},
            ),
            producer="https://github.com/argha/data-lineage-poc",
        )
    )


with _dag("customer_orders_join"):

    @task.pyspark(conn_id="spark_connect", inlets=[_dataset(CUSTOMERS), _dataset(ORDERS)])
    def join_orders(spark):
        from pyspark.sql import functions as F

        _emit_rules("customer_orders_join.join_orders", JOIN_RULES)
        customers = _read(spark, CUSTOMERS, CUSTOMER_COLUMNS)
        orders = _read(spark, ORDERS, ORDER_COLUMNS)
        (
            orders.filter(F.col("status") == "PAID")
            .join(customers, "customer_id", "inner")
            .select(
                "order_id",
                "customer_id",
                F.concat_ws(" ", "first_name", "last_name").alias("customer_name"),
                "country",
                "amount",
                F.to_date("order_date").alias("order_date"),
            )
            .write.mode("overwrite").parquet(f"{STORAGE}/output/customer_orders")
        )

    join_orders()


with _dag("customer_spend_aggregation"):

    @task.pyspark(conn_id="spark_connect", inlets=[_dataset(CUSTOMERS), _dataset(ORDERS)])
    def spend_by_country(spark):
        from pyspark.sql import functions as F

        customers = _read(spark, CUSTOMERS, CUSTOMER_COLUMNS)
        orders = _read(spark, ORDERS, ORDER_COLUMNS)
        (
            orders.filter(F.col("status") == "PAID")
            .join(customers, "customer_id")
            .groupBy("country")
            .agg(
                F.countDistinct("customer_id").alias("customers"),
                F.count("order_id").alias("orders"),
                F.round(F.sum("amount"), 2).alias("total_spend"),
                F.round(F.avg("amount"), 2).alias("avg_order_value"),
            )
            .write.mode("overwrite").parquet(f"{STORAGE}/output/spend_by_country")
        )

    spend_by_country()


with _dag("customer_segmentation_split"):

    @task.pyspark(conn_id="spark_connect", inlets=[_dataset(CUSTOMERS)])
    def split_by_age(spark):
        from pyspark.sql import functions as F

        customers = _read(spark, CUSTOMERS, CUSTOMER_COLUMNS).select(
            "customer_id", F.lower("email").alias("email"), "country", "age"
        )
        customers.filter(F.col("age") >= 65).write.mode("overwrite").parquet(f"{STORAGE}/output/customers_senior")
        customers.filter(F.col("age") < 65).write.mode("overwrite").parquet(f"{STORAGE}/output/customers_standard")

    split_by_age()
