from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.apache.spark.operators.spark_submit import (
    SparkSubmitOperator,
)


with DAG(
    dag_id="customer_etl",
    description="Extract, transform and load customer data using Spark",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["spark", "openlineage", "etl"],
) as dag:

    transform_customers = SparkSubmitOperator(
        task_id="transform_customers",
        application="/opt/airflow/spark/jobs/customer_transformation.py",
        conn_id="spark_default",
        name="customer_etl",

        # Arguments passed to the Spark application
        application_args=[
            "--input",
            "/opt/airflow/data/input/customers.csv",
            "--output",
            "/opt/airflow/data/output/customers_cleaned",
        ],
        conf={
            "spark.master": "local[*]",
            "spark.app.name": "customer_etl",

            # OpenLineage Spark listener
            "spark.extraListeners": "io.openlineage.spark.agent.OpenLineageSparkListener",

            # OpenLineage transport
            "spark.openlineage.transport.type": "http",
            "spark.openlineage.transport.url": "http://host.docker.internal:9000",
            "spark.openlineage.namespace": "data-lineage",
        },

        openlineage_inject_parent_job_info=True,

        verbose=True
    )