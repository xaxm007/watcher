from datetime import datetime
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator


JARS = "/opt/jars/openlineage-spark_2.13-1.55.0.jar,/opt/jars/postgresql-42.7.4.jar"

with DAG(
    dag_id="mapper",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
) as dag:
    SparkSubmitOperator(
        task_id="map_customers",
        conn_id="spark_local",
        name="customers_mapper",
        application="/opt/spark-app/jobs/map.py",
        jars=JARS,
        conf={
            "spark.driver.extraClassPath": JARS.replace(",", ":"),
            "spark.driver.extraJavaOptions": "--add-opens=java.base/java.security=ALL-UNNAMED",
        },
        verbose=False,
    )