import csv
import shutil
from datetime import datetime
from pathlib import Path

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG, task
from openlineage.client.event_v2 import Dataset

RAW = "/opt/data/input/customers.csv"
STAGED = "/opt/data/staged/customers.csv"
MAPPED = "/opt/data/output/customers_mapped"
EXPORTED = "/opt/data/export/customers.csv"
EXPECTED_COLUMNS = ["id", "first_name", "last_name", "email"]

with DAG(
    dag_id="customers",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    params={
        "tenant": "alpha",
        "project_id": "24",
        "uploaded_by": "demo.user",
        "source_system": "crm",
    },
) as dag:

    @task(
        inlets=[Dataset(namespace="file", name=RAW)],
        outlets=[Dataset(namespace="file", name=STAGED)],
    )
    def ingest():
        with open(RAW, newline="") as f:
            header = next(csv.reader(f))
        if header != EXPECTED_COLUMNS:
            raise ValueError(f"Expected columns {EXPECTED_COLUMNS}, got {header}")
        Path(STAGED).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(RAW, STAGED)

    map_customers = SparkSubmitOperator(
        task_id="map_customers",
        conn_id="spark_local",
        application="/opt/spark-app/jobs/map_customers.py",
    )

    @task(
        inlets=[Dataset(namespace="file", name=MAPPED)],
        outlets=[Dataset(namespace="file", name=EXPORTED)],
    )
    def export():
        import pandas as pd

        customers = pd.read_parquet(MAPPED)
        Path(EXPORTED).parent.mkdir(parents=True, exist_ok=True)
        customers.to_csv(EXPORTED, index=False)

    ingest() >> map_customers >> export()


