import csv
import hashlib
import shutil
from datetime import datetime
from pathlib import Path

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.openlineage.api import emit_dataset_lineage
from airflow.sdk import DAG, task
from lineage_facets import FileSourceDatasetFacet
from openlineage.client.event_v2 import Dataset, InputDataset, OutputDataset
from openlineage.client.facet_v2 import output_statistics_output_dataset

RAW = "/opt/data/input/customers.csv"
STAGED = "/opt/data/staged/customers.csv"
MAPPED = "/opt/data/output/customers_mapped"
EXPORTED = "/opt/data/export/customers.csv"
EXPECTED_COLUMNS = ["id", "first_name", "last_name", "email"]

def row_count_facet(rows, path):
    return {
        "outputStatistics": output_statistics_output_dataset.OutputStatisticsOutputDatasetFacet(
            rowCount=rows, size=Path(path).stat().st_size
        )
    }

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
    def ingest(params):
        with open(RAW, newline="") as f:
            reader = csv.reader(f)
            header = next(reader)
            rows = sum(1 for _ in reader)
        if header != EXPECTED_COLUMNS:
            raise ValueError(f"Expected columns {EXPECTED_COLUMNS}, got {header}")
        Path(STAGED).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(RAW, STAGED)

        with open(RAW, "rb") as f:
            sha256 = hashlib.file_digest(f, "sha256").hexdigest()
        source = FileSourceDatasetFacet(
            uploadedBy=params["uploaded_by"],
            sourceSystem=params["source_system"],
            sizeBytes=Path(RAW).stat().st_size,
            sha256=sha256,
        )
        emit_dataset_lineage(
            inputs=[InputDataset(namespace="file", name=RAW, facets={"fileSource": source})],
            outputs=[OutputDataset(namespace="file", name=STAGED, outputFacets=row_count_facet(rows, STAGED))],
        )

    map_customers = SparkSubmitOperator(
        task_id="map_customers",
        conn_id="spark_local",
        application="/opt/spark-app/jobs/map_customers.py",
        conf={
            "spark.openlineage.run.tags": "stage:transformation;tenant:{{ params.tenant }};ruleset:v1",
        },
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

        emit_dataset_lineage(
            outputs=[OutputDataset(namespace="file", name=EXPORTED, outputFacets=row_count_facet(len(customers), EXPORTED))],
        )

    ingest() >> map_customers >> export()


