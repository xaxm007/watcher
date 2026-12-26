# Data lineage POC

Shows where data comes from and how it changes, using Airflow, Spark, OpenLineage and Marquez.

```
raw customers.csv → Airflow "ingest" task → staged customers.csv → Spark job → customers_mapped → Airflow "export" task → exported customers.csv
```
![Lineage graph in Marquez: raw file, ingest job, staged file, Spark job, output](images/graph.png)

## Run it

You need Docker with at least 4 GB of memory. The first build downloads more than 450 MB.

On Linux or WSL, run this first:

```bash
echo "AIRFLOW_UID=$(id -u)" > .env
```

Then, on any system:

```bash
docker compose up -d --build
```

Wait about 30 seconds, then:

```bash
docker compose exec airflow airflow dags unpause customers
docker compose exec airflow airflow dags trigger customers
docker compose exec airflow airflow dags list-runs customers
```

## See the result

When the run shows `success`:

- [Dataset lineage](http://localhost:3000/lineage/dataset/file/%2Fopt%2Fdata%2Foutput%2Fcustomers_mapped)
- [Column lineage](http://localhost:3000/datasets/column-level/file/%2Fopt%2Fdata%2Foutput%2Fcustomers_mapped)
- [Airflow](http://localhost:8080)

![Column lineage in Marquez](images/column-lineage.png)

## Custom metadata

| Metadata | Where it is | Code |
|---|---|---|
| Stage, tenant, project | `pipelineContext` facet on every Airflow task run | `airflow/plugins/lineage_facets.py` |
| Uploader, source system, size, fingerprint | `fileSource` facet on the raw file | `airflow/dags/customers_dag.py` |
| Row counts | standard `outputStatistics` facet | `airflow/dags/customers_dag.py` |
| Stage, tenant, rule version | tags on the Spark run | `airflow/dags/customers_dag.py` |

## Limits

- For local use only: there is no login and the passwords are simple.
- Spark runs in local mode, not on a cluster.
- Lineage covers datasets and columns, not individual rows.
