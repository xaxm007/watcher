# Build a data lineage POC, step by step

In this guide you build a small data pipeline and a picture of where its data comes from. You start with an empty folder and finish with a GitHub repository that anyone can clone and run.

You don't need to know Airflow, Spark or data lineage. You do need to be comfortable opening a terminal and editing text files.

**This is what you will have at the end:**

![Lineage graph in Marquez: raw file, ingest job, staged file, Spark job, output](guide-images/graph.png)

```
raw customers.csv → Airflow "ingest" task → staged customers.csv → Spark job → customers_mapped
```

## Contents

- [Before you start](#before-you-start)
- [Step 0: Decide what you are proving](#step-0-decide-what-you-are-proving)
- [Step 1: Create the project](#step-1-create-the-project)
- [Step 2: Run Marquez and draw a graph by hand](#step-2-run-marquez-and-draw-a-graph-by-hand)
- [Step 3: Run Airflow and see its first event](#step-3-run-airflow-and-see-its-first-event)
- [Step 4: Write the ingest task](#step-4-write-the-ingest-task)
- [Step 5: Write the Spark job and run it alone](#step-5-write-the-spark-job-and-run-it-alone)
- [Step 6: Let Airflow start the Spark job](#step-6-let-airflow-start-the-spark-job)
- [Step 7: Turn on lineage in Spark](#step-7-turn-on-lineage-in-spark)
- [Step 8: Show how each column was made](#step-8-show-how-each-column-was-made)
- [Step 9: Break it on purpose](#step-9-break-it-on-purpose)
- [Step 10: Make it work for a stranger](#step-10-make-it-work-for-a-stranger)
- [Troubleshooting](#troubleshooting)
- [What this POC does not do](#what-this-poc-does-not-do)

---

## Before you start

### Words you will see

| Word | Meaning |
|---|---|
| **POC** | Proof of concept. A small build that answers "can this work?" It is not a finished product. |
| **Data lineage** | A record of where data came from, what changed it, and where it went. |
| **Dataset** | Some data, such as a file or a table. |
| **Job** | Something that reads or writes datasets. |
| **Airflow** | A tool that runs tasks in order. |
| **DAG** | An Airflow workflow: a list of tasks and the order they run in. |
| **Spark** | A tool that transforms data, including very large data. |
| **OpenLineage** | A standard format for messages that say "this job read this and wrote that". Each message is called an **event**. |
| **Marquez** | A website and database that receives those events and draws the graph. |
| **Container** | A small isolated environment that runs a program with everything it needs. Docker runs containers. |

### Install these

1. **[Docker Desktop](https://www.docker.com/products/docker-desktop/)**, or Docker Engine with the Compose plugin on Linux. Give it at least 4 GB of memory.
2. **[Git](https://git-scm.com/downloads)**.
3. A text editor, such as VS Code.

You don't need Python, Java, Airflow or Spark on your machine. They all run inside Docker.

**On Windows:** use a WSL 2 terminal (Ubuntu) for every command, and keep the project inside your WSL home folder.

Check that everything is ready:

```bash
docker info --format '{{.ServerVersion}}'
docker compose version
git --version
```

Each command should print a version. If the first one fails, Docker isn't running, so start it.

---

## Step 0: Decide what you are proving

Write this down before you write any code. Without it, a POC grows forever and nobody can say if it worked.

- **Question:** Can we automatically see how data moves from a raw file, through Airflow and Spark, to a final dataset?
- **It works if:**
  1. One DAG run produces the whole graph.
  2. The graph shows only real steps, with nothing internal to Spark.
  3. We can see which source columns made each output column, and how.
  4. Someone else can clone the repository and get the same result.
- **Not included:** tracking individual rows, a real database, a Spark cluster, security for production.

You will also follow three habits in every step:

1. **Add one new thing at a time.** If something breaks, you know what caused it.
2. **Check it before moving on.** Every step ends with a check.
3. **Commit when it works.** You can always return to the last working version.

---

## Step 1: Create the project

```bash
mkdir lineage-poc
cd lineage-poc
git init -b main
mkdir -p airflow/dags spark/jobs spark/conf data/raw events smoke
touch events/.gitkeep
```

Git doesn't save empty folders. The empty `.gitkeep` file makes it keep `events/`.

Run every command from here on inside the `lineage-poc` folder.

Create your sample data. It is invented. Never put real customer data in a POC.

**File: `data/raw/customers.csv`**

```csv
id,first_name,last_name,email
1,Asha,Gurung,asha.gurung@example.com
2,Bikash,Thapa,bikash.thapa@example.com
3,Chandra,Rai,chandra.rai@example.com
4,Deepa,Shrestha,deepa.shrestha@example.com
5,Eshan,Karki,eshan.karki@example.com
```

Tell Git what not to save.

**File: `.gitignore`**

```gitignore
# Local settings
.env

# Created when the pipeline runs
data/staged/
data/output/
events/*
!events/.gitkeep

# Python and macOS
__pycache__/
.DS_Store
```

The rule is simple: **save what a person wrote, ignore what the program creates.** Be careful with wide rules such as `airflow/*`. They can hide a file that your project needs, and then it works for you but fails for everyone else.

**On Linux or WSL only**, run this so the containers can write to your folders:

```bash
echo "AIRFLOW_UID=$(id -u)" > .env
```

On a Mac, skip it.

### Check

```bash
git status --short --untracked-files=all
```

You should see `.gitignore`, `data/raw/customers.csv` and `events/.gitkeep`. You should not see `.env`.

### Commit

```bash
git add .
git commit -m "chore: set up project folders and sample data"
```

---

## Step 2: Run Marquez and draw a graph by hand

Start with Marquez alone. When the graph works without Airflow or Spark, you know any later problem isn't in Marquez.

`compose.yml` lists the containers to run.

**File: `compose.yml`**

```yaml
name: lineage-poc

services:
  marquez-db:
    image: postgres:14
    environment:
      POSTGRES_USER: marquez
      POSTGRES_PASSWORD: marquez
      POSTGRES_DB: marquez
    volumes:
      - marquez-db-data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U marquez"]
      interval: 5s
      retries: 20

  marquez-api:
    image: marquezproject/marquez:0.51.1
    environment:
      MARQUEZ_PORT: 9000
      MARQUEZ_ADMIN_PORT: 9001
      POSTGRES_HOST: marquez-db
      SEARCH_ENABLED: "false"
    ports:
      - "127.0.0.1:9000:9000"
    depends_on:
      marquez-db:
        condition: service_healthy

  marquez-web:
    image: marquezproject/marquez-web:0.51.1
    environment:
      MARQUEZ_HOST: marquez-api
      MARQUEZ_PORT: 9000
      WEB_PORT: 3000
    ports:
      - "127.0.0.1:3000:3000"
    depends_on:
      - marquez-api

volumes:
  marquez-db-data:
```

What to notice:

- **Three containers:** a database that stores events, an API that receives them, and a website that draws them.
- **Exact versions**, such as `0.51.1`. With `latest`, your POC could break next month without you changing anything.
- **`127.0.0.1:`** means only your own computer can open it. That matters because this setup has no login and simple passwords.
- **`marquez-api`** is also the address other containers use. Inside Docker, containers find each other by service name.

Start it:

```bash
docker compose up -d
```

The first time, this downloads the images. Then wait about 20 seconds for the API to start.

### Send an event by hand

An event is just JSON. This one says "a job started, it reads `input_table` and writes `output_table`".

**File: `smoke/start.json`**

```json
{
  "eventType": "START",
  "eventTime": "2026-01-01T10:00:00.000Z",
  "producer": "https://example.com/lineage-poc",
  "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
  "run": { "runId": "3f8a1c20-0000-4000-8000-000000000001" },
  "job": { "namespace": "smoke-test", "name": "my_first_job" },
  "inputs": [{ "namespace": "smoke-test", "name": "input_table" }],
  "outputs": [{ "namespace": "smoke-test", "name": "output_table" }]
}
```

The second event says the same run finished. Only `eventType` and `eventTime` change. The `runId` stays the same, which is how Marquez knows they belong together.

**File: `smoke/complete.json`**

```json
{
  "eventType": "COMPLETE",
  "eventTime": "2026-01-01T10:00:05.000Z",
  "producer": "https://example.com/lineage-poc",
  "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
  "run": { "runId": "3f8a1c20-0000-4000-8000-000000000001" },
  "job": { "namespace": "smoke-test", "name": "my_first_job" },
  "inputs": [{ "namespace": "smoke-test", "name": "input_table" }],
  "outputs": [{ "namespace": "smoke-test", "name": "output_table" }]
}
```

Send both:

```bash
curl -i -X POST http://localhost:9000/api/v1/lineage -H 'Content-Type: application/json' -d @smoke/start.json
curl -i -X POST http://localhost:9000/api/v1/lineage -H 'Content-Type: application/json' -d @smoke/complete.json
```

### Check

1. Both commands print `201 Created`.
2. Open <http://localhost:3000/lineage/job/smoke-test/my_first_job>. You should see `input_table → my_first_job → output_table`.

### What you learned

**Marquez only draws lines between a dataset and a job.** It never draws a line from one job straight to another. Two jobs are connected only when one writes a dataset that the other reads:

```
job A → dataset → job B
```

Remember this. It decides the design in Step 4.

### Commit

```bash
git add .
git commit -m "feat: run marquez and send a test event"
```

---

## Step 3: Run Airflow and see its first event

Airflow and Spark will share one container. You install both now, because the Spark download is large and you only want to do it once.

**File: `airflow/requirements.txt`**

```text
apache-airflow-providers-apache-spark[pyspark]==6.4.0
apache-airflow-providers-openlineage==2.20.0
apache-airflow-providers-standard==1.17.0
pyspark==4.3.0
```

**File: `airflow/Dockerfile`**

```dockerfile
FROM apache/airflow:3.3.1-python3.13

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java
ENV JAVA_HOME=/opt/java

ADD --chmod=755 https://repo1.maven.org/maven2/io/openlineage/openlineage-spark_2.13/1.55.0/openlineage-spark_2.13-1.55.0.jar /opt/jars/openlineage-spark.jar

USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==3.3.1" -r /tmp/requirements.txt
```

A Dockerfile is a recipe for building an image. From top to bottom, this one:

1. Starts from the official Airflow image.
2. Installs Java, because Spark needs it.
3. Downloads the OpenLineage plugin for Spark. The `2.13` in its name is the version of Scala, the language Spark is written in, and it must match your Spark. You use this plugin in Step 7. `--chmod=755` lets the `airflow` user open the folder it is saved in.
4. Installs the Python packages. Repeating `apache-airflow==3.3.1` stops pip from changing the Airflow version.

Now add Airflow to `compose.yml`. Paste this **after the `marquez-web` block and before the last `volumes:` line**. Keep the indentation, because YAML depends on it.

**Add to `compose.yml`:**

```yaml
  airflow:
    build: ./airflow
    command: standalone
    user: "${AIRFLOW_UID:-50000}:0"
    environment:
      AIRFLOW__CORE__LOAD_EXAMPLES: "false"
      AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS: "true"
      AIRFLOW__OPENLINEAGE__NAMESPACE: lineage-poc
      AIRFLOW__OPENLINEAGE__TRANSPORT: >-
        {"type": "composite", "transports": [
          {"type": "http", "url": "http://marquez-api:9000", "endpoint": "api/v1/lineage"},
          {"type": "file", "log_file_path": "/opt/events/airflow-events.jsonl", "append": true}
        ]}
    ports:
      - "127.0.0.1:8080:8080"
    volumes:
      - ./airflow/dags:/opt/airflow/dags
      - ./data:/opt/data
      - ./events:/opt/events
    depends_on:
      - marquez-api
```

What to notice:

- **`standalone`** runs all of Airflow in one container. It is good for learning and wrong for production.
- **`SIMPLE_AUTH_MANAGER_ALL_ADMINS`** turns off the login. It is only acceptable because the port is limited to your computer.
- **`TRANSPORT`** says where to send events. `composite` means several places: Marquez, and a file you can read yourself. The file shows exactly what was sent when a graph looks wrong.
- **`volumes`** shares your folders with the container. Your `./data` folder appears inside it as `/opt/data`.

Write the smallest possible DAG.

**File: `airflow/dags/hello_dag.py`**

```python
from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="hello",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
) as dag:
    BashOperator(task_id="say_hello", bash_command="echo hello lineage")
```

`schedule=None` means it runs only when you ask.

Build and start. **The first build downloads more than 450 MB for Spark**, so on a slow connection it can take many minutes with little output. Later builds reuse it.

```bash
docker compose up -d --build
```

Wait about 30 seconds, then run the DAG:

```bash
docker compose exec airflow airflow dags unpause hello
docker compose exec airflow airflow dags trigger hello
```

New DAGs start paused, so you unpause them once. If you see `DagNotFound`, Airflow is still starting. Wait a little and try again.

### Check

1. This prints `success` after a few seconds:

   ```bash
   docker compose exec airflow airflow dags list-runs hello
   ```

   You can also watch it at <http://localhost:8080>.

2. Airflow wrote events to your file. This prints a number above 0:

   ```bash
   grep -c eventType events/airflow-events.jsonl
   ```

3. At <http://localhost:3000>, open **Jobs** and choose the `lineage-poc` namespace. You should see `hello` and `hello.say_hello`.

### What you learned

The `hello` jobs have no graph around them. Airflow reported that a task ran, but `echo` doesn't read or write data, so there is nothing to connect.

### Commit

```bash
git add .
git commit -m "feat: run airflow and send its events to marquez"
```

---

## Step 4: Write the ingest task

You might expect this graph:

```
input → Airflow → Spark → output
```

Step 2 showed why it can't exist: there is no dataset between Airflow and Spark. So give Airflow a real piece of work that creates one. The **ingest** task checks the raw file and copies it to a `staged` folder, and Spark will read the staged copy.

This isn't a trick to improve the picture. Real pipelines do this so bad files are rejected before expensive processing begins.

Delete the practice DAG:

```bash
rm airflow/dags/hello_dag.py
```

**File: `airflow/dags/customers_dag.py`**

```python
import csv
import shutil
from datetime import datetime
from pathlib import Path

from airflow.sdk import DAG, task
from openlineage.client.event_v2 import Dataset

RAW = "/opt/data/raw/customers.csv"
STAGED = "/opt/data/staged/customers.csv"
EXPECTED_COLUMNS = ["id", "first_name", "last_name", "email"]

with DAG(
    dag_id="customers",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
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

    ingest()
```

What to notice:

- **`@task`** turns a normal Python function into an Airflow task.
- **`inlets` and `outlets`** tell OpenLineage what the task reads and writes. Airflow can't work this out from ordinary Python code, so you declare it.
- **The dataset name matters.** Spark names a local file with the namespace `file` and its full path. You use exactly the same name here. If they differed by one character, Marquez would show two separate datasets and the chain would break.

Airflow looks for new DAG files every so often. Restart it to pick this one up now:

```bash
docker compose restart airflow
```

Wait about 30 seconds, then:

```bash
docker compose exec airflow airflow dags unpause customers
docker compose exec airflow airflow dags trigger customers
```

### Check

1. `docker compose exec airflow airflow dags list-runs customers` shows `success`.
2. `cat data/staged/customers.csv` shows your five customers.
3. Open <http://localhost:3000/lineage/job/lineage-poc/customers.ingest>. You should see `raw → customers.ingest → staged`.

Half of the chain is done.

### Commit

```bash
git add .
git commit -m "feat: add ingest task with dataset lineage"
```

---

## Step 5: Write the Spark job and run it alone

Run the Spark job by itself first, without Airflow starting it and without lineage. If it fails here, the problem is in your Spark code.

**File: `spark/jobs/map_customers.py`**

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

STAGED = "/opt/data/staged/customers.csv"
OUTPUT = "/opt/data/output/customers_mapped"

spark = SparkSession.builder.appName("customers_mapper").getOrCreate()

customers = (
    spark.read
    .option("header", True)
    .schema("id INT, first_name STRING, last_name STRING, email STRING")
    .csv(STAGED)
)

mapped = customers.select(
    F.col("id"),
    F.concat_ws(" ", F.col("first_name"), F.col("last_name")).alias("full_name"),
    F.sha2(F.col("email"), 256).alias("email_hash"),
)

mapped.write.mode("overwrite").parquet(OUTPUT)

spark.stop()
```

It reads the staged file, makes three columns, and saves them as Parquet, a file format made for data tools:

| Output column | How it is made |
|---|---|
| `id` | Copied |
| `full_name` | First and last name joined with a space |
| `email_hash` | The email turned into a fixed code, so the address isn't readable |

What to notice:

- **`.schema(...)`** states the column types. If you let Spark guess them with `inferSchema`, it reads the file an extra time, and that extra read can show up as an unwanted job in your lineage.
- **There is no lineage code here.** You add lineage through settings, so the job stays simple.
- **`mode("overwrite")`** replaces the old output, so running it twice is safe.

The container needs to see your `spark` folder. In `compose.yml`, find the `volumes:` list **inside the `airflow` block** and add one line under `./airflow/dags`:

**Add to the airflow `volumes` in `compose.yml`:**

```yaml
      - ./spark:/opt/spark-app
```

Apply the change and run the job:

```bash
docker compose up -d
docker compose exec airflow spark-submit --master 'local[*]' /opt/spark-app/jobs/map_customers.py
```

`local[*]` means "run Spark inside this container, using all its processors". Spark prints many log lines, which is normal.

### Check

Read the result:

```bash
docker compose exec airflow python -c "
from pyspark.sql import SparkSession
spark = SparkSession.builder.master('local[*]').getOrCreate()
spark.read.parquet('/opt/data/output/customers_mapped').show()
"
```

You should see a table with `id`, `full_name` and `email_hash`, and five rows.

### Commit

```bash
git add .
git commit -m "feat: add spark job that maps customers"
```

---

## Step 6: Let Airflow start the Spark job

Airflow needs to know where Spark is. That information is called a **connection**. In `compose.yml`, add two lines inside the `airflow` block's `environment:`, under `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS`:

**Add to the airflow `environment` in `compose.yml`:**

```yaml
      AIRFLOW_CONN_SPARK_LOCAL: '{"conn_type": "spark", "host": "local[*]"}'
      AIRFLOW__OPENLINEAGE__SPARK_INJECT_PARENT_JOB_INFO: "true"
```

- The first line creates a connection called `spark_local`. Airflow takes the name from the end of the variable.
- The second makes Airflow tell Spark which task started it. That link is stored in the event details, not drawn as a line.

Now make three changes to `airflow/dags/customers_dag.py`.

**1. Add this import** above `from airflow.sdk import DAG, task`:

```python
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
```

**2. Delete the last line**, `    ingest()`.

**3. Add this at the end of the file.** It is indented four spaces because it belongs inside the `with DAG(...)` block:

```python
    map_customers = SparkSubmitOperator(
        task_id="map_customers",
        conn_id="spark_local",
        application="/opt/spark-app/jobs/map_customers.py",
    )

    ingest() >> map_customers
```

`>>` means "then". Spark starts only if ingest succeeds.

Apply the changes and wait about 30 seconds. `--force-recreate` gives you a fresh Airflow container, so you need to unpause the DAG again:

```bash
docker compose up -d --force-recreate airflow
```

```bash
docker compose exec airflow airflow dags unpause customers
docker compose exec airflow airflow dags trigger customers
```

### Check

1. `docker compose exec airflow airflow dags list-runs customers` shows `success`. This run takes longer because Spark has to start.
2. Refresh <http://localhost:3000/lineage/job/lineage-poc/customers.ingest>. The graph still stops at `staged`.

That is expected. Spark ran, but nobody has told it to report anything. That is the next step.

### Commit

```bash
git add .
git commit -m "feat: start the spark job from airflow"
```

---

## Step 7: Turn on lineage in Spark

Spark lets plugins listen to what it does. The OpenLineage plugin you downloaded in Step 3 is one of these listeners. You turn it on with a settings file.

**File: `spark/conf/spark-defaults.conf`**

```properties
spark.jars                                             /opt/jars/openlineage-spark.jar
spark.extraListeners                                   io.openlineage.spark.agent.OpenLineageSparkListener
spark.openlineage.namespace                            lineage-poc
spark.openlineage.transport.type                       composite
spark.openlineage.transport.transports.marquez.type    http
spark.openlineage.transport.transports.marquez.url     http://marquez-api:9000
spark.openlineage.transport.transports.log.type        file
spark.openlineage.transport.transports.log.location    /opt/events/spark-events.jsonl
```

The first two lines load the plugin and turn it on. The rest match what you did for Airflow: send events to Marquez and to a file.

Tell Spark where this file is. Add one more line to the `airflow` block's `environment:` in `compose.yml`, under the line you added last:

**Add to the airflow `environment` in `compose.yml`, below the previous lines:**

```yaml
      SPARK_CONF_DIR: /opt/spark-app/conf
```

Apply it, wait about 30 seconds, and run the DAG:

```bash
docker compose up -d
```

```bash
docker compose exec airflow airflow dags unpause customers
docker compose exec airflow airflow dags trigger customers
```

### Check

When the run shows `success`, open:

<http://localhost:3000/lineage/dataset/file/%2Fopt%2Fdata%2Foutput%2Fcustomers_mapped>

(`%2F` is how `/` is written inside a web address.)

You should see the full chain, with three datasets and two jobs:

![Full lineage graph](guide-images/graph.png)

The Spark job has a long name that starts with `customers_mapper.execute_insert_into_hadoop_fs_relation_command`. Spark builds it from your app name, the kind of write, and the output folder.

### Understand the extra names in the Jobs list

The **Jobs** page also lists `customers`, `customers.map_customers` and `customers_mapper`. These are the DAG, the task that starts Spark, and the Spark application. They have no datasets of their own, so they don't appear in the graph.

**Where unwanted nodes come from:** this POC writes files because it keeps the graph clean. When Spark writes to a database such as Postgres, it runs an extra inner query, and that query is reported as a separate job named something like `deserialize_to_object`. If you see one, first look for an unusual read or write in your job.

### Commit

```bash
git add .
git commit -m "feat: send spark lineage to marquez"
```

---

## Step 8: Show how each column was made

Marquez already knows which columns connect. Open:

<http://localhost:3000/datasets/column-level/file/%2Fopt%2Fdata%2Foutput%2Fcustomers_mapped>

![Column lineage in Marquez](guide-images/column-lineage.png)

You can see that `full_name` comes from `first_name` and `last_name`, but not **how**. Ask the plugin to include that by adding one line to the end of the settings file.

**Add to `spark/conf/spark-defaults.conf`:**

```properties
spark.openlineage.columnLineage.descriptionsEnabled    true
```

Spark reads this file each time a job starts, so you don't need to restart anything:

```bash
docker compose exec airflow airflow dags trigger customers
```

### Check

The website draws the lines but may not show the descriptions, so ask the API. Wait for `success`, then:

```bash
curl -s 'http://localhost:9000/api/v1/namespaces/file/datasets/%2Fopt%2Fdata%2Foutput%2Fcustomers_mapped' \
  | docker compose exec -T airflow python -m json.tool \
  | grep '"description": "'
```

You should see the real logic from your Spark job:

```
"description": "id"
"description": "concat_ws(' ', first_name, last_name) AS full_name"
"description": "sha2(CAST(email AS BINARY), 256) AS email_hash"
```

Some lines can appear more than once, because `full_name` has two source columns. Nobody typed these descriptions. If someone changes the job, the next run updates them.

### Commit

```bash
git add .
git commit -m "feat: include column expressions in lineage"
```

---

## Step 9: Break it on purpose

A POC that has only seen perfect input hasn't proved much. In `data/raw/customers.csv`, change the word `email` in the **first line** to `mail`, save, and run the DAG again:

```bash
docker compose exec airflow airflow dags trigger customers
```

### Check

1. The newest run shows `failed`.
2. Find out why:

   ```bash
   docker compose exec airflow bash -c "grep -rhoE 'Expected columns[^\"]*' /opt/airflow/logs | head -1"
   ```

   ```
   Expected columns ['id', 'first_name', 'last_name', 'email'], got ['id', 'first_name', 'last_name', 'mail']
   ```

3. Spark never started, so the last good output wasn't touched.

Put your file back and run it once more. It should succeed:

```bash
git restore data/raw/customers.csv
docker compose exec airflow airflow dags trigger customers
```

---

## Step 10: Make it work for a stranger

"It works on my machine" is not finished. Your machine has files and settings that others don't.

### Write the README

The README is the first thing people see. It should answer: what is this, how do I run it, and how do I know it worked?

**File: `README.md`**

````markdown
# Data lineage POC

Shows where data comes from and how it changes, using Airflow, Spark, OpenLineage and Marquez.

```
raw customers.csv → Airflow "ingest" task → staged customers.csv → Spark job → customers_mapped
```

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

## Stop it

```bash
docker compose down       # stop, keep the lineage history
docker compose down -v    # stop and delete the lineage history
```

## Limits

- For local use only: there is no login and the passwords are simple.
- Spark runs in local mode, not on a cluster.
- Lineage covers datasets and columns, not individual rows.
````

Commit it:

```bash
git add .
git commit -m "docs: add readme"
```

### Test it like a stranger

This is the most important check in the guide. Stop your project, clone it to a new folder, and follow **only your README**.

```bash
docker compose down -v
git clone . ../lineage-poc-test
cd ../lineage-poc-test
```

Now follow the README. If you have to do anything it doesn't mention, fix the README or the project, commit, and test again.

A clone contains only what you committed. If a needed file was ignored by mistake, this is where you find out, and not your reader.

When it works, clean up and go back:

```bash
docker compose down -v
cd ../lineage-poc
```

You can then delete the `lineage-poc-test` folder.

### Check for secrets

Anything you push can be copied, even if you delete it later. List every file that will be uploaded:

```bash
git ls-files
```

Make sure there is no `.env`, real password or real data. The passwords in `compose.yml` are acceptable only because they protect nothing outside your computer.

### Push to GitHub

1. On GitHub, create a new **empty** repository named `lineage-poc`. Don't let it add a README.
2. Connect and push, using your own username:

   ```bash
   git remote add origin https://github.com/YOUR-USERNAME/lineage-poc.git
   git push -u origin main
   ```

### Go back to Step 0

Look at your four success points. Can you show each one? If yes, the POC has answered its question and is finished. New ideas belong in a new plan.

---

## Troubleshooting

Start with these two commands. They answer most questions:

```bash
docker compose ps
docker compose logs --tail 50 airflow
```

| What you see | Likely cause | What to do |
|---|---|---|
| `Cannot connect to the Docker daemon` | Docker isn't running | Start Docker Desktop |
| `port is already allocated` | Another program uses 3000, 8080 or 9000 | Stop it, or change the **middle** number, for example `127.0.0.1:8081:8080` |
| The build seems stuck at `pyspark` | It is a very large download | Wait. If it fails, run the command again |
| `DagNotFound` | Airflow is still starting, or your DAG has an error | Wait 30 seconds, then run `docker compose exec airflow airflow dags list-import-errors` |
| A run stays `queued` | The DAG is paused | Run the `unpause` command |
| `Permission denied` on `/opt/data` or `/opt/events` | Linux folder ownership | Create `.env` as in Step 1, then `docker compose up -d --force-recreate airflow` |
| Two graphs that don't connect | The dataset names differ | Compare the names in `events/airflow-events.jsonl` and `events/spark-events.jsonl`. They must match exactly |
| Airflow is in the graph, Spark isn't | The plugin isn't loaded | Check `SPARK_CONF_DIR` in `compose.yml`, and that `events/spark-events.jsonl` exists |
| Old jobs still appear | Marquez keeps history | `docker compose down -v` deletes it so you can start fresh |

## What this POC does not do

Be open about limits. It helps others trust the parts that do work.

- **Column lineage starts at the staged file.** Ingest makes an exact copy and reports datasets, not columns, so the raw file shows no columns in Marquez.
- **No row tracking.** You can't ask which source row made an output row. OpenLineage has no standard way to describe that.
- **Spark runs in local mode.** A Spark cluster or Spark Connect needs different settings and its own test.
- **Airflow's own history is temporary.** It lives inside the container and is lost when the container is recreated. The lineage in Marquez is kept until you run `docker compose down -v`.
- **Not secure enough for production.** There is no login and the passwords are simple.
