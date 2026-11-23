# Replica of auto-mapping-etl's Airflow image: slim base + the locked runtime
# dependencies (requirements/runtime.txt). No JVM: Spark runs on the Spark Connect
# cluster. Trimmed: no application wheel or code (DAGs are bind-mounted).
ARG AIRFLOW_VERSION=3.0.0
ARG PYTHON_VERSION=3.12
FROM apache/airflow:slim-${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ENV AIRFLOW_HOME=/opt/airflow
ENV PYTHONPATH=/opt/airflow

# Locked dependencies; regenerate with requirements/compile.sh.
COPY requirements/runtime.txt /opt/requirements/runtime.txt
RUN pip install --no-cache-dir -r /opt/requirements/runtime.txt && pip check
