
# --------------------------------------------------
# Build stage: obtain the Spark distribution
# --------------------------------------------------
FROM apache/spark:4.3.0 AS spark

# --------------------------------------------------
# Runtime stage: Airflow + Spark local execution
# --------------------------------------------------
FROM apache/airflow:3.4.0-python3.12

ARG AIRFLOW_VERSION=3.4.0
ARG PYTHON_VERSION=3.12
ARG OPENLINEAGE_SPARK_VERSION=1.55.0
ARG SCALA_BINARY_VERSION=2.13

USER root

# 1. Install Java
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-21-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# 2. Copy Spark distribution
COPY --from=spark /opt/spark /opt/spark

# 3. Configure Spark environment
ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${PATH}"

# 4. Download OpenLineage Spark integration
ARG ARTIFACT_ID=openlineage-spark_${SCALA_BINARY_VERSION}
ARG JAR_NAME=${ARTIFACT_ID}-${OPENLINEAGE_SPARK_VERSION}.jar
ARG BASE_URL=https://repo1.maven.org/maven2/io/openlineage/${ARTIFACT_ID}/${OPENLINEAGE_SPARK_VERSION}

ADD --chmod=644 ${BASE_URL}/${JAR_NAME} ${SPARK_HOME}/jars/${JAR_NAME}

# 5. Register Spark configuration
COPY --chown=root:root --chmod=644 \
    spark/conf/spark-defaults.conf \
    ${SPARK_HOME}/conf/spark-defaults.conf

# 6. Install Airflow providers
USER airflow

RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    apache-airflow-providers-apache-spark \
    apache-airflow-providers-openlineage \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
