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
