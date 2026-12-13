ARG AIRFLOW_VERSION=3.3.1
FROM apache/airflow:${AIRFLOW_VERSION}

USER root
RUN apt-get update \
&& apt-get install -y --no-install-recommends openjdk-17-jdk-headless procps postgresql-client \
&& rm -rf /var/lib/apt/lists/* \
&& ln -sfn "$(dirname "$(dirname "$(readlink -f "$(which javac)")")")" /usr/lib/jvm/current
ENV JAVA_HOME=/usr/lib/jvm/current
ENV PATH="${JAVA_HOME}/bin:${PATH}"

COPY airflow/jars/ /opt/jars/

USER airflow
COPY airflow/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt