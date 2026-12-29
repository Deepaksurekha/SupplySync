
FROM apache/airflow:3.4.1

USER root

# Install Java 21 for PySpark
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

USER airflow

# Install SupplySync data engineering libraries
RUN pip install --no-cache-dir \
    pandas==2.2.3 \
    pyspark==4.3.0 \
    delta-spark==4.5.0
