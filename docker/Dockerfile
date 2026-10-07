FROM apache/airflow:2.9.3-python3.11

# Java is required by PySpark (Spark runs on the JVM)
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# Python packages must be installed as the airflow user, never as root
USER airflow
# Pin the dbt 1.8 stack. dbt-postgres==1.8.2 only requires dbt-core>=1.8.0a1,
# so current pip pulls dbt-core 2.0 RCs and dbt-adapters that need protobuf 6,
# which conflicts with Airflow 2.9's OpenTelemetry (protobuf 4) and ends in
# ResolutionTooDeep after a very long backtrack.
RUN pip install --no-cache-dir \
    pyspark==3.5.1 \
    dbt-core==1.8.7 \
    dbt-postgres==1.8.2 \
    dbt-adapters==1.7.0 \
    dbt-common==1.10.0 \
    boto3==1.34.131 \
    apache-airflow-providers-amazon==8.24.0 \
    apache-airflow-providers-slack==8.7.1