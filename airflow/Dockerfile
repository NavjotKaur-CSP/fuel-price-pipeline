# Airflow with what the Spark driver needs: Java 17, PySpark (same version as the
# Spark cluster) and the PostgreSQL JDBC driver for loading the warehouse.
FROM apache/airflow:2.10.5-python3.10

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless \
 && apt-get clean && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /opt/jars \
 && curl -fsSL -o /opt/jars/postgresql-42.7.4.jar \
      https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar \
 && chmod 644 /opt/jars/*.jar
ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow
RUN pip install --no-cache-dir "apache-airflow==2.10.5" "pyspark==3.5.6"
