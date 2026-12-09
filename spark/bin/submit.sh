#!/usr/bin/env bash
# Submit a PySpark job from Airflow (client mode: the driver runs in the scheduler container).
set -euo pipefail
exec spark-submit \
  --master "${SPARK_MASTER_URL}" \
  --name "$(basename "$1" .py)" \
  --conf spark.driver.host=airflow-scheduler \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.driver.memory=768m \
  --conf spark.executor.memory=768m \
  --conf spark.executor.cores=2 \
  --conf spark.sql.session.timeZone=Europe/Berlin \
  --conf spark.sql.shuffle.partitions=8 \
  --jars /opt/jars/postgresql-42.7.4.jar \
  "$@"
