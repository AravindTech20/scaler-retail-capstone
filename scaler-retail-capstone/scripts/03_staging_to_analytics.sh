#!/usr/bin/env bash
# ============================================================================
# 03 - PROBLEM STATEMENT 3 : Spark on YARN, staging -> star schema
# ============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."
source conf/project.conf

zip -q -r /tmp/src.zip src -x "*.pyc" "*__pycache__*"

spark-submit \
  --master "${SPARK_MASTER}" \
  --deploy-mode "${SPARK_DEPLOY_MODE}" \
  --name "PS3_Staging_To_Analytics_${LOGIN_USERNAME}" \
  --num-executors "${SPARK_EXECUTORS}" \
  --executor-memory "${SPARK_EXECUTOR_MEM}" \
  --executor-cores "${SPARK_EXECUTOR_CORES}" \
  --driver-memory "${SPARK_DRIVER_MEM}" \
  --properties-file conf/spark-defaults.conf \
  --py-files /tmp/src.zip \
  --files conf/project.conf \
  src/analytics/staging_to_analytics.py

echo ">>> [PS-3] star schema:"
beeline -u "jdbc:hive2://localhost:10000/${DB_ANALYTICS}" --outputformat=table -e "
  SHOW TABLES;
  SELECT COUNT(*) AS fact_rows FROM fact_sales_analytics;
  SHOW PARTITIONS fact_sales_analytics;
"
