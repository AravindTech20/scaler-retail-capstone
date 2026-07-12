#!/usr/bin/env bash
# ============================================================================
# 02 - PROBLEM STATEMENT 2 : Spark on YARN, raw -> staging
# ============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."
source conf/project.conf

# ship the package so executors can import src.utils
zip -q -r /tmp/src.zip src -x "*.pyc" "*__pycache__*"

spark-submit \
  --master "${SPARK_MASTER}" \
  --deploy-mode "${SPARK_DEPLOY_MODE}" \
  --name "PS2_Raw_To_Staging_${LOGIN_USERNAME}" \
  --num-executors "${SPARK_EXECUTORS}" \
  --executor-memory "${SPARK_EXECUTOR_MEM}" \
  --executor-cores "${SPARK_EXECUTOR_CORES}" \
  --driver-memory "${SPARK_DRIVER_MEM}" \
  --properties-file conf/spark-defaults.conf \
  --py-files /tmp/src.zip \
  --files conf/project.conf \
  src/transform/raw_to_staging.py

echo ">>> [PS-2] staging tables:"
beeline -u "jdbc:hive2://localhost:10000/${DB_STAGING}" -e "SHOW TABLES;"
