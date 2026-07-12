#!/usr/bin/env bash
# ============================================================================
# 04 - Business outputs -> {login}_analytics_output/
# ============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."
source conf/project.conf

zip -q -r /tmp/src.zip src -x "*.pyc" "*__pycache__*"

spark-submit \
  --master "${SPARK_MASTER}" \
  --deploy-mode "${SPARK_DEPLOY_MODE}" \
  --name "Business_Outputs_${LOGIN_USERNAME}" \
  --num-executors "${SPARK_EXECUTORS}" \
  --executor-memory "${SPARK_EXECUTOR_MEM}" \
  --executor-cores "${SPARK_EXECUTOR_CORES}" \
  --driver-memory "${SPARK_DRIVER_MEM}" \
  --properties-file conf/spark-defaults.conf \
  --py-files /tmp/src.zip \
  --files conf/project.conf \
  src/analytics/business_outputs.py

echo ">>> business outputs at ${HDFS_OUTPUT}:"
hdfs dfs -ls "${HDFS_OUTPUT}"
