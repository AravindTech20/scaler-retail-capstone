#!/usr/bin/env bash
# ============================================================================
# 01 - PROBLEM STATEMENT 1 : build {login}_raw and load it
# ============================================================================
set -euo pipefail
source "$(dirname "$0")/../conf/project.conf"
SQL_DIR="$(dirname "$0")/../sql"

HIVEVARS=(
  --hiveconf "DB_RAW=${DB_RAW}"
  --hiveconf "HDFS_RAW=${HDFS_RAW}"
  --hiveconf "HDFS_LANDING=${HDFS_LANDING}"
  --hiveconf "HDFS_QUARANTINE=${HDFS_QUARANTINE}"
)

echo ">>> [PS-1] creating raw layer DDL"
beeline -u "jdbc:hive2://localhost:10000/default" \
        "${HIVEVARS[@]}" -f "${SQL_DIR}/01_raw_layer.hql"

echo ">>> [PS-1] loading _ext -> typed ORC raw tables"
beeline -u "jdbc:hive2://localhost:10000/default" \
        "${HIVEVARS[@]}" -f "${SQL_DIR}/02_raw_load.hql"

echo ">>> [PS-1] row counts"
beeline -u "jdbc:hive2://localhost:10000/${DB_RAW}" --outputformat=table -e "
  SELECT 'customers'        AS tbl, COUNT(*) AS rows FROM customers
  UNION ALL SELECT 'stores',           COUNT(*) FROM stores
  UNION ALL SELECT 'products',         COUNT(*) FROM products
  UNION ALL SELECT 'inventory',        COUNT(*) FROM inventory
  UNION ALL SELECT 'orders',           COUNT(*) FROM orders
  UNION ALL SELECT 'order_items',      COUNT(*) FROM order_items
  UNION ALL SELECT 'payments',         COUNT(*) FROM payments
  UNION ALL SELECT 'clickstream_logs', COUNT(*) FROM clickstream_logs;
"
echo ">>> [PS-1] done."
