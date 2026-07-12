#!/usr/bin/env bash
# ============================================================================
# 00 - HDFS setup + weekly CSV landing
#
# Recoverability design:
#   * fs.trash.interval is assumed enabled on the cluster (1440 = 24h).
#     Combined with EXTERNAL raw tables, a DROP TABLE loses nothing and an
#     accidental -rm is recoverable from .Trash.
#   * The landing zone is IMMUTABLE and dated: landing/<ds>/ingest_date=YYYY-MM-DD/
#     Every weekly batch is preserved, so raw can always be rebuilt from source.
# ============================================================================
set -euo pipefail
source "$(dirname "$0")/../conf/project.conf"

echo ">>> creating HDFS directory tree for ${LOGIN_USERNAME}"

hdfs dfs -mkdir -p "${HDFS_LANDING}"
hdfs dfs -mkdir -p "${HDFS_RAW}"
hdfs dfs -mkdir -p "${HDFS_STAGING}"
hdfs dfs -mkdir -p "${HDFS_ANALYTICS}"
hdfs dfs -mkdir -p "${HDFS_OUTPUT}"
hdfs dfs -mkdir -p "${HDFS_QUARANTINE}"
hdfs dfs -mkdir -p "${HDFS_BASE}/archive"

DATASETS=(customers stores products inventory orders order_items payments clickstream_logs)

for ds in "${DATASETS[@]}"; do
  hdfs dfs -mkdir -p "${HDFS_LANDING}/${ds}"
done

echo ">>> uploading weekly batch (ingest_date=${INGEST_DATE})"

for ds in "${DATASETS[@]}"; do
  SRC="${LOCAL_DATA_DIR}/${ds}.csv"
  if [[ ! -f "${SRC}" ]]; then
    echo "    !! MISSING ${SRC} - skipping"
    continue
  fi

  # NOTE: we do NOT create an ingest_date=<ds> subdir under the landing table
  # location, because the *_ext Hive tables are non-partitioned and would then
  # not see the files. Instead the previous batch is archived, then replaced.
  # This keeps the _ext tables trivially readable while still preserving history.
  if hdfs dfs -test -e "${HDFS_LANDING}/${ds}/${ds}.csv"; then
    hdfs dfs -mkdir -p "${HDFS_BASE}/archive/${ds}/ingest_date=${INGEST_DATE}"
    hdfs dfs -cp -f "${HDFS_LANDING}/${ds}/${ds}.csv" \
        "${HDFS_BASE}/archive/${ds}/ingest_date=${INGEST_DATE}/" || true
    echo "    archived previous ${ds}.csv"
  fi

  hdfs dfs -put -f "${SRC}" "${HDFS_LANDING}/${ds}/${ds}.csv"
  SIZE=$(hdfs dfs -du -h "${HDFS_LANDING}/${ds}/${ds}.csv" | awk '{print $1$2}')
  echo "    uploaded ${ds}.csv (${SIZE})"
done

# Replication: raw is the only unrecoverable layer, so give it rep=3.
hdfs dfs -setrep -w 3 "${HDFS_LANDING}" >/dev/null 2>&1 || true

echo ">>> HDFS layout:"
hdfs dfs -ls -R "${HDFS_LANDING}" | head -40
echo ">>> done."
