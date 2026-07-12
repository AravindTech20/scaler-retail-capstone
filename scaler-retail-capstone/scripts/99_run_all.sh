#!/usr/bin/env bash
# Full pipeline, end to end.
set -euo pipefail
D="$(dirname "$0")"
bash "${D}/00_setup_hdfs.sh"
bash "${D}/01_load_raw.sh"
bash "${D}/02_raw_to_staging.sh"
bash "${D}/03_staging_to_analytics.sh"
bash "${D}/04_business_outputs.sh"
echo ">>> PIPELINE COMPLETE"
