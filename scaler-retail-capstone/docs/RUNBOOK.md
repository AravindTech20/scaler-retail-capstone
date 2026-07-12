# Runbook

## Prerequisites
Hadoop 3.x (HDFS + YARN), Hive 3.x (HiveServer2 on :10000), Spark 3.x with Hive
support, Python 3.8+.

## First run

```bash
vim conf/project.conf              # set LOGIN_USERNAME  <-- the only edit needed

# get the data: either download the 8 CSVs into ./data/ ...
#   https://drive.google.com/drive/u/0/folders/1oPBELdKx2gcZ6Uamur45729EXIt7j716
# ... or generate an equivalent defect-seeded set:
python scripts/generate_sample_data.py

bash scripts/99_run_all.sh         # or run 00..04 individually
```

## Verify without a cluster

```bash
python -m pytest tests/ -v         # 12 unit tests on the transform rules
python scripts/run_local.py        # full pipeline on local[*] Spark
```

`run_local.py` imports the **same** functions the cluster jobs call, so a green
local run means the logic is sound before you burn YARN containers.

## Weekly incremental run

Drop the new CSVs in `./data/`, then:

```bash
bash scripts/00_setup_hdfs.sh      # archives previous batch, lands the new one
bash scripts/99_run_all.sh
```

`partitionOverwriteMode=dynamic` means an overwrite touches only the partitions
present in the incoming batch — history is not destroyed.

## Recovering a dropped raw table

Because raw is EXTERNAL, the data is still in HDFS. Re-create the metadata:

```bash
beeline -u jdbc:hive2://localhost:10000/default \
  --hiveconf DB_RAW=${DB_RAW} \
  --hiveconf HDFS_RAW=${HDFS_RAW} \
  --hiveconf HDFS_LANDING=${HDFS_LANDING} \
  --hiveconf HDFS_QUARANTINE=${HDFS_QUARANTINE} \
  -f sql/01_raw_layer.hql

# partitioned tables also need their partitions re-registered:
beeline -u jdbc:hive2://localhost:10000/${DB_RAW} -e "
  MSCK REPAIR TABLE orders;
  MSCK REPAIR TABLE clickstream_logs;"
```

No re-ingestion. No data loss.

If a file was deleted with `hdfs dfs -rm` (not `-skipTrash`), recover it from
`.Trash`, or re-land it from `{HDFS_BASE}/archive/<dataset>/ingest_date=.../`.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Raw table has rows but all values NULL | `skip.header.line.count` missing, or wrong SerDe | check the `*_ext` DDL |
| `Dynamic partition strict mode` error | dynamic partitioning not enabled | `SET hive.exec.dynamic.partition.mode=nonstrict;` |
| Spark can't see Hive tables | `enableHiveSupport()` missing, or `hive-site.xml` not on the classpath | copy `hive-site.xml` into `$SPARK_HOME/conf/` |
| `ModuleNotFoundError: src.utils` on executors | package not shipped | `--py-files /tmp/src.zip` (the scripts do this) |
| Fact table has duplicates | multiple payment rows per order | already handled — see `build_fact_sales` |
| `CANNOT_ACCEPT_OBJECT_IN_TYPE` on `DecimalType` | passing a Python `float` into a Decimal column | use `Decimal("0.00")` |
| Business output is 200 part-files | forgot `coalesce(1)` | use `write_single_csv` |
