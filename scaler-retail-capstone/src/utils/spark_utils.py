"""
Shared helpers: SparkSession factory, config loading, logging, DQ primitives.
Every job imports from here so behaviour is identical across the pipeline.
"""
from __future__ import annotations

import logging
import os
import re
import sys
from typing import Dict, Iterable, List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# --------------------------------------------------------------------------- #
# Logging
# --------------------------------------------------------------------------- #
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)-24s | %(message)s",
    stream=sys.stdout,
)


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)


LOG = get_logger("spark_utils")


# --------------------------------------------------------------------------- #
# Config
# --------------------------------------------------------------------------- #
def load_conf(path: str = "conf/project.conf") -> Dict[str, str]:
    """
    Parse the shell-style conf file so Python and bash share one source of truth.
    Handles `export KEY="value"` and ${VAR} interpolation.
    """
    conf: Dict[str, str] = {}
    if not os.path.exists(path):
        # allow env-var override when running via spark-submit --files
        LOG.warning("conf file %s not found, falling back to environment", path)
        for k in ("LOGIN_USERNAME", "DB_RAW", "DB_STAGING", "DB_ANALYTICS",
                  "HDFS_OUTPUT", "HDFS_STAGING", "HDFS_ANALYTICS"):
            if k in os.environ:
                conf[k] = os.environ[k]
        return conf

    pattern = re.compile(r'^\s*export\s+([A-Z_][A-Z0-9_]*)="?([^"#]*)"?')
    with open(path) as fh:
        for line in fh:
            m = pattern.match(line)
            if not m:
                continue
            key, val = m.group(1), m.group(2).strip()
            # interpolate previously-seen vars
            for prev_key, prev_val in conf.items():
                val = val.replace(f"${{{prev_key}}}", prev_val)
            conf[key] = val
    return conf


# --------------------------------------------------------------------------- #
# SparkSession
# --------------------------------------------------------------------------- #
def get_spark(app_name: str, shuffle_partitions: int = 200) -> SparkSession:
    """SparkSession on YARN with Hive support -- required by the brief."""
    spark = (
        SparkSession.builder
        .appName(app_name)
        .enableHiveSupport()                                   # <-- mandatory
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    LOG.info("SparkSession '%s' up | master=%s", app_name, spark.sparkContext.master)
    return spark


# --------------------------------------------------------------------------- #
# Data-quality primitives
# --------------------------------------------------------------------------- #
def dedupe(df: DataFrame, keys: List[str], order_by: str | None = None) -> DataFrame:
    """
    Deterministic de-duplication on a business key.

    We deliberately do NOT use .dropDuplicates(keys) -- it is non-deterministic
    about WHICH row survives. ROW_NUMBER over an explicit ordering means the
    same input always yields the same output, which matters for reproducible
    reprocessing of a weekly batch.
    """
    if order_by and order_by in df.columns:
        w = Window.partitionBy(*keys).orderBy(F.col(order_by).desc_nulls_last())
    else:
        w = Window.partitionBy(*keys).orderBy(F.lit(1))
    return (
        df.withColumn("_rn", F.row_number().over(w))
          .filter(F.col("_rn") == 1)
          .drop("_rn")
    )


def trim_all_strings(df: DataFrame) -> DataFrame:
    """Trim every StringType column. Whitespace is the #1 source of failed joins."""
    for field in df.schema.fields:
        if field.dataType.simpleString() == "string":
            df = df.withColumn(field.name, F.trim(F.col(field.name)))
    return df


def blank_to_null(df: DataFrame, cols: Iterable[str]) -> DataFrame:
    """Empty string -> real NULL, so downstream null-handling actually works."""
    for c in cols:
        if c in df.columns:
            df = df.withColumn(
                c, F.when(F.length(F.trim(F.col(c))) == 0, None).otherwise(F.col(c))
            )
    return df


def to_bool(col: str):
    """Source encodes booleans inconsistently: true/1/Y/Yes vs false/0/N/No."""
    lc = F.lower(F.trim(F.col(col)))
    return (
        F.when(lc.isin("true", "1", "y", "yes", "t"), F.lit(True))
         .when(lc.isin("false", "0", "n", "no", "f"), F.lit(False))
         .otherwise(F.lit(None).cast("boolean"))
    )


def surrogate_key(df: DataFrame, key_col: str, order_col: str) -> DataFrame:
    """
    Dense, gap-free, 1-based surrogate key.

    monotonically_increasing_id() is NOT used: it produces huge sparse values
    that depend on partition count, so the same input can yield different keys
    on different runs. row_number() over a deterministic ordering is stable.
    """
    w = Window.orderBy(F.col(order_col).asc())
    return df.withColumn(key_col, F.row_number().over(w).cast("int"))


def assert_unique(df: DataFrame, keys: List[str], label: str) -> None:
    """Fail loudly rather than write a silently-duplicated fact table."""
    total = df.count()
    distinct = df.select(*keys).distinct().count()
    if total != distinct:
        raise ValueError(
            f"[DQ FAIL] {label}: {total - distinct} duplicate rows on {keys} "
            f"(total={total}, distinct={distinct})"
        )
    LOG.info("[DQ PASS] %s unique on %s (%d rows)", label, keys, total)


def profile(df: DataFrame, label: str) -> Dict[str, int]:
    """Cheap row-count + null-count profile, printed to the driver log."""
    n = df.count()
    LOG.info("--- profile: %s | rows=%d ---", label, n)
    nulls = df.select([
        F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns
    ]).collect()[0].asDict()
    for c, v in nulls.items():
        if v:
            LOG.info("    null %-22s %8d  (%.1f%%)", c, v, 100.0 * v / max(n, 1))
    return {"rows": n, **nulls}


def write_single_csv(df: DataFrame, hdfs_path: str) -> None:
    """
    Business outputs must be readable files, not 200 part-files.
    coalesce(1) is safe here: every business output is an aggregate of at most
    a few thousand rows.
    """
    (df.coalesce(1)
       .write.mode("overwrite")
       .option("header", "true")
       .csv(hdfs_path))
    LOG.info("wrote business output -> %s", hdfs_path)
