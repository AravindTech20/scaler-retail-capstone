# Scaler Retail Pvt. Ltd. — Data Engineering Capstone

End-to-end batch data platform on **HDFS + Hive + Spark (YARN)** implementing a
three-layer Medallion architecture for a multi-channel Indian retailer.

```
CSV (weekly drop)
      │
      ▼
 [ HDFS landing ]  /user/${LOGIN}/landing/<dataset>/ingest_date=YYYY-MM-DD/
      │
      ▼
 PS-1  RAW LAYER      ${LOGIN}_raw        External • ORC/Parquet • as-received, typed
      │
      ▼
 PS-2  STAGING LAYER  ${LOGIN}_staging    Managed  • Parquet+Snappy • cleaned, enriched
      │
      ▼
 PS-3  ANALYTICS      ${LOGIN}_analytics  Managed  • Star schema • Parquet+Snappy
      │
      ▼
      Business outputs → /user/${LOGIN}/${LOGIN}_analytics_output/
```

## Repository layout

| Path | Purpose |
|---|---|
| `conf/project.conf` | Single source of truth — set `LOGIN_USERNAME` here |
| `scripts/` | Orchestration shell scripts (`00`→`04`) |
| `sql/` | Hive DDL for raw, staging, analytics |
| `src/ingestion/` | HDFS load + raw Hive load |
| `src/transform/` | PS-2: raw → staging PySpark job |
| `src/analytics/` | PS-3: staging → star schema + business queries |
| `src/utils/` | Shared Spark session, config, data-quality helpers |
| `docs/` | Design decisions, ERD, DQ report |

## Quickstart

```bash
git clone <this-repo> && cd scaler-retail-capstone
vim conf/project.conf                 # set LOGIN_USERNAME
bash scripts/00_setup_hdfs.sh
bash scripts/01_load_raw.sh           # PS-1
bash scripts/02_raw_to_staging.sh     # PS-2
bash scripts/03_staging_to_analytics.sh # PS-3
bash scripts/04_business_outputs.sh   # writes ${LOGIN}_analytics_output/
```

## Design decisions (short form — full rationale in `docs/DESIGN.md`)

| Requirement | Decision |
|---|---|
| Prevent table data loss | Raw tables are **EXTERNAL** — `DROP TABLE` removes metadata only, HDFS files survive |
| Recoverable after deletion | External raw + Hive **Trash** (`fs.trash.interval=1440`) + immutable dated landing zones |
| File format | **ORC (raw)** for cheap columnar reads & predicate pushdown; **Parquet+Snappy (staging/analytics)** for Spark-native compatibility |
| Partitioning | `orders`/`fact_sales` by date (`order_date` → `year`/`month`); `clickstream` by `event_date` — date is the dominant filter predicate and gives even, non-explosive partitions |
| Bucketing | `orders`, `order_items`, `payments` bucketed on the join key (`order_id`, 32 buckets) → map-side / bucketed joins on the highest-volume tables |
| No partition on dims | Small dimensions — partitioning would create small-file pressure |
| NULLs | `store_id` nullable by design (online orders); `failure_reason` nullable (only for failures); all `*_id` PKs enforced NOT NULL via DQ gate, not Hive constraints (Hive does not enforce) |
| Data model | Model, don't dump — raw is source-aligned, analytics is a **star schema** with surrogate keys |

## Data model (analytics layer)

```
              dim_date_analytics
                     │ date_key
                     │
dim_customer ── customer_key ─┐
dim_product  ── product_key  ─┼──► fact_sales_analytics  (partitioned by year, month)
dim_store    ── store_key    ─┘
```

Grain of the fact: **one row per order line item** (`order_id` + `product_id`).

## Business questions answered

Top Analysis · Top 10 Products by Revenue · Top 10 Customers by Spending · Top Performing Stores
Customer Insights · Repeat Customer % · CLV · AOV · Monthly Active Customers
Store Performance · Revenue per Store · Revenue per Region · Store-wise Conversion (clickstream)

## Verifying it works (no cluster needed)

```bash
pip install -r requirements.txt
python scripts/generate_sample_data.py   # 8 CSVs, deliberately seeded with defects
python -m pytest tests/ -v               # 12 unit tests on the cleaning rules
python scripts/run_local.py              # full pipeline on local[*] Spark
```

`run_local.py` imports the **same** functions the YARN jobs call, so a green run
means the logic is proven before you submit to the cluster. It checks referential
integrity from the fact to all four dimensions and asserts the fact writes as
partitioned Parquet+Snappy.

Verified output on the generated data:

```
PS-2  RAW -> STAGING
  customers    in=2050   out=2000   rejected=50   (2.44%)   <- duplicate PKs
  orders       in=12060  out=11947  rejected=113  (0.94%)   <- neg totals, bad enums, dupes
  order_items  in=29934  out=29763  rejected=171  (0.57%)   <- qty<=0, null product_id
  payments     in=12060  out=11979  rejected=81   (0.67%)   <- duplicate PKs
  inventory    in=900    out=667    rejected=233  (25.89%)  <- negative stock, stale snapshots

  DQ flags captured (not dropped):
    orders   orphan customer FK        : 19
    payments amount != order total     : 67
    inventory needing reorder          : 45

PS-3  STAGING -> STAR SCHEMA
  [DQ PASS] fact_sales unique on ['sales_key']
  [DQ PASS] fact_sales unique on ['order_item_id']
  [RI PASS] fact -> dim_customer  orphans=0
  [RI PASS] fact -> dim_product   orphans=0
  [RI PASS] fact -> dim_store     orphans=0
  [RI PASS] fact -> dim_date      orphans=0
  fact written, Parquet+Snappy, partitions: ['year=2024', 'year=2025']
```

Note the flagged-not-dropped counts: an orphan FK and a payment/order mismatch
are *findings*, not garbage. Deleting them would hide a broken upstream feed.
See `docs/DESIGN.md` for the reasoning behind that and every other decision.

## Docs

- **`docs/DESIGN.md`** — every non-obvious choice and why (start here)
- **`docs/DATA_MODEL.md`** — ERD + star schema
- **`docs/RUNBOOK.md`** — operations, weekly runs, disaster recovery
