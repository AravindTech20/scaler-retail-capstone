# Design Decisions

Every non-obvious choice in this repo, and why. This is the document to read
if you want to know *why* rather than *what*.

---

## PS-1 — Raw Layer

### Why a two-hop load (`*_ext` → typed table) instead of loading straight into a typed table?

The brief says: **"Ensure the data loss does not happen while loading this data into hive."**

This is the single most important requirement in PS-1, and the naive approach
violates it silently. If you point a Hive external table with
`price DECIMAL(12,2)` directly at a CSV, and one row has `price = "N/A"`, Hive
does **not** error. It writes `NULL` and moves on. You have lost data and you
have no record that it happened.

So:

1. **Hop 1** — land the CSV in an `EXTERNAL … STORED AS TEXTFILE` table where
   *every column is `STRING`*. A string column cannot fail to parse. Row count
   in == row count out, guaranteed.
2. **Hop 2** — `INSERT … SELECT CAST(...)` into the typed ORC table. Now every
   cast is explicit and visible, so a failed cast is something we *choose* how
   to handle rather than something that happens to us.

`OpenCSVSerde` is used on the landing tables because it handles quoted fields
containing commas — the default `LazySimpleSerDe` does not, and would shred any
`product_name` like `"Laptop, 15-inch"` into two columns.

### Why are ALL raw tables EXTERNAL?

Two of the brief's requirements are really the same requirement:

> *Table data loss should be prevented*
> *In case of table deletion, data should be recoverable*

`EXTERNAL` is the direct answer. For a **managed** table, `DROP TABLE` deletes
the metadata **and the underlying HDFS files** — unrecoverable. For an
**external** table, `DROP TABLE` deletes *only the metastore entry*. The data
sits untouched in HDFS, and the table is restored by re-running one
`CREATE EXTERNAL TABLE` statement.

Defence in depth, three layers:

| Layer | Mechanism |
|---|---|
| 1 | `EXTERNAL` tables → `DROP TABLE` cannot delete data |
| 2 | `external.table.purge = false` → explicit; Hive 3 will otherwise purge some external table types on drop |
| 3 | Immutable dated archive (`archive/<ds>/ingest_date=YYYY-MM-DD/`) + HDFS Trash → even `hdfs dfs -rm` is recoverable |

The staging and analytics layers are **managed**, deliberately. They are 100%
derived — losing them costs one job re-run, so there is no recoverability
argument, and managed keeps the lifecycle simple.

### Datatype overrides

The brief explicitly asks us to *"Identify the correct datatypes … and overwrite
the schema definition given in the table."* The given schema has real errors:

| Column | Spec says | We use | Why |
|---|---|---|---|
| `is_active` (customers, products) | `STRING` | `BOOLEAN` | It's a flag. Source encodes it as `true/false/Y/N/1/0` — normalising to a real boolean at the raw boundary means downstream never has to know that. |
| `price`, `cost_price`, `total_amount`, `amount_paid`, `item_price`, `discount_amount` | `DOUBLE` | `DECIMAL(12,2)` | **Money must never be a float.** `DOUBLE` is binary floating point: `0.1 + 0.2 != 0.3`. Summing millions of order lines accumulates drift and your revenue figures will not reconcile with finance. `DECIMAL` is exact. This is the single most consequential type decision in the project. |
| `recorder_level` | *(untyped)* | `INT` | It's a reorder threshold — compared against `quantity_available INT`. (The column is a typo for `reorder_level`; we keep the source name to stay source-aligned in raw.) |
| `line_total` | *(untyped)* | `DECIMAL(12,2)` | Money. |
| `order_source` | *(untyped)* | `STRING` | Low-cardinality label (Web/App/POS). |

### Partitioning

| Table | Partition key | Reasoning |
|---|---|---|
| `orders` | `order_date` | Highest-volume fact; date is the dominant filter predicate in *every* analytical query ("last month's revenue"). Cardinality ≈ 365/yr — large enough to prune hard, small enough not to explode into tiny files. The brief calls this out itself. |
| `clickstream_logs` | `event_date` (derived from `event_timestamp`) | Same argument, more so — it's the highest-volume table. |
| everything else | **none** | `customers`, `products`, `stores` are dimensions (thousands of rows). Partitioning them would create hundreds of KB-sized files, and the small-file problem costs the NameNode more than the pruning saves. |

**Why not partition by `city` or `category`?** Skew. Bengaluru and Mumbai would
hold 10× the rows of Bhubaneswar, so tasks reading the big partitions become
stragglers that gate the whole job. And nobody filters on city without also
filtering on date.

`order_items` gets **no** partition: it has no native date column. Deriving one
would require joining back to `orders` on every write, and it would just
duplicate the partition scheme of its parent.

### Bucketing

`orders`, `order_items`, `payments` — all `CLUSTERED BY (order_id) INTO 32 BUCKETS`.

These three tables are joined on `order_id` constantly, and they are the three
largest tables in the model. Bucketing all three on the **same key with the same
bucket count** means Hive/Spark can do a **bucketed (sort-merge) join**: bucket
*n* of one table only ever needs bucket *n* of the other, so the shuffle
disappears.

The same-count part is what makes it work. Bucketing on `order_id` with 32
buckets on one side and 64 on the other buys you nothing.

`clickstream_logs` is bucketed on `session_id` (16) instead — sessionisation
groups by session, so that's the key that matters there.

### Bad data / duplicates

| Defect | Handling |
|---|---|
| Duplicate PK | `ROW_NUMBER() OVER (PARTITION BY pk ORDER BY <recency>)`, keep `rn = 1` |
| Null/blank PK | Filtered at the `_ext` → typed hop |
| Unparseable value | Becomes `NULL` **visibly**, via an explicit `CAST` |
| Structurally bad row | → `dq_quarantine` (partitioned by `ingest_date`) |

**Why `ROW_NUMBER()` and not `DISTINCT` / `dropDuplicates()`?** Two reasons.
`DISTINCT` only removes rows that are identical on *every* column — two rows
with the same `customer_id` but a different `email` both survive, and you still
have a duplicate PK. And `dropDuplicates(["customer_id"])` is
**non-deterministic** about which row survives: it depends on partition order,
so the same input can give a different answer on a re-run. `ROW_NUMBER()` over
an explicit ordering is reproducible, which matters when you reprocess a weekly
batch.

### Data model, or just dump?

**Model.** The brief asks us to decide; the answer follows from the layers:

- **Raw** — deliberately *source-aligned*, not modelled. Its job is to be a
  faithful, immutable record of what the source sent. Modelling here would mean
  you can never re-derive a different model without re-ingesting.
- **Staging** — cleaned and conformed, still normalised.
- **Analytics** — a **star schema**. Because the questions in "Problem to Solve"
  are all `GROUP BY dimension` aggregations over a measure, and that is exactly
  the access pattern a star schema is built for.

---

## PS-2 — Staging Layer

### "Handle cancelled orders correctly" — we keep them

The instinct is to filter cancellations out. That's wrong, and it destroys
information you cannot get back: **you cannot compute a cancellation rate from a
table with no cancellations in it.** Cancellation rate is a first-class retail
KPI.

So instead of deleting, we **flag and neutralise**:

```
is_cancelled          = (order_status == 'Cancelled')
is_revenue_recognised = order_status IN ('Placed','Shipped','Delivered')
net_revenue_amount    = total_amount  WHEN is_revenue_recognised  ELSE 0
```

`total_amount` still holds the original booked value (so you can analyse *what
was lost* to cancellation), while any naive `SUM(net_revenue_amount)` is
automatically correct. The safe thing is the default; the interesting thing is
still available.

### Flag, don't delete — the general principle

The same logic drives every validation in PS-2:

| Check | Flag column | Why not just drop the row? |
|---|---|---|
| Payment ≠ order total | `amount_matches_order` | A payment/order discrepancy is *exactly* what Finance needs to see. Dropping it hides a real problem. |
| Order references a missing customer | `is_orphan_customer` | Orphan FKs mean a broken upstream feed. That's a bug report, not a row to silently discard. |
| Store order with no `store_id` | `channel_integrity_ok` | Same. |
| `line_total` ≠ computed `item_total` | `line_total_mismatch` | Tells you the source system's arithmetic is off. |

Rows are only genuinely *removed* when they are meaningless — `quantity <= 0`,
`product_id IS NULL`, `total_amount < 0`, invalid enum values. Everything else
is preserved and marked.

### `item_total` — we compute, we don't trust

The brief requires `item_total = quantity * item_price - discount_amount`.
The source *also* supplies `line_total`, which is supposed to be the same number.

We compute our own and keep the source's value only as an audit column
(`line_total_mismatch`). Deriving the measure from its components means the fact
table is internally consistent by construction, regardless of what the source
system's arithmetic did.

Guards applied first: a discount cannot be negative, and cannot exceed the gross.

### Payments: one order can have several payment rows

A failed attempt followed by a successful retry produces two payment rows for
one order. Joining that to orders naively **doubles the order's revenue**.

Resolution: collapse to the *definitive* payment per order —
`ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY is_successful DESC, payment_timestamp DESC)`.
Prefer a success; failing that, the latest attempt.

### Inventory is a snapshot, not an event stream

Inventory rows are *superseded*, not additive — yesterday's stock level for a
product at a location is not a separate fact, it's an old version of the same
fact. So we keep only the latest row per `(product_id, location_id)` and drop
snapshots older than 90 days (`STALE_INVENTORY_DAYS`).

### Overwrite mode, "used carefully"

With `spark.sql.sources.partitionOverwriteMode = dynamic` (set in
`spark_utils.get_spark`), a partitioned overwrite replaces **only the partitions
present in the incoming batch**. Without it, `mode("overwrite")` on a partitioned
table wipes the **entire table** — so re-running one week of data would destroy
two years of history. On a weekly-batch pipeline this distinction is the
difference between a routine re-run and an outage.

---

## PS-3 — Analytics Layer

### Fact grain: one row per **order line item**

The fact schema in the brief carries both a `product_key` *and* a `quantity`.
That is only coherent at line-item level — an order-level row cannot have a
single `product_key` if the order contains three different products.

Line-item grain also makes *"Top 10 Products by Revenue"* answerable directly
from the fact, with no extra join.

The consequence to be careful about: **AOV must be computed at order level**, by
first summing `net_amount` per `order_id` and *then* averaging. Averaging
`net_amount` across fact rows gives you average *line* value — a different, and
wrong, number. `business_outputs.py` does this correctly.

### Surrogate keys: `row_number()`, never `monotonically_increasing_id()`

`monotonically_increasing_id()` is the obvious-looking choice and it is a trap.
It produces huge, sparse values derived from the partition index, so:

- the same input yields **different keys on different runs** (partition count varies)
- keys are not dense, so they're useless as array offsets or for range checks

`row_number()` over a deterministic ordering (`ORDER BY <natural_key>`) gives
dense, gap-free, **reproducible** keys. Reprocessing yesterday's batch produces
byte-identical dimensions.

### The `-1` "Unknown" member

Every dimension carries a synthetic `-1` row. Fact-to-dimension joins are
`LEFT JOIN` + `COALESCE(key, -1)`.

Without this, an orphan FK on an inner join **silently deletes a real sale** from
the fact table, and your revenue is quietly wrong. With it, the sale survives and
lands on the `Unknown` member, where it's visible and countable.

For `dim_store` the `-1` member is `'ONLINE'` — online orders legitimately have
no store, and that is not an error, it's the business model. Modelling it as a
real dimension member is more honest than a `NULL`, and it means
`revenue_per_region` can show online revenue as its own line rather than dropping
it.

### `price_band` is a **category-relative** tercile

A global price cut would label every Grocery item `Low` and every Electronics
item `Premium` — technically true, analytically worthless. Within-category
terciles (`percent_rank() OVER (PARTITION BY category ORDER BY price)`) mean
"Premium" means *premium for its category*, which is the question anyone actually
asks.

### File formats

| Layer | Format | Why |
|---|---|---|
| Landing | TEXTFILE (CSV) | Source-fidelity; must be re-readable by anything |
| Raw | **ORC** + Snappy | Best compression + lightweight indexes for Hive-side reads. Raw is read by Hive far more than by Spark. |
| Staging / Fact | **Parquet** + Snappy | Spark-native; the whole staging and analytics layer is Spark. Brief explicitly requires Parquet + Snappy for the fact. |
| Dimensions | **ORC** + Snappy | Small, read via Hive and broadcast in Spark; brief permits either. |

**Why Snappy over Gzip?** Snappy is *splittable* and cheap to decompress.
Gzip compresses ~20% better but is **not splittable** — a single gzipped file
can only be read by one task, so a large table becomes single-threaded. For a
distributed query engine, splittability beats compression ratio.

### Fact partitioned by `year`, `month`

Per the brief. Two levels rather than one `order_date` level: the analytics layer
is queried in monthly/quarterly aggregates, and `year=2025/month=03/` prunes to
exactly the right ~30 files. Daily partitions here would give ~730 partitions
holding a few MB each — the small-file problem again, on the layer that is
queried most.

---

## Known limitation, stated honestly

**Store-wise conversion (business output #10).** The clickstream schema has
`location_city` but **no `store_id`**. There is no foreign key from a web event
to a physical store — and inventing one would be fabrication.

So conversion is computed at **city grain** and then attributed to the stores in
that city. Two stores in Bengaluru will show the same conversion funnel. That is
the honest limit of what this data supports, and the output column names make the
city-grain explicit rather than implying a precision that isn't there.

To fix it properly, the source would need a `store_id` (or a geo-fenced
in-store-wifi session flag) on the clickstream event.
