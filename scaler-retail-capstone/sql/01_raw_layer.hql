-- ============================================================================
-- PROBLEM STATEMENT 1 : RAW LAYER
-- ----------------------------------------------------------------------------
-- Strategy
--   * Two-hop load:  CSV -> _ext (EXTERNAL, TEXTFILE, all STRING)
--                        -> <table> (EXTERNAL, ORC+Snappy, correctly typed)
--     The _ext hop guarantees ZERO DATA LOSS: a malformed value in a typed
--     Hive external table silently becomes NULL. By landing everything as
--     STRING first we can CAST explicitly, count the failures, and quarantine
--     rows instead of losing them.
--   * ALL raw tables are EXTERNAL -> DROP TABLE removes metadata only.
--     The HDFS data survives, so the table is fully RECOVERABLE by simply
--     re-running the CREATE EXTERNAL TABLE statement.
--   * TBLPROPERTIES('external.table.purge'='false') makes the no-purge
--     behaviour explicit (Hive 3+ would otherwise purge for some table types).
--   * Datatypes OVERRIDE the spec where the spec is wrong:
--       is_active      : spec says STRING  -> BOOLEAN
--       recorder_level : untyped in spec   -> INT   (it is a reorder threshold)
--       order_source   : untyped in spec   -> STRING
--       line_total     : untyped in spec   -> DECIMAL(12,2)
--       money columns  : spec says DOUBLE  -> DECIMAL(12,2)  (no float drift)
--   * Partitioning: orders + clickstream_logs by date (dominant filter, even
--     distribution). Bucketing: on order_id (32 buckets) for the fact-ish
--     tables so the big orders<->order_items<->payments joins are bucketed.
-- ============================================================================

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.max.dynamic.partitions=10000;
SET hive.exec.max.dynamic.partitions.pernode=1000;
SET hive.enforce.bucketing=true;
SET hive.optimize.sort.dynamic.partition=true;
SET hive.exec.compress.output=true;

CREATE DATABASE IF NOT EXISTS ${hiveconf:DB_RAW}
  COMMENT 'Raw / bronze layer - source-aligned, immutable, EXTERNAL'
  LOCATION '${hiveconf:HDFS_RAW}';

USE ${hiveconf:DB_RAW};

-- ===========================================================================
-- STEP 1 : EXTERNAL "landing" tables. Everything STRING. Nothing is lost.
-- ===========================================================================

DROP TABLE IF EXISTS customers_ext;
CREATE EXTERNAL TABLE customers_ext (
  customer_id    STRING, first_name  STRING, last_name  STRING,
  email          STRING, phone_number STRING, city      STRING,
  state          STRING, signup_date STRING, customer_type STRING,
  is_active      STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar'=',', 'quoteChar'='"', 'escapeChar'='\\')
STORED AS TEXTFILE
LOCATION '${hiveconf:HDFS_LANDING}/customers'
TBLPROPERTIES ('skip.header.line.count'='1', 'external.table.purge'='false');

DROP TABLE IF EXISTS stores_ext;
CREATE EXTERNAL TABLE stores_ext (
  store_id STRING, store_name STRING, city STRING, state STRING,
  region   STRING, opening_date STRING, store_type STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar'=',', 'quoteChar'='"', 'escapeChar'='\\')
STORED AS TEXTFILE
LOCATION '${hiveconf:HDFS_LANDING}/stores'
TBLPROPERTIES ('skip.header.line.count'='1', 'external.table.purge'='false');

DROP TABLE IF EXISTS products_ext;
CREATE EXTERNAL TABLE products_ext (
  product_id STRING, product_name STRING, category STRING, sub_category STRING,
  brand STRING, price STRING, cost_price STRING, launch_date STRING,
  is_active STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar'=',', 'quoteChar'='"', 'escapeChar'='\\')
STORED AS TEXTFILE
LOCATION '${hiveconf:HDFS_LANDING}/products'
TBLPROPERTIES ('skip.header.line.count'='1', 'external.table.purge'='false');

DROP TABLE IF EXISTS inventory_ext;
CREATE EXTERNAL TABLE inventory_ext (
  inventory_id STRING, product_id STRING, location_type STRING,
  location_id  STRING, quantity_available STRING, recorder_level STRING,
  last_updated STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar'=',', 'quoteChar'='"', 'escapeChar'='\\')
STORED AS TEXTFILE
LOCATION '${hiveconf:HDFS_LANDING}/inventory'
TBLPROPERTIES ('skip.header.line.count'='1', 'external.table.purge'='false');

DROP TABLE IF EXISTS orders_ext;
CREATE EXTERNAL TABLE orders_ext (
  order_id STRING, customer_id STRING, order_channel STRING, store_id STRING,
  order_source STRING, order_date STRING, order_timestamp STRING,
  order_status STRING, total_amount STRING, payment_id STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar'=',', 'quoteChar'='"', 'escapeChar'='\\')
STORED AS TEXTFILE
LOCATION '${hiveconf:HDFS_LANDING}/orders'
TBLPROPERTIES ('skip.header.line.count'='1', 'external.table.purge'='false');

DROP TABLE IF EXISTS order_items_ext;
CREATE EXTERNAL TABLE order_items_ext (
  order_item_id STRING, order_id STRING, product_id STRING, quantity STRING,
  item_price STRING, discount_amount STRING, line_total STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar'=',', 'quoteChar'='"', 'escapeChar'='\\')
STORED AS TEXTFILE
LOCATION '${hiveconf:HDFS_LANDING}/order_items'
TBLPROPERTIES ('skip.header.line.count'='1', 'external.table.purge'='false');

DROP TABLE IF EXISTS payments_ext;
CREATE EXTERNAL TABLE payments_ext (
  payment_id STRING, order_id STRING, payment_method STRING,
  payment_status STRING, failure_reason STRING, payment_timestamp STRING,
  amount_paid STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar'=',', 'quoteChar'='"', 'escapeChar'='\\')
STORED AS TEXTFILE
LOCATION '${hiveconf:HDFS_LANDING}/payments'
TBLPROPERTIES ('skip.header.line.count'='1', 'external.table.purge'='false');

DROP TABLE IF EXISTS clickstream_logs_ext;
CREATE EXTERNAL TABLE clickstream_logs_ext (
  event_id STRING, customer_id STRING, session_id STRING, event_type STRING,
  product_id STRING, event_timestamp STRING, device_type STRING,
  location_city STRING, page_url STRING, referrer_source STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar'=',', 'quoteChar'='"', 'escapeChar'='\\')
STORED AS TEXTFILE
LOCATION '${hiveconf:HDFS_LANDING}/clickstream_logs'
TBLPROPERTIES ('skip.header.line.count'='1', 'external.table.purge'='false');


-- ===========================================================================
-- STEP 2 : Curated RAW tables. EXTERNAL + ORC + Snappy + correct types.
-- ===========================================================================

-- --- DIMENSIONS (small, no partition, no bucket) ---------------------------

DROP TABLE IF EXISTS customers;
CREATE EXTERNAL TABLE customers (
  customer_id   STRING  COMMENT 'PK - NOT NULL enforced by DQ gate',
  first_name    STRING,
  last_name     STRING,
  email         STRING,
  phone_number  STRING  COMMENT 'nullable - offline signups may omit',
  city          STRING,
  state         STRING,
  signup_date   DATE,
  customer_type STRING  COMMENT 'Online / Offline / Both',
  is_active     BOOLEAN COMMENT 'OVERRIDE: spec said STRING'
)
STORED AS ORC
LOCATION '${hiveconf:HDFS_RAW}/customers'
TBLPROPERTIES ('orc.compress'='SNAPPY', 'external.table.purge'='false');

DROP TABLE IF EXISTS stores;
CREATE EXTERNAL TABLE stores (
  store_id     STRING,
  store_name   STRING,
  city         STRING,
  state        STRING,
  region       STRING COMMENT 'North / South / East / West',
  opening_date DATE,
  store_type   STRING
)
STORED AS ORC
LOCATION '${hiveconf:HDFS_RAW}/stores'
TBLPROPERTIES ('orc.compress'='SNAPPY', 'external.table.purge'='false');

DROP TABLE IF EXISTS products;
CREATE EXTERNAL TABLE products (
  product_id   STRING,
  product_name STRING,
  category     STRING COMMENT 'Electronics / Fashion / Grocery / Home',
  sub_category STRING,
  brand        STRING,
  price        DECIMAL(12,2) COMMENT 'OVERRIDE: DOUBLE -> DECIMAL, money must not drift',
  cost_price   DECIMAL(12,2) COMMENT 'OVERRIDE: DOUBLE -> DECIMAL',
  launch_date  DATE,
  is_active    BOOLEAN       COMMENT 'OVERRIDE: spec said string'
)
STORED AS ORC
LOCATION '${hiveconf:HDFS_RAW}/products'
TBLPROPERTIES ('orc.compress'='SNAPPY', 'external.table.purge'='false');

DROP TABLE IF EXISTS inventory;
CREATE EXTERNAL TABLE inventory (
  inventory_id       STRING,
  product_id         STRING,
  location_type      STRING COMMENT 'Store / Warehouse',
  location_id        STRING,
  quantity_available INT,
  recorder_level     INT    COMMENT 'OVERRIDE: untyped in spec -> INT (reorder threshold)',
  last_updated       TIMESTAMP
)
STORED AS ORC
LOCATION '${hiveconf:HDFS_RAW}/inventory'
TBLPROPERTIES ('orc.compress'='SNAPPY', 'external.table.purge'='false');

-- --- FACTS (partitioned + bucketed) ----------------------------------------

-- ORDERS : partitioned by order_date (the dominant predicate; the spec itself
--          calls this out). Bucketed on order_id (32) so the orders<->items
--          and orders<->payments joins become bucketed map-joins.
DROP TABLE IF EXISTS orders;
CREATE EXTERNAL TABLE orders (
  order_id        STRING,
  customer_id     STRING,
  order_channel   STRING COMMENT 'Online / Store',
  store_id        STRING COMMENT 'NULLABLE BY DESIGN - null for online orders',
  order_source    STRING COMMENT 'OVERRIDE: untyped in spec -> STRING (app/web/pos)',
  order_timestamp TIMESTAMP,
  order_status    STRING COMMENT 'Placed / Shipped / Delivered / Cancelled',
  total_amount    DECIMAL(12,2),
  payment_id      STRING
)
PARTITIONED BY (order_date DATE)
CLUSTERED BY (order_id) INTO 32 BUCKETS
STORED AS ORC
LOCATION '${hiveconf:HDFS_RAW}/orders'
TBLPROPERTIES ('orc.compress'='SNAPPY', 'external.table.purge'='false');

-- ORDER_ITEMS : no natural date column -> do NOT partition (would need a
-- join just to derive one, and it would duplicate the orders partition).
-- Bucket on order_id with the SAME bucket count as orders -> bucketed join.
DROP TABLE IF EXISTS order_items;
CREATE EXTERNAL TABLE order_items (
  order_item_id   STRING,
  order_id        STRING,
  product_id      STRING,
  quantity        INT,
  item_price      DECIMAL(12,2),
  discount_amount DECIMAL(12,2),
  line_total      DECIMAL(12,2) COMMENT 'OVERRIDE: untyped in spec -> DECIMAL(12,2)'
)
CLUSTERED BY (order_id) INTO 32 BUCKETS
STORED AS ORC
LOCATION '${hiveconf:HDFS_RAW}/order_items'
TBLPROPERTIES ('orc.compress'='SNAPPY', 'external.table.purge'='false');

-- PAYMENTS : bucketed on order_id, same 32 buckets, same reason.
DROP TABLE IF EXISTS payments;
CREATE EXTERNAL TABLE payments (
  payment_id        STRING,
  order_id          STRING,
  payment_method    STRING COMMENT 'UPI / Card / NetBanking / Cash',
  payment_status    STRING COMMENT 'Success / Failed',
  failure_reason    STRING COMMENT 'NULLABLE BY DESIGN - populated only when Failed',
  payment_timestamp TIMESTAMP,
  amount_paid       DECIMAL(12,2)
)
CLUSTERED BY (order_id) INTO 32 BUCKETS
STORED AS ORC
LOCATION '${hiveconf:HDFS_RAW}/payments'
TBLPROPERTIES ('orc.compress'='SNAPPY', 'external.table.purge'='false');

-- CLICKSTREAM : highest volume, partitioned by derived event_date.
DROP TABLE IF EXISTS clickstream_logs;
CREATE EXTERNAL TABLE clickstream_logs (
  event_id        STRING,
  customer_id     STRING,
  session_id      STRING,
  event_type      STRING COMMENT 'view / add_to_cart / purchase / search',
  product_id      STRING,
  event_timestamp TIMESTAMP,
  device_type     STRING COMMENT 'Mobile / Desktop',
  location_city   STRING,
  page_url        STRING,
  referrer_source STRING
)
PARTITIONED BY (event_date DATE)
CLUSTERED BY (session_id) INTO 16 BUCKETS
STORED AS ORC
LOCATION '${hiveconf:HDFS_RAW}/clickstream_logs'
TBLPROPERTIES ('orc.compress'='SNAPPY', 'external.table.purge'='false');


-- ===========================================================================
-- STEP 3 : QUARANTINE - bad rows are captured, never dropped.
-- ===========================================================================
DROP TABLE IF EXISTS dq_quarantine;
CREATE EXTERNAL TABLE dq_quarantine (
  source_table  STRING,
  reject_reason STRING,
  raw_record    STRING,
  rejected_at   TIMESTAMP
)
PARTITIONED BY (ingest_date DATE)
STORED AS ORC
LOCATION '${hiveconf:HDFS_QUARANTINE}'
TBLPROPERTIES ('orc.compress'='SNAPPY', 'external.table.purge'='false');
