-- ============================================================================
-- PROBLEM STATEMENT 3 : ANALYTICS LAYER (Star Schema)
-- ----------------------------------------------------------------------------
--   Fact  : Parquet + Snappy, PARTITIONED BY (year, month)  -- per spec
--   Dims  : ORC + Snappy (small, no partitioning -> avoids small-file problem)
--   All MANAGED: this layer is 100% rebuildable from staging, so there is no
--   recoverability argument for EXTERNAL here. Losing it costs one job re-run.
-- ============================================================================

CREATE DATABASE IF NOT EXISTS ${hiveconf:DB_ANALYTICS}
  COMMENT 'Analytics / gold layer - star schema'
  LOCATION '${hiveconf:HDFS_ANALYTICS}';

USE ${hiveconf:DB_ANALYTICS};

-- --------------------------------------------------------------- dim_date
DROP TABLE IF EXISTS dim_date_analytics;
CREATE TABLE dim_date_analytics (
  date_key       INT     COMMENT 'YYYYMMDD surrogate key',
  full_date      DATE,
  day_of_month   INT,
  day_of_week    INT,
  day_name       STRING,
  week_of_year   INT,
  month_num      INT,
  month_name     STRING,
  quarter_num    INT,
  year_num       INT,
  is_weekend     BOOLEAN,
  fiscal_year    INT     COMMENT 'Indian FY: Apr-Mar'
)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- ----------------------------------------------------------- dim_customer
DROP TABLE IF EXISTS dim_customer_analytics;
CREATE TABLE dim_customer_analytics (
  customer_key      INT     COMMENT 'Surrogate key',
  customer_id       STRING  COMMENT 'Natural / business key',
  full_name         STRING,
  email             STRING,
  city              STRING,
  state             STRING,
  customer_type     STRING,
  is_active         BOOLEAN,
  registration_year INT     COMMENT 'Derived from signup_date',
  total_spend       DECIMAL(14,2),
  total_orders      INT,
  customer_segment  STRING  COMMENT 'Derived from spending: Platinum/Gold/Silver/Bronze/New'
)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- ------------------------------------------------------------ dim_product
DROP TABLE IF EXISTS dim_product_analytics;
CREATE TABLE dim_product_analytics (
  product_key   INT,
  product_id    STRING,
  product_name  STRING,
  category      STRING,
  sub_category  STRING,
  brand         STRING,
  price         DECIMAL(12,2),
  cost_price    DECIMAL(12,2),
  margin_pct    DECIMAL(6,2) COMMENT '(price-cost)/price*100',
  price_band    STRING       COMMENT 'Low / Medium / Premium (category-relative tercile)',
  is_active     BOOLEAN,
  launch_year   INT
)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- -------------------------------------------------------------- dim_store
DROP TABLE IF EXISTS dim_store_analytics;
CREATE TABLE dim_store_analytics (
  store_key      INT,
  store_id       STRING,
  store_name     STRING,
  city           STRING,
  state          STRING,
  region         STRING,
  store_type     STRING COMMENT 'Original store_type from source',
  store_tier     STRING COMMENT 'Derived Tier1 / Tier2 / Tier3 from city',
  opening_date   DATE,
  years_operating INT
)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- --------------------------------------------------------------- fact_sales
-- Grain: ONE ROW PER ORDER LINE ITEM  (order_id + product_id)
-- store_key is nullable-by-design: -1 sentinel for Online orders.
DROP TABLE IF EXISTS fact_sales_analytics;
CREATE TABLE fact_sales_analytics (
  sales_key       BIGINT    COMMENT 'Surrogate PK',
  order_id        STRING    COMMENT 'Business order identifier',
  order_item_id   STRING    COMMENT 'Degenerate dim - preserves grain',
  customer_key    INT,
  product_key     INT,
  store_key       INT       COMMENT '-1 sentinel for Online (no store)',
  date_key        INT       COMMENT 'YYYYMMDD',
  order_channel   STRING,
  order_status    STRING,
  payment_status  STRING,
  payment_method  STRING,
  quantity        INT,
  gross_amount    DECIMAL(14,2) COMMENT 'quantity * item_price',
  discount_amount DECIMAL(14,2),
  net_amount      DECIMAL(14,2) COMMENT 'gross_amount - discount_amount',
  load_timestamp  TIMESTAMP
)
PARTITIONED BY (year INT, month INT)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');
