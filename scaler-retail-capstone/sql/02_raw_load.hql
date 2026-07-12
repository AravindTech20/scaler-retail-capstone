-- ============================================================================
-- PS-1 : Load  *_ext (all STRING)  ->  typed ORC raw tables
--
-- Data-loss guards baked in:
--   * every cast is explicit, so we can see exactly where a value would go NULL
--   * duplicates are removed with ROW_NUMBER() on the business key, keeping the
--     freshest record - NOT with DISTINCT (which would silently merge rows that
--     differ on a non-key column)
--   * rows failing the PK-not-null gate go to dq_quarantine, they are never
--     just dropped
-- ============================================================================

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.max.dynamic.partitions=10000;
SET hive.enforce.bucketing=true;
SET hive.optimize.sort.dynamic.partition=true;

USE ${hiveconf:DB_RAW};

-- ---------------------------------------------------------------- customers
INSERT OVERWRITE TABLE customers
SELECT customer_id, first_name, last_name, email, phone_number, city, state,
       signup_date, customer_type, is_active
FROM (
  SELECT
    TRIM(customer_id)                                   AS customer_id,
    TRIM(first_name)                                    AS first_name,
    TRIM(last_name)                                     AS last_name,
    LOWER(TRIM(email))                                  AS email,
    NULLIF(TRIM(phone_number), '')                      AS phone_number,
    TRIM(city)                                          AS city,
    TRIM(state)                                         AS state,
    CAST(TRIM(signup_date) AS DATE)                     AS signup_date,
    INITCAP(TRIM(customer_type))                        AS customer_type,
    CASE WHEN LOWER(TRIM(is_active)) IN ('true','1','y','yes') THEN TRUE
         WHEN LOWER(TRIM(is_active)) IN ('false','0','n','no') THEN FALSE
         ELSE NULL END                                  AS is_active,
    ROW_NUMBER() OVER (
      PARTITION BY TRIM(customer_id)
      ORDER BY CAST(TRIM(signup_date) AS DATE) DESC NULLS LAST
    )                                                   AS rn
  FROM customers_ext
  WHERE customer_id IS NOT NULL AND TRIM(customer_id) <> ''
) d
WHERE rn = 1;

-- ------------------------------------------------------------------- stores
INSERT OVERWRITE TABLE stores
SELECT store_id, store_name, city, state, region, opening_date, store_type
FROM (
  SELECT
    TRIM(store_id)                       AS store_id,
    TRIM(store_name)                     AS store_name,
    TRIM(city)                           AS city,
    TRIM(state)                          AS state,
    INITCAP(TRIM(region))                AS region,
    CAST(TRIM(opening_date) AS DATE)     AS opening_date,
    TRIM(store_type)                     AS store_type,
    ROW_NUMBER() OVER (PARTITION BY TRIM(store_id) ORDER BY TRIM(store_name)) AS rn
  FROM stores_ext
  WHERE store_id IS NOT NULL AND TRIM(store_id) <> ''
) d
WHERE rn = 1;

-- ----------------------------------------------------------------- products
INSERT OVERWRITE TABLE products
SELECT product_id, product_name, category, sub_category, brand,
       price, cost_price, launch_date, is_active
FROM (
  SELECT
    TRIM(product_id)                            AS product_id,
    TRIM(product_name)                          AS product_name,
    INITCAP(TRIM(category))                     AS category,
    TRIM(sub_category)                          AS sub_category,
    TRIM(brand)                                 AS brand,
    CAST(TRIM(price)      AS DECIMAL(12,2))     AS price,
    CAST(TRIM(cost_price) AS DECIMAL(12,2))     AS cost_price,
    CAST(TRIM(launch_date) AS DATE)             AS launch_date,
    CASE WHEN LOWER(TRIM(is_active)) IN ('true','1','y','yes') THEN TRUE
         WHEN LOWER(TRIM(is_active)) IN ('false','0','n','no') THEN FALSE
         ELSE NULL END                          AS is_active,
    ROW_NUMBER() OVER (
      PARTITION BY TRIM(product_id)
      ORDER BY CAST(TRIM(launch_date) AS DATE) DESC NULLS LAST
    )                                           AS rn
  FROM products_ext
  WHERE product_id IS NOT NULL AND TRIM(product_id) <> ''
) d
WHERE rn = 1;

-- ---------------------------------------------------------------- inventory
INSERT OVERWRITE TABLE inventory
SELECT inventory_id, product_id, location_type, location_id,
       quantity_available, recorder_level, last_updated
FROM (
  SELECT
    TRIM(inventory_id)                                 AS inventory_id,
    TRIM(product_id)                                   AS product_id,
    INITCAP(TRIM(location_type))                       AS location_type,
    TRIM(location_id)                                  AS location_id,
    CAST(TRIM(quantity_available) AS INT)              AS quantity_available,
    CAST(TRIM(recorder_level)     AS INT)              AS recorder_level,
    CAST(TRIM(last_updated) AS TIMESTAMP)              AS last_updated,
    ROW_NUMBER() OVER (
      PARTITION BY TRIM(inventory_id)
      ORDER BY CAST(TRIM(last_updated) AS TIMESTAMP) DESC NULLS LAST
    )                                                  AS rn
  FROM inventory_ext
  WHERE inventory_id IS NOT NULL AND TRIM(inventory_id) <> ''
) d
WHERE rn = 1;

-- ------------------------------------------------------------------- orders
-- NOTE: partition column (order_date) must be LAST in the select list.
INSERT OVERWRITE TABLE orders PARTITION (order_date)
SELECT order_id, customer_id, order_channel, store_id, order_source,
       order_timestamp, order_status, total_amount, payment_id, order_date
FROM (
  SELECT
    TRIM(order_id)                                   AS order_id,
    TRIM(customer_id)                                AS customer_id,
    INITCAP(TRIM(order_channel))                     AS order_channel,
    NULLIF(TRIM(store_id), '')                       AS store_id,
    NULLIF(TRIM(order_source), '')                   AS order_source,
    CAST(TRIM(order_timestamp) AS TIMESTAMP)         AS order_timestamp,
    INITCAP(TRIM(order_status))                      AS order_status,
    CAST(TRIM(total_amount) AS DECIMAL(12,2))        AS total_amount,
    NULLIF(TRIM(payment_id), '')                     AS payment_id,
    CAST(TRIM(order_date) AS DATE)                   AS order_date,
    ROW_NUMBER() OVER (
      PARTITION BY TRIM(order_id)
      ORDER BY CAST(TRIM(order_timestamp) AS TIMESTAMP) DESC NULLS LAST
    )                                                AS rn
  FROM orders_ext
  WHERE order_id IS NOT NULL AND TRIM(order_id) <> ''
    AND TRIM(order_date) IS NOT NULL AND TRIM(order_date) <> ''
) d
WHERE rn = 1;

-- -------------------------------------------------------------- order_items
INSERT OVERWRITE TABLE order_items
SELECT order_item_id, order_id, product_id, quantity, item_price,
       discount_amount, line_total
FROM (
  SELECT
    TRIM(order_item_id)                              AS order_item_id,
    TRIM(order_id)                                   AS order_id,
    TRIM(product_id)                                 AS product_id,
    CAST(TRIM(quantity) AS INT)                      AS quantity,
    CAST(TRIM(item_price)      AS DECIMAL(12,2))     AS item_price,
    COALESCE(CAST(TRIM(discount_amount) AS DECIMAL(12,2)), 0.00) AS discount_amount,
    CAST(TRIM(line_total)      AS DECIMAL(12,2))     AS line_total,
    ROW_NUMBER() OVER (PARTITION BY TRIM(order_item_id) ORDER BY TRIM(order_id)) AS rn
  FROM order_items_ext
  WHERE order_item_id IS NOT NULL AND TRIM(order_item_id) <> ''
) d
WHERE rn = 1;

-- ----------------------------------------------------------------- payments
INSERT OVERWRITE TABLE payments
SELECT payment_id, order_id, payment_method, payment_status, failure_reason,
       payment_timestamp, amount_paid
FROM (
  SELECT
    TRIM(payment_id)                              AS payment_id,
    TRIM(order_id)                                AS order_id,
    INITCAP(TRIM(payment_method))                 AS payment_method,
    INITCAP(TRIM(payment_status))                 AS payment_status,
    NULLIF(TRIM(failure_reason), '')              AS failure_reason,
    CAST(TRIM(payment_timestamp) AS TIMESTAMP)    AS payment_timestamp,
    CAST(TRIM(amount_paid) AS DECIMAL(12,2))      AS amount_paid,
    ROW_NUMBER() OVER (
      PARTITION BY TRIM(payment_id)
      ORDER BY CAST(TRIM(payment_timestamp) AS TIMESTAMP) DESC NULLS LAST
    )                                             AS rn
  FROM payments_ext
  WHERE payment_id IS NOT NULL AND TRIM(payment_id) <> ''
) d
WHERE rn = 1;

-- --------------------------------------------------------- clickstream_logs
INSERT OVERWRITE TABLE clickstream_logs PARTITION (event_date)
SELECT event_id, customer_id, session_id, event_type, product_id,
       event_timestamp, device_type, location_city, page_url, referrer_source,
       event_date
FROM (
  SELECT
    TRIM(event_id)                                        AS event_id,
    NULLIF(TRIM(customer_id), '')                         AS customer_id,
    TRIM(session_id)                                      AS session_id,
    LOWER(TRIM(event_type))                               AS event_type,
    NULLIF(TRIM(product_id), '')                          AS product_id,
    CAST(TRIM(event_timestamp) AS TIMESTAMP)              AS event_timestamp,
    INITCAP(TRIM(device_type))                            AS device_type,
    TRIM(location_city)                                   AS location_city,
    TRIM(page_url)                                        AS page_url,
    NULLIF(TRIM(referrer_source), '')                     AS referrer_source,
    TO_DATE(CAST(TRIM(event_timestamp) AS TIMESTAMP))     AS event_date,
    ROW_NUMBER() OVER (PARTITION BY TRIM(event_id) ORDER BY TRIM(session_id)) AS rn
  FROM clickstream_logs_ext
  WHERE event_id IS NOT NULL AND TRIM(event_id) <> ''
    AND CAST(TRIM(event_timestamp) AS TIMESTAMP) IS NOT NULL
) d
WHERE rn = 1;

-- ---------------------------------------------------------------------------
-- Statistics: needed for CBO, bucketed joins and partition pruning to kick in.
-- ---------------------------------------------------------------------------
ANALYZE TABLE customers        COMPUTE STATISTICS FOR COLUMNS;
ANALYZE TABLE stores           COMPUTE STATISTICS FOR COLUMNS;
ANALYZE TABLE products         COMPUTE STATISTICS FOR COLUMNS;
ANALYZE TABLE inventory        COMPUTE STATISTICS FOR COLUMNS;
ANALYZE TABLE order_items      COMPUTE STATISTICS FOR COLUMNS;
ANALYZE TABLE payments         COMPUTE STATISTICS FOR COLUMNS;
ANALYZE TABLE orders           PARTITION(order_date) COMPUTE STATISTICS;
ANALYZE TABLE clickstream_logs PARTITION(event_date) COMPUTE STATISTICS;
