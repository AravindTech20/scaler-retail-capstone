# Data Model

## Source ERD (raw / staging — normalised)

```
   customers ──┐
               │ customer_id
               ▼
   stores ──► orders ◄── payments
     store_id  │ order_id   order_id
               ▼
          order_items ──► products
                order_id     product_id
                             ▲
   inventory ────────────────┤ product_id
                             │
   clickstream ──────────────┘ product_id  (+ customer_id → customers)
```

## Analytics star schema

```
                    ┌────────────────────────┐
                    │   dim_date_analytics   │
                    │  PK date_key (YYYYMMDD)│
                    └───────────┬────────────┘
                                │
 ┌──────────────────────┐       │       ┌──────────────────────┐
 │ dim_customer_analytics│      │       │ dim_product_analytics│
 │  PK customer_key      │      │       │  PK product_key      │
 │  customer_segment     │      │       │  price_band          │
 │  registration_year    │      │       │  category / brand    │
 └───────────┬───────────┘      │       └───────────┬──────────┘
             │                  │                   │
             │     ┌────────────▼───────────────┐   │
             └────►│   fact_sales_analytics     │◄──┘
                   │   PK sales_key             │
                   │   grain: ONE ORDER LINE    │
                   │   PARTITION BY year, month │
                   │   Parquet + Snappy         │
                   └────────────▲───────────────┘
                                │
                    ┌───────────┴────────────┐
                    │  dim_store_analytics   │
                    │   PK store_key         │
                    │   store_tier, region   │
                    │   -1 = ONLINE member   │
                    └────────────────────────┘
```

**Fact grain:** one row per order line item (`order_id` + `product_id`),
identified by the degenerate dimension `order_item_id`.

**Measures:** `quantity`, `gross_amount`, `discount_amount`, `net_amount`
(all additive across every dimension).

**Sentinel members:** every dimension has a `-1` row. Fact joins are
`LEFT JOIN` + `COALESCE(key, -1)`, so an orphan FK lands on `Unknown` rather
than silently deleting the sale. In `dim_store`, `-1` is the `ONLINE` member —
online orders have no store, and that is a fact about the business, not an error.

## Layer summary

| Layer | Database | Managed? | Format | Partitioned |
|---|---|---|---|---|
| Landing | *(HDFS only)* | — | CSV | by `ingest_date` (archive) |
| Raw | `{login}_raw` | **EXTERNAL** | ORC + Snappy | `orders`, `clickstream_logs` |
| Staging | `{login}_staging` | Managed | Parquet + Snappy | `orders_stg`, `clickstream_stg` |
| Analytics | `{login}_analytics` | Managed | Parquet (fact) / ORC (dims) + Snappy | fact by `year`, `month` |
