# Retail Orders Lakehouse

Databricks Lakeflow pipeline, deployed as a bundle from `retail_lakehouse/`.

## Layers
| Layer | Contents | Table type and reason |
|---|---|---|
| Bronze | Raw files plus source path and ingest time | Streaming tables: each file is read once by Auto Loader |
| Silver | Valid, deduplicated orders; quarantine; customers (SCD 1); products (SCD 2) | Streaming tables: changes are applied incrementally |
| Gold | Daily revenue, lifetime value, top 10 customers | Materialized views: late data must correct earlier totals |

## Late and bad data
- Customer events are ordered by `seq`, so an older event cannot overwrite a newer one.
- Delete tombstones are kept for the default two days.
- Orders are deduplicated on `order_id`.
- Orders with a null ID or a negative or missing amount go to `orders_quarantine`.
- A missing `customer_id` on an otherwise valid order fails the update.
- Lifetime value keeps revenue of deleted customers, with a null name.
- A product that disappears from a snapshot is not closed.

## Targets
| Target | Catalog | Use |
|---|---|---|
| dev | dev_catalog | Development |
| test | test_catalog | Integration test on pull requests |
| prod | prod_catalog | Deploy on merge to main, after approval |

Limitation: prod runs as the deploying user, not a service principal (Free Edition).
