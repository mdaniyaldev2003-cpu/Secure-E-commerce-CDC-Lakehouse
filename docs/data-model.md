# Data model

The Olist source schema contains nine tables. Primary keys are implemented in MySQL, while referential integrity is checked by SQL/Python validation queries.

| Table | Primary key | Role |
|---|---|---|
| customers | customer_id | Customer location and pseudonymous customer key |
| orders | order_id | Order lifecycle and timestamps |
| order_items | (order_id, order_item_id) | Products and seller per order line |
| payments | (order_id, payment_sequential) | Payment events per order |
| reviews | review_id | Order review details |
| products | product_id | Product attributes |
| sellers | seller_id | Seller location |
| product_category_translation | product_category_name | Category label translation |
| geolocation | generated id; unique row_hash | Postal-code coordinates; exact duplicate protection |

The `cdc_demo_events` table is a separate synthetic-only table for controlled CDC tests. Its `event_id` is the primary key. It includes synthetic fields to exercise PII detection/masking; do not populate it with real PII.
