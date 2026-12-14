select
    i.order_id,
    i.order_item_id,
    o.customer_id,
    i.product_id,
    i.seller_id,
    o.order_status,
    o.order_purchase_timestamp,
    i.price,
    i.freight_value,
    i.price + i.freight_value as item_gross_value
from {{ ref('stg_order_items') }} i
join {{ ref('stg_orders') }} o on i.order_id = o.order_id
