select
    order_id,
    cast(order_item_id as integer) as order_item_id,
    product_id,
    seller_id,
    cast(price as decimal(12,2)) as price,
    cast(freight_value as decimal(12,2)) as freight_value
from {{ source('ecommerce_silver', 'order_items') }}
where order_id is not null and order_item_id is not null
