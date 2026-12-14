select
    o.order_id,
    o.customer_id,
    o.order_status,
    o.order_purchase_timestamp,
    p.payment_total,
    p.payment_count
from {{ ref('stg_orders') }} o
left join {{ ref('int_order_payment_totals') }} p on o.order_id = p.order_id
