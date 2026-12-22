select
    cast(order_purchase_timestamp as date) as order_date,
    count(distinct o.order_id) as orders_count,
    sum(i.price) as revenue,
    sum(i.freight_value) as freight
from {{ ref('silver_orders') }} o
join {{ ref('silver_order_items') }} i
    on o.order_id = i.order_id
group by 1
