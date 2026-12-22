select
    c.customer_state,
    count(distinct o.order_id) as orders_count,
    sum(i.price) as revenue,
    sum(i.freight_value) as freight
from {{ ref('silver_orders') }} o
join {{ ref('silver_customers') }} c
    on o.customer_id = c.customer_id
join {{ ref('silver_order_items') }} i
    on o.order_id = i.order_id
group by 1
