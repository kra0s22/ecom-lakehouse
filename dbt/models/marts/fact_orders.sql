-- F4 · marts: orders FACT. Grain: 1 row per order line.
-- Joins the orders seed with the dimensions to get the surrogate keys.
select
    o.order_id,
    o.order_date,
    dc.customer_key,
    dp.product_key,
    o.quantity,
    dp.price                 as unit_price,
    o.quantity * dp.price    as line_amount
from {{ ref('orders') }} o
left join {{ ref('dim_customer') }} dc on o.customer_id = dc.customer_id
left join {{ ref('dim_product') }}  dp on o.product_id  = dp.product_id
