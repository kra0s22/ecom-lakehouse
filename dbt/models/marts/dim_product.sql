-- F4 · marts: product dimension (gold). Grain: 1 row per product.
-- create surrogate product_key, natural product_id, title, price, category_id, category_name
--   hint: md5(cast(id as varchar)) as product_key
select
    md5(cast(id as varchar)) as product_key,
    id as product_id,
    title,
    price,
    category_id,
    category_name
from {{ ref('stg_products') }}
