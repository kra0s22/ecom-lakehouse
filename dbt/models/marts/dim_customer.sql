-- F4 · marts: customer dimension. Grain: 1 row per user.
select
    md5(cast(id as varchar)) as customer_key,
    id                       as customer_id,
    name                     as customer_name,
    email,
    role
from {{ ref('stg_users') }}
