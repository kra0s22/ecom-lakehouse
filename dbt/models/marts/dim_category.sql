-- F4 · marts: category dimension. Grain: 1 row per category.
select
    md5(cast(id as varchar)) as category_key,
    id                       as category_id,
    name                     as category_name,
    slug                     as category_slug
from {{ ref('stg_categories') }}
