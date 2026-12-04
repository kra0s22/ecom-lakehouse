-- F4 · staging: 1 model per source (cleaning + renaming + casting). No business logic.
-- select and clean the columns from bronze, rename and cast.
--   hint: use {{ source('bronze', 'products') }} and the SQL equivalent of F.col (category.id -> category_id)
--   id, title, slug, price, category_id (category.id), category_name (category.name),
--   creation_at, updated_at

select
    id,
    title,
    slug,
    price,
    category.id as category_id,
    category.name as category_name,
    creationAt as creation_at,
    updatedAt  as updated_at,
from {{ source('bronze', 'products') }}
