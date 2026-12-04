-- F4 · categories staging (1 model per source).
-- TODO: id, name, slug (renombra/castea lo que haga falta)
select
    id,
    name,
    slug
from {{ source('bronze', 'categories') }}
