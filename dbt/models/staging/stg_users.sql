-- F4 · users staging (no password: it was already dropped during ingestion).
select
    id,
    email,
    name,
    role,
    avatar,
    creationAt as creation_at,
    updatedAt  as updated_at
from {{ source('bronze', 'users') }}
