-- F4 · marts: date dimension (generated). Grain: 1 row per day.
-- generate a range of days and extract useful attributes (year, month, day, weekday).
--   DuckDB hint: from range(date '2024-01-01', date '2027-01-01', interval 1 day) as t(d)
select
    cast(d as date)                        as date_key,
    extract(year  from d)                  as year,
    extract(month from d)                  as month,
    extract(day   from d)                  as day,
    extract(dow   from d)                  as day_of_week
from range(date '2024-01-01', date '2027-01-01', interval 1 day) as t(d)
