{{ config(distributed_replicated=true) }}

with days as (
    select cast(d as date) as date_day
    from generate_series(
        (select min(order_date) from {{ ref('stg_shop__orders') }}),
        (select max(order_date) from {{ ref('stg_shop__orders') }}),
        interval '1 day'
    ) as d
)

select
    date_day,
    cast(extract(year from date_day) as integer) as year,
    cast(extract(quarter from date_day) as integer) as quarter,
    cast(extract(month from date_day) as integer) as month,
    cast(extract(isodow from date_day) as integer) as day_of_week,
    extract(isodow from date_day) in (6, 7) as is_weekend
from days
