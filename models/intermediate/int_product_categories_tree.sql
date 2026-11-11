with recursive category_tree as (
    select
        category_id,
        cast(category_name as text) as category_name,
        cast(null as text) as parent_category_name,
        cast(category_name as text) as root_category_name
    from {{ ref('stg_shop__product_categories') }}
    where parent_category_id is null

    union all

    select
        c.category_id,
        cast(c.category_name as text),
        t.category_name,
        t.root_category_name
    from {{ ref('stg_shop__product_categories') }} as c
    join category_tree as t
        on c.parent_category_id = t.category_id
)

select
    category_id,
    category_name,
    parent_category_name,
    root_category_name
from category_tree
