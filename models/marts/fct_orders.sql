{{ config(distributed_by='order_id') }}

select
    order_id,
    customer_id,
    order_date,
    ordered_at,
    order_status,
    items_count,
    order_amount,
    paid_amount,
    refunded_amount,
    net_paid_amount,
    successful_payments_count,
    first_paid_at,
    is_confirmed
from {{ ref('int_orders_with_payments') }}
where not is_test_order
