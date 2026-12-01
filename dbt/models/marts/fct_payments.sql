with payments as (
    select * from {{ref('stg_payments')}}
),
bookings as (
    select * from {{ref('stg_bookings')}}
),
orders as (
    select * from {{ref('stg_shop_orders')}}
),
customers as (
    select * from {{ref('int_customers_deduplicated')}}
),
fx as (
    select * from {{ref('int_fx_rates_to_usd')}}
),
final as (
    select payments.payment_id as payment_id,
    payments.booking_id as booking_id,
    payments.order_id as order_id,
    case when payments.booking_id is not null then 'booking'
    when payments.order_id is not null then 'shop_order'
    end as payment_for,
    payments.payment_type as payment_type,
    payments.payment_status as payment_status,
    payments.payment_method as payment_method,
    customers.master_customer_id as customer_id,
    payments.paid_at::date as payment_date,
    payments.currency_code as currency_code,
    payments.payment_amount as payment_amount,
    payments.payment_status='succeeded' as is_successful,
    case when payments.payment_type='refund' then -payments.payment_amount else payments.payment_amount end as signed_amount,
    (case when payments.payment_type='refund' then -payments.payment_amount else payments.payment_amount end) * fx.usd_per_unit as signed_amount_usd
    from payments 
    left join bookings on bookings.booking_id=payments.booking_id
    left join orders on orders.order_id=payments.order_id
    left join customers on customers.customer_id=coalesce(bookings.customer_id,orders.customer_id)
    left join fx on fx.rate_date=payments.paid_at::date
    AND fx.currency_code=payments.currency_code
)
select * from final