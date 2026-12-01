with sessions as (
    select * from {{ref('int_sessions')}}
),
final as (
    select sessions.session_id as session_id,
    sessions.master_customer_id as customer_id,
    sessions.anonymous_id as anonymous_id,
    sessions.session_started_at::date as session_date,
    sessions.session_started_at as session_started_at,
    sessions.session_ended_at as session_ended_at,
    extract(epoch from (sessions.session_ended_at - sessions.session_started_at))::int as session_duration_seconds,
    sessions.device as device,
    sessions.utm_source as utm_source,
    sessions.number_of_events as number_of_events,
    sessions.product_views as product_views,
    sessions.add_to_carts as add_to_carts,
    sessions.checkouts as checkouts,
    sessions.has_purchase as has_purchase,
    sessions.master_customer_id is not null as is_logged_in
    from sessions
)
select * from final