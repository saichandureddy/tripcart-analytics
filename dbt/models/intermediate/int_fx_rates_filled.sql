with fx as (
    select * from {{ ref('int_fx_rates_to_usd') }}
),

-- 1. every calendar day, from the first FX date up to today
dates as (
    select generate_series(
        (select min(rate_date) from fx),
        current_date,
        interval '1 day'
    )::date as rate_date
),

-- 2. the list of currencies we have rates for
currencies as (
    select distinct currency_code from fx
),

-- 3. the grid: every day x every currency
spine as (
    select dates.rate_date, currencies.currency_code
    from dates
    cross join currencies
),

-- 4. for each grid row, the newest rate on or before that day
filled as (
    select
        spine.rate_date,
        spine.currency_code,
        latest.usd_per_unit,
        latest.rate_date as rate_source_date,
        latest.rate_date < spine.rate_date as is_rate_carried_forward
    from spine
    left join lateral (
        select fx.rate_date, fx.usd_per_unit
        from fx
        where fx.currency_code = spine.currency_code
          and fx.rate_date <= spine.rate_date
        order by fx.rate_date desc
        limit 1
    ) as latest on true
)

select * from filled