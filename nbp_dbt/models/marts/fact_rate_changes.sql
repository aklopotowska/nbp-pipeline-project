with rates as (
    select * from {{ ref('stg_exchange_rates') }}
),

with_previous as (
    select
        *,
        lag(mid_rate_pln) over (
            partition by currency_code order by rate_date
        ) as prev_rate_pln
    from rates
)

select
    rate_id,
    rate_date,
    currency_code,
    currency_name,
    mid_rate_pln,
    prev_rate_pln,
    round(100.0 * (mid_rate_pln - prev_rate_pln) / nullif(prev_rate_pln, 0), 4) as pct_change
from with_previous