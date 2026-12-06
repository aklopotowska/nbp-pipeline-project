select
    r.effective_date::date as rate_date,
    rt.code as currency_code,
    rt.currency as currency_name,
    rt.mid::numeric as mid_rate_pln,
    r.effective_date::date::text || '_' || rt.code  as rate_id
from {{ source('nbp_raw', 'nbp_rates') }} as r
join {{ source('nbp_raw', 'nbp_rates__rates') }} as rt
    on rt._dlt_parent_id = r._dlt_id