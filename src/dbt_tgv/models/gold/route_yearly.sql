-- Gold: punctuality per route and year, with the change versus the previous year,
-- to see whether the worst routes are getting better or worse.
{{ config(
    materialized='external',
    location=env_var('TGV_OUT_PREFIX') ~ '/gold/route_yearly.parquet',
    format='parquet'
) }}

with yearly as (
    select
        service,
        departure_station,
        arrival_station,
        year(month)                                         as year,
        count(*)                                            as months_observed,
        sum(run_trains)                                     as trains_run,
        sum(late_arrival_trains)                            as late_arrival_trains,
        100.0 * (1 - sum(late_arrival_trains) / sum(run_trains)) as punctuality_pct
    from {{ ref('stg_regularite') }}
    group by all
    having sum(run_trains) > 0
)

select
    *,
    punctuality_pct - lag(punctuality_pct) over (
        partition by service, departure_station, arrival_station order by year
    )                                                       as change_vs_previous_year_pts
from yearly
order by service, departure_station, arrival_station, year
