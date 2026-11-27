-- Gold: answers the research question.
-- For each TGV route over the whole period: arrival punctuality, delays and the dominant delay cause.
-- Punctuality = 1 - late trains at arrival / trains run (SNCF "composite" lateness threshold).
{{ config(
    materialized='external',
    location=env_var('TGV_OUT_PREFIX') ~ '/gold/route_punctuality.parquet',
    format='parquet'
) }}

with s as (
    select * from {{ ref('stg_regularite') }}
),

agg as (
    select
        service,
        departure_station,
        arrival_station,
        count(*)                                                        as months_observed,
        min(month)                                                      as first_month,
        max(month)                                                      as last_month,
        sum(planned_trains)                                             as planned_trains,
        sum(cancelled_trains)                                           as cancelled_trains,
        sum(run_trains)                                                 as trains_run,
        sum(late_arrival_trains)                                        as late_arrival_trains,
        sum(late_over_15_trains)                                        as late_over_15_trains,
        sum(avg_delay_all_arrival_min * run_trains) / sum(run_trains)   as avg_arrival_delay_min,
        -- delay-cause shares, weighted by the number of late trains, valid splits only
        sum(late_arrival_trains) filter (where cause_split_valid)      as late_with_cause,
        sum(pct_cause_external * late_arrival_trains) filter (where cause_split_valid)           as w_external,
        sum(pct_cause_infrastructure * late_arrival_trains) filter (where cause_split_valid)     as w_infrastructure,
        sum(pct_cause_traffic_management * late_arrival_trains) filter (where cause_split_valid) as w_traffic,
        sum(pct_cause_rolling_stock * late_arrival_trains) filter (where cause_split_valid)      as w_rolling_stock,
        sum(pct_cause_station_management * late_arrival_trains) filter (where cause_split_valid) as w_station,
        sum(pct_cause_passengers * late_arrival_trains) filter (where cause_split_valid)         as w_passengers
    from s
    group by all
),

shares as (
    select
        * exclude (w_external, w_infrastructure, w_traffic, w_rolling_stock, w_station, w_passengers),
        100.0 * (1 - late_arrival_trains / trains_run)                  as punctuality_pct,
        100.0 * cancelled_trains / planned_trains                       as cancellation_pct,
        100.0 * late_over_15_trains / trains_run                        as late_over_15_pct,
        w_external       / nullif(late_with_cause, 0)                   as cause_external_pct,
        w_infrastructure / nullif(late_with_cause, 0)                   as cause_infrastructure_pct,
        w_traffic        / nullif(late_with_cause, 0)                   as cause_traffic_management_pct,
        w_rolling_stock  / nullif(late_with_cause, 0)                   as cause_rolling_stock_pct,
        w_station        / nullif(late_with_cause, 0)                   as cause_station_management_pct,
        w_passengers     / nullif(late_with_cause, 0)                   as cause_passengers_pct
    from agg
    where trains_run > 0
),

dominant as (
    select
        *,
        case greatest(cause_external_pct, cause_infrastructure_pct, cause_traffic_management_pct,
                      cause_rolling_stock_pct, cause_station_management_pct, cause_passengers_pct)
            when cause_external_pct           then 'external'
            when cause_infrastructure_pct     then 'infrastructure'
            when cause_traffic_management_pct then 'traffic management'
            when cause_rolling_stock_pct      then 'rolling stock'
            when cause_station_management_pct then 'station management'
            when cause_passengers_pct         then 'passengers'
        end                                                             as dominant_delay_cause,
        months_observed >= {{ var('min_months_for_ranking') }}          as is_ranked
    from shares
)

select
    *,
    case when is_ranked then
        rank() over (partition by is_ranked order by punctuality_pct asc, trains_run desc)
    end                                                                 as worst_rank
from dominant
order by worst_rank nulls last, punctuality_pct
