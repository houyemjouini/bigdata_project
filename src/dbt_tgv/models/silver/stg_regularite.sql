-- Silver: one clean, typed row per month and route. Written as Parquet.
{{ config(
    materialized='external',
    location=env_var('TGV_OUT_PREFIX') ~ '/silver/regularite_tgv.parquet',
    format='parquet'
) }}

select
    month,
    service,
    departure_station,
    arrival_station,
    avg_trip_duration_min,
    planned_trains,
    cancelled_trains,
    run_trains,
    late_departure_trains,
    avg_delay_late_departure_min,
    avg_delay_all_departure_min,
    late_arrival_trains,
    avg_delay_late_arrival_min,
    avg_delay_all_arrival_min,
    late_over_15_trains,
    late_over_30_trains,
    late_over_60_trains,
    pct_cause_external,
    pct_cause_infrastructure,
    pct_cause_traffic_management,
    pct_cause_rolling_stock,
    pct_cause_station_management,
    pct_cause_passengers,
    cause_split_valid,
    has_incident_comment
from {{ ref('int_regularite_flagged') }}
where rejection_reason is null
