-- Silver, step 1: type every column and flag every data-quality problem.
-- Nothing is dropped here: stg_regularite keeps the valid rows,
-- quarantine_regularite keeps the rejected ones with the reason.

with raw as (
    select * from {{ source('bronze', 'regularite_tgv') }}
),

typed as (
    select
        month_raw,
        try_strptime(trim(month_raw) || '-01', '%Y-%m-%d')::date               as month,
        upper(trim(service))                                                     as service,
        upper(regexp_replace(trim(departure_station), '\s+', ' ', 'g'))          as departure_station,
        upper(regexp_replace(trim(arrival_station), '\s+', ' ', 'g'))            as arrival_station,
        try_cast(avg_trip_duration_min as double)                                as avg_trip_duration_min,
        try_cast(planned_trains as integer)                                      as planned_trains,
        coalesce(try_cast(cancelled_trains as integer), 0)                       as cancelled_trains,
        try_cast(late_departure_trains as integer)                               as late_departure_trains,
        try_cast(avg_delay_late_departure_min as double)                         as avg_delay_late_departure_min,
        try_cast(avg_delay_all_departure_min as double)                          as avg_delay_all_departure_min,
        try_cast(late_arrival_trains as integer)                                 as late_arrival_trains,
        try_cast(avg_delay_late_arrival_min as double)                           as avg_delay_late_arrival_min,
        try_cast(avg_delay_all_arrival_min as double)                            as avg_delay_all_arrival_min,
        try_cast(late_over_15_trains as integer)                                 as late_over_15_trains,
        try_cast(late_over_30_trains as integer)                                 as late_over_30_trains,
        try_cast(late_over_60_trains as integer)                                 as late_over_60_trains,
        try_cast(pct_cause_external as double)                                   as pct_cause_external,
        try_cast(pct_cause_infrastructure as double)                             as pct_cause_infrastructure,
        try_cast(pct_cause_traffic_management as double)                         as pct_cause_traffic_management,
        try_cast(pct_cause_rolling_stock as double)                              as pct_cause_rolling_stock,
        try_cast(pct_cause_station_management as double)                         as pct_cause_station_management,
        try_cast(pct_cause_passengers as double)                                 as pct_cause_passengers,
        -- free-text comments are not analysed, only flagged
        coalesce(nullif(trim(cancellation_comment), ''),
                 nullif(trim(departure_delay_comment), ''),
                 nullif(trim(arrival_delay_comment), '')) is not null            as has_incident_comment,
        contains(coalesce(cancellation_comment, '') || coalesce(departure_delay_comment, '')
                 || coalesce(arrival_delay_comment, ''), chr(10))                as has_multiline_comment
    from raw
),

derived as (
    select
        *,
        planned_trains - cancelled_trains                                        as run_trains,
        pct_cause_external + pct_cause_infrastructure + pct_cause_traffic_management
          + pct_cause_rolling_stock + pct_cause_station_management + pct_cause_passengers
                                                                                 as cause_pct_sum
    from typed
),

row_checks as (
    select
        *,
        month is null                                                            as bad_month,
        departure_station is null or arrival_station is null
          or departure_station in ('', '0') or arrival_station in ('', '0')      as bad_station,
        planned_trains is null or late_arrival_trains is null                    as bad_numeric,
        coalesce(run_trains <= 0, false)                                         as no_train_run,
        coalesce(late_arrival_trains > run_trains, false)                        as late_exceeds_run
    from derived
),

flags as (
    select
        *,
        -- duplicates: among rows sharing month+route, the first VALID one is kept
        row_number() over (
            partition by month, service, departure_station, arrival_station
            order by (bad_month or bad_station or bad_numeric or no_train_run or late_exceeds_run),
                     month_raw
        ) > 1                                                                    as duplicate_key,
        -- warning only: the row is kept, but excluded from the delay-cause shares
        coalesce(late_arrival_trains, 0) > 0
          and (cause_pct_sum is null
               or abs(cause_pct_sum - 100) > {{ var('cause_sum_tolerance') }})   as bad_cause_split
    from row_checks
)

select
    *,
    not bad_cause_split                                                          as cause_split_valid,
    case
        when bad_month        then 'invalid month'
        when bad_station      then 'invalid station (empty or 0)'
        when bad_numeric      then 'missing train counts'
        when no_train_run     then 'no train run (all cancelled)'
        when late_exceeds_run then 'late trains > trains run'
        when duplicate_key    then 'duplicate month/route'
    end                                                                          as rejection_reason
from flags
