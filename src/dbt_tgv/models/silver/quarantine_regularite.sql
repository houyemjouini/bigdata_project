-- Quarantine: rejected rows, kept with the raw month and the rejection reason
-- so that nothing is silently lost.
{{ config(
    materialized='external',
    location=env_var('TGV_OUT_PREFIX') ~ '/quarantine/regularite_tgv_rejected.parquet',
    format='parquet'
) }}

select
    rejection_reason,
    month_raw,
    service,
    departure_station,
    arrival_station,
    planned_trains,
    cancelled_trains,
    run_trains,
    late_arrival_trains
from {{ ref('int_regularite_flagged') }}
where rejection_reason is not null
