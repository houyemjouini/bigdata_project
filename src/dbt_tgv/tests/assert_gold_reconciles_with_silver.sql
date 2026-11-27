-- Fails if gold lost or duplicated trains compared with silver.
with s as (
    select sum(run_trains) as trains_run, sum(late_arrival_trains) as late
    from {{ ref('stg_regularite') }}
),
g as (
    select sum(trains_run) as trains_run, sum(late_arrival_trains) as late
    from {{ ref('route_punctuality') }}
)
select s.*, g.*
from s, g
where s.trains_run <> g.trains_run or s.late <> g.late
