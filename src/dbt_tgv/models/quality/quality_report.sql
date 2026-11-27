-- Number of rows affected by each data-quality issue (used in the report).
-- A row can have several issues: each one is counted separately here.
{{ config(
    materialized='external',
    location=env_var('TGV_OUT_PREFIX') ~ '/quality/quality_report.parquet',
    format='parquet'
) }}

with f as (select * from {{ ref('int_regularite_flagged') }})

select check_name, affected_rows, action
from (
    select 1 as ord, 'rows read from bronze' as check_name, count(*) as affected_rows, '-' as action from f
    union all
    select 2, 'comment spanning several lines', count(*) filter (where has_multiline_comment),
           'parsed as one row (quoted field); comment not used' from f
    union all
    select 3, 'invalid month', count(*) filter (where bad_month), 'quarantine' from f
    union all
    select 4, 'invalid station (empty or 0)', count(*) filter (where bad_station), 'quarantine' from f
    union all
    select 5, 'missing train counts', count(*) filter (where bad_numeric), 'quarantine' from f
    union all
    select 6, 'no train run (all cancelled)', count(*) filter (where no_train_run), 'quarantine' from f
    union all
    select 7, 'late trains > trains run', count(*) filter (where late_exceeds_run), 'quarantine' from f
    union all
    select 8, 'duplicate month/route', count(*) filter (where duplicate_key), 'quarantine (first kept)' from f
    union all
    select 9, 'delay causes do not sum to 100 %', count(*) filter (where bad_cause_split),
           'kept, excluded from cause shares' from f
    union all
    select 10, 'rows kept in silver', count(*) filter (where rejection_reason is null), '-' from f
    union all
    select 11, 'rows in quarantine', count(*) filter (where rejection_reason is not null), '-' from f
)
order by ord
