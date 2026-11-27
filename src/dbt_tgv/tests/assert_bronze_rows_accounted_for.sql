-- Fails if a bronze row is neither in silver nor in quarantine.
with b as (select count(*) as n from {{ ref('int_regularite_flagged') }}),
     s as (select count(*) as n from {{ ref('stg_regularite') }}),
     q as (select count(*) as n from {{ ref('quarantine_regularite') }})
select b.n as bronze, s.n as silver, q.n as quarantine
from b, s, q
where b.n <> s.n + q.n
