-- Fails if silver still contains two rows for the same month and route.
select month, service, departure_station, arrival_station, count(*) as n
from {{ ref('stg_regularite') }}
group by all
having count(*) > 1
