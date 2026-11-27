-- Fails if a punctuality or a cause share is outside 0-100 %.
select *
from {{ ref('route_punctuality') }}
where punctuality_pct not between 0 and 100
   or cause_external_pct not between 0 and 100
   or cause_infrastructure_pct not between 0 and 100
   or cause_traffic_management_pct not between 0 and 100
   or cause_rolling_stock_pct not between 0 and 100
   or cause_station_management_pct not between 0 and 100
   or cause_passengers_pct not between 0 and 100
