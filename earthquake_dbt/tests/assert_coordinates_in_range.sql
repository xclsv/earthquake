-- Returns events with coordinates outside valid ranges.
-- The test passes when this query returns no rows.
select
    event_id,
    longitude,
    latitude
from {{ ref('stg_earthquake_events') }}
where latitude  not between -90  and 90
   or longitude not between -180 and 180