select *
from {{ source('usgs', 'earthquake_events') }}