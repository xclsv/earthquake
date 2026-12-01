with events as (

    select * from {{ ref('stg_earthquake_events') }}

),

daily as (

    select
        event_date_utc,
        count(*)                                              as all_events,
        count(*) filter (where is_earthquake)                 as earthquakes,
        count(*) filter (where is_earthquake and is_m45_plus) as earthquakes_m45_plus,
        count(*) filter (where not is_earthquake)             as other_events,
        max(magnitude) filter (where is_earthquake)           as max_earthquake_magnitude
    from events
    group by event_date_utc

)

select
    *,
    event_date_utc < (now() at time zone 'UTC')::date as is_complete_day
from daily