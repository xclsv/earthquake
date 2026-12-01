with events as (

    select
        *,
        extract(epoch from source_updated_at - event_time) / 3600.0
            as hours_to_last_update
    from {{ ref('stg_earthquake_events') }}

),

daily as (

    select
        event_date_utc,
        count(*)                                           as all_events,
        count(*) filter (where is_reviewed)                as reviewed_events,
        count(*) filter (where review_status = 'automatic') as automatic_events,
        round(
            100.0 * count(*) filter (where is_reviewed) / count(*), 1
        )                                                  as reviewed_pct,
        round((
            percentile_cont(0.5) within group (
                order by case when is_reviewed
                              then hours_to_last_update::double precision
                         end)
        )::numeric, 1)                                     as median_hours_to_last_update_reviewed
    from events
    group by event_date_utc

)

select * from daily