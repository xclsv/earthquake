with source as (

    select * from {{ source('usgs', 'earthquake_events') }}

),

renamed as (

    select
        -- identifiers
        event_id,
        net                                     as network,
        code                                    as network_event_code,
        ids                                     as all_event_ids,
        sources                                 as all_networks,

        -- what and when
        event_type,
        event_type = 'earthquake'               as is_earthquake,
        event_time,
        (event_time at time zone 'UTC')::date   as event_date_utc,
        updated_at                              as source_updated_at,
        status                                  as review_status,
        status = 'reviewed'                     as is_reviewed,

        -- where
        longitude,
        latitude,
        depth_km,
        place,

        -- magnitude
        mag                                     as magnitude,
        mag_type                                as magnitude_type,
        case
            when mag is null then 'unknown'
            when mag < 2.0   then 'micro'
            when mag < 4.0   then 'minor'
            when mag < 5.0   then 'light'
            when mag < 6.0   then 'moderate'
            when mag < 7.0   then 'strong'
            when mag < 8.0   then 'major'
            else                  'great'
        end                                     as magnitude_class,
        coalesce(mag >= 4.5, false)             as is_m45_plus,

        -- impact
        sig                                     as significance,
        felt                                    as felt_reports,
        cdi,
        mmi,
        alert                                   as alert_level,
        tsunami                                 as tsunami_flag,

        -- measurement quality
        nst                                     as station_count,
        gap                                     as azimuthal_gap_deg,
        dmin                                    as nearest_station_deg,
        rms                                     as rms_residual_s,

        url,

        -- pipeline metadata
        first_seen_at                           as _first_seen_at,
        last_loaded_at                          as _last_loaded_at

    from source

)

select * from renamed