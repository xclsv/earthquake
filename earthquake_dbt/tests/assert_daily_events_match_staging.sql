-- The sum of daily counts must equal the number of events in staging.
-- Returns a row only when they differ.
{{ config(severity='warn') }}

with mart as (
    select sum(all_events) as total from {{ ref('mart_daily_events') }}
),

staging as (
    select count(*) as total from {{ ref('stg_earthquake_events') }}
)

select mart.total as mart_total, staging.total as staging_total
from mart, staging
where mart.total <> staging.total