with source_data as (
    select
        trim(rider_id, E' \t\r\n') as rider_id,
        trim(rider_name, E' \t\r\n') as rider_name,
        lower(trim(membership_tier, E' \t\r\n')) as membership_tier,
        lower(trim(os_platform, E' \t\r\n')) as os_platform,
        trim(home_area_label, E' \t\r\n') as home_area_label,
        case
            when trim(signup_at, E' \t\r\n') ~ '^\d{4}-\d{2}-\d{2}' then left(trim(signup_at, E' \t\r\n'), 10)::date
            when trim(signup_at, E' \t\r\n') ~ '^\d{2}/\d{2}/\d{4}' then to_date(left(trim(signup_at, E' \t\r\n'), 10), 'DD/MM/YYYY')
            when trim(signup_at, E' \t\r\n') ~ '^\d{2}-\d{2}-\d{4}' then to_date(left(trim(signup_at, E' \t\r\n'), 10), 'DD-MM-YYYY')
            else null
        end as signup_date,
        signup_at::timestamptz as signup_at,
        _batch_id,
        _ingested_at::timestamptz as _ingested_at,
        row_number() over (
            partition by trim(rider_id, E' \t\r\n')
            order by signup_at::timestamptz desc nulls last, _ingested_at::timestamptz desc
        ) as rn
    from "postgres"."ride_bronze"."raw_oltp_riders"
    where rider_id is not null and trim(rider_id, E' \t\r\n') <> ''
)
select
    rider_id,
    rider_name,
    coalesce(nullif(membership_tier, ''), 'standard') as membership_tier,
    coalesce(nullif(os_platform, ''), 'unknown') as os_platform,
    coalesce(nullif(home_area_label, ''), 'unassigned') as home_area_label,
    signup_date,
    signup_at,
    _batch_id,
    _ingested_at
from source_data
where rn = 1