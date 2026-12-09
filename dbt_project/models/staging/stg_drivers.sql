with source_data as (
    select
        trim(driver_id, E' \t\r\n') as driver_id,
        trim(driver_name, E' \t\r\n') as driver_name,
        regexp_replace(coalesce(phone, ''), '[^0-9]', '', 'g') as phone_clean,
        lower(trim(vehicle_type, E' \t\r\n')) as vehicle_type,
        trim(assigned_zone, E' \t\r\n') as assigned_zone,
        nullif(regexp_replace(coalesce(rating, ''), '[^0-9.-]', '', 'g'), '')::numeric(4,2) as raw_rating,
        lower(trim(account_status, E' \t\r\n')) as account_status,
        coalesce(nullif(regexp_replace(coalesce(credit_limit, ''), '[^0-9.-]', '', 'g'), '')::numeric(12,2), 0.00) as credit_limit,
        trim(device_id, E' \t\r\n') as device_id,
        trim(app_build_version, E' \t\r\n') as app_build_version,
        lower(trim(is_kyc_biometric_verified, E' \t\r\n')) as is_kyc_biometric_verified,
        onboarded_at::timestamptz as onboarded_at,
        updated_at::timestamptz as updated_at,
        _batch_id,
        _ingested_at::timestamptz as _ingested_at,
        row_number() over (
            partition by trim(driver_id, E' \t\r\n')
            order by updated_at::timestamptz desc nulls last, _ingested_at::timestamptz desc
        ) as rn
    from "postgres"."ride_bronze"."raw_oltp_drivers"
    where driver_id is not null and trim(driver_id, E' \t\r\n') <> ''
)
select
    driver_id,
    driver_name,
    case
        when length(phone_clean) = 13 and phone_clean like '880%' then substring(phone_clean from 3)
        when length(phone_clean) = 10 and phone_clean like '1%' then '0' || phone_clean
        else phone_clean
    end as phone_clean,
    coalesce(nullif(vehicle_type, ''), 'unknown') as vehicle_type,
    coalesce(nullif(assigned_zone, ''), 'unassigned') as assigned_zone,
    case
        when raw_rating is not null and raw_rating between 0.00 and 5.00 then raw_rating::numeric(3,2)
        else null
    end as rating,
    case
        when raw_rating is not null and (raw_rating < 0.00 or raw_rating > 5.00) then true
        else false
    end as is_rating_anomaly,
    coalesce(nullif(account_status, ''), 'unknown') as account_status,
    credit_limit,
    nullif(device_id, '') as device_id,
    nullif(app_build_version, '') as app_build_version,
    coalesce(nullif(is_kyc_biometric_verified, ''), 'unknown') as is_kyc_biometric_verified,
    onboarded_at,
    updated_at,
    _batch_id,
    _ingested_at
from source_data
where rn = 1