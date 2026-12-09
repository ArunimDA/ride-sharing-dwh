with source_data as (
    select
        trim(ride_id, E' \t\r\n') as ride_id,
        trim(rider_id, E' \t\r\n') as rider_id,
        trim(driver_id, E' \t\r\n') as driver_id,
        trim(pickup_zone_id, E' \t\r\n') as pickup_zone_id,
        trim(dropoff_zone_id, E' \t\r\n') as dropoff_zone_id,
        lower(trim(vehicle_type, E' \t\r\n')) as vehicle_type,
        lower(trim(ride_status, E' \t\r\n')) as ride_status,
        coalesce(nullif(regexp_replace(coalesce(distance_km, ''), '[^0-9.]', '', 'g'), '')::numeric(10,2), 0.00) as distance_km,
        coalesce(nullif(regexp_replace(coalesce(duration_minutes, ''), '[^0-9.]', '', 'g'), '')::numeric(10,2), 0.00) as duration_minutes,
        coalesce(nullif(regexp_replace(coalesce(base_fare, ''), '[^0-9.-]', '', 'g'), '')::numeric(12,2), 0.00) as base_fare,
        coalesce(nullif(regexp_replace(coalesce(surge_multiplier, ''), '[^0-9.]', '', 'g'), '')::numeric(5,2), 1.00) as surge_multiplier,
        coalesce(nullif(regexp_replace(coalesce(promo_discount, ''), '[^0-9.-]', '', 'g'), '')::numeric(12,2), 0.00) as promo_discount,
        coalesce(nullif(regexp_replace(coalesce(tips, ''), '[^0-9.-]', '', 'g'), '')::numeric(12,2), 0.00) as tips,
        coalesce(nullif(regexp_replace(coalesce(total_fare, ''), '[^0-9.-]', '', 'g'), '')::numeric(12,2), 0.00) as total_fare,
        coalesce(nullif(regexp_replace(coalesce(platform_commission, ''), '[^0-9.-]', '', 'g'), '')::numeric(12,2), 0.00) as platform_commission,
        coalesce(nullif(regexp_replace(coalesce(driver_net_earning, ''), '[^0-9.-]', '', 'g'), '')::numeric(12,2), 0.00) as driver_net_earning,
        lower(trim(payment_method, E' \t\r\n')) as payment_method,
        trim(transaction_id, E' \t\r\n') as transaction_id,
        nullif(regexp_replace(coalesce(pickup_lat, ''), '[^0-9.-]', '', 'g'), '')::numeric(10,6) as pickup_lat,
        nullif(regexp_replace(coalesce(pickup_lon, ''), '[^0-9.-]', '', 'g'), '')::numeric(10,6) as pickup_lon,
        trim(dispatch_engine_version, E' \t\r\n') as dispatch_engine_version,
        trim(trace_correlation_id, E' \t\r\n') as trace_correlation_id,
        requested_at::timestamptz as requested_at,
        completed_at::timestamptz as completed_at,
        updated_at::timestamptz as updated_at,
        _batch_id,
        _ingested_at::timestamptz as _ingested_at,
        row_number() over (
            partition by trim(ride_id, E' \t\r\n')
            order by updated_at::timestamptz desc nulls last, _ingested_at::timestamptz desc
        ) as rn
    from "postgres"."ride_bronze"."raw_oltp_rides"
    where ride_id is not null and trim(ride_id, E' \t\r\n') <> ''
)
select
    ride_id,
    rider_id,
    driver_id,
    coalesce(nullif(pickup_zone_id, ''), 'unknown') as pickup_zone_id,
    coalesce(nullif(dropoff_zone_id, ''), 'unknown') as dropoff_zone_id,
    coalesce(nullif(vehicle_type, ''), 'unknown') as vehicle_type,
    coalesce(nullif(ride_status, ''), 'unknown') as ride_status,
    distance_km,
    duration_minutes,
    base_fare,
    surge_multiplier,
    abs(promo_discount) as promo_discount,
    abs(tips) as tips,
    total_fare,
    platform_commission,
    driver_net_earning,
    coalesce(nullif(payment_method, ''), 'unknown') as payment_method,
    nullif(transaction_id, '') as transaction_id,
    pickup_lat,
    pickup_lon,
    nullif(dispatch_engine_version, '') as dispatch_engine_version,
    nullif(trace_correlation_id, '') as trace_correlation_id,
    requested_at,
    completed_at,
    updated_at,
    _batch_id,
    _ingested_at
from source_data
where rn = 1