with rides as (
    select * from {{ ref('stg_rides') }}
),
drivers as (
    select * from {{ ref('dim_drivers') }} where is_current = true
),
riders as (
    select * from {{ ref('dim_riders') }} where is_current = true
),
weather as (
    select * from {{ ref('stg_weather') }}
)
select
    r.ride_id,
    r.rider_id,
    rd.rider_sk,
    rd.membership_tier as rider_membership_tier,
    rd.os_platform as rider_os_platform,
    r.driver_id,
    d.driver_sk,
    d.vehicle_type as driver_vehicle_type,
    d.assigned_zone as driver_assigned_zone,
    d.rating as driver_rating,
    d.account_status as driver_account_status,
    r.pickup_zone_id,
    r.dropoff_zone_id,
    r.vehicle_type as ride_vehicle_type,
    r.ride_status,
    r.payment_method,
    r.transaction_id,
    r.distance_km,
    r.duration_minutes,
    r.base_fare,
    r.surge_multiplier,
    r.promo_discount,
    r.tips,
    r.total_fare,
    r.platform_commission,
    r.driver_net_earning,
    w.weather_sk,
    w.temperature_2m,
    w.precipitation,
    w.rain,
    w.wind_speed_10m,
    coalesce(w.weather_severity, 'unknown') as weather_severity,
    r.requested_at,
    r.completed_at,
    date(r.requested_at) as ride_date,
    extract(hour from r.requested_at)::int as ride_hour
from rides r
left join drivers d on r.driver_id = d.driver_id
left join riders rd on r.rider_id = rd.rider_id
left join weather w on date_trunc('hour', r.requested_at) = w.weather_hour