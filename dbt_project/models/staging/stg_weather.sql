with source_data as (
    select
        weather_timestamp::timestamptz as weather_timestamp,
        coalesce(nullif(regexp_replace(coalesce(temperature_2m, ''), '[^0-9.-]', '', 'g'), '')::numeric(5,2), 0.00) as temperature_2m,
        coalesce(nullif(regexp_replace(coalesce(relative_humidity_2m, ''), '[^0-9.]', '', 'g'), '')::numeric(5,2), 0.00) as relative_humidity_2m,
        coalesce(nullif(regexp_replace(coalesce(precipitation, ''), '[^0-9.]', '', 'g'), '')::numeric(6,2), 0.00) as precipitation,
        coalesce(nullif(regexp_replace(coalesce(rain, ''), '[^0-9.]', '', 'g'), '')::numeric(6,2), 0.00) as rain,
        coalesce(nullif(regexp_replace(coalesce(wind_speed_10m, ''), '[^0-9.]', '', 'g'), '')::numeric(6,2), 0.00) as wind_speed_10m,
        _batch_id,
        _ingested_at::timestamptz as _ingested_at,
        row_number() over (
            partition by date_trunc('hour', weather_timestamp::timestamptz)
            order by weather_timestamp::timestamptz desc, _ingested_at::timestamptz desc
        ) as rn
    from "postgres"."ride_bronze"."raw_weather_hourly"
    where weather_timestamp is not null and trim(weather_timestamp, E' \t\r\n') <> ''
)
select
    md5(date_trunc('hour', weather_timestamp)::text) as weather_sk,
    weather_timestamp,
    date_trunc('hour', weather_timestamp) as weather_hour,
    temperature_2m,
    relative_humidity_2m,
    precipitation,
    rain,
    wind_speed_10m,
    case
        when greatest(precipitation, rain) >= 10.0 then 'severe'
        when greatest(precipitation, rain) > 0.0 then 'moderate'
        else 'normal'
    end as weather_severity,
    _batch_id,
    _ingested_at
from source_data
where rn = 1