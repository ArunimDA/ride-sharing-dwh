{% snapshot snap_drivers %}

{{
    config(
      target_schema='ride_silver',
      unique_key='driver_id',
      strategy='check',
      check_cols=['driver_name', 'phone_clean', 'vehicle_type', 'assigned_zone', 'rating', 'account_status', 'credit_limit', 'is_kyc_biometric_verified']
    )
}}

select
    driver_id,
    driver_name,
    phone_clean,
    vehicle_type,
    assigned_zone,
    rating,
    account_status,
    credit_limit,
    case
        when lower(trim(is_kyc_biometric_verified::text)) in ('true', 't', '1', 'yes') then true
        when lower(trim(is_kyc_biometric_verified::text)) in ('false', 'f', '0', 'no') then false
        else null
    end as is_kyc_biometric_verified,
    updated_at
from {{ ref('stg_drivers') }}

{% endsnapshot %}