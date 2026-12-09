select
    dbt_scd_id as driver_sk,
    driver_id,
    driver_name,
    phone_clean,
    vehicle_type,
    assigned_zone,
    rating,
    account_status,
    credit_limit,
    is_kyc_biometric_verified,
    updated_at,
    dbt_valid_from as valid_from,
    dbt_valid_to as valid_to,
    case when dbt_valid_to is null then true else false end as is_current
from {{ ref('snap_drivers') }}