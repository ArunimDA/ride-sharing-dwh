select
    dbt_scd_id as rider_sk,
    rider_id,
    rider_name,
    membership_tier,
    os_platform,
    home_area_label,
    signup_date,
    signup_at,
    dbt_valid_from as valid_from,
    dbt_valid_to as valid_to,
    case when dbt_valid_to is null then true else false end as is_current
from {{ ref('snap_riders') }}