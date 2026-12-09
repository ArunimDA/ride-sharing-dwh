{% snapshot snap_riders %}

{{
    config(
      target_schema='ride_silver',
      unique_key='rider_id',
      strategy='check',
      check_cols=['rider_name', 'membership_tier', 'os_platform', 'home_area_label']
    )
}}

select
    rider_id,
    rider_name,
    membership_tier,
    os_platform,
    home_area_label,
    signup_date,
    signup_at,
    _ingested_at
from {{ ref('stg_riders') }}

{% endsnapshot %}