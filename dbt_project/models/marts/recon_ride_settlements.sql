with rides as (
    select * from {{ ref('stg_rides') }}
),
erp as (
    select * from {{ ref('stg_erp_settlements') }}
)
select
    coalesce(r.ride_id, e.ride_id) as ride_id,
    coalesce(r.transaction_id, e.transaction_id) as transaction_id,
    coalesce(r.driver_id, e.driver_id) as driver_id,
    r.ride_status,
    r.payment_method,
    e.gateway_provider,
    e.erp_journal_status,
    e.settlement_date,
    coalesce(r.total_fare, 0.00) as oltp_total_fare,
    coalesce(e.reported_gross_amount, 0.00) as erp_reported_gross,
    coalesce(r.total_fare, 0.00) - coalesce(e.reported_gross_amount, 0.00) as gross_variance,
    coalesce(r.platform_commission, 0.00) as oltp_commission,
    coalesce(e.gateway_processing_fee, 0.00) as gateway_processing_fee,
    coalesce(e.net_merchant_credit, 0.00) as erp_net_merchant_credit,
    case
        when r.ride_id is null then 'orphan_erp_settlement'
        when e.settlement_id is null and r.ride_status = 'completed' and r.payment_method <> 'cash' then 'missing_erp_settlement'
        when e.settlement_id is null and r.payment_method = 'cash' then 'cash_ride_no_gateway'
        when e.settlement_id is null then 'unsettled_non_completed'
        when abs(coalesce(r.total_fare, 0.00) - coalesce(e.reported_gross_amount, 0.00)) <= 0.01 then 'matched'
        else 'amount_mismatch'
    end as reconciliation_status,
    e.reconciled_by,
    e.internal_batch_code,
    e.debug_note
from rides r
full outer join erp e
    on r.ride_id = e.ride_id