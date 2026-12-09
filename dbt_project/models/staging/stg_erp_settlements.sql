with source_data as (
    select
        trim(settlement_id, E' \t\r\n') as settlement_id,
        trim(transaction_id, E' \t\r\n') as transaction_id,
        trim(ride_id, E' \t\r\n') as ride_id,
        trim(driver_id, E' \t\r\n') as driver_id,
        lower(trim(gateway_provider, E' \t\r\n')) as gateway_provider,
        case
            when trim(settlement_date, E' \t\r\n') ~ '^\d{4}-\d{2}-\d{2}' then left(trim(settlement_date, E' \t\r\n'), 10)::date
            when trim(settlement_date, E' \t\r\n') ~ '^\d{2}/\d{2}/\d{4}' then to_date(left(trim(settlement_date, E' \t\r\n'), 10), 'DD/MM/YYYY')
            when trim(settlement_date, E' \t\r\n') ~ '^\d{2}-\d{2}-\d{4}' then to_date(left(trim(settlement_date, E' \t\r\n'), 10), 'DD-MM-YYYY')
            else null
        end as settlement_date,
        nullif(regexp_replace(coalesce(reported_gross_amount, ''), '[^0-9.-]', '', 'g'), '')::numeric(12,2) as reported_gross_amount,
        nullif(regexp_replace(coalesce(gateway_processing_fee, ''), '[^0-9.-]', '', 'g'), '')::numeric(12,2) as gateway_processing_fee,
        nullif(regexp_replace(coalesce(net_merchant_credit, ''), '[^0-9.-]', '', 'g'), '')::numeric(12,2) as net_merchant_credit,
        lower(trim(erp_journal_status, E' \t\r\n')) as erp_journal_status,
        trim(reconciled_by, E' \t\r\n') as reconciled_by,
        trim(internal_batch_code, E' \t\r\n') as internal_batch_code,
        trim(raw_xml_ref_id, E' \t\r\n') as raw_xml_ref_id,
        trim(debug_note, E' \t\r\n') as debug_note,
        updated_at::timestamptz as updated_at,
        _batch_id,
        _ingested_at::timestamptz as _ingested_at,
        row_number() over (
            partition by trim(settlement_id, E' \t\r\n')
            order by updated_at::timestamptz desc nulls last, _ingested_at::timestamptz desc
        ) as rn
    from "postgres"."ride_bronze"."raw_erp_settlements"
    where settlement_id is not null and trim(settlement_id, E' \t\r\n') <> ''
)
select
    settlement_id,
    nullif(transaction_id, '') as transaction_id,
    nullif(ride_id, '') as ride_id,
    nullif(driver_id, '') as driver_id,
    coalesce(nullif(gateway_provider, ''), 'unknown') as gateway_provider,
    settlement_date,
    coalesce(reported_gross_amount, 0.00) as reported_gross_amount,
    coalesce(abs(gateway_processing_fee), 0.00) as gateway_processing_fee,
    coalesce(net_merchant_credit, 0.00) as net_merchant_credit,
    coalesce(nullif(erp_journal_status, ''), 'unknown') as erp_journal_status,
    nullif(reconciled_by, '') as reconciled_by,
    nullif(internal_batch_code, '') as internal_batch_code,
    nullif(raw_xml_ref_id, '') as raw_xml_ref_id,
    nullif(debug_note, '') as debug_note,
    updated_at,
    _batch_id,
    _ingested_at
from source_data
where rn = 1