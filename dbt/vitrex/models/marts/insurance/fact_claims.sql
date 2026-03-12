{{ config(materialized='table') }}

with claims as (
    select
        claim_id,
        work_order_id,
        claim_date as date_key,
        insurer_code as insurer_key,
        province,
        status as status_final,
        deductible_cad,
        claim_amount_cad,
        approved_amount_cad,
        delta_amount_cad,
        glass_type,
        service_type,
        glass_oem_or_oeq,
        adas_recalibration,
        fraud_flag,
        days_to_approval,
        days_to_settlement,
        insurer_tier,
        fnol_timestamp
    from {{ ref('stg_claims') }}
)

select * from claims
