with source as (
    select * from {{ source('raw', 'RAW_CLAIMS') }}
),

renamed as (
    select
        claim_id,
        work_order_id,
        cast(fnol_timestamp as timestamp_ntz) as fnol_timestamp,
        status,
        insurer_code,
        policy_number,
        customer_id,
        deductible_cad,
        claim_amount_cad,
        approved_amount_cad,
        glass_type,
        service_type,
        glass_oem_or_oeq,
        adas_recalibration,
        province,
        fraud_flag,
        days_to_approval,
        days_to_settlement,
        loaded_at,
        -- Derived
        cast(fnol_timestamp as date) as claim_date,
        claim_amount_cad - coalesce(approved_amount_cad, 0) as delta_amount_cad,
        case
            when insurer_code in ('INTACT', 'TD_INSURANCE', 'DESJARDINS') then 'PREFERRED'
            when insurer_code in ('BELAIRDIRECT', 'COOPERATORS', 'AVIVA') then 'STANDARD'
            else 'OCCASIONAL'
        end as insurer_tier
    from source
    where claim_id is not null
)

select * from renamed
