with source as (
    select * from {{ source('raw', 'RAW_SERVICE_ORDERS') }}
),

renamed as (
    select
        work_order_id,
        cast(created_at as timestamp_ntz) as created_at,
        cast(updated_at as timestamp_ntz) as updated_at,
        status,
        service_centre_id,
        brand,
        province,
        technician_id,
        customer_id,
        vehicle_vin,
        glass_type,
        service_type,
        adas_required,
        job_duration_minutes,
        amount_charged_cad,
        payment_type,
        insurer_code,
        loaded_at,
        -- Derived
        cast(created_at as date) as order_date,
        case
            when amount_charged_cad < 150 then 'LOW'
            when amount_charged_cad < 600 then 'MEDIUM'
            when amount_charged_cad < 1000 then 'HIGH'
            else 'PREMIUM'
        end as revenue_bucket
    from source
    where work_order_id is not null
)

select * from renamed
