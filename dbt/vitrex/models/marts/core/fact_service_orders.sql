{{ config(materialized='table') }}

with orders as (
    select
        work_order_id,
        order_date as date_key,
        service_centre_id as centre_key,
        technician_id as technician_key,
        vehicle_vin as vehicle_key,
        glass_type,
        service_type,
        adas_required,
        job_duration_minutes,
        amount_charged_cad,
        payment_type,
        insurer_code,
        status as status_final,
        brand,
        province,
        revenue_bucket,
        created_at,
        updated_at
    from {{ ref('stg_service_orders') }}
)

select * from orders
