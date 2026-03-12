{{ config(materialized='table') }}

with technicians as (
    select distinct
        technician_id,
        -- Simulated attributes for POC
        case
            when random() < 0.3 then 'SENIOR'
            when random() < 0.7 then 'CERTIFIED'
            else 'JUNIOR'
        end as certification_level,
        dateadd('day', -uniform(365, 3650, random()), current_date()) as hire_date,
        province as province_licensed
    from {{ ref('stg_service_orders') }}
)

select * from technicians
