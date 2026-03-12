{{ config(materialized='table') }}

with centres_ranked as (
    select
        service_centre_id as centre_id,
        brand,
        province,
        -- Simulated attributes for POC
        concat('City-', service_centre_id) as city,
        concat(service_centre_id, ' Main St') as address,
        case
            when brand = 'QUICK_GLASS' then 6
            when brand = 'CLEARVIEW' then 5
            when brand = 'PRIMEAUTO_GLASS' then 4
            else 3
        end as capacity_bays,
        row_number() over (partition by service_centre_id order by brand) as rn
    from {{ ref('stg_service_orders') }}
)

select
    centre_id,
    brand,
    province,
    city,
    address,
    capacity_bays
from centres_ranked
where rn = 1
