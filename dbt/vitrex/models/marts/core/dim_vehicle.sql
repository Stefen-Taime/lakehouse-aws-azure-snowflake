{{ config(materialized='table') }}

with vehicles as (
    select distinct
        vehicle_vin as vehicle_key,
        -- Simulated attributes for POC
        case uniform(1, 8, random())
            when 1 then 'Toyota'
            when 2 then 'Honda'
            when 3 then 'Ford'
            when 4 then 'Chevrolet'
            when 5 then 'Hyundai'
            when 6 then 'Tesla'
            when 7 then 'BMW'
            else 'Subaru'
        end as make,
        case uniform(1, 5, random())
            when 1 then 'Sedan'
            when 2 then 'SUV'
            when 3 then 'Truck'
            when 4 then 'Hatchback'
            else 'Coupe'
        end as model,
        uniform(2015, 2026, random()) as year,
        adas_required as has_adas,
        case
            when adas_required then 'HIGH'
            when glass_type = 'SUNROOF' then 'HIGH'
            when glass_type = 'WINDSHIELD' then 'MEDIUM'
            else 'LOW'
        end as glass_complexity_tier
    from {{ ref('stg_service_orders') }}
)

select * from vehicles
