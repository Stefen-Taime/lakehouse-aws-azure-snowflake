{{ config(materialized='table') }}

with date_spine as (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('2025-01-01' as date)",
        end_date="cast('2027-12-31' as date)"
    ) }}
),

dates as (
    select
        cast(date_day as date) as date_key,
        date_day as full_date,
        dayofweek(date_day) as day_of_week,
        dayname(date_day) as day_name,
        weekofyear(date_day) as week_of_year,
        month(date_day) as month_number,
        monthname(date_day) as month_name,
        quarter(date_day) as quarter,
        year(date_day) as year,
        -- Canadian holidays (simplified — major ones)
        case
            when (month(date_day) = 1 and day(date_day) = 1) then true   -- New Year
            when (month(date_day) = 7 and day(date_day) = 1) then true   -- Canada Day
            when (month(date_day) = 12 and day(date_day) = 25) then true -- Christmas
            when (month(date_day) = 12 and day(date_day) = 26) then true -- Boxing Day
            when (month(date_day) = 9 and day(date_day) between 1 and 7 and dayofweek(date_day) = 1) then true -- Labour Day
            else false
        end as is_holiday_ca,
        -- Season
        case
            when month(date_day) in (3, 4) then 'SPRING'
            when month(date_day) in (5, 6, 7, 8) then 'SUMMER'
            when month(date_day) in (9, 10) then 'AUTUMN'
            else 'WINTER'
        end as season
    from date_spine
)

select * from dates
