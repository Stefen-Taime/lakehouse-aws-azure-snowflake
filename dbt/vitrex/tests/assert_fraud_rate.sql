-- Custom test: fraud rate should be between 1% and 8%
with fraud_stats as (
    select
        count(*) as total_claims,
        count(case when fraud_flag = true then 1 end) as fraud_count,
        count(case when fraud_flag = true then 1 end)::float / count(*) as fraud_rate
    from {{ ref('fact_claims') }}
)

select *
from fraud_stats
where fraud_rate < 0.01 or fraud_rate > 0.08
