-- Custom test: all amounts should be positive
select
    work_order_id,
    amount_charged_cad
from {{ ref('fact_service_orders') }}
where amount_charged_cad <= 0
