{{ config(materialized='table') }}

-- Static dimension — insurer reference data
-- Based on PRD distributions and tier definitions

with insurers as (
    select column1 as insurer_code, column2 as insurer_name, column3 as tier, column4 as direct_billing_enabled
    from values
        ('INTACT',       'Intact Financial Corporation', 'PREFERRED',   true),
        ('TD_INSURANCE', 'TD Insurance',                 'PREFERRED',   true),
        ('DESJARDINS',   'Desjardins General Insurance', 'PREFERRED',   true),
        ('BELAIRDIRECT', 'belairdirect',                 'STANDARD',    true),
        ('COOPERATORS',  'The Co-operators',             'STANDARD',    true),
        ('AVIVA',        'Aviva Canada',                 'STANDARD',    true),
        ('RSA',          'RSA Canada',                   'OCCASIONAL',  false),
        ('AUTRES',       'Other Insurers',               'OCCASIONAL',  false)
)

select
    insurer_code,
    insurer_name,
    tier,
    direct_billing_enabled,
    -- Province coverage (simplified for POC)
    case
        when insurer_code = 'DESJARDINS' then 'QC,ON'
        when insurer_code = 'BELAIRDIRECT' then 'QC,ON,AB'
        else 'ALL'
    end as province_coverage
from insurers
