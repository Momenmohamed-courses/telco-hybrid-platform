-- One row per customer, as loaded by the batch pipeline.
select
    customer_id,
    age,
    region,
    plan_type,
    contract_type,
    tenure_months,
    monthly_fee,
    autopay,
    churned,
    snapshot_date
from {{ source('raw', 'customers') }}